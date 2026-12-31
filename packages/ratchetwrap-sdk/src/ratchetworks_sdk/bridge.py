"""Native admission for immutable operations. No dispatch or recovery loop."""
from __future__ import annotations

from dataclasses import dataclass
import ratchetworks as rw

from .infra.local import _perform, accepts, report_valid
from .infra.operations import Operation, _wire


@dataclass(frozen=True, slots=True)
class Bound:
    operation: Operation
    mode: str
    charges: tuple[str, ...]

    def __post_init__(self):
        if type(self.operation) is not Operation:
            raise TypeError('one operation required')
        self.operation.identity(self.mode)
        if (type(self.charges) is not tuple or any(type(x) is not str or not x.strip() for x in self.charges)
                or len(set(self.charges)) != len(self.charges)):
            raise TypeError('explicit charge tuple required')

    @property
    def configuration(self):
        return dict(operation=self.operation.inspect(), mode=self.mode, charges=list(self.charges))

    @property
    def function(self):
        op = self.operation

        async def invoke(request, settings):
            if _wire(settings) != _wire(self.configuration):
                raise ValueError('changed admission settings')
            report = await _perform(op, request, self.mode)
            if (not report_valid(op, self.mode, report)
                    or any(report[k] != request[k] for k in ('ticket', 'binding', 'mode', 'subject'))):
                raise ValueError('mismatched attempt report')
            if self.mode == 'ACT' and not accepts(op, self.mode, report):
                raise RuntimeError('declared operation did not complete')
            return report

        # Declared work time plus cleanup and (for Podman) engine controls.
        reserve = 5 if op.worker.describe()['kind'] == 'direct' else 150
        return rw.Function.configured(invoke, configuration=self.configuration,
                                      input_type=dict, output_type=dict, timeout=op.seconds + reserve)

    def _assess(self, assessment):
        report = assessment.output
        if (assessment.status == 'succeeded' and accepts(self.operation, self.mode, report)
                and report.get('ticket') == assessment.operation.input['ticket']
                and assessment.operation.resource == self.operation.claim):
            return rw.EffectObservation(rw.EffectStatus.CONFIRMED_PRESENT, complete=True)
        # No synchronous I/O and no exception side channel. A later, protected
        # physical observation is separate from this native cut.
        return rw.EffectObservation(rw.EffectStatus.UNKNOWN)

    @property
    def metadata(self):
        op = self.operation
        material = op.profile == 'B'
        contract = (rw.EffectContract('material', assess=self._assess) if material
                    else rw.EffectContract('result_only'))
        effects = ('local.material' if material else 'local.result',)
        if op.worker.describe()['kind'] != 'direct':
            effects += ('local.container',)
        return dict(effects=effects,
                    resource=lambda _: op.claim, effect_contract=contract, charges=self.charges)

    def positive(self, ctx):
        # This is installed ONLY on the actual succeeded edge, without projection.
        evidence = ctx.evidence
        if evidence is not None and (evidence.status != 'succeeded'
                or evidence.result_origin == 'recovered' or evidence.origin == 'reconciliation'):
            return False
        return accepts(self.operation, self.mode, ctx.value)

    def add(self, workflow, name, *, next, otherwise, initial=False, input_map=None):
        if next == otherwise:
            raise ValueError('positive and non-earning destinations must differ')
        workflow.add(name, self.function, initial=initial, input_map=input_map, **self.metadata)
        workflow.connect(name, next, when=self.positive)
        workflow.connect(name, otherwise)
        return workflow

    def connect(self, graph, name, *, ticket, next, otherwise, initial=False):
        """Install one closed success decision in a larger graph.

        The trusted caller supplies an already issued one-use request.
        The adverse observation goes to a non-success terminal. Exceptions,
        cancellation, failed ACT and holds retain their native meaning.
        """
        from .kernel import Native, pin
        if next == otherwise or name in (next, otherwise):
            raise ValueError("distinct targets required")
        if type(ticket) is not dict or ticket.get("mode") != self.mode:
            raise ValueError("ticket mode")
        # No issue, disk access or worker call at composition time.
        request = tuple(ticket.items())
        if (tuple(ticket) != ("ticket", "binding", "mode", "subject", "data")
                or any(type(v) is not str for _, v in request)
                or ticket["binding"] != self.operation.identity(self.mode)):
            raise ValueError("unbound invocation")
        config = dict(**self.configuration, issued=dict(request), positive=next, adverse=otherwise)
        origin = _AtOrigin(self, request, next, otherwise)
        predicate = pin(origin, revision="origin-1", config=config)
        block = Native(name, self.function, input_map=origin.input, config=config,
                       timeout_origin="explicit", **self.metadata)
        graph.add(block, initial=initial)
        graph.link(name, next, when=predicate)
        graph.link(name, otherwise)
        return graph

    def fragment(self, name, *, input_map=None):
        if self.mode != 'ACT':
            raise ValueError('OBS requires the direct ordered guard pair. Use add.')
        from .kernel import Native
        return Native(name, self.function, input_map=input_map, config=self.configuration,
                      timeout_origin='explicit', **self.metadata)


def bind(operation: Operation, *, mode='ACT', charges=()):
    return Bound(operation, mode, charges)


def correlate(store, run_id, site, ticket):
    """Cold diagnosis on a quiescent, protected, original SQLiteStore.

    One namespace per store. Scan all its runs for distinct captures of the
    ticket. History is intentionally never scanned in the dispatch path.
    Raise on collision, drift, unsupported schema or absent evidence. No
    authority to run, replay, release, recover or reconcile is produced.
    """
    op = site.operation
    if type(store) is not rw.SQLiteStore or ticket['mode'] != site.mode:
        raise ValueError('wrong store or declaration')
    op.directory(ticket)

    def heads():
        return {rid: store.inspect(rid)['revision'] for rid in store.runs()}

    before = heads()
    if run_id not in before:
        raise ValueError('unknown run')
    hits = {}
    phases = []
    native_report = None
    head = store.payload(run_id)
    for rid, last in before.items():
        cursor = -1
        while cursor < last:
            page = store.history(rid, after=cursor, limit=8)
            if not page:
                raise ValueError('missing history page')
            for revision, data in page:
                if data['run_id'] != rid or revision != cursor + 1 or revision > last:
                    raise ValueError('incoherent history')
                cursor = revision
                capture = data['capture']
                if capture is None:
                    continue
                invocation = capture['invocation']
                envelope = invocation['envelope']
                actual = envelope['payload']
                if type(actual) is not dict or actual.get('ticket') != ticket['ticket']:
                    continue
                activation = capture['operation_id']
                node = capture['node']
                descriptor, = [n for n in data['definition']['nodes'] if n['node'] == node]
                # A subsequent consumer of a result is not claiming a new
                # invocation merely because that result cites the ticket.
                if ('data' not in actual and {'E', 'M', 'R', 'V'} <= set(actual)
                        and descriptor.get('configuration') != site.configuration):
                    continue
                ended_copy = (data['phase'] == 'ended' and data['activation_id'] is None and
                              (rid, activation, capture['id']) in hits)
                if (rid != run_id or data['manifest'] != head['manifest']
                        or _wire(actual) != _wire(ticket)
                        or envelope['format'] != 1 or envelope['schema'] != ['json', 'builtins.dict']
                        or invocation['slot'] != ['input', node] or (not ended_copy and activation != data['activation_id'])
                        or capture['resource'] != op.claim
                        or _wire(descriptor.get('configuration')) != _wire(site.configuration)
                        or descriptor['kind'] != 'Function'
                        or descriptor['fn'] != [__name__, site.function.fn.__qualname__]
                        or descriptor['timeout'] != site.function.timeout
                        or descriptor['effect'] != [site.metadata['effect_contract'].mode, False,
                            [__name__, site._assess.__qualname__] if op.profile == 'B' else None]
                        or descriptor.get('interruption_safe', False) is not False
                        or descriptor['charges'] != sorted(set(site.charges))
                        or descriptor['effects'] != sorted(site.metadata['effects'])
                        or descriptor['maps'][1] is not None
                        or capture['prior'] != data['occurrences'][capture['prior_id']]):
                    raise ValueError('conflicting invocation')
                key = (rid, activation, capture['id'])
                if _wire(hits.setdefault(key, capture)) != _wire(capture):
                    raise ValueError('changed capture')
                semantic = data['semantic'] or {}
                if semantic.get('value') is not None and semantic.get('result_origin') != 'recovered':
                    output = semantic['value']['envelope']['payload']
                    if native_report is not None and _wire(native_report) != _wire(output):
                        raise ValueError('inconsistent native observation')
                    native_report = output
                phases.append([revision, data['phase']])
    if len(hits) != 1:
        raise ValueError('missing or ambiguous native capture')
    capture, = hits.values()
    evidence = op.evidence(ticket)
    if evidence and not any(p == 'intent' for _, p in phases):
        raise ValueError('physical evidence without native intent')
    if native_report is not None and _wire(native_report) != _wire(evidence.get('observed')):
        raise ValueError('native observation and protected report disagree')
    if before != heads() or evidence != op.evidence(ticket):
        raise ValueError('evidence changed during inspection')
    opid = capture['operation_id']
    return dict(run_id=run_id, revision=before[run_id], store=str(store.path),
                workflow=head['definition']['workflow_revision'],
                deployment=head['definition']['deployment'], manifest=head['manifest'],
                capture=capture, phases=phases, facts=evidence,
                events=[e for e in head['events'] if e['operation_id'] == opid],
                settlements=[s for s in head['settlements'] if s['operation_id'] == opid],
                holds=head['holds'], terminal=head['terminal'])


def check_witness(site, ticket, joined, *, subject, expected: bytes):
    """Reusable positive conformance check on cold, protected evidence.

    An independent caller supplies the expected subject and bytes. Exercise
    each specific worker and each adverse profile separately. This is a
    conformance aid for trusted test fixtures, not an authority decision.
    """
    capture = joined['capture']
    evidence = joined['facts']
    op = site.operation
    result = evidence['observed']
    dispatched = [e for e in joined['events'] if e['kind'] == 'operation.dispatched']
    settlement, = joined['settlements']
    if (capture['resource'] != op.claim or ticket['subject'] != subject
            or capture['invocation']['envelope']['payload'] != ticket
            or len(dispatched) != 1 or settlement['operation_id'] != capture['operation_id']
            or settlement['status'] != 'succeeded' or settlement['requires_reconciliation']
            or dispatched[0]['data']['charges'] != sorted(set(site.charges))
            or not accepts(op, site.mode, result) or result['value'].encode() != expected
            or evidence['child']['pid'] != result['pid'] or evidence != op.evidence(ticket)):
        raise ValueError('operation witness does not establish the expected result')

@dataclass(frozen=True, slots=True)
class _AtOrigin:
    site: Bound
    request: tuple
    positive: str
    adverse: str

    def input(self, previous):
        return dict(self.request)

    def __call__(self, ctx):
        value = ctx.value
        return (type(value) is dict and all(value.get(k) == v for k, v in self.request if k != "data")
                and self.site.positive(ctx))

    def validate_lowering(self, node, edges, terminals):
        """The pinned input and ordered predicate must still be colocated."""
        from .kernel.identity import Pin
        from .kernel.graph import _name
        prefix = node.path[:-1]
        positive, adverse = (_name((*prefix,k)) for k in (self.positive,self.adverse))
        if (len(edges) != 2 or [e.target for e in edges] != [positive, adverse]
                or any(e.on != 'succeeded' for e in edges)
                or type(edges[0].when) is not Pin or edges[0].when.implementation != self
                or edges[1].when is not None or terminals.get(adverse) is not rw.Outcome.FAILED
                or "output_map" in node.metadata):
            raise ValueError("operation requires its ordered origin guard and failed fallback")

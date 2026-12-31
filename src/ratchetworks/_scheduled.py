"""Coordinator-owned scheduled work. No driver, executor or database of its own."""
from copy import deepcopy
from dataclasses import asdict, dataclass, field, replace
from hashlib import sha256
import inspect
import math
from uuid import uuid4

from .approval import ApprovalRequest, ApprovalDecision
from .budget import positive_seconds
from .contracts import Operation, digest
from ._codec import ordered_bytes
from ._scheduled_contract import SCHEDULED_SEMANTICS, declaration_contract, state_options, bind_ordered_subject
from ._plan_state import PlanState, Disposition, order_data, plan_from_data
from .nodes.schedule import OrderResult, Schedule, Return
from ._progression import advance_origin, check_edge
from ._delivery import Delivery
from ._refusal import observation
from .plan import (Plan, PlanError, EvidenceRef, _ids, SelectProposal, RepeatProposal,
                   RebaseProposal, CompleteProposal, AbstainProposal)
from .outcomes import Outcome


def _pure(callback, *args):
    value = callback(*args)
    if inspect.isawaitable(value):
        if inspect.iscoroutine(value):
            value.close()
        raise PlanError('scheduling callback must be synchronous')
    return value


@dataclass(frozen=True, slots=True)
class BatchStatus:
    run: object
    reason: str
    serviced: int
    selected: int
    limit: int
    plan: dict
    excluded: tuple[str, ...] = ()
    allowed: tuple[str, ...] | None = None
    carried_order: str | None = None

    @property
    def remaining_capacity(self):
        return self.limit - self.serviced


@dataclass(slots=True)
class _Batch:
    limit: int
    allowed: tuple | None
    serviced: int
    selected: int = 0
    pause: bool = False
    reason: str | None = None
    excluded: tuple[str, ...] = ()
    carried_order: str | None = None
    denied: set = field(default_factory=set)


def amendment_subject(run_id, predecessor, successor, head, *, state=None, actor=None, timer=None):
    supervision = None if state is None else state.grant_supervision
    bound = None if supervision is None else state.grant_shortfall(successor)
    subject = {'run_id': run_id, 'plan_instance': successor.instance,
               'predecessor': predecessor, 'predecessor_head': head,
               'semantics': SCHEDULED_SEMANTICS, 'supervision': supervision,
               'bound': bound, 'successor': successor.as_data()}
    if actor is not None:
        subject.update(semantics=3, actor=actor, timer=timer, binding='scoped-amendment-v1')
    # A decision carries subject_digest (canonical sorted digest). Commit the
    # ordered content inside that subject so reordered successor copies cannot
    # mint a different valid request yielding the same decision identity.
    return bind_ordered_subject(subject)


def verify_adoption(request, decision, *, run_id, subject, at):
    if (type(request) is not ApprovalRequest or type(decision) is not ApprovalDecision
            or request.run_id != run_id or request.purpose != 'plan_amendment'
            or request.required_by != subject.get('actor', 'owner') or request.operation_id != request.request_id
            or ordered_bytes(request.subject) != ordered_bytes(subject)
            or request.ordered_digest != sha256(ordered_bytes(subject)).hexdigest()
            or request.subject_digest != digest(subject)
            or decision.source != 'manual' or decision.approved is not True
            or decision != request.approve(source='manual')
            or type(at) not in (int, float) or not math.isfinite(at) or at < 0
            or type(request.expires_at) not in (int, float) or not math.isfinite(request.expires_at)
            or not at < request.expires_at):
        raise PlanError('invalid exact manual amendment decision')


class Scheduling:
    def __init__(self, definition):
        nodes = [(n, a) for n, a in definition.actions.items() if isinstance(a, Schedule)]
        if len(nodes) != 1:
            raise PlanError('expected one scheduling point')
        self.node, self.declaration = nodes[0]
        d = self.declaration
        self.state = PlanState(d.plan, d.selection_grant, routes=d.routes, scope=d.scope,
                               **state_options(declaration_contract(d)))
        self.origin = None
        self.returns = frozenset(n for n, a in definition.actions.items() if isinstance(a, Return))
        self.head = None
        self.summary = self.state.summary()
        self.batch = None
        self.worker_ops = set()
        self._result_values = {}
        self._result_sizes = {}
        self.pending_amendment = None
        self.approvals = {}
        self.last_stop = None
        self._refusals = []

    @property
    def active(self):
        return self.state.active

    def sync_cases(self, run, row=None):
        if run._scope is None or not run._scope.handoff:
            return
        if self.state.isolation is None:
            from ._isolation import live_isolation
            self.state.isolation = live_isolation(run._definition, run._scope, self.returns | {self.node})
            # Single cold installation. Live changes carry their own delta.
            for pending in run._cases._carried.values():
                self.state.case_change(pending)
        if row is not None:
            self.state.case_change(row)
        self.summary = self.state.summary()

    def can_yield(self, run):
        if (run._scope is None or not run._scope.handoff or self.active is None
                or self.origin is not None or run._activation_id not in self.worker_ops):
            return False
        self.sync_cases(run)
        iso = self.state.isolation
        return iso.can_carry(self.state, self.active, run._node)

    def start_yield(self, run):
        if not self.can_yield(run) or not self.state.isolation.holds(run._activation_id, self.active.id):
            raise PlanError('missing authenticated handoff')

    def independent_output(self, run):
        # Publication is restricted to a currently applicable occurrence from
        # the detached route, never the previous implicit application pointer.
        if not self.state.carrying:
            return False
        value_id = run._committed_value_id
        return any(ev.result.value_id == value_id and self.state.isolation.permits(self.state.plan,t)
                   for t,ev in self.state._index.effective_defaults.items())

    def public_status(self):
        # Explicit operator inspection may enumerate the current plan, but
        # checkpointing and narrow worker preparation use only compact facts.
        result = self.state.status()
        if self.state.carrying:
            result['case_masks'] = dict(self.state.isolation.reasons)
        return result

    def begin(self, limit, ids):
        if self.batch is not None:
            raise RuntimeError('batch already active')
        if type(limit) is not int or limit <= 0:
            raise ValueError('batch limit must be positive')
        allowed = None if ids is None else _ids(ids)
        if allowed is not None and not set(allowed) <= self.state.plan._by_id.keys():
            raise PlanError('unknown batch filter ID')
        batch = _Batch(limit, allowed, int(self.active is not None),
                       carried_order=None if self.active is None else self.active.id)
        if self.origin is None and self.active is not None and allowed is not None and self.active.task.id not in allowed:
            batch.reason = 'active_order_scope_conflict'
        return batch

    def before_visit(self, run):
        b = self.batch
        if b is None:
            raise RuntimeError('scheduled run requires a managed batch')
        if self.active is not None or run._activation_id is not None:
            return False  # service already committed work first
        if b.pause:
            b.reason = 'paused'
        elif self.state.completed:
            # The chart can route back from downstream work. The original
            # completion has already paid for its decision and sent its event.
            # Reopen and amendment explicitly clear this marker.
            b.reason = 'plan_already_complete'
        elif self.state.carrying and not self.state.view().eligible:
            run._cases.terminal('open_case')
            b.reason = 'open_case'
        elif b.serviced >= b.limit:
            b.reason = 'service_limit'
        elif self.state.selected >= self.state.grant and not self.state.required_satisfied:
            b.reason = 'selection_grant_exhausted'
        return b.reason is not None

    def _commit(self, run, delta, *, approval=None, event=None):
        # Validate and apply the transition before staging its exact immutable
        # record. An ambiguous durable write seals the owning run in save().
        if delta['kind'] in ('settle', 'return') and self.origin is None:
            raise PlanError('missing exact pending origin')
        instruction_events = self.state.apply_with_instruction_events(delta)
        self.summary = self.state.summary()
        identifier = uuid4().hex
        body = {'role': 'plan.delta', 'run_id': run._id, 'previous': self.head,
                'node': run._node, 'activation_id': run._activation_id,
                'delta': delta, 'approval': approval, 'event': event,
                'instruction_events': instruction_events}
        if delta['kind'] in ('settle', 'return'):
            body['origin'] = self.origin.as_data()
        if run._durable is not None:
            run._durable.admit_plan_delta(identifier, body)
        self.head = identifier
        self.pending_amendment = None
        self._refusals.clear()  # historical records remain in durable history
        # Public events never carry the work packet or approval subject.
        kind = delta['kind']
        run._record('plan.' + kind, plan_revision=self.state.plan.revision,
                    delta_id=identifier, order_id=(delta['order']['id'] if kind == 'select'
                                                   else delta.get('order_id')))
        if kind == 'select':
            self.worker_ops.clear()
        elif kind == 'return':
            self.worker_ops.clear()
            self.origin = None

    def worker_admitted(self, operation_id):
        if self.active is not None:
            self.worker_ops.add(operation_id)

    async def visit(self, run):
        from .runtime import RunState, uid
        if self.active is not None:
            run._block('active_order_at_scheduling_point')
            return False
        if run._activation_id is None:
            if run._ledger.turns >= run._turn_limit():
                run._block('turn_budget_exhausted')
                return False
            run._activation_id = uid()
            run._ledger.turns += 1
            run._record('turn.admitted', operation_id=run._activation_id, node=self.node, turns=1)
            run._checkpoint('admitted')
        elif run._durable is not None and run._durable.callback_released:
            # Consume an explicit retry authorization before calling author
            # code. Another interruption must require a new decision.
            run._durable.before_callback(run, 'admitted')
        b, s, d = self.batch, self.state, self.declaration
        local_denial = None
        try:
            complete = s.required_satisfied
            if complete and d.completion is not None:
                complete = _pure(d.invoke, 'completion', self.public_status())
                if type(complete) is not bool:
                    raise PlanError('completion predicate must return bool')
            order = None
            selection = {}
            if not complete:
                # A rich, globally complete author view is an explicit
                # surface. The legacy default path retains its small view.
                if d.rich_decisions:
                    view = s.decision_view(allowed=b.allowed, sources=tuple(t for t in d.decision_sources if t in s.plan.information_sources))
                    visible = tuple(r for r in self._refusals if r.head == self.head and r.policy_revision == run._revision
                                    and (b.allowed is None or r.task_id in b.allowed))
                    view = replace(view, refusals=tuple(dict.fromkeys(r.task_id for r in visible)),
                        refusal_records=visible, remaining_turns=run._ledger.budget.turns-run._ledger.turns,
                        remaining_dispatches=run._ledger.budget.dispatches-run._ledger.dispatches,
                        remaining_named=tuple((k, v-run._ledger.named[k]) for k,v in run._ledger.budget.named.items()))
                    if d.facts is not None:
                        facts = self._invoke_decision(run, 'facts', view)
                        view = replace(view, facts=deepcopy(facts))
                    eligible_ids = {e.id for e in view.eligible}
                    b.excluded = tuple(t for t in view.global_eligible if t not in eligible_ids)
                else:
                    view = s.view(allowed=b.allowed)
                    # The public batch result explicitly asks for excluded IDs;
                    # no need to instantiate a second full EligibleTask view.
                    b.excluded = s.excluded_ready(b.allowed)
                if s.selected >= s.grant:
                    b.reason = 'selection_grant_exhausted'
                elif not view.eligible and not d.rich_decisions:
                    b.reason = 'filtered' if b.excluded else 'no_progress'
                else:
                    proposal = self._invoke_decision(run, 'selector', view)
                    if type(proposal) is str:
                        proposal = SelectProposal(proposal)
                    if proposal is None or type(proposal) is AbstainProposal:
                        b.reason = 'selector_abstained' if proposal is None else proposal.reason
                        if not view.eligible and not view.repeatable:
                            b.reason = 'filtered' if b.excluded else 'no_progress'
                    elif type(proposal) is CompleteProposal:
                        raise PlanError('selector cannot override required completion')
                    elif type(proposal) in (SelectProposal, RepeatProposal, RebaseProposal):
                        kwargs = dict(allowed=b.allowed, information=proposal.information,
                                      extra_inputs=proposal.extra_inputs)
                        if type(proposal) is RepeatProposal:
                            order = s.preview_repeat(proposal.task_id, proposal.reason, uid(), **kwargs)
                            selection['repeat_reason'] = proposal.reason
                        elif type(proposal) is RebaseProposal:
                            order = s.preview_rebase(proposal.task_id, proposal.reason, uid(), **kwargs)
                            selection['rebase_reason'] = proposal.reason
                        else:
                            order = s.make_order(proposal.task_id, uid(), **kwargs)
                    else:
                        raise PlanError('invalid scheduling proposal')
        except Exception:
            if run._durable is not None and run._durable.sealed:
                raise
            run._block('invalid_schedule_decision')
            return False
        try:
            # A control point is not a free worker. It honors restrictive
            # policy for its declared action and never obtains executor consent.
            if run._policy is not None or run._family is not None:
                from .policy import PolicyDecision, evaluated
                op = Operation(run._id, run._activation_id, self.node,
                    run._definition.metadata[self.node].action, 'schedule', frozenset(), frozenset(),
                    None, None, None, None, run._definition.revision, run._revision, (), None,
                    work_order=order)
                decision = run._control(op)
                if not isinstance(decision, PolicyDecision) or type(decision.allowed) is not bool:
                    raise PlanError('invalid policy decision')
                run._record('policy.evaluated', allowed=decision.allowed, reason=decision.reason, rules=list(decision.rule_ids))
                if decision.refusal_scope not in ('global', 'local') or (decision.allowed and decision.refusal_scope != 'global'):
                    raise PlanError('invalid refusal scope')
                if not decision.allowed:
                    if decision.refusal_scope == 'local' and order is not None and d.rich_decisions and (
                            d.refusal_limit if getattr(run, '_scope', None) is None else run._scope.local_refusal):
                        local_denial = decision
                    else:
                        run._block('policy_denied')
                        return False
                elif decision.approval_required is not None:
                    run._block('schedule_requires_declared_gate')
                    return False
        except Exception:
            if run._durable is not None and run._durable.sealed:
                raise
            run._block('policy_error')
            return False
        run._check_cancelled()
        if run._time_hold():
            return False
        if run._late():
            run._block('deadline_exceeded')
            return False
        if local_denial is not None:
            return self._record_local_refusal(run, order, selection, local_denial)
        if b.pause and order is not None:
            order, b.reason = None, 'paused'
        if complete:
            self._commit(run, {'kind': 'complete'}, event='complete')
            self._pending_event(run, 'complete')
            await run._send('complete', plan_precommitted=run._durable is not None)
        elif order is not None:
            self._commit(run, {'kind': 'select', 'order': order_data(order), **selection}, event='selected')
            b.selected += 1
            b.serviced += 1
            self._pending_event(run, 'selected')
            await run._send('selected', plan_precommitted=run._durable is not None)
        else:
            # An idle check is a real charged visit but is not a terminal
            # outcome and does not mint a work order or invoke a worker.
            run._record('plan.idle', reason=b.reason)
            run._activation_id = None
            if run._durable is not None:
                run._durable.reset_activation(run)
            self.last_stop = b.reason
            return False
        return run._state == RunState.READY

    def _remember_refusal(self, record):
        self._refusals = (self._refusals + [record])[-self.declaration.refusal_limit:] if self.declaration.refusal_limit else []

    def _record_local_refusal(self, run, order, selection, decision):
        identifier = uuid4().hex
        body = {'role': 'plan.refusal', 'run_id': run._id, 'head': self.head,
                'node': self.node, 'operation_id': run._activation_id, 'order': order_data(order),
                'selection': selection, 'policy_revision': run._revision, 'reason': decision.reason,
                'rules': list(decision.rule_ids), 'ordinal': len(run._events)+1}
        record = observation(self.state, body)
        if run._durable is not None:
            run._durable.admit_plan_delta(identifier, body)
        run._record('plan.refused', refusal_id=identifier, task_id=record.task_id, head=self.head,
                    proposal_digest=record.proposal_digest, reason=record.reason)
        key = (self.head, record.proposal_digest, run._revision)
        repeated = key in self.batch.denied
        self.batch.denied.add(key)
        self._remember_refusal(record)
        run._activation_id = None
        if run._durable is not None:
            run._durable.reset_activation(run)
        if repeated:
            self.batch.reason = 'repeated_local_refusal'
            self.last_stop = self.batch.reason
            return False
        return True

    def _pending_event(self, run, event):
        # Commit the order and its pending route before any further check can
        # cause terminal publication or a recovery hold.
        if run._durable is not None:
            run._durable.event = event
            run._durable.refusal = None
            run._durable.before_callback(run, 'event')

    def _invoke_decision(self, run, role, view):
        refs = tuple(ref for _, ref in view.observations if ref is not None)
        if not refs:
            return _pure(self.declaration.invoke, role, view)
        limits = self.declaration.limits
        delivery = self._delivery(run, refs, role='decision', recipient=f'{self.node}:{role}',
                                  bytes_limit=limits.observation_bytes, count_limit=limits.decision_sources)
        try:
            return _pure(self.declaration.invoke, role, replace(view, _reader=delivery.read))
        finally:
            delivery.close()

    def _delivery(self, run, refs, *, role, recipient, bytes_limit, count_limit=None):
        def size(reference):
            if run._durable is not None:
                return run._durable.delivery_size(reference.value_id)
            if reference.value_id not in self._result_values:
                raise PlanError('required committed value unavailable')
            return self._result_sizes[reference.value_id]

        def load(reference):
            if run._durable is not None:
                return run._durable.deliver_occurrence(reference.value_id)
            return deepcopy(self._result_values[reference.value_id])

        refs = tuple(dict.fromkeys(refs))
        scope_id = uuid4().hex
        def debit(reference, length):
            run._record('plan.reference_delivered', scope_id=scope_id, role=role, recipient=recipient,
                        reference=asdict(reference), packed_bytes=length)

        def close():
            if refs and (run._durable is None or not run._durable.sealed):
                run._record('plan.delivery_closed', scope_id=scope_id, role=role, recipient=recipient)

        if getattr(run, '_scope', None) is not None:
            from ._isolation import narrow
            count_limit, bytes_limit = narrow((asdict(x) for x in run._scope.recipient_limits),
                                              role, recipient, count_limit, bytes_limit)
        delivery = Delivery(refs, size=size, load=load, bytes_limit=bytes_limit,
                            count_limit=count_limit, debit=debit, on_close=close)
        if refs:
            run._record('plan.delivery_opened', scope_id=scope_id, role=role, recipient=recipient,
                        references=[asdict(ref) for ref in refs])
        return delivery

    def project(self, run, mapper, prior):
        order = self.active
        if order is None:
            raise PlanError('order projection requires active work')
        if getattr(run, '_scope', None) is not None and run._scope.handoff:
            if any(f.node == run._node for f in run._scope.footprints):
                prior = None  # only the exact immutable order and scoped resolver are supplied
            if self.state.carrying:
                self.state.isolation.require(self.state.plan, order.task.id)
        worker_refs = order.prerequisites + (() if order.seed is None else (order.seed,))
        limits = self.declaration.limits
        worker = self._delivery(run, worker_refs, role='causal', recipient=order.task.id,
                                bytes_limit=limits.worker_reference_bytes)
        try:
            observation = self._delivery(run, order.information, role='information', recipient=order.task.id,
                                         bytes_limit=limits.observation_bytes,
                                         count_limit=limits.information_per_delivery)
            def resolve(reference, *, role=None):
                if self.active != order:
                    raise PlanError('stale order delivery')
                # Legacy resolve(ref) prefers the causal grant where present.
                # An explicit role preserves the distinct information debit
                # when an exact ref was also deliberately selected as a
                # causal input. Never fall back across an explicitly named role.
                if role == 'causal':
                    return worker.read(reference)
                if role == 'information':
                    return observation.read(reference)
                if role is not None:
                    raise PlanError('unknown reference delivery role')
                return worker.read(reference) if worker.permits(reference) else observation.read(reference)
            try:
                return deepcopy(_pure(mapper, deepcopy(prior), order, resolve))
            finally:
                observation.close()
        finally:
            worker.close()

    def _current_producer(self, run, *, any_order=False):
        value = run._values[-1] if run._values else None
        if value is not None and value.value_id != run._committed_value_id:
            value = (run._durable.value_record(run._committed_value_id) if run._durable is not None else
                     next((v for v in reversed(run._values) if v.value_id == run._committed_value_id), None))
        if value is None or value.value_id != run._committed_value_id:
            raise PlanError('missing committed application value')
        producer = value.producer_operation_id
        return producer if any_order or producer in self.worker_ops else None

    def acknowledge_choice(self, run, source, event, ordinal):
        target = run._node
        check_edge(run._definition.edges, ordinal, source, event, target)
        order = self.active
        if source == self.node and event == 'selected' and (order is None or target != order.task.route):
            raise PlanError('selected edge differs from frozen work order')
        if source == self.node and event == 'complete' and not self.state.completed:
            raise PlanError('completion edge lacks committed completion')
        producer = self._current_producer(run) if order is not None else None
        self.origin = advance_origin(self.origin, order_id=None if order is None else order.id,
            operation_id=run._activation_id, source=source, event=event, ordinal=ordinal,
            target=target, value_id=run._committed_value_id, producer=producer,
            schedule=self.node, returns=self.returns)
        facts = dict(edge_ordinal=ordinal, value_id=run._committed_value_id,
                     order_id=None if order is None else order.id, producer_operation_id=producer)
        if self.origin is not None and self.origin.event == 'yield_case':
            # The unchanged application pointer may have been earned before
            # this order. Preserve its producer without borrowing its credit.
            facts['carried_value_producer'] = self._current_producer(run, any_order=True)
        return facts

    async def visit_return(self, run):
        from .runtime import RunState, uid
        origin = self.origin
        if origin is None or origin.landing != run._node or origin.control_operation_id is not None:
            run._block('missing_return_origin')
            return False
        if run._activation_id is None:
            if run._ledger.turns >= run._turn_limit():
                run._block('turn_budget_exhausted')
                return False
            run._activation_id = uid()
            run._ledger.turns += 1
            run._record('turn.admitted', node=run._node, turns=1)
            run._checkpoint('admitted')
        try:
            if run._policy is not None or run._family is not None:
                from .policy import PolicyDecision, evaluated
                op = Operation(run._id, run._activation_id, run._node,
                    run._definition.metadata[run._node].action, 'return', frozenset(), frozenset(),
                    None, None, None, None, run._definition.revision, run._revision, (), None,
                    work_order=self.active)
                decision = run._control(op)
                if not isinstance(decision, PolicyDecision) or type(decision.allowed) is not bool:
                    raise PlanError('invalid return policy decision')
                run._record('policy.evaluated', allowed=decision.allowed, reason=decision.reason, rules=list(decision.rule_ids))
                if not decision.allowed:
                    run._block('policy_denied')
                    return False
                if decision.approval_required is not None:
                    run._block('return_requires_declared_gate')
                    return False
        except Exception:
            if run._durable is not None and run._durable.sealed:
                raise
            run._block('policy_error')
            return False
        run._check_cancelled()
        if run._time_hold():
            return False
        if run._late():
            run._block('deadline_exceeded')
            return False
        await run._send('succeeded')
        return run._state == RunState.READY

    def service_origin(self, run):
        # The chart choice is already acknowledged. The source guard and
        # Return admission must never be repeated to authenticate this prefix.
        origin = self.origin
        order = self.active
        if (origin is None or order is None or order.id != origin.order_id or run._node != self.node
                or run._activation_id is not None or run._committed_value_id != origin.value_id
                or (origin.landing != self.node and origin.control_operation_id is None)):
            raise PlanError('pending origin does not match committed return')
        if not self.state.pending_return:
            producer = origin.producer_operation_id
            settlement = (None if producer is None else
                          run._durable.settlement_record(producer) if run._durable is not None else
                          next((s for s in reversed(run._settlements) if s.operation_id == producer), None))
            evidence = None
            fresh = True
            if run._family is not None:
                for event in reversed(run._events):
                    if event.kind != 'turn.admitted' or event.operation_id not in self.worker_ops:
                        continue
                    if event.operation_id == producer:
                        break
                    if getattr(run._definition.actions[event.data['node']], '_managed', False):
                        fresh = False
                        break
            if (fresh and origin.event in ('succeeded', 'approved') and settlement is not None
                    and settlement.status == 'succeeded' and not settlement.requires_reconciliation):
                evidence = EvidenceRef(order.task.id, order.id, origin.value_id, producer)
            try:
                if origin.event == 'yield_case':
                    if not self.state.carrying or not self.state.isolation.holds(origin.operation_id, order.id):
                        raise PlanError('carried order has no matching case')
                    # No satisfaction callback, result reference, judgment or refund.
                    disposition = Disposition('blocked', 'yield_case')
                else:
                    # The chart and any explicit Return are already acknowledged.
                    # Only the outstanding application judgment can be re-entered.
                    d = run._durable
                    if run._cases is not None and d.callback_mode(run, 'adjudication') == 'hold':
                        d.before_callback(run, 'adjudication')
                    disposition = _pure(self.declaration.invoke, 'settle', OrderResult(order, deepcopy(run._value),
                        origin.value_id, None if settlement is None else settlement.operation_id, origin.event, evidence))
                if type(disposition) is not Disposition or (disposition.result is not None and disposition.result != evidence):
                    raise PlanError('disposition does not reference exact earned origin')
            except Exception:
                if run._durable is not None and run._durable.sealed:
                    raise
                run._finish(Outcome.FAILED, 'plan_satisfaction_error')
                return False
            run._check_cancelled()
            if run._time_hold():
                return False
            if run._late():
                run._block('deadline_exceeded')
                return False
            try:
                self._commit(run, {'kind': 'settle', 'order_id': order.id, 'disposition': disposition.as_data()}, event=origin.event)
            except PlanError:
                run._finish(Outcome.FAILED, 'invalid_plan_disposition')
                return False
            if run._durable is None and disposition.result is not None:
                self._result_values[disposition.result.value_id] = deepcopy(run._value)
                from ._durable import _pack
                from ._codec import CodecError
                try:
                    packed, _ = _pack(run._definition, run._value_slot, run._value)
                    length = len(ordered_bytes(packed))
                except CodecError:
                    length = None  # unbounded legacy in-memory causal delivery only
                self._result_sizes[disposition.result.value_id] = length
            run._checkpoint('ready')  # acknowledged disposition, origin still pending
        self._commit(run, {'kind': 'return', 'order_id': order.id}, event=origin.event)
        run._checkpoint('ready')  # exact acknowledgement before next selection
        return True

    def _quiescent(self, run):
        from .runtime import RunState
        run._durable_check()
        run._check_mutator_loop()
        if (run._driver is not None or self.batch is not None or self.active is not None
                or self.origin is not None or run._node != self.node or run._state != RunState.READY
                or run._activation_id is not None or run._pending is not None or run._request is not None
                or run._terminal_intent is not None or run._cancel_requested
                or (run._durable is not None and (run._durable.holds or run._durable.phase != 'ready'))):
            raise PlanError('plan change requires a quiescent scheduling boundary')
        if run._time_hold() or run._late():
            raise PlanError('plan change requires current clock authority')

    def prepare_amendment(self, run, successor, timeout):
        self._quiescent(run)
        if type(successor) is not Plan or successor.instance != self.state.plan.instance or successor.revision in self.state._revisions:
            raise PlanError('invalid amendment successor')
        successor.validate_scope(routes=self.state.routes, scope=self.state.scope)
        self.state.limits.validate(successor)
        self.state._validate_history_authority(successor)
        if self.state.carrying:
            raise PlanError('resolve case before plan change')
        origin = run._durable.clock.interval()[0] if run._durable is not None else run._clock()
        scope = getattr(run, '_scope', None)
        duration = positive_seconds(timeout)
        if scope is None:
            duration = min(duration, run._policy.approval_timeout if run._policy else 300.0)
        elif scope.amendment_cap is not None:
            duration = min(duration, scope.amendment_cap)
        expires = origin + duration
        if run._deadline is not None:
            expires = min(expires, run._deadline)
        if not math.isfinite(expires) or expires <= origin:
            raise PlanError('invalid amendment expiry')
        actor = None if scope is None else scope.actor
        timer = dict(origin=origin, duration=duration, expires=expires)
        subject = amendment_subject(run._id, self.state.plan.revision, successor, self.head,
                                    state=self.state, actor=actor, timer=timer)
        identity = uuid4().hex
        req = ApprovalRequest(run._id, identity, identity, self.node, 'plan_amendment', actor or 'owner',
                              digest(subject), subject, expires, sha256(ordered_bytes(subject)).hexdigest())
        # Request itself is unconsumed, ephemeral host consent. A lost request
        # must be freshly issued; a committed adoption is durable/idempotent.
        self.pending_amendment = req
        return deepcopy(req)

    def amend(self, run, successor, request, decision):
        # A failed or ambiguous acknowledgement must not be converted into
        # an apparently successful idempotent receipt on the sealed handle.
        run._durable_check()
        run._check_mutator_loop()
        if type(request) is not ApprovalRequest or type(decision) is not ApprovalDecision or type(successor) is not Plan:
            raise PlanError('invalid amendment arguments')
        recorded = self.approvals.get(request.request_id)
        if recorded is not None:
            if recorded != (ordered_bytes(asdict(request)), ordered_bytes(asdict(decision)), successor.fingerprint):
                raise PlanError('conflicting amendment receipt')
            return self.state._receipts[request.request_id][1]
        self._quiescent(run)
        if self.pending_amendment is None or ordered_bytes(asdict(self.pending_amendment)) != ordered_bytes(asdict(request)):
            raise PlanError('amendment request is stale or was not issued by this run')
        scope = getattr(run, '_scope', None)
        subject = amendment_subject(run._id, self.state.plan.revision, successor, self.head, state=self.state,
                                    actor=None if scope is None else scope.actor, timer=request.subject.get('timer'))
        at = run._clock()
        verify_adoption(request, decision, run_id=run._id, subject=subject, at=at)
        if run._time_hold(request.expires_at):
            raise PlanError('amendment expiry cannot be established')
        delta = {'kind': 'amend', 'successor': successor.as_data(), 'predecessor': self.state.plan.revision,
                 'decision_id': request.request_id}
        self._commit(run, delta, approval={'request': asdict(request), 'decision': asdict(decision), 'at': at})
        run._checkpoint('ready')
        self.approvals[request.request_id] = (ordered_bytes(asdict(request)), ordered_bytes(asdict(decision)), successor.fingerprint)
        return self.state._receipts[request.request_id][1]

    def reopen(self, run, task_id, mode, reason):
        self._quiescent(run)
        self._commit(run, {'kind': 'reopen', 'task_id': task_id, 'mode': mode, 'reason': reason})
        run._checkpoint('ready')

    def restore(self, records, decode):
        # Caller has already performed a complete cold verification. Restore
        # exact committed deltas and the association of worker admissions.
        for row in records:
            if row.kind == 'event':
                event = decode(row.payload)
                if event['kind'] == 'turn.admitted' and event['data']['node'] != self.node and event['data']['node'] not in self.returns:
                    self.worker_admitted(event['operation_id'])
            elif row.kind == 'body':
                body = decode(row.payload)
                if body.get('role') == 'plan.refusal':
                    self._remember_refusal(observation(self.state, body))
                    continue
                if body.get('role') != 'plan.delta':
                    continue
                if body['previous'] != self.head:
                    raise PlanError('plan history predecessor mismatch')
                delta = body['delta']
                actual = self.state.apply_with_instruction_events(delta)
                if ordered_bytes(actual) != ordered_bytes(body['instruction_events']):
                    raise PlanError('instruction history does not match committed delta')
                self._refusals.clear()
                if delta['kind'] in ('select', 'return'):
                    self.worker_ops.clear()
                if delta['kind'] == 'amend':
                    approval = body['approval']
                    self.approvals[delta['decision_id']] = (ordered_bytes(approval['request']),
                        ordered_bytes(approval['decision']), self.state.plan.fingerprint)
                self.head = row.identity
        self.summary = self.state.summary()

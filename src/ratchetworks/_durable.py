"""Durable run representation and ownership adapter.

The serial Run coordinator remains responsible for admission, policy and chart
progression. These helpers persist facts and reconstruct only captured state.
No application executor, mapper, guard or assessor runs here.
"""
from dataclasses import asdict, replace
from copy import deepcopy
from hashlib import sha256
from importlib.metadata import version, PackageNotFoundError
from pathlib import Path
import os
import sys
from uuid import uuid4

from ._clock import _DurableClock, utc_bound, clock_prefix, check_sample
from ._codec import CodecError, ordered_bytes, pack, read_bytes, schema_shape, unpack
from ._store import _SQLiteStore, StoreError
from ._inspection import InspectionLimits
from ._representation import Representation, Projection, AuditFold, projections, PHYSICAL_FIELDS, PLAN_PHYSICAL_FIELDS, address, ref, audit_projection, preparation_slots
from .approval import ApprovalDecision, ApprovalRequest
from .contracts import EffectStatus, Operation, SessionIntent, digest
from .events import Event, Settlement, ValueRecord
from .nodes.agent import Agent
from .nodes.gate import Gate
from .nodes.schedule import Schedule, Return
from .nodes.route import Route
from .nodes.function import Function
from .outcomes import AgentReceipt, CleanupStatus, Outcome, RunResult

from ._representation import root_fields
from ._scheduled_contract import FORMATS, PLAN_FORMATS, SCOPED_FORMATS
from ._scheduled_contract import (ORDINARY_FORMAT as _FORMAT, SCHEDULED_FORMAT as _PLAN_FORMAT,
                                  declaration_contract, format_for, state_options, captured_approval_value)
_MANIFEST_FORMAT = 2


class DurableRunError(RuntimeError):
    """Durable execution cannot continue under the current facts."""


def _linked(row, run_id):
    if (tuple(row) != ("format","role","run_id","root","epoch","fence","intent","enable","native")
            or type(row["format"]) is not int or row["format"] != 8
            or row["role"] != "linked" or row["run_id"] != run_id
            or type(row["native"]) is not dict or row["native"].get("run_id") != run_id):
        raise CodecError("invalid linked envelope")
    return {k:row[k] for k in ("root","epoch","fence","intent","enable")}


class SQLiteStore:
    """Owner-controlled local store, outside every configured agent workspace.

    Construction opens or initializes the protected store. Inspection is
    representation-only and does not acquire a run's writer lease. A store is
    not a sandbox or a transport-release witness.
    """
    def __init__(self, path, *, utc_error_bound=None, create=True, busy_seconds=5.,
                 inspection=InspectionLimits(), proof_bytes=4 * 1024 * 1024):
        # Refuse invalid public input before opening even the private directory.
        from ._clock import _proof_bound, domain
        if type(inspection) is not InspectionLimits:
            raise ValueError("expected immutable InspectionLimits")
        self.utc_error_bound = utc_bound(utc_error_bound)
        self.proof_bytes = _proof_bound(proof_bytes)
        if create and proof_bytes != 4 * 1024 * 1024:
            domain(proof_bytes)
        self._store = _SQLiteStore(path, create=create, busy_seconds=busy_seconds,
                                   inspection=inspection)

    @property
    def inspection(self):
        return self._store.inspection

    @property
    def busy_seconds(self):
        return self._store.busy_seconds

    def page(self, kind, run_id=None, *, limit=None, cursor=None, include_payload=False):
        """Read runs, events, history, plan-history or cases. A changed head
        invalidates the cursor. History returns metadata unless explicitly
        requested. Detailed plan and case reads check all prefixes.
        """
        from ._inspection import page
        return page(self, kind, run_id, limit, cursor, include_payload)

    @property
    def path(self):
        return self._store.path

    def audit_family(self, root_id):
        """Independently verify linked execution without resolving callbacks."""
        from ._family_audit import audit_family
        return audit_family(self, root_id)

    def family_page(self, root_id, *, kind="members", limit=None, cursor=None):
        from ._family_audit import family_page
        return family_page(self, root_id, kind=kind, limit=limit, cursor=cursor)

    def family_body(self, root_id, key, *, max_bytes=None, metrics=None):
        """Privileged inspection of a single immutable body, never entry authority."""
        from ._family_audit import read_body
        return read_body(self, root_id, key, max_bytes=max_bytes, metrics=metrics)

    def _read(self, run_id):
        fold = AuditFold(read_bytes, ordered_bytes, run_id)
        checkpoint, data = self._store.audit_fold(run_id, fold)
        if checkpoint is None:
            raise ValueError("unknown run")
        return checkpoint, data

    @staticmethod
    def _native_history(checkpoint, history):
        """Expose the member's original projection without translating its evidence."""
        if not checkpoint.payload.startswith(b'{"format":8,"role":"linked",'):
            return history
        root = read_bytes(checkpoint.payload)['root']
        native = []
        for raw, frame in history:
            envelope = read_bytes(raw)
            if _linked(envelope, checkpoint.run_id)['root'] != root:
                raise CodecError('member changed root')
            native.append((ordered_bytes(envelope['native']), frame))
        return tuple(native)

    def _inspection_fold(self, conn, checkpoint, fold):
        """Use the streamed reader for unlinked runs and linked members alike."""
        port = self._store
        if not checkpoint.payload.startswith(b'{"format":8,"role":"linked",'):
            port._audit(conn, checkpoint.run_id, _fold=fold)
            return fold.finish(checkpoint)
        root = read_bytes(checkpoint.payload)['root']

        class Linked:
            @staticmethod
            def add_revision(revision, raw, suffix):
                row = read_bytes(raw)
                if _linked(row, checkpoint.run_id)['root'] != root:
                    raise CodecError('member changed root')
                fold.add_revision(revision, ordered_bytes(row['native']), suffix)

        port._audit(conn, checkpoint.run_id, _fold=Linked())
        native = ordered_bytes(read_bytes(checkpoint.payload)['native'])
        return fold.finish(replace(checkpoint, payload=native))

    @staticmethod
    def _expand(checkpoint, rows, history, *, capture_slots=None, return_projection=False):
        history = SQLiteStore._native_history(checkpoint, history)
        return audit_projection(history, rows, read_bytes, ordered_bytes, checkpoint.run_id, capture_slots=capture_slots, return_projection=return_projection)

    def inspect(self, run_id):
        with self._store._connection(readonly=True) as conn:
            conn.execute("BEGIN")
            c, frame = self._store._envelope(conn, run_id)
            if c is None:
                raise ValueError("unknown run")
            data = read_bytes(c.payload)
            if type(data) is not dict or type(data.get("format")) is not int:
                raise CodecError("invalid logical format")
            linked = None
            if data["format"] == 8 and data.get("role") == "linked":
                linked = _linked(data, run_id)
                data = data["native"]
            if data["format"] not in FORMATS:
                if data.get("run_id") != run_id:
                    raise CodecError("invalid run identity")
                return self.inspection.checked(dict(run_id=run_id, revision=c.revision,
                                                    format=data["format"], format_supported=False))
            if tuple(data) != root_fields(data["format"], physical=True) or data["run_id"] != run_id:
                raise CodecError("invalid logical root")
            check_sample(data)
            summary = data["_inspection"]
            req = summary["request"]
            capture = data["capture"]
            capture_id = None if capture == {"inline": None} else address(capture, "capture")["id"]
            evidence_refs = []
            # The root's summaries were admitted atomically with their sources.
            # Verify source address metadata without reading capture/request
            # bodies; protected reconstruction verifies exact summary equality.
            def verify_address(wrapper, kind):
                if wrapper == {"inline": None}:
                    return None
                a = address(wrapper, kind)
                row = conn.execute("SELECT ordinal,identity,birth_revision FROM records "
                                   "WHERE run_id=? AND kind=? AND identity=?",
                                   (run_id, kind, a["id"])).fetchone()
                if row is None or row[0] != a["ordinal"]:
                    raise CodecError("missing selected reference metadata")
                verify_metadata(kind, *row)
                return a["id"]

            frames = {}
            def verify_metadata(kind, ordinal, identity, birth):
                if (not 1 <= ordinal <= frame["streams"][kind]["count"]
                        or not 0 <= birth <= c.revision):
                    raise CodecError("invalid evidence boundary")
                if birth not in frames:
                    _, _, admitted = self._store._revision_frame(conn, run_id, birth)
                    frames[birth] = {(d["kind"], d["ordinal"], d["identity"])
                                     for d in admitted["records"]}
                if (kind, ordinal, identity) not in frames[birth]:
                    raise CodecError("unbound evidence metadata")

            if verify_address(capture, "capture") != capture_id:
                raise CodecError("capture summary mismatch")
            request_id = verify_address(data["request"], "request")
            if request_id != (None if req is None else req["request_id"]):
                raise CodecError("request summary mismatch")
            active = data["activation_id"]
            expected_settlement = summary["settlement"]
            if active is not None:
                row = conn.execute("SELECT kind,identity,ordinal,birth_revision,payload FROM records "
                                   "WHERE run_id=? AND kind='settlement' AND identity=?",
                                   (run_id, active)).fetchone()
                if (row is None) != (expected_settlement is None):
                    raise CodecError("active settlement membership mismatch")
                if row is not None:
                    from ._representation import ref
                    record = self._store._selected(conn, run_id, frame, row)
                    if ref(record) != expected_settlement or read_bytes(record.payload)["operation_id"] != active:
                        raise CodecError("active settlement identity mismatch")
                    evidence_refs.append(f"settlement:{active}")
            elif expected_settlement is not None:
                raise CodecError("settlement without active operation")
            rows = conn.execute("SELECT ordinal,identity,birth_revision FROM records "
                                "WHERE run_id=? AND kind='submission' ORDER BY ordinal",
                                (run_id,)).fetchall()
            if len(rows) != frame["streams"]["submission"]["count"]:
                raise CodecError("missing submission metadata")
            for i, (ordinal, identity, birth) in enumerate(rows, 1):
                if ordinal != i:
                    raise CodecError("invalid submission ordinal")
                verify_metadata("submission", ordinal, identity, birth)
                if data['format'] in (6, 7) and identity.startswith("r4-id:"):
                    from ._provenance import submission_key
                    stored = conn.execute("SELECT kind,identity,ordinal,birth_revision,payload "
                                          "FROM records WHERE run_id=? AND kind='submission' AND ordinal=?",
                                          (run_id, ordinal)).fetchone()
                    external = read_bytes(self._store._selected(conn, run_id, frame, stored).payload)["body"]["id"]
                    if type(external) is not str or len(external) <= 256 or submission_key(external) != identity:
                        raise CodecError("invalid evidence key")
                    identity = external
                evidence_refs.append(identity)
            terminal = summary["terminal"]
            plan = None
            if data['format'] in PLAN_FORMATS:
                plan_root = data['plan']
                if type(plan_root) is not dict or tuple(plan_root) != ('head', 'summary', 'origin'):
                    raise CodecError('invalid plan projection')
                head_id = verify_address(plan_root['head'], 'body')
                plan = plan_root['summary']
                from ._plan_state import validate_summary, validate_null_head_summary
                validate_summary(plan)
                if head_id is None:
                    def_row = conn.execute(
                        "SELECT kind,identity,ordinal,birth_revision,payload FROM records "
                        "WHERE run_id=? AND kind='definition' AND identity='0'",
                        (run_id,),
                    ).fetchone()
                    if def_row is None:
                        raise CodecError('missing definition record')
                    manifest = read_bytes(self._store._selected(conn, run_id, frame, def_row).payload)
                    sched = next((n.get('schedule') for n in manifest.get('nodes', ()) if n.get('kind') == 'Schedule'), None)
                    if sched is None:
                        raise CodecError('missing schedule declaration')
                    validate_null_head_summary(
                        plan, origin=plan_root['origin'], initial_plan=sched['plan'], grant=sched['grant']
                    )
        result = {"run_id": run_id, "revision": c.revision, "state": data["state"],
                "configuration": [data["node"]], "phase": data["phase"],
                "last_confirmed_checkpoint": True,
                "activation_id": data["activation_id"], "budget": data["ledger"],
                "holds": list(data["holds"]), "deadline": data["deadline"],
                "clock": {k: data["clock"][k] for k in ("lower", "upper", "unknown", "history_unknown")},
                "pending_event": data["event"], "committed_value_id": data["value_id"],
                "capture_id": capture_id,
                "evidence_refs": evidence_refs,
                "request": None if req is None else {k: req[k] for k in
                    ("request_id", "operation_id", "node", "purpose", "required_by",
                     "subject_digest", "expires_at")},
                "terminal": terminal}
        if linked is not None:
            result.update(format=8, family=linked)
        if plan is not None:
            result["plan"] = plan
        return self.inspection.checked(result)

    @staticmethod
    def _validate_event_root(checkpoint):
        if checkpoint is None:
            raise ValueError("unknown run")
        root = read_bytes(checkpoint.payload)
        if type(root) is dict and root.get('format') == 8:
            _linked(root, checkpoint.run_id)
            root = root['native']
        if (type(root) is not dict or type(root.get("format")) is not int
                or root["format"] not in FORMATS
                or tuple(root) != root_fields(root["format"], physical=True)
                or root["run_id"] != checkpoint.run_id):
            raise CodecError("unsupported or invalid logical root")

    def events(self, run_id, *, after=0, limit=None):
        rows = self._store.page(run_id, "event", after=after, limit=limit,
                                validate_root=self._validate_event_root)
        return self.inspection.checked(self._event_values(rows, run_id))

    @staticmethod
    def _event_values(rows, run_id):
        events = tuple(read_bytes(row.payload) for row in rows)
        if any(e["sequence"] != row.ordinal or e["run_id"] != run_id
               for e, row in zip(events, rows)):
            raise CodecError("invalid event identity")
        for event in events:
            if event["kind"] == "value.recorded":
                event["data"].pop("content_digest", None)
        return events

    def history(self, run_id, *, after=-1, limit=None):
        """Explicit protected checkpoint history, including captured payloads."""
        limit = self.inspection.page_size if limit is None else self.inspection.limit(limit)
        if type(after) is not int or after < -1:
            raise ValueError("invalid history page")
        checkpoint, history, rows = self._store.audit(run_id, through=after + limit)
        if checkpoint is None:
            raise ValueError("unknown run")
        self._validate_event_root(checkpoint)
        history = self._native_history(checkpoint, history)
        return self.inspection.checked(tuple(projections(
            history, rows, read_bytes, run_id, after=after, limit=limit, encode=ordered_bytes)))

    def inspect_plan(self, run_id):
        """Explicit code-free detailed plan projection from verified history.

        Unlike routine status this may read all plan history. No author
        callback, worker payload or approval subject is exposed.
        """
        checkpoint, history, rows = self._store.audit(run_id)
        if checkpoint is None:
            raise ValueError('unknown run')
        data, projection = self._expand(checkpoint, rows, history, return_projection=True)
        if data['format'] not in PLAN_FORMATS:
            return None
        plan = projection._plan
        result = plan.status()
        if plan.carrying:
            result['case_masks'] = dict(plan.isolation.reasons)
        return self.inspection.checked(result)

    def plan_history(self, run_id, *, limit=None, cursor=None):
        """Explicit protected plan-delta archive, including exact work packets."""
        if limit is not None or cursor is not None:
            return self.page("plan-history", run_id, limit=limit, cursor=cursor, include_payload=True)
        checkpoint, history, rows = self._store.audit(run_id)
        if checkpoint is None:
            raise ValueError('unknown run')
        data = self._expand(checkpoint, rows, history)
        if data['format'] not in PLAN_FORMATS:
            return ()
        result = []
        for row in rows:
            if row.kind == 'body':
                body = read_bytes(row.payload)
                if body.get('role') == 'plan.delta':
                    result.append({'id': row.identity, 'revision': row.birth_revision, 'body': body})
        return self.inspection.checked(tuple(result))

    def payload(self, run_id):
        """Explicit protected payload access; never decode application types."""
        try:
            data = self._read(run_id)[1]
        except (ValueError, KeyError, TypeError):
            checkpoint = self._store.read(run_id)
            if checkpoint is None or not checkpoint.payload.startswith(b'{"format":8,"role":"linked",'):
                raise
            from ._family_audit import snapshot
            root = read_bytes(checkpoint.payload)['root']
            data = snapshot(self, root)['logical'][run_id]
        return self.inspection.checked(data)

    def runs(self, *, limit=None, cursor=None):
        if limit is not None or cursor is not None:
            return self.page("runs", limit=limit, cursor=cursor)
        with self._store._connection(readonly=True) as conn:
            return self.inspection.checked(tuple(row[0] for row in conn.execute(
                "SELECT run_id FROM runs WHERE run_id NOT GLOB 'rw16:owner:*' ORDER BY run_id")))

    def _check_workspaces(self, bindings):
        for profile in bindings.values():
            root = Path(profile.cwd).resolve()
            if self.path.is_relative_to(root) or root.is_relative_to(self.path.parent):
                raise ValueError("durable storage and agent workspace must be separate")


def process_identity(pid=None):
    pid = os.getpid() if pid is None else pid
    from ._clock import domain
    try:
        stat = (Path('/proc') / str(pid) / 'stat').read_text()
        start = int(stat[stat.rindex(')') + 2:].split()[19])
        ns = os.stat(Path("/proc") / str(pid) / "ns/pid")
        return {"machine_boot": domain()[:2], "pid_namespace": [ns.st_dev, ns.st_ino],
                "pid": pid, "start_ticks": start}
    except (OSError, ValueError, IndexError):
        return None


def _callback(fn):
    # This identifies declaration structure, not Python semantics. The caller's
    # explicit deployment revision pins the behavior of all trusted callbacks.
    if fn is None:
        return None
    return [getattr(fn, "__module__", type(fn).__module__),
            getattr(fn, "__qualname__", type(fn).__qualname__)]


def _schema(definition, slot):
    if slot == ["input"]:
        return definition.input_type
    if slot == ["terminal"]:
        return definition.output_type
    if type(slot) is not list or len(slot) != 2 or slot[1] not in definition.actions:
        raise CodecError("unknown producer slot")
    kind, node = slot
    action, spec = definition.actions[node], definition.metadata[node]
    if kind == "output":
        return getattr(action, "output_type", None)
    if kind == "mapped":
        if spec.output_map is None:
            raise CodecError("not a mapped producer")
        return spec.mapped_type if spec.mapped_type is not None else definition.state_type
    if kind == "input":
        return getattr(action, "input_type", None)
    raise CodecError("unknown producer slot")


def _version(name):
    try:
        return version(name)
    except PackageNotFoundError:
        return None


_UNRESOLVED_SCOPE = object()


def manifest(definition, runtime, *, scope=_UNRESOLVED_SCOPE):
    if scope is _UNRESOLVED_SCOPE:
        scope = runtime.effective_scope(definition) if hasattr(runtime, "effective_scope") else None
    scoped = scope is not None
    revision = runtime.deployment_revision
    if type(revision) is not str or not revision.strip():
        raise ValueError("durable execution requires an explicit trusted deployment_revision")
    runtime.store._check_workspaces(runtime.agent_bindings)
    nodes = []
    for name, action in definition.actions.items():
        spec = definition.metadata[name]
        is_gate = isinstance(action, Gate)
        row = {"node": name, "kind": type(action).__name__, "action": spec.action,
               "effects": sorted(spec.effects), "charges": sorted(spec.charges),
               "resource": _callback(spec.resource), "requirements": [asdict(r) for r in spec.requirements],
               "effect": [spec.effect_contract.mode, spec.effect_contract.failure_safe,
                          _callback(spec.effect_contract.assess)],
               "maps": [_callback(spec.order_input_map if spec.order_input_map is not None else spec.input_map), _callback(spec.output_map)],
               "recovery": spec.callback_recovery,
               "timeout": getattr(action, "timeout", None), "approval_timeout": spec.approval_timeout}
        safe = getattr(spec.effect_contract, 'interruption_safe', False)
        if scoped:
            row['interruption_safe'] = safe
        elif safe:
            raise ValueError('interruption_safe requires a scoped workflow')
        if spec.order_input_map is not None:
            row['order_input'] = True
        if isinstance(action, Schedule):
            row['schedule'] = {'plan': action.plan.as_data(), 'grant': action.selection_grant,
                               'routes': list(action.routes), 'scope': list(action.scope),
                               'selector': _callback(action.selector), 'settle': _callback(action.settle),
                               'completion': _callback(action.completion), 'facts': _callback(action.facts),
                               'decision_sources': list(action.decision_sources), 'rich_decisions': action.rich_decisions,
                               'refusal_limit': action.refusal_limit,
                               'configuration': action.configuration, **declaration_contract(action, scoped=scoped)}
        elif type(action) is Route:
            row.update(continuation_port=action.port)
        elif isinstance(action, Return):
            pass  # no executor, capture or subject
        elif is_gate:
            row.update(label=action.label, subject=_callback(action.subject))
        else:
            row.update(input=schema_shape(action.input_type), output=schema_shape(action.output_type))
            if isinstance(action, Agent):
                from .nodes.agent import prompt_identity
                row.update(binding=action.binding, session=action.session,
                           prompt=_callback(action.prompt) if callable(action.prompt) else prompt_identity(action.prompt))
                if action.last_use:
                    row["last_use"] = True
            else:
                row.update(fn=_callback(action.fn))
                if isinstance(action, Function) and action._configuration is not None:
                    row["configuration"] = action.configuration
        if spec.output_map is not None:
            row["mapped"] = schema_shape(_schema(definition, ["mapped", name]))
        nodes.append(row)
    def declare_policy(p, scopes):
        if p is None:
            return None
        declaration = {"revision": p.revision, "permits": sorted(p.permits),
            "prohibits": sorted(p.prohibits), "approvals": dict(p.approvals), "timeout": p.approval_timeout,
            "rules": [[r.selector, r.disposition, r.requirement, r.approval_timeout, _callback(r.when)]
                      for r in p.rules]}
        if scopes:
            declaration["refusal_scopes"] = [r.refusal_scope for r in p.rules]
        return declaration
    policy = declare_policy(runtime.policy, any(isinstance(a, Schedule) for a in definition.actions.values()))
    b = runtime.budget
    data = {"format": 3 if scoped else _MANIFEST_FORMAT, "deployment": revision, "name": definition.name,
            "workflow_revision": definition.revision, "initial": definition.initial,
            "input": schema_shape(definition.input_type), "output": schema_shape(definition.output_type),
            "recovery": definition.callback_recovery, "nodes": nodes,
            "terminals": [[k, v.value] for k, v in definition.terminals.items()],
            "edges": [[e.source, e.target, e.event, _callback(e.guard), e.callback_recovery]
                      for e in definition.edges],
            "policy": policy, "budget": [b.turns, b.dispatches, dict(b.named), b.deadline_seconds],
            "bindings": {k: v.declaration(scoped) for k, v in runtime.agent_bindings.items()},
            "retain": runtime.retain_across_waits, "unresolved": runtime.unresolved_effects,
            "utc_bound": runtime.store.utc_error_bound,
            "python": list(sys.version_info[:3]),
            "dependencies": {k: _version(k) for k in ("python-statemachine", "pydantic", "agent-client-protocol")}}
    if getattr(runtime, '_inherited_policies', ()):
        data['inherited_policies'] = [declare_policy(p, True) for p in runtime._inherited_policies]
    if scoped:
        import sqlite3
        data['scope'] = scope.dump()
        data['environment'] = {'implementation': sys.implementation.name, 'build': sys.version,
                               'sqlite': sqlite3.sqlite_version, 'platform': sys.platform}
    elif any(v.transport is not None for v in runtime.agent_bindings.values()):
        raise ValueError('transport configuration requires scoped mode')
    return data


def _prepared_slots(definition, node, prior):
    action, spec = definition.actions[node], definition.metadata[node]
    return preparation_slots(node, prior,
        typed=getattr(action, 'input_type', None) is not None,
        mapped=spec.input_map is not None or spec.order_input_map is not None, gate=isinstance(action, Gate),
        subject_callback=isinstance(action, Gate) and action.subject is not None)


def _pack(definition, slot, value):
    envelope, detached = pack(_schema(definition, slot), value)
    return {"slot": slot, "envelope": envelope}, detached


def _unpack(definition, item):
    return unpack(_schema(definition, item["slot"]), item["envelope"])


class _Durable:
    def __init__(self, runtime, definition, lease, fingerprint, clock):
        self.runtime = runtime
        self.definition = definition
        self.lease = lease
        self.family = getattr(lease, "_family", None)
        self.manifest = fingerprint
        self.fingerprint = sha256(ordered_bytes(fingerprint)).hexdigest()
        self._prior_clock = None
        self.clock = clock
        self.revision = None
        self.phase = "ready"
        self.original = self.value = self.capture = self.observed = self.semantic = None
        self.event = self.refusal = self.evidence = None
        self.holds = set()
        self.resources = {}
        self.tombstones = {}
        self.submissions = {}
        self.effective = None
        self.recovery_requested = self.continue_requested = self.terminate_requested = False
        self.requested_disposition = None
        self.callback_pending = self.callback_released = self.validation_conflict = False
        self.terminal = None
        self.parked = False
        self.sealed = False
        self.event_count = 0
        self.representation = Representation(ordered_bytes, read_bytes)
        self.semantic_source = None
        self._request_cache = None
        self._decision_cache = None
        self._decision_snapshot = None
        self._scheduled_validator = (Projection(read_bytes, run_id=lease.run_id, encode=ordered_bytes,
            capture_slots=lambda node, prior: _prepared_slots(definition, node, prior))
            if fingerprint.get("format") == 3 or any(isinstance(a, Schedule) for a in definition.actions.values()) else None)

    @property
    def observed(self):
        return self._observed

    @observed.setter
    def observed(self, value):
        self._observed = value
        self._observed_epoch = getattr(self, '_observed_epoch', 0) + 1

    @property
    def semantic(self):
        return self._semantic

    @semantic.setter
    def semantic(self, value):
        self._semantic = value
        self._semantic_epoch = getattr(self, '_semantic_epoch', 0) + 1

    @property
    def effective(self):
        return self._effective

    @effective.setter
    def effective(self, value):
        self._effective = value
        self._effective_epoch = getattr(self, '_effective_epoch', 0) + 1

    @property
    def evidence(self):
        return self._evidence

    @evidence.setter
    def evidence(self, value):
        self._evidence = deepcopy(value)
        self._evidence_epoch = getattr(self, '_evidence_epoch', 0) + 1

    def decision_snapshot(self, decision):
        # ApprovalDecision is frozen and scalar; source is compare=False,
        # so include it in the exact equality key.
        key = None if decision is None else (decision, decision.source)
        if key != self._decision_cache:
            self._decision_cache = key
            self._decision_snapshot = None if decision is None else asdict(decision)
        return self._decision_snapshot

    def request_snapshot(self, request):
        if request is None:
            self._request_cache = None
            return None
        if self._request_cache is None or self._request_cache['request_id'] != request.request_id:
            self._request_cache = asdict(request)
        return self._request_cache

    def check(self):
        if self.parked or self.sealed:
            raise DurableRunError("durable handle is detached or sealed")
        try:
            self.lease._check()
            if self.family is not None:
                self.family.check()
        except (StoreError, OSError) as exc:
            self.sealed = True
            raise DurableRunError("writer authority lost") from exc

    def assign(self, run, slot, value):
        packed, detached = _pack(self.definition, slot, value)
        self.value = packed
        run._value = detached
        self.record_occurrence(run._committed_value_id, packed)

    def initialize(self, run):
        self.original, run._original = _pack(self.definition, ["input"], run._original)
        self.value = self.original
        run._value = _unpack(self.definition, self.value)
        self.record_occurrence(run._committed_value_id, self.value)
        # Run construction precedes attachment of the durable coordinator.
        for value in run._values:
            self.record_fact("value", value)
        for event in run._events:
            self.record_fact("event", event)
        self.save(run, "ready")

    def record_occurrence(self, identity, packed, *, raw=False):
        try:
            producer = self.value_record(identity) if raw else None
            cap = self.capture if raw else None
            self.representation.occurrence(identity, packed,
                source=self.semantic_source if raw else None,
                operation_id=None if producer is None else producer.producer_operation_id,
                capture_id=None if cap is None else cap["id"], semantic=raw)
        except Exception as exc:
            self.sealed = True
            self.representation.index.seal()
            raise DurableRunError("occurrence admission failed") from exc

    def delivery_size(self, identity):
        packed, _ = self.representation.occurrence_delivery(identity)
        return len(packed)

    def deliver_occurrence(self, identity, *, max_bytes=None):
        self.check()
        packed, records = self.representation.occurrence_delivery(identity)
        try:
            self.lease.verify_delivery_records(self.revision, records, max_bytes=max_bytes)
        except (StoreError, OSError) as exc:
            self.sealed = True
            self.representation.index.seal()
            raise DurableRunError('committed occurrence delivery verification failed') from exc
        return _unpack(self.definition, read_bytes(packed))

    def select_recovered_result(self):
        # Called only at the existing recovery boundary when the effective
        # result actually supplies the semantic value, never on equal bytes
        # from independently validated output.
        refs = self.effective["result_refs"]
        if not refs:
            raise DurableRunError("recovered result lacks evidence identity")
        self.semantic_source = refs[0]
        self._semantic_epoch += 1

    def record_fact(self, kind, model):
        try:
            value = model.model_dump(mode="json")
            identity = (str(value["sequence"]) if kind == "event" else
                        value["value_id"] if kind == "value" else value["operation_id"])
            self.representation.admit(kind, identity, value)

        except Exception as exc:
            self.sealed = True
            self.representation.index.seal()
            raise DurableRunError("fact admission failed") from exc

    def _fact(self, kind, identity, model):
        if identity is None:
            return None
        index = self.representation.index
        row = (index._committed.get((kind, identity)) if index.sealed or self.sealed
               else index.lookup(kind, identity, staged=True))
        return None if row is None else model.model_validate(read_bytes(row.payload))

    def fact_projections(self, models, *, staged=True):
        index = self.representation.index
        # Explicit projection or final eager assembly. Scan once even when
        # several result streams are requested. Never called by ordinary save.
        # After a failed mutation expose only acknowledged facts.
        records = index._committed.values()
        if staged and not self.sealed and not index.sealed:
            from itertools import chain
            records = chain(records, index._pending.values())
        projected = {kind: [] for kind in models}
        for row in records:
            model = models.get(row.kind)
            if model is not None:
                projected[row.kind].append(model.model_validate(read_bytes(row.payload)))
        return {kind: tuple(items) for kind, items in projected.items()}

    def fact_projection(self, kind, model, *, staged=True):
        return self.fact_projections({kind: model}, staged=staged)[kind]

    def settlement_record(self, identity):
        return self._fact("settlement", identity, Settlement)

    def value_record(self, identity):
        value = self._fact("value", identity, ValueRecord)
        if value is None:
            raise DurableRunError("missing admitted value")
        return value

    def record_submission(self, identity, value):
        try:
            self.representation.submission(identity, value)

        except Exception as exc:
            self.sealed = True
            self.representation.index.seal()
            raise DurableRunError("submission admission failed") from exc

    def capture_prepared(self, run):
        p = run._pending
        node = p.operation.node
        slot, subject_slot = _prepared_slots(self.definition, node, self.value['slot'])
        invocation, p.value = _pack(self.definition, slot, p.value)
        from dataclasses import replace
        p.operation = replace(p.operation, input=_unpack(self.definition, invocation))
        subject = None
        if isinstance(p.action, Gate):
            subject, p.subject = _pack(self.definition, subject_slot, p.subject)
        self.capture = {"id": uuid4().hex, "operation_id": p.operation.operation_id,
            "node": node, "invocation": invocation, "prior": self.value, "prior_id": p.prior_id,
            "resource": p.operation.resource, "prompt": p.operation.prompt,
            "session": None if p.operation.session is None else asdict(p.operation.session),
            "subject": subject}
        try:
            if p.prior_id != run._committed_value_id:
                raise ValueError("prepared prior identity changed")
            self.representation.admit_capture(self.capture,
                committed_prior_id=run._committed_value_id)
        except Exception as exc:
            self.sealed = True
            self.representation.index.seal()
            raise DurableRunError("capture admission failed") from exc
        self.save(run, "prepared")

    def approval_content(self, p, content):
        # Bind every durable approval to the immutable ordered capture, including
        # plain JSON. Canonical digest remains the existing approval mechanism.
        cap = self.capture
        content["capture_id"] = cap["id"]
        content["capture_digest"] = sha256(ordered_bytes(cap)).hexdigest()
        key = "subject" if isinstance(p.action, Gate) else "input"
        if self._scheduled_validator is not None:
            content[key] = captured_approval_value(cap["subject"] if key == "subject" else cap["invocation"])
            return content
        try:
            ordered_bytes(content[key])
        except CodecError:
            content[key] = cap["subject"] if key == "subject" else cap["invocation"]
        return content

    def observe(self, run, raw, *, agent=False):
        # Persist the actual return before arbitrary validation/assessment. A
        # raw function return may be JSON or an exact declared result value.
        raw_value = None
        try:
            if agent:
                candidate = {"raw_text": raw}
                ordered_bytes(candidate)
                raw_value = candidate
            else:
                try:
                    raw_value = {"json": read_bytes(ordered_bytes(raw))}
                except CodecError:
                    item, _ = _pack(self.definition, ["output", run._node], raw)
                    raw_value = {"typed": item}
        except CodecError:
            # A missing raw representation is an observation, not a verdict
            # about validation. The live caller still possesses the actual value.
            raw_value = None
        self.observed = {"status": "returned", "raw": raw_value, "origin": "observed",
                         "type": f"{type(raw).__module__}.{type(raw).__qualname__}"}
        self.save(run, "observed")

    def semantic_result(self, run, status, output, reason):
        value = None
        if status == "succeeded":
            try:
                value, output = _pack(self.definition, ["output", run._node], output)
            except CodecError:
                self.holds.add("result_encoding")
                self.semantic = {"status": status, "reason": reason, "value": None,
                                 "unencodable": True,
                                 "type": f"{type(output).__module__}.{type(output).__qualname__}"}
                self.save(run, "validated")
                raise
        if self.observed is None:
            self.observed = {"status": status, "raw": None, "origin": "observed"}
        self.semantic_source = None
        self.semantic = {"status": status, "reason": reason, "value": value}
        self.save(run, "validated")
        return output

    def resource_event(self, run, kind, data, *, retiring=False):
        incarnation = data.get("incarnation_id")
        if (incarnation is None or kind not in {'executor.acquisition_intent', 'executor.spawned',
                'executor.session_created', 'executor.cleanup_observed'}
                or (self.sealed and kind == 'executor.cleanup_observed')):
            return
        self.check()
        missing = object()
        old_resource = self.resources.get(incarnation, missing)
        old_tombstone = self.tombstones.get(incarnation, missing)
        # Work on a detached successor for this incarnation only.
        if old_resource is not missing:
            self.resources[incarnation] = deepcopy(old_resource)
        try:
            if kind == "executor.acquisition_intent":
                self.resources[incarnation] = {"identity": dict(data), "child": None,
                                               "direct_child_exited": False, "connection_closed": False}
            elif incarnation in self.resources:
                facts = self.resources[incarnation]
                if kind == "executor.spawned":
                    facts["child"] = data.get("child_identity")
                elif kind == "executor.session_created":
                    facts["session_id"] = data.get("session_id")
                elif kind == "executor.cleanup_observed":
                    # Release is recorded separately for each property. A true
                    # observation of an exited child/closed connection is final.
                    if "lease" in facts["identity"]:
                        facts["cleanup_observed"] = True
                    if data.get("not_acquired") is True:
                        facts["not_acquired"] = True
                    facts["direct_child_exited"] |= data.get("direct_child_exited") is True
                    facts["connection_closed"] |= data.get("connection_closed") is True
                else:
                    return
            else:
                return
            try:
                key = data.get("session_key")
                if key is not None:
                    pair = [data["binding"], key]
                    self.representation.encounter(incarnation, pair)
                    self.tombstones[incarnation] = pair
                self.representation.resource(incarnation, self.resources[incarnation])
            except Exception as exc:
                self.sealed = True
                self.representation.index.seal()
                raise DurableRunError("resource admission failed") from exc
            if not retiring or kind != "executor.cleanup_observed":
                self.save(run)
        except BaseException:
            for mapping, previous in ((self.resources, old_resource), (self.tombstones, old_tombstone)):
                if previous is missing:
                    mapping.pop(incarnation, None)
                else:
                    mapping[incarnation] = previous
            raise

    def unresolved_resources(self):
        return self.representation.has_unresolved()

    def admit_plan_delta(self, identity, body):
        try:
            self.representation.admit('body', identity, body)
        except Exception as exc:
            self.sealed = True
            self.representation.index.seal()
            raise DurableRunError('plan delta admission failed') from exc

    def root_data(self, run):
        p = run._pending
        scheduler = getattr(run, "_scheduler", None)
        data = {"format": format_for(scheduler is not None, self.manifest.get("format") == 3), "manifest": self.fingerprint, "definition": self.manifest, "run_id": run._id,
            "state": run._state.value, "node": run._node, "activation_id": run._activation_id,
            "entered": run._entered, "entry_status": run._entry_status, "phase": self.phase,
            "start": run._start, "deadline": run._deadline, "clock": self.clock.snapshot(),
            "ledger": run._ledger.snapshot(), "original": self.original, "value": self.value,
            "value_id": run._committed_value_id,
            "capture": self.capture, "requirement": None if p is None else p.requirement,
            "approval_timeout": None if p is None else p.approval_timeout,
            "request": self.request_snapshot(run._request),
            "decision": self.decision_snapshot(run._decision),
            "wait_expiry": None if run._wait_expiry is None else list(run._wait_expiry),
            "failure": run._failure, "effect": run._effect.value, "reconcile": run._reconcile,
            "cleanup": run._cleanup_status.value, "observed": self.observed, "semantic": self.semantic,
            "event": self.event, "refusal": self.refusal, "evidence": self.evidence,
            "holds": sorted(self.holds), "terminal": self.terminal,
            "effective": self.effective, "recovery_requested": self.recovery_requested,
            "continue_requested": self.continue_requested, "terminate_requested": self.terminate_requested,
            "requested_disposition": self.requested_disposition,
            "callback_pending": self.callback_pending, "callback_released": self.callback_released,
            "validation_conflict": self.validation_conflict,
            "cancel_requested": run._cancel_requested}
        if scheduler is not None:
            head = scheduler.head
            record = None if head is None else self.representation.index.lookup('body', head, staged=True)
            if head is not None and record is None:
                raise DurableRunError('missing staged plan head')
            data['plan'] = {'head': {'inline': None} if record is None else ref(record),
                            'summary': scheduler.summary,
                            'origin': None if scheduler.origin is None else scheduler.origin.as_data()}
        if data["format"] in SCOPED_FORMATS:
            data['scope'] = run._cases.dump()
            data['authority'] = run._authority if run._request is not None else None
            data['attempt'] = run._attempt_timer if run._entered else None
        return data

    def _binding_tokens(self, run):
        return {'observed': self._observed_epoch, 'semantic': self._semantic_epoch,
                'effective': self._effective_epoch, 'decision': self._decision_cache,
                'failure': run._failure, 'refusal': self.refusal, 'evidence': self._evidence_epoch}

    def save(self, run, phase=None):
        self.check()
        if phase is not None:
            self.phase = phase
        try:
            rep = self.representation
            if getattr(run, '_cases', None) is not None:
                run._cases.sync()
            data = self.root_data(run)
            if self._scheduled_validator is None:
                self._prior_clock = clock_prefix(self._prior_clock, data, self.manifest,
                                                  run._events[0].data['limits'] if self._prior_clock is None else None)
            payload = rep.root(data, semantic_source=self.semantic_source,
                tokens=self._binding_tokens(run))
            batch = rep.index.prepare(uuid4().hex)
            records = batch.records if self.revision is not None else (rep.definition, *batch.records)
            if self._scheduled_validator is not None:
                # This projection is private to the coordinator. If a proposed
                # prefix fails or publication is ambiguous, seal the entire run;
                # never promote staged logical state to a reusable authority.
                for record in records:
                    self._scheduled_validator.add(record)
                self._scheduled_validator.expand(read_bytes(payload), batch.revision,
                                                  run._id, include_history=False)
            if self.family is not None:
                payload = self.family.wrap(run._id, payload)
            c = self.lease.commit(expected_revision=self.revision, mutation_id=batch.mutation_id,
                                  payload=payload, records=records)
            rep.acknowledge(batch, revision=c.revision, mutation_id=c.mutation_id)
            if self.family is not None:
                self.family.acknowledge(c, self.phase)
            if data["format"] in SCOPED_FORMATS:
                run._cases.committed()
                self.release_if_free()
        except BaseException as exc:
            self.sealed = True
            self.representation.index.seal()
            if not isinstance(exc, Exception):
                raise
            raise DurableRunError("durable checkpoint not acknowledged; no further entry") from exc
        self.revision = c.revision
        self.event_count = len(run._events)
        return getattr(self.lease, "last_readback", False)

    def release_if_free(self):
        # This runs only *after* commit. No root in which an obligation
        # is being removed can also use the new origin.
        prefix = self._scheduled_validator._prior_clock
        if prefix[1] is None and not prefix[3]:
            self.clock.release(prefix[2])

    def callback_mode(self, run, phase):
        spec = self.definition.metadata.get(run._node)
        default = (spec.callback_recovery if spec else None) or self.definition.callback_recovery
        if phase == "event":
            return "hold" if any((e.callback_recovery or default) == "hold"
                       for e in self.definition.edges if e.source == run._node
                       and e.event == self.event and e.guard is not None) else "repeat"
        return default

    def before_callback(self, run, phase):
        if self.callback_mode(run, phase) == "hold":
            # One released attempt; another crash requires fresh resolution.
            self.callback_pending = self.callback_released = False
            self.holds.discard("callback")
        self.save(run, phase)

    def reset_activation(self, run):
        self.capture = self.observed = self.semantic = self.event = self.refusal = self.evidence = None
        self.semantic_source = None
        self.holds.clear()
        self.effective = None
        self.recovery_requested = self.continue_requested = self.terminate_requested = False
        self.requested_disposition = None
        self.callback_pending = self.callback_released = self.validation_conflict = False
        self.save(run, "ready")

    def close(self):
        try:
            self.lease.close()
        except BaseException as exc:
            self.sealed = True
            if not isinstance(exc, (StoreError, OSError)):
                raise
            raise DurableRunError("lease cleanup uncertain; acknowledged checkpoints unchanged") from exc

    def restore(self, run, checkpoint, data, records):
        from .runtime import RunState, _Prepared
        from .integrations.acp import SessionHandle
        if data["run_id"] != checkpoint.run_id:
            raise DurableRunError("stored run identity mismatch")
        if (data["format"] != format_for(run._scheduler is not None, run._scope is not None) or data["manifest"] != self.fingerprint
                or ordered_bytes(data["definition"]) != ordered_bytes(self.manifest)):
            raise DurableRunError("incompatible durable definition")
        if data["node"] not in self.definition.actions and data["node"] not in self.definition.terminals:
            raise DurableRunError("invalid chart checkpoint")
        self.revision = checkpoint.revision
        self.representation.restore_index(records, checkpoint.revision, read_bytes(checkpoint.payload))
        if run._scheduler is not None:
            run._scheduler.restore(records, read_bytes)
            from ._progression import PendingOrigin
            origin = data['plan']['origin']
            run._scheduler.origin = None if origin is None else PendingOrigin(**origin)
        semantic_record = self.representation.semantic_record
        if semantic_record is not None:
            body = read_bytes(semantic_record.payload)
            if body["role"] == "submission.result":
                self.semantic_source = body["submission_id"]
        for key in ("phase", "original", "value", "capture", "observed", "semantic", "event",
                    "refusal", "evidence", "resources", "tombstones", "submissions", "terminal",
                    "effective", "recovery_requested", "continue_requested", "terminate_requested",
                    "requested_disposition", "callback_pending", "callback_released", "validation_conflict"):
            setattr(self, key, data[key])
        self.holds = set(data["holds"])
        if run._scope is not None:
            run._authority = data['authority']
            run._attempt_timer = data['attempt']
        run._id, run._node, run._activation_id = data["run_id"], data["node"], data["activation_id"]
        run._start, run._deadline = data["start"], data["deadline"]
        run._state = RunState(data["state"])
        run._original, run._value = _unpack(self.definition, self.original), _unpack(self.definition, self.value)
        run._committed_value_id = data["value_id"]
        run._value_slot = self.value["slot"]
        ledger = data["ledger"]
        budget = run._ledger.budget
        if (type(ledger["turns"]) is not int or not 0 <= ledger["turns"] <= budget.turns
                or type(ledger["dispatches"]) is not int or not 0 <= ledger["dispatches"] <= min(budget.dispatches, ledger["turns"])
                or ledger["named"].keys() != budget.named.keys()
                or any(type(n) is not int or not 0 <= n <= min(budget.named[k], ledger["dispatches"])
                       for k, n in ledger["named"].items())):
            raise DurableRunError("invalid stored expenditure")
        run._ledger.turns, run._ledger.dispatches, run._ledger.named = ledger["turns"], ledger["dispatches"], ledger["named"]
        run._events = [Event.model_validate(e) for e in data["events"]]
        self.event_count = len(run._events)
        run._values = [ValueRecord.model_validate(v) for v in data["values"]]
        run._settlements = [Settlement.model_validate(s) for s in data["settlements"]]
        admitted = [e.operation_id for e in run._events if e.kind == "turn.admitted"]
        dispatched = [e.operation_id for e in run._events if e.kind == "operation.dispatched"]
        settled = [s.operation_id for s in run._settlements]
        if set(dispatched) != self.representation._dispatch.keys():
            raise DurableRunError("stored dispatch index inconsistent")
        if (len(admitted) != ledger["turns"] or len(set(admitted)) != len(admitted)
                or len(dispatched) != ledger["dispatches"] or len(set(dispatched)) != len(dispatched)
                or not set(dispatched) <= set(admitted) or len(set(settled)) != len(settled)
                or not set(settled) <= set(dispatched)
                or [e.sequence for e in run._events] != list(range(1, len(run._events)+1))
                or any(e.run_id != run._id for e in run._events)):
            raise DurableRunError("stored operation history inconsistent")
        if data["occurrences"].get(run._committed_value_id) != self.value:
            raise DurableRunError("stored value identity inconsistent")
        run._receipts = [AgentReceipt.model_validate(r) for r in data["receipts"]]
        run._entered, run._entry_status = data["entered"], data["entry_status"]
        if type(run._entered) is not bool or (run._entered and (run._activation_id not in dispatched or run._activation_id in settled)):
            raise DurableRunError("stored entry history inconsistent")
        run._failure, run._reconcile = data["failure"], data["reconcile"]
        run._effect, run._cleanup_status = EffectStatus(data["effect"]), CleanupStatus(data["cleanup"])
        run._cancel_requested = (data["cancel_requested"] or
                                 (self.family is not None and self.family.stopped(run._id)))
        run._request = None if data["request"] is None else ApprovalRequest(**data["request"])
        run._decision = None if data["decision"] is None else ApprovalDecision(**data["decision"])
        self.decision_snapshot(run._decision)
        self.representation.bind_restored_tokens(read_bytes(checkpoint.payload),
            self._binding_tokens(run), self.semantic_source)
        run._wait_expiry = None if data["wait_expiry"] is None else tuple(data["wait_expiry"])
        # Historical keys are unavailable, not new sessions. No reattachment.
        receipt_ordinals = {}
        for receipt in run._receipts:
            incarnation = receipt.incarnation_id
            receipt_ordinals[incarnation] = max(receipt_ordinals.get(incarnation, 0), receipt.turn_ordinal or 0)
        for incarnation, (binding, key) in self.tombstones.items():
            handle = SessionHandle(binding, run._bindings[binding], incarnation, key, run._record)
            handle.tainted = True
            facts = self.resources.get(incarnation, {})
            handle.session_id = facts.get("session_id")
            handle.ordinal = receipt_ordinals.get(incarnation, 0)
            run._sessions[(binding, key)] = handle
        cap = self.capture
        if cap is not None and run._state != RunState.ENDED and self.terminal is None:
            node = cap["node"]
            if node != run._node or cap["operation_id"] != run._activation_id:
                raise DurableRunError("stored capture scope mismatch")
            action, spec = self.definition.actions[node], self.definition.metadata[node]
            value = _unpack(self.definition, cap["invocation"])
            session = None if cap["session"] is None else SessionIntent(**cap["session"])
            if session is not None and session.key is not None:
                k = (session.binding, session.key)
                if k not in run._sessions:
                    run._sessions[k] = SessionHandle(session.binding, run._bindings[session.binding],
                        session.incarnation_id, session.key, run._record)
            op = Operation(run._id, cap["operation_id"], node, spec.action,
                "gate" if isinstance(action, Gate) else "agent" if isinstance(action, Agent) else "invocation" if getattr(action,"_managed",False) else "function",
                spec.effects, spec.charges, cap["resource"], _unpack(self.definition, cap["invocation"]),
                cap["prompt"], run._bindings[action.binding] if isinstance(action, Agent) else None,
                self.definition.revision, run._revision, spec.requirements,
                run._scope.operation_seconds(node) if run._scope is not None else getattr(action, "timeout", None), session,
                None if run._scheduler is None else run._scheduler.active)
            run._pending = _Prepared(op, action, value, spec.effect_contract,
                None if cap["subject"] is None else _unpack(self.definition, cap["subject"]),
                data["requirement"], _unpack(self.definition, cap["prior"]), cap["prior_id"],
                data["approval_timeout"])
        if run._request is not None:
            req = run._request
            if run._pending is None or self.phase != "prepared" or run._state not in {RunState.READY, RunState.WAITING, RunState.RECONCILING}:
                raise DurableRunError("stored approval has no prepared activation")
            expected = run._approval_subject(run._pending, run._pending.requirement)
            purpose = "procedural" if run._pending.operation.kind == "gate" else "operational"
            if (req.run_id != run._id or req.operation_id != run._activation_id or req.node != run._node
                    or req.purpose != purpose or req.required_by != run._pending.requirement
                    or req.ordered_digest != sha256(ordered_bytes(expected)).hexdigest()
                    or ordered_bytes(req.subject) != ordered_bytes(expected) or req.subject_digest != digest(expected)
                    or (run._deadline is not None and req.expires_at > run._deadline)):
                raise DurableRunError("stored approval capture mismatch")
            if run._decision is not None and run._decision != (req.approve() if run._decision.approved else req.reject()):
                raise DurableRunError("stored decision mismatch")
        elif run._decision is not None or run._state == RunState.WAITING:
            raise DurableRunError("stored approval lifecycle mismatch")
        if run._scope is not None:
            run._cases.load(data['scope'])
            if run._scheduler is not None:
                run._scheduler.sync_cases(run)
        # A late contradiction can mask an already earned occurrence.
        # Compare only after installing all of the retained case reasons.
        if run._scheduler is not None and run._scheduler.summary != data['plan']['summary']:
            raise DurableRunError('restored plan projection mismatch')
        if self.terminal is not None:
            t = self.terminal
            output = None if t["output"] is None else _unpack(self.definition, t["output"])
            run._terminal_intent = (Outcome(t["outcome"]), t["reason"], t["detail"], output)
            if run._state == RunState.ENDED:
                run._result = RunResult(outcome=Outcome(t["published_outcome"]), state=run._node,
                    steps=run._ledger.dispatches, turns=run._ledger.turns, output=output if t["published_outcome"] == "completed" or (run._scope is not None and run._scope.terminal_policy == "report") else None,
                    detail=t["published_detail"], reason=t["published_reason"], run_id=run._id,
                    budget=run._ledger.snapshot(), events=tuple(run._events), values=tuple(run._values),
                    settlements=tuple(run._settlements), agent_receipts=tuple(run._receipts),
                    effect_status=run._effect, requires_reconciliation=run._reconcile,
                    committed_value_id=run._committed_value_id, cleanup_status=run._cleanup_status)
                return
        # Recovery classification never drives execution.
        if self.unresolved_resources():
            self.holds.add("resource_release")
            run._cleanup_status = CleanupStatus.UNCONFIRMED
        elif self.resources and run._cleanup_status != CleanupStatus.UNCONFIRMED:
            run._cleanup_status = CleanupStatus.OBSERVED
        from ._reconcile import derive
        self.clock.stage_takeover()
        if self.family is not None and self.phase == "intent" and not self.family.has_entry(
                run._id, run._activation_id):
            # The owner stream proves the predecessor never crossed the last
            # permission check. Keep the debit. No executor or consent replay.
            self.phase = "known_nonentry"
            run._entered = False
            run._effect = EffectStatus.NOT_DISPATCHED
            self.observed = dict(status="known_not_entered", raw=None, origin="local")
            run._record("operation.not_entered", reason="authority_lost_after_intent")
        derive(run, restoring=True)
        if self.terminal is not None:
            run._state = RunState.CLOSING
        elif self.terminate_requested or run._cancel_requested:
            run._state = RunState.READY
        elif self.holds or (self.recovery_requested and not self.continue_requested):
            run._state = RunState.RECONCILING
        elif run._request is not None and run._decision is None:
            run._state = RunState.WAITING
        elif run._state == RunState.RECONCILING:
            run._state = RunState.READY
        self.save(run)
        self.clock.acknowledge_takeover()
        if run._scope is not None:
            self.release_if_free()


def start_durable(runtime, definition, inputs, *, family=None, run_id=None):
    from .runtime import Run
    scope = runtime.effective_scope(definition)
    fingerprint = manifest(definition, runtime, scope=scope)
    clock = _DurableClock(runtime.store.utc_error_bound, bounded=runtime.budget.deadline_seconds is not None,
                          proof_bytes=getattr(runtime.store, 'proof_bytes', 4194304))
    run = Run(definition, inputs, runtime.policy, runtime.budget, dict(runtime.agent_bindings),
              clock, runtime.retain_across_waits, durable=True, scope=scope,
              **({"managed_id": run_id} if family is not None else {}))
    lease = (runtime.store._store.acquire(run._id, new=True) if family is None
             else runtime.store._store.acquire(run._id, new=True, _family=family))
    try:
        run._durable = _Durable(runtime, definition, lease, fingerprint, clock)
        run._durable.initialize(run)
        return run
    except BaseException as exc:
        lease._close_preserving(exc)
        raise


def resume_durable(runtime, run_id, definition, *, family=None):
    from .runtime import Run
    # Read-only preflight refuses incompatible scheduled semantics before the
    # writer lease is acquired, or the new fold is constructed. Recheck the
    # authenticated head under the lease; preflight is not continuation authority.
    scope = runtime.effective_scope(definition)
    expected_format = format_for(any(isinstance(a, Schedule) for a in definition.actions.values()), scope is not None)
    with runtime.store._store._connection(readonly=True) as conn:
        conn.execute("BEGIN")
        head, _ = runtime.store._store._envelope(conn, run_id)
        if head is None:
            raise DurableRunError("unknown run")
        initial = read_bytes(head.payload)
        if family is not None:
            initial = family.unwrap(head)
        if type(initial) is not dict or type(initial.get("format")) is not int or initial["format"] != expected_format:
            raise DurableRunError("incompatible durable format")
    fingerprint = manifest(definition, runtime, scope=scope)
    if initial["manifest"] != sha256(ordered_bytes(fingerprint)).hexdigest():
        # Give a contradictory prefix its original failure, even when the
        # supplied workflow differs. This path must not take writer ownership.
        try:
            runtime.store._read(run_id)
        except (ValueError, TypeError, KeyError, IndexError) as exc:
            raise DurableRunError("invalid logical history") from exc
        raise DurableRunError("incompatible durable definition")
    lease = (runtime.store._store.acquire(run_id) if family is None
             else runtime.store._store.acquire(run_id, _family=family))
    try:
        fold = AuditFold(read_bytes, ordered_bytes, run_id,
                         capture_slots=lambda node, prior: _prepared_slots(definition, node, prior))
        try:
            if family is None:
                checkpoint, data = runtime.store._store.audit_fold(run_id, fold)
            else:
                checkpoint, data = family.audit_run(run_id, fold)
        except (ValueError, TypeError, KeyError, IndexError) as exc:
            raise DurableRunError("invalid logical history") from exc
        if checkpoint is None:
            raise DurableRunError("unknown run")
        if data["format"] != expected_format:
            raise DurableRunError("incompatible durable format")
        verified_projection = fold.projection
        # The same immutable records seed the representation and scheduler;
        # no additional physical-history list or copied payload bytes.
        records = verified_projection.rows.values()
        if data["manifest"] != sha256(ordered_bytes(fingerprint)).hexdigest():
            raise DurableRunError("incompatible durable definition")
        clock = _DurableClock(runtime.store.utc_error_bound, data["clock"], prefix=verified_projection._prior_clock,
                              bounded=data["deadline"] is not None or verified_projection._prior_clock[3],
                              proof_bytes=getattr(runtime.store, 'proof_bytes', 4194304))
        run = Run(definition, None, runtime.policy, runtime.budget, dict(runtime.agent_bindings),
                  clock, runtime.retain_across_waits, durable=True, restoring=True, scope=scope)
        run._durable = _Durable(runtime, definition, lease, fingerprint, clock)
        if expected_format in PLAN_FORMATS or scope is not None:
            run._durable._scheduled_validator = verified_projection
        run._durable._prior_clock = verified_projection._prior_clock
        run._durable.restore(run, checkpoint, data, records)
        if run._result is not None:
            lease.close()
        return run
    except BaseException as exc:
        lease._close_preserving(exc)
        raise

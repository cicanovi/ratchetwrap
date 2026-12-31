"""One coordinator per managed root. All native transitions stay in Run."""

import asyncio
from copy import deepcopy
from dataclasses import asdict, replace
from hashlib import sha256
from contextlib import asynccontextmanager, AsyncExitStack
from uuid import uuid4
from ._codec import ordered_bytes
from ._durable import DurableRunError, start_durable, resume_durable, manifest
from .composition import Composition, KINDS, identity, require, policy_data
from .contracts import digest
from .policy import evaluated, PolicyDecision
from .nodes.route import Route
from .nodes.agent import RetireSession
from .budget import positive_seconds


def vector(budget):
    return dict(turns=budget.turns, dispatches=budget.dispatches, named=dict(budget.named))


def change(base, inc, sign=1):
    out = deepcopy(base)
    for k in ("turns", "dispatches"):
        out[k] += sign * inc[k]
    for k, v in inc["named"].items():
        require(k in out["named"], "undeclared allocation " + k)
        out["named"][k] += sign * v
    require(
        min(out["dispatches"], out["turns"], *out["named"].values()) >= 0, "grant oversubscribed"
    )
    return out


def empty(v):
    return change(v, v, -1)


class Memory:
    """Ephemeral equivalent of the same ordered ownership interface."""

    def __init__(self, rid):
        self.root_id = rid
        self.notes = []
        self.blobs = {}
        self.links = {rid: dict(parent=None, enabled=True, stopped=None)}
        self.entered = set()
        self.epoch = 1
        self.clock_holds = set()

    def put(self, data):
        ref = sha256(data).hexdigest()
        self.blobs.setdefault(ref, data)
        return ref

    def size(self, key):
        require(key in self.blobs, "unknown family body")
        return len(self.blobs[key])

    def get(self, ref, *, max_bytes=None):
        require(max_bytes is None or len(self.blobs[ref]) <= max_bytes, "delivery limit exceeded")
        return self.blobs[ref]

    def note(self, kind, run_id, data):
        if kind in ("adopt", "continuation_refused"):
            link = self.links[run_id]
            require(
                link["pulled"]
                and link["seal"]["segment"]
                and not any(
                    n["run_id"] == run_id and n["kind"] in ("adopt", "continuation_refused")
                    for n in self.notes
                ),
                "missing or resolved continuation right",
            )
        self.notes.append(
            dict(
                kind=kind, run_id=run_id, data=deepcopy(data), epoch=1, revision=len(self.notes) + 1
            )
        )

    def intent(self, parent, invocation, rank, descriptor):
        cid = digest([self.root_id, parent, invocation, rank, descriptor])[:32]
        if cid not in self.links:
            self.links[cid] = dict(
                parent=parent,
                rank=rank,
                invocation=invocation,
                descriptor=deepcopy(descriptor),
                run_id=cid,
                born=False,
                enabled=False,
                pulled=False,
                seal=None,
                stopped=None,
            )
            self.note(
                "intent",
                parent,
                dict(
                    parent=parent, cid=cid, rank=rank, invocation=invocation, descriptor=descriptor
                ),
            )
        return cid

    def enable(self, cid):
        l = self.links[cid]
        if not l["enabled"]:
            require(l["born"] and not self.stopped(cid), "cannot enable")
            l["enabled"] = True
            self.note("enable", cid, {})

    def enter(self, cid, operation, **proof):
        require(self.links[cid]["enabled"] and not self.stopped(cid), "entry forbidden")
        if not self.has_entry(cid, operation):
            self.entered.add((cid, operation))
            self.note("entry", cid, dict(operation=operation, **proof))
        return True

    def has_entry(self, cid, op):
        return (cid, op) in self.entered

    def stopped(self, cid):
        while cid:
            if self.links[cid]["stopped"]:
                return True
            cid = self.links[cid]["parent"]
        return False

    def stop(self, cid, reason):
        self.links[cid]["stopped"] = reason
        self.note("stop", cid, dict(reason=reason))

    def seal(self, cid, result):
        require(not self.links[cid]["seal"], "duplicate seal")
        self.links[cid]["seal"] = deepcopy(result)
        self.note("seal", cid, result)

    def pull(self, cid):
        l = self.links[cid]
        require(l["seal"], "unsealed import")
        if not l["pulled"]:
            l["pulled"] = True
            self.note("pull", cid, {})
        return deepcopy(l["seal"])

    def close(self):
        pass


def managed(definition):
    return any(type(a) in KINDS or type(a) is Route for a in definition.actions.values())


def open_root(runtime, definition, value=None, *, resume=None):
    from .runtime import Run

    rid = resume or uuid4().hex
    limits = runtime.composition or Composition()
    if runtime.store is not None:
        from ._family_store import Family

        data = manifest(definition, runtime)
        subject = dict(
            contract=2,
            binding_preferences=(
                {key: dict(value.items()) for key, value in runtime.scope.bindings.items()}
                if runtime.scope
                else {}
            ),
            manifest=sha256(ordered_bytes(data)).hexdigest(),
            limits=asdict(limits),
            definition=identity(definition),
            policy=policy_data(runtime.policy),
            view=runtime.policy_view,
        )
        require(
            subject["binding_preferences"].keys() <= runtime.agent_bindings.keys(),
            "unknown managed binding preference",
        )
        journal = (
            Family.resume(runtime.store, rid, subject, deployment=(runtime, definition, limits))
            if resume
            else Family.create(runtime.store, rid, subject)
        )
        try:
            root = (
                resume_durable(runtime, rid, definition, family=journal)
                if resume
                else start_durable(runtime, definition, value, family=journal, run_id=rid)
            )
        except BaseException:
            journal.close()
            raise
    else:
        journal = Memory(rid)
        root = Run(
            definition,
            value,
            runtime.policy,
            runtime.budget,
            dict(runtime.agent_bindings),
            runtime.clock,
            runtime.retain_across_waits,
            scope=runtime.effective_scope(definition),
            managed_id=rid,
        )
    owner = Coordinator(journal, runtime, limits)
    owner.attach(root, runtime)
    if root._result is not None:
        journal.close()
    elif resume:
        from ._managed import restore_children

        try:
            restore_children(root)
        except BaseException:
            journal.close()
            raise
    return root


class Coordinator:
    def __init__(self, journal, runtime, limits):
        self.log = journal
        self.runtime = runtime
        self.limits = limits
        self.root_id = journal.root_id
        self.runs = {}
        self.regions = {}
        self.permits = asyncio.Semaphore(limits.capacity)
        self.groups = {}
        self.adoptions = {}
        self.residents = set()
        self.active = 0
        self.peak = 0

    def attach(
        self, run, runtime, parent=None, action=None, descriptor=None, group=None, graph=None
    ):
        run._family = self
        run._host = runtime
        run._parent = parent
        run._delegation = action
        run._descriptor = descriptor
        run._graph = graph
        run._barrier = None
        run._semaphores = (() if parent is None else parent._semaphores) + (
            () if group is None else (group,)
        )
        run._lineage = (() if parent is None else parent._lineage) + (identity(run._definition),)
        self.runs[run.run_id] = run
        if (
            parent is None
            and run._durable is not None
            and run._durable.phase == "intent"
            and run._entered
        ):
            run._barrier = "active"

    def find(self, kind, rid, **where):
        for row in reversed(self.log.notes):
            if (
                row["kind"] == kind
                and row["run_id"] == rid
                and all(row["data"].get(k) == v for k, v in where.items())
            ):
                return row["data"]
        return None

    def once(self, kind, rid, **data):
        if self.find(kind, rid, **data) is None:
            self.log.note(kind, rid, data)

    def balance(self, run):
        local = run.budget
        limit = vector(run._ledger.budget)
        finalized = empty(limit)
        reserved = empty(limit)
        active = empty(limit)
        for row in self.log.notes:
            if row["kind"] != "roster" or row["run_id"] != run.run_id:
                continue
            op = row["data"]["invocation"]
            for rank, m in enumerate(row["data"]["members"]):
                closed = self.find("release", run.run_id, invocation=op, rank=rank)
                if closed is None:
                    closed = self.find("closed_unused", run.run_id, invocation=op, rank=rank)
                if closed:
                    finalized = change(finalized, closed["spent"])
                    continue
                reserved = change(reserved, m["grant"])
                for cid, l in self.log.links.items():
                    if l.get("parent") != run.run_id or l["invocation"] != op or l["rank"] != rank:
                        continue
                    if l["seal"]:
                        active = change(active, l["seal"]["spent"])
                    elif cid in self.runs:
                        active = change(active, self.balance(self.runs[cid])["family"])
                    elif l["born"] and l["enabled"]:
                        if run._result is None or cid not in getattr(self.log, "final_spend", {}):
                            raise DurableRunError("live family expenditure not verified")
                        active = change(active, self.log.final_spend[cid])
        free = change(change(change(limit, local, -1), finalized, -1), reserved, -1)
        return dict(
            limit=limit,
            local=local,
            family=change(change(local, finalized), active),
            finalized=finalized,
            reserved=reserved,
            available=free,
        )

    def authorize(self, run, op):
        run._layer_observation = None
        if (
            run._descriptor
            and run._descriptor["claims"] is not None
            and op.resource is not None
            and not isinstance(run._definition.actions[run._node], RetireSession)
        ):
            claims = run._descriptor["claims"]
            if type(op.resource) is not str or op.resource not in claims["writes"]:
                return PolicyDecision(False, "resource_outside_envelope")
        layers = []
        caps = []
        node = run
        while node is not None:
            local = node is run
            if node._policy is not None:
                # No parent node permit can silently match a child node label.
                effective = op if local else replace(op, node=run.run_id + "/" + op.node)
                view = self.balance(node)
                view.update(
                    root=self.root_id,
                    owner=node.run_id,
                    subject=run.run_id,
                    frontier=len(self.log.notes),
                    clock=node._clock(),
                )
                mode = node._delegation.view if node._delegation else self.runtime.policy_view
                if mode == "snapshot" and not local:
                    ancestor = run
                    while ancestor._parent is not node:
                        ancestor = ancestor._parent
                    snapshot = ancestor._descriptor["snapshot"]
                elif mode == "snapshot" and run._descriptor is not None:
                    snapshot = run._descriptor["snapshot"]
                else:
                    snapshot = view[mode if mode != "snapshot" else "local"]
                observation = dict(deepcopy(snapshot), view=mode, accounts=view)
                decision = evaluated(node._policy, deepcopy(effective), deepcopy(observation), layered=True)
                layers.append((node, decision))
                cap = positive_seconds(node._policy.approval_timeout)
                if decision.approval_timeout is not None:
                    cap = min(cap, positive_seconds(decision.approval_timeout))
                caps.append(cap)
                self.log.note(
                    "authority",
                    run.run_id,
                    dict(
                        operation=op.operation_id,
                        layer=node.run_id,
                        revision=node._revision,
                        view=mode,
                        observed=snapshot,
                        accounts=view,
                        rules=list(decision.rule_ids),
                        cap=cap,
                        decision_seconds=decision.approval_timeout,
                        allowed=decision.allowed,
                        requirement=decision.approval_required,
                    ),
                )
            node = node._parent
        if not layers:
            return PolicyDecision(True, "compatibility")
        if any(node is not run for node, _ in layers):
            run._layer_observation = [
                dict(
                    layer=node.run_id,
                    allowed=d.allowed,
                    rules=list(d.rule_ids),
                    requirement=d.approval_required,
                )
                for node, d in layers
            ]
        needs = {d.approval_required for _, d in layers if d.approval_required is not None}
        if len(needs) > 1:
            raise ValueError("incomparable approvals")
        denied = next((d for _, d in layers if not d.allowed), None)
        ids = layers[0][1].rule_ids if layers[0][0] is run else ()
        if denied:
            local = all(d.allowed or d.refusal_scope == "local" for _, d in layers)
            return PolicyDecision(
                False, "policy_denied", rule_ids=ids, refusal_scope="local" if local else "global"
            )
        cap = min(caps)
        return PolicyDecision(
            True, "permitted", next(iter(needs), None), ids, cap if needs else None
        )

    def consent_limit(self, run):
        limit = self.limits.adoption_seconds
        if self.limits.adoption_cap is not None:
            limit = min(limit, self.limits.adoption_cap)
        while run is not None:
            if run._policy:
                limit = min(limit, run._policy.approval_timeout)
            if run._activation_id is not None:
                for row in reversed(self.log.notes):
                    if row["run_id"] != run.run_id:
                        continue
                    data = row["data"]
                    if row["kind"] == "authority" and data["operation"] == run._activation_id:
                        limit = min(limit, data["cap"])
            run = run._parent
        return limit

    def structural_window(self, run, sample):
        """Convert remaining credits, never absolute timestamps across native clocks."""
        trail = []
        expiry = run._descriptor["expires"]
        member = None
        while run is not None:
            point = self.sample(run)
            require(not point["unknown"], "uncertain structural clock")
            leases = {}
            for handle in run._resources:
                lease = handle.lease
                if lease is not None:
                    leases[handle.incarnation_id] = min(
                        v for v in (lease.expires, lease.idle) if v is not None
                    )
            for bound in (member, run._deadline, *leases.values()):
                if bound is not None:
                    expiry = min(expiry, sample["lower"] + (bound - point["upper"]))
            trail.append(dict(run_id=run.run_id, sample=point, leases=leases))
            member = run._descriptor["expires"] if run._parent is not None else None
            run = run._parent
        return expiry, trail

    def remaining(self, run):
        result = float("inf")
        while run:
            if run._deadline is not None:
                result = min(result, run._deadline - run._clock())
            if run._parent is not None:
                result = min(result, run._descriptor["expires"] - run._parent._clock())
            run = run._parent
        return result

    def uncertain(self, run, bound):
        """A pending family deadline survives a native unbounded-clock reset."""
        if run._durable is None or bound is None:
            return False
        return (run.run_id, run._activation_id) in self.log.clock_holds or run._clock.uncertain(
            bound
        )

    def check(self, run):
        if self.log.stopped(run.run_id) or self.remaining(run) <= 0:
            return False
        while run is not None:
            if run._cancel_requested:
                return False
            if run._durable is not None:
                if run._result is None:
                    run._durable.check()
                if run._clock.uncertain(run._deadline):
                    raise DurableRunError("unknown ancestor clock")
                if run._parent and self.uncertain(run._parent, run._descriptor["expires"]):
                    raise DurableRunError("unknown invocation clock")
            run = run._parent
        return True

    @asynccontextmanager
    async def slot(self, run):
        # A coordinator never holds capacity on behalf of its descendants.
        async with AsyncExitStack() as stack:
            for gate in (*reversed(run._semaphores), self.permits):
                await stack.enter_async_context(gate)
            self.active += 1
            self.peak = max(self.active, self.peak)
            try:
                yield
            finally:
                self.active -= 1

    def enter(self, run, op):
        if not self.check(run):
            return False
        proof = {}
        if op.kind == "invocation":
            # The durable intent's acknowledged interval predates permission.
            # Never take a fresh duration on takeover, including pre-roster loss.
            if run._durable is not None:
                state = self.log.unwrap(self.log._heads[run.run_id])
                clock = state["clock"]
                lo, hi = clock["lower"], clock["upper"]
                if clock["unknown"]:
                    return False
            else:
                lo = hi = run._clock()
            end = min(lo + op.timeout, run._entry_expiry)
            if run._deadline is not None:
                end = min(end, run._deadline)
            if hi >= end:
                return False
            proof["window"] = dict(lower=lo, upper=hi, expires=end, definition=run._lineage[-1])
            run._entry_expiry = end
        self.log.enter(run.run_id, op.operation_id, **proof)
        return self.check(run)

    def sample(self, run):
        if run._durable is None:
            lo = hi = run._clock()
            return dict(lower=lo, upper=hi, unknown=False, domain=None)
        lo, hi = run._clock.interval()
        return dict(
            lower=lo,
            upper=hi,
            domain=run._clock.domain,
            unknown=run._clock.unknown or (run.run_id, run._activation_id) in self.log.clock_holds,
        )

    def check_window(self, run):
        entry = self.find("entry", run.run_id, operation=run._activation_id)
        if not entry or "window" not in entry:
            return False
        expiry = entry["window"]["expires"]
        return not self.uncertain(run, expiry) and run._clock() < expiry

    def holds(self):
        from ._managed_callbacks import held_callbacks

        if hasattr(self.log, "final_holds"):
            return tuple(deepcopy(self.log.final_holds))
        held = list(held_callbacks(self.log))
        for rid, run in self.runs.items():
            durable = run._durable
            if durable is not None:
                for reason in sorted(durable.holds):
                    held.append(
                        dict(
                            run_id=rid,
                            reason=reason,
                            subject=digest([self.root_id, rid, run._activation_id, reason]),
                        )
                    )
            if (rid, run._activation_id) in self.log.clock_holds:
                held.append(
                    dict(
                        run_id=rid, reason="invocation_clock_uncertain", subject=run._activation_id
                    )
                )
        for row in self.log.notes:
            rid, data = row["run_id"], row["data"]
            if row["kind"] == "continuation_refused":
                held.append(dict(run_id=rid, reason=data["reason"], subject=data["request"]))
            elif row["kind"] == "proposal_refused" and data["mandatory"]:
                held.append(dict(run_id=rid, reason=data["reason"], subject=data["request"]))
            elif row["kind"] in ("unmet", "refusal") and data.get("mandatory"):
                held.append(
                    dict(
                        run_id=rid,
                        reason="mandatory_adaptation_unavailable",
                        subject=data["request"],
                    )
                )
            elif row["kind"] == "invocation_error" and data["reason"] == "terminal_body_over_limit":
                held.append(
                    dict(run_id=data["cid"], reason=data["reason"], subject=data["invocation"])
                )
        return tuple(held)

    def release_callback(self, root, subject):
        from ._managed_callbacks import held_callbacks

        root._durable_check()
        hold = next((h for h in held_callbacks(self.log) if h["subject"] == subject), None)
        if root.run_id != self.root_id or hold is None:
            raise ValueError("unknown or stale managed callback")
        run = self.runs[hold["run_id"]]
        anchor = run._parent if hold["phase"] in ("trigger", "adaptation_builder") else run
        if (
            not self.check(run)
            or anchor._activation_id != hold["invocation"]
            or not self.check_window(anchor)
        ):
            raise ValueError("managed callback authority unavailable")
        self.log.note("callback_release", run.run_id, dict(subject=subject))

    def requests(self):
        req = [
            deepcopy(r._request) for r in self.runs.values() if r._request and r._decision is None
        ]
        req.extend(deepcopy(list(self.adoptions.values())))
        return tuple(req)

    def decide(self, decision):
        req = next(
            (
                r
                for r in self.requests()
                if r.run_id == decision.run_id and r.request_id == decision.request_id
            ),
            None,
        )
        if req is None:
            raise ValueError("unknown exact child approval")
        child = self.runs[req.run_id]
        if decision.approved and not self.check(child):
            raise ValueError("ancestor authority lost")
        if req.purpose != "adoption":
            child.decide(decision)
            return
        child._check_mutator_loop()
        if (
            type(decision.approved) is not bool
            or decision != (req.approve() if decision.approved else req.reject())
            or not self.check(child)
            or self.uncertain(child._parent, req.expires_at)
            or child._parent._clock() >= req.expires_at
        ):
            raise ValueError("expired or conflicting adoption")
        sample = self.sample(child._parent)
        if sample["unknown"] or sample["upper"] >= req.expires_at:
            raise ValueError("expired or conflicting adoption")
        self.log.note(
            "consent",
            req.run_id,
            dict(
                request=req.request_id,
                approved=decision.approved,
                digest=req.subject_digest,
                source=decision.source,
                at=sample["upper"],
                sample=sample,
            ),
        )
        del self.adoptions[req.run_id, req.request_id]

    def has_open_children(self, run):
        return any(r._parent is run and r._result is None for r in self.runs.values()) or any(
            n["run_id"] == run.run_id
            and n["kind"] == "roster"
            and any(
                not self.find("release", run.run_id, invocation=n["data"]["invocation"], rank=i)
                and not self.find(
                    "closed_unused", run.run_id, invocation=n["data"]["invocation"], rank=i
                )
                for i in range(len(n["data"]["members"]))
            )
            for n in self.log.notes
        )

    async def drain(self, run, park=False, retire=False):
        children = [r for r in self.runs.values() if r._parent is run and r._result is None]
        for child in children:
            if park:
                await child.park(retire=retire)
            else:
                await child.aclose()
                if (
                    not child._result
                    or child._result.requires_reconciliation
                    or child._result.cleanup_status.value == "unconfirmed"
                ):
                    run._reconcile = True
                    if not child._result or child._result.cleanup_status.value == "unconfirmed":
                        from .outcomes import CleanupStatus

                        run._cleanup_status = CleanupStatus.UNCONFIRMED

        if not park:
            from ._managed import reconcile

            reconcile(run)

    def status(self):
        return tuple(
            dict(
                run_id=r.run_id,
                parent=None if r._parent is None else r._parent.run_id,
                node=r._node,
                state=r._state.value,
                descriptor=deepcopy(r._descriptor),
                barrier=r._barrier,
            )
            for r in self.runs.values()
        )

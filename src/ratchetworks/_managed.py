"""Managed dispatch inside Run. Parents own fixed slots and pull sealed results."""

import asyncio
from copy import deepcopy
from dataclasses import replace
from types import SimpleNamespace
from uuid import uuid4
from .composition import (
    Region,
    ParallelGroup,
    Subworkflow,
    Claims,
    Member,
    require,
    identity,
    _name,
    _named,
)
from ._family import change, empty, vector
from ._managed_callbacks import invoke_callback, CallbackHold
from ._durable import start_durable, resume_durable, DurableRunError
from ._codec import ordered_bytes, read_bytes, pack, unpack, schema_shape
from .approval import ApprovalRequest
from .contracts import digest, Operation
from .budget import Budget
from .nodes.agent import Agent
from .nodes.function import validate_value
from .outcomes import Outcome, CleanupStatus
from .runtime import Runtime, Run, RunState
from .topology import Resolved, GraphSpec
from .exceptions import OperationTimeout

WAIT = object()


def _uid():
    return uuid4().hex


def _capture(journal, schema, value, limit):
    body = ordered_bytes(pack(schema, value)[0])
    require(len(body) <= limit, "typed delivery exceeds recipient limit")
    return journal.put(body)


def _read(journal, schema, key, limit):
    return unpack(schema, read_bytes(journal.get(key, max_bytes=limit)))


def _definition(target):
    return target.definition if type(target) is Resolved else target


def _resolve(action, value):
    if action.target is not None:
        return action.target
    spec = action.builder if type(action.builder) is GraphSpec else action.builder(deepcopy(value))
    if type(spec) is Resolved:
        return action.registry.restore(spec.manifest, spec.digest)
    return action.registry.resolve(spec)


def _claims(members, inherited=()):
    # Canonicalize all aliases before comparing any two members.
    parent = {}

    def canonical(key):
        root = parent.setdefault(key, key)
        while root != parent[root]:
            root = parent[root]
        parent[key] = root
        return root

    for aliases in (inherited, *(m.claims.aliases for m in members)):
        for a, b in aliases:
            x, y = canonical(a), canonical(b)
            parent[max(x, y)] = min(x, y)
    sets = [
        (set(map(canonical, m.claims.reads)), set(map(canonical, m.claims.writes))) for m in members
    ]
    return [
        [j for j, (u, v) in enumerate(sets[:i]) if w & (u | v) or r & v]
        for i, (r, w) in enumerate(sets)
    ]


class ManagedRefusal(ValueError):
    def __init__(self, reason, **evidence):
        super().__init__(reason)
        self.proof = dict(reason=reason, **evidence)


def _admissible(parent, call, target, envelope):
    d = _definition(target)
    require(len(parent._lineage) <= parent._family.limits.max_depth, "nesting allowance exhausted")
    fingerprint = identity(d)
    if fingerprint in parent._lineage:
        raise ManagedRefusal(
            "ancestor_definition_reentry",
            definition=fingerprint,
            depth=parent._lineage.index(fingerprint),
        )
    require(
        schema_shape(d.input_type) == schema_shape(call.input_type)
        and schema_shape(d.output_type) == schema_shape(call.output_type),
        "child schema mismatch",
    )
    if call.bindings is not None:
        require(set(call.bindings) <= parent._host.agent_bindings.keys(), "binding escalation")
    for name, a in d.actions.items():
        spec = d.metadata[name]
        if isinstance(a, Agent):
            require(
                a.binding in parent._host.agent_bindings
                and (call.bindings is None or a.binding in call.bindings),
                "unavailable binding",
            )
        if envelope is not None:
            writes = set(envelope["writes"])
            require(spec.effects <= writes, "unclaimed child effect")
            if isinstance(a, Agent):
                profile = parent._host.agent_bindings[a.binding]
                require(
                    "binding:" + a.binding in writes and "workspace:" + str(profile.cwd) in writes,
                    "agent outside closed claim",
                )
            if spec.resource is not None:
                require(bool(writes), "missing resource claim")
        if isinstance(a, ParallelGroup) and envelope is not None:
            for member in a.members:
                require(
                    all(
                        list(pair) in envelope["aliases"]
                        or list(reversed(pair)) in envelope["aliases"]
                        for pair in member.claims.aliases
                    )
                    and set(member.claims.writes) <= set(envelope["writes"])
                    and set(member.claims.reads) <= set(envelope["reads"] + envelope["writes"]),
                    "nested group expanded claim",
                )


def _grants(members, available):
    result = [m.grant or m.child.grant for m in members]
    remainder = deepcopy(available)
    for g in result:
        if g is not None:
            remainder = change(remainder, vector(g), -1)
    count = result.count(None)
    for i, g in enumerate(result):
        if g is None:

            def part(n):
                return (n + count - 1) // count

            result[i] = Budget(
                part(remainder["turns"]),
                part(remainder["dispatches"]),
                {k: part(v) for k, v in remainder["named"].items()},
                None,
            )
            remainder = change(remainder, vector(result[i]), -1)
            count -= 1
        require(result[i].turns > 0, "no remaining child visits")
    return result


def _head(parent, member, rank):
    """Reuse a site's last installed region head, independent of invocation identity."""
    if type(member.child) is not Region:
        return None
    log = parent._family.log
    for event in reversed(log.notes):
        rid = event["run_id"]
        row = event["data"]
        if event["kind"] == "adopt":
            link = log.links[rid]
            if (
                link["parent"] == parent.run_id
                and link["rank"] == rank
                and link["descriptor"]["site"] == parent._node
            ):
                return row
        elif event["kind"] == "roster" and rid == parent.run_id and row["site"] == parent._node:
            return row["members"][rank]
    return None


def _committed_slots(log):
    # Committed but unstarted siblings and adopted successors count immediately.
    return sum(
        len(row["data"]["members"]) if row["kind"] == "roster" else int(row["kind"] == "adopt")
        for row in log.notes
    )


def _roster(parent, p, members, timeout):
    owner = parent._family
    op = p.operation.operation_id
    log = owner.log
    original = owner.find("roster", parent.run_id, invocation=op)
    if original:
        require(
            len(members) == len(original["members"]) and original["site"] == parent._node,
            "changed membership",
        )
        return original
    settings = owner.limits
    require(
        len(members) <= settings.max_members
        and _committed_slots(log) + len(members) <= settings.max_invocations,
        "expansion allowance exhausted",
    )
    if parent._resources:
        raise ManagedRefusal("retained_parent_active")
    parallel = isinstance(p.action, ParallelGroup)
    available = owner.balance(parent)["available"]
    grants = _grants(members, available)
    capacity = min(p.action.capacity, settings.capacity) if parallel else 1
    window = owner.find("entry", parent.run_id, operation=op)["window"]
    expires = window["expires"]
    aliases = []
    ancestor = parent
    while ancestor is not None:
        envelope = (ancestor._descriptor or {}).get("claims") or {}
        aliases.extend(envelope.get("aliases", ()))
        ancestor = ancestor._parent
    waiting = _claims(members, aliases)
    all_rows = []
    observation = owner.balance(parent)["family"]
    for i, (m, g) in enumerate(zip(members, grants, strict=True)):
        call = m.child
        cap = min(
            settings.max_bytes,
            call.max_bytes,
            p.action.max_bytes,
            parent._descriptor["max_bytes"] if parent._descriptor else settings.max_bytes,
        )
        head = _head(parent, m, i)
        planned = owner.find("graph", parent.run_id, invocation=op, rank=i)
        if planned:
            capture = planned["capture"]
            log.get(capture, max_bytes=cap)
            target = _target(call, planned, owner)
        else:
            data = deepcopy(p.value)
            if m.input_map is not None:

                def mapped():
                    value = validate_value(call.input_type, deepcopy(m.input_map(data)))
                    return value, _capture(log, call.input_type, value, cap)

                validated, capture = invoke_callback(
                    parent,
                    "mapper",
                    i,
                    p.prior_id,
                    mapped,
                    lambda ref: _read(log, call.input_type, ref, cap),
                )
            else:
                validated = validate_value(call.input_type, deepcopy(data))
                capture = _capture(log, call.input_type, validated, cap)
            if head:
                target = _target(call, head, owner)
            elif call.target is None and callable(call.builder):

                def built():
                    graph = _resolve(call, validated)
                    return graph, log.put(graph.manifest)

                target, _ = invoke_callback(
                    parent,
                    "builder",
                    i,
                    capture,
                    built,
                    lambda ref: call.registry.restore(log.get(ref), ref),
                )
            else:
                target = _resolve(call, validated)
        claims = _named(m.claims) if parallel else (parent._descriptor or {}).get("claims")
        _admissible(parent, call, target, claims)
        d = _definition(target)
        manifest = log.put(target.manifest) if isinstance(target, Resolved) else None
        key = manifest or identity(d)
        if manifest and not planned:
            log.note(
                "graph",
                parent.run_id,
                dict(manifest=manifest, definition=key, invocation=op, rank=i, capture=capture),
            )
        if (
            g.deadline_seconds is None
            and parent._family.runtime.scope is None
            and d.preferences is None
        ) and any(isinstance(a, Agent) and a.session is not None for a in d.actions.values()):
            raise ManagedRefusal("retained_child_requires_bound", member=m.key)
        end = min(expires, window["lower"] + call.timeout)
        if g.deadline_seconds is not None:
            end = min(end, window["lower"] + g.deadline_seconds)
        row = dict(
            site=parent._node,
            member=m.key,
            rank=i,
            definition=key,
            manifest=manifest,
            grant=vector(g),
            expires=end,
            seconds=g.deadline_seconds,
            claims=claims,
            capture=capture,
            adoption=head["adoption"] if head else _uid(),
            port=None,
            segment=0,
            snapshot=observation,
            max_bytes=cap,
            waits=waiting[i],
        )
        row["native_manifest"] = _fingerprint(parent, call, row, d)
        all_rows.append(row)
    require(owner.check(parent), "closed parent")
    if owner.uncertain(parent, expires):
        parent._barrier = "invocation_clock_uncertain"
        raise CallbackHold
    if parent._clock() >= expires:
        raise OperationTimeout("invocation expired while constructing roster")
    roster = dict(
        site=parent._node,
        invocation=op,
        available=available,
        members=all_rows,
        capacity=capacity,
        expires=expires,
        prior=p.prior_id,
    )
    log.note("roster", parent.run_id, roster)
    return roster


def _target(action, desc, owner):
    if desc["manifest"] is not None:
        if action.registry is None:
            t = action.target
            require(
                t.digest == desc["manifest"] and t.manifest == owner.log.get(t.digest),
                "changed fixed graph",
            )
            return t
        return action.registry.restore(owner.log.get(desc["manifest"]), desc["definition"])
    require(identity(action.target) == desc["definition"], "static child changed")
    return action.target


def _child_host(parent, call, desc, d):
    host = parent._host
    bindings = {
        k: v for k, v in host.agent_bindings.items() if call.bindings is None or k in call.bindings
    }
    scope = parent._family.runtime.scope
    if scope is not None:
        scope = replace(
            scope,
            nodes={},
            bindings={
                k: v
                for k, v in scope.bindings.items()
                if k in {a.binding for a in d.actions.values() if isinstance(a, Agent)}
            },
            footprints=(),
            recipient_limits=(),
            handoff=False,
        )
    grant = Budget(**desc["grant"], deadline_seconds=desc["seconds"])
    rt = Runtime(
        policy=call.policy,
        budget=grant,
        scope=scope,
        agent_bindings=bindings,
        clock=host.clock,
        store=host.store,
        deployment_revision=host.deployment_revision,
        retain_across_waits=host.retain_across_waits,
        unresolved_effects=host.unresolved_effects,
        recovery_chooser=host.recovery_chooser,
        run_preferences=host.run_preferences,
    )
    rt._inherited_policies = ((host.policy,) if host.policy is not None else ()) + getattr(
        host, "_inherited_policies", ()
    )
    return rt


def _fingerprint(parent, call, desc, d):
    from hashlib import sha256
    from ._durable import manifest

    if parent._host.store is None:
        return None
    return sha256(ordered_bytes(manifest(d, _child_host(parent, call, desc, d)))).hexdigest()


def check_deployment(log, runtime, definition, limits):
    """Check unfinished deployments before acknowledging a new writer epoch.

    The passive reader has already proved the relations. This active reopen
    step checks the local deployment against each pending frozen declaration,
    never consulting a builder or choosing another graph. It uses no Run,
    opens no member writer, and cannot mutate a checkpoint.
    """
    owner = SimpleNamespace(log=log, runtime=runtime, limits=limits)
    parents = {
        log.root_id: SimpleNamespace(
            _definition=definition, _host=runtime, _lineage=(identity(definition),), _family=owner
        )
    }
    unclaimed = {}
    log._prechecked = {}

    def resolve(parent, row):
        call = parent._definition.actions[row["site"]]
        if type(call) is ParallelGroup:
            call = _stable_member(call.members[row["rank"]], parent, row["site"]).child
        target = _target(call, row, owner)
        d = _definition(target)
        _admissible(parent, call, target, row["claims"])
        host = _child_host(parent, call, row, d)
        require(
            row["native_manifest"] == _fingerprint(parent, call, row, d),
            "incompatible native child deployment",
        )
        return target, SimpleNamespace(
            _definition=d, _host=host, _family=owner, _lineage=(*parent._lineage, identity(d))
        )

    try:
        for event in log.notes:
            rid, data = event["run_id"], event["data"]
            if event["kind"] == "roster" and rid in parents:
                for row in data["members"]:
                    unclaimed[rid, data["invocation"], row["rank"]] = row
            elif event["kind"] == "intent":
                unclaimed.pop((rid, data["invocation"], data["rank"]), None)
                cid = data["cid"]
                if log.links[cid]["seal"] is None:
                    log._prechecked[cid], parents[cid] = resolve(parents[rid], data["descriptor"])
        for (rid, _, _), row in unclaimed.items():
            resolve(parents[rid], row)
    except (ValueError, TypeError, KeyError, IndexError, AttributeError, RuntimeError) as exc:
        raise DurableRunError("incompatible linked deployment") from exc


def _birth(parent, op, desc, call, cid, gate):
    owner = parent._family
    if cid in owner.runs:
        return owner.runs[cid]
    log = owner.log
    link = log.links[cid]
    target = getattr(log, "_prechecked", {}).pop(cid, None)
    if target is None:
        target = _target(call, desc, owner)
    d = _definition(target)
    _admissible(parent, call, target, desc["claims"])
    rt = _child_host(parent, call, desc, d)
    grant = rt.budget
    bindings = dict(rt.agent_bindings)
    require(
        desc["native_manifest"] == _fingerprint(parent, call, desc, d), "native manifest changed"
    )

    def enable():
        # A durable birth can outlive its parent invocation. Recheck even on
        # takeover of an inert, never-enabled successor.
        if (
            owner.uncertain(parent, desc["expires"])
            or not owner.check(parent)
            or parent._clock() >= desc["expires"]
        ):
            parent._barrier = "member_authority_unavailable"
            return False
        log.enable(cid)
        return True

    if link["born"]:
        if not link["enabled"] and not enable():
            return WAIT
        run = resume_durable(rt, cid, d, family=log)
    else:
        data = _read(log, d.input_type, desc["capture"], desc["max_bytes"])
        if rt.store is None:
            run = Run(
                d,
                data,
                rt.policy,
                grant,
                bindings,
                rt.clock,
                rt.retain_across_waits,
                scope=rt.effective_scope(d),
                managed_id=cid,
            )
            link["born"] = True
            log.note("birth", cid, dict(parent=parent.run_id, invocation=op))
        else:
            run = start_durable(rt, d, data, family=log, run_id=cid)
        if not enable():
            if run._durable is not None:
                run._durable.close()
            return WAIT
    run._owned = True
    owner.attach(run, rt, parent, call, desc, gate, target if type(target) is Resolved else None)
    if type(call) is Region:
        owner.regions[cid] = call
    return run


def restore_children(parent):
    """Reattach only open, enabled descendants. Never create, enable or drive work here."""
    owner = parent._family
    for cid, link in tuple(owner.log.links.items()):
        if link["parent"] != parent.run_id or link["seal"] or not link["enabled"]:
            continue
        d = link["descriptor"]
        action = parent._definition.actions[d["site"]]
        op = link["invocation"]
        gate = None
        if type(action) is ParallelGroup:
            roster = owner.find("roster", parent.run_id, invocation=op)
            gate = owner.groups.setdefault(op, asyncio.Semaphore(roster["capacity"]))
            action = _stable_member(action.members[link["rank"]], parent, d["site"]).child
        child = _birth(parent, op, d, action, cid, gate)
        restore_children(child)


async def visit_route(run, route, op_id):
    assert run._family is not None
    d = run._descriptor
    port = d["port"] if d else None
    if port is not None:
        link = run._family.log.links[run.run_id]
        proof = run._family.find("adopt", d["predecessor"], adoption=d["adoption"])
        require(
            proof
            and proof["capture"] == d["capture"]
            and proof["port"] == port
            and proof["definition"] == d["definition"]
            and link["enabled"],
            "invalid continuation",
        )
    event = route.event(port)
    spec = run._definition.metadata[run._node]
    op = Operation(
        run.run_id,
        op_id,
        run._node,
        spec.action,
        "route",
        frozenset(),
        frozenset(),
        None,
        None,
        None,
        None,
        run._definition.revision,
        run._revision,
        (),
        None,
    )
    decision = run._control(op)
    run._record(
        "policy.evaluated",
        allowed=decision.allowed,
        reason=decision.reason,
        rules=list(decision.rule_ids),
    )
    if not decision.allowed or decision.approval_required or not run._family.check(run):
        run._block("route_not_permitted")
        return
    await run._send(event)


def request_adaptation(root, cid, adoption, request_id, port):
    _name(request_id)
    if port is not None:
        _name(port)
    owner = root._family
    if not owner or root.run_id != owner.root_id or cid not in owner.regions:
        raise ValueError("unknown adaptation subject")
    run = owner.runs[cid]
    d = run._descriptor
    call = owner.regions[cid]
    require(
        adoption == d["adoption"]
        and call.adoption != "prohibited"
        and call.edits.mode != "frozen"
        and run._graph.timing != "none",
        "stale or frozen region",
    )
    previous = owner.find("request", cid, request=request_id)
    if previous:
        require(
            previous["port"] == port and previous["adoption"] == adoption, "conflicting request"
        )
        return request_id
    require(
        not run._result and owner.check(run) and not _pending_request(run), "region unavailable"
    )
    require(
        sum(n["kind"] == "request" for n in owner.log.notes) < owner.limits.max_proposals,
        "proposal budget exhausted",
    )
    owner.log.note(
        "request",
        cid,
        dict(
            request=request_id,
            site=d["site"],
            member=d["member"],
            adoption=adoption,
            frontier=run._committed_value_id,
            port=port,
            active=run._activation_id,
        ),
    )
    return request_id


def _pending_request(run):
    owner = run._family
    cid = run.run_id
    r = owner.find("request", cid)
    if r and not any(
        owner.find(k, cid, request=r["request"]) for k in ("withdraw", "refusal", "unmet")
    ):
        return r
    return None


def withdraw(root, cid, request_id):
    owner = root._family
    if not owner or root.run_id != owner.root_id or cid not in owner.regions:
        raise ValueError("wrong adaptation scope")
    child = owner.runs[cid]
    request = _pending_request(child)
    selected = _latest(child)
    require(
        request
        and request["request"] == request_id
        and not owner.find("handoff", cid)
        and not (selected and selected.data["event"].startswith("rw_handoff_"))
        and not child._result,
        "request is no longer reversible",
    )
    owner.log.note("withdraw", cid, dict(request=request_id))
    owner.adoptions.pop((cid, request_id), None)


def _latest(run):
    for event in reversed(run._events):
        if event.kind == "turn.admitted":
            return None
        if event.kind == "chart.event_processed":
            return event
    return None


def pending_cut(run):
    """Last synchronous admission check after cooperative cleanup at an arrival."""
    if run._scheduler or run._reconcile or (run._cases and run._cases._next):
        return False
    request = _pending_request(run)
    if request is None:
        return False
    latest = _latest(run)
    if latest is None:
        return False
    arrival = run._graph.at(latest.data["edge_ordinal"])
    return arrival is not None and request["port"] in (None, arrival.port)


async def _cut(run, arrival, arm):
    owner = run._family
    cid = run.run_id
    require(
        owner.check(run)
        and not run._entered
        and not run._activation_id
        and run._pending is None
        and not run._request
        and run._node == arrival.target
        and run._scheduler is None
        and not run._reconcile,
        "ineligible retirement",
    )
    from ._progression import check_edge
    from .context import Context
    from .integrations.statechart import compile_chart

    if run._chart is None:
        run._chart = compile_chart(run._definition, restored=run._node, acknowledge=True)
    event = arrival.handoff_event
    expected = run._definition.edges[arrival.handoff_ordinal]
    require(expected.guard is None, "handoff must be unguarded")
    trace = []
    run._chart.send(
        event, rw_context=Context(None, None, run._ledger.dispatches), rw_edge_trace=trace
    )
    (run._node,) = run._chart.configuration_values
    require(
        trace == [arrival.handoff_ordinal] and run._node == arrival.handoff_terminal,
        "lost handoff choice",
    )
    check_edge(run._definition.edges, trace[0], arrival.target, event, run._node)
    run._record(
        "chart.event_processed",
        operation_id=None,
        source=arrival.target,
        event=event,
        configuration=[run._node],
        edge_ordinal=trace[0],
        value_id=run._committed_value_id,
    )
    if run._durable:
        run._durable.reset_activation(run)
    owner.once(
        "handoff",
        cid,
        request=arm["request"],
        port=arrival.port,
        ordinal=trace[0],
        value_id=run._committed_value_id,
    )


async def _boundary(run, call):
    owner = run._family
    log = owner.log
    cid = run.run_id
    graph = run._graph
    d = run._descriptor
    if owner.find("handoff", cid):
        # A terminal export already past retirement can never return to the
        # reversible approval path, even if consent elapsed during recovery.
        return
    if call.mandatory and (
        owner.find("refusal", cid)
        or owner.find("unmet", cid)
        or owner.find("proposal_refused", cid)
    ):
        run._barrier = "mandatory_adaptation_unavailable"
        return WAIT
    latest = _latest(run)
    if not latest or run._activation_id is not None or run._entered:
        return
    data = latest.data
    ordinal = data["edge_ordinal"]
    if data["event"].startswith("rw_handoff_"):
        arm = owner.find("arm", cid)
        require(arm, "missing handoff authority")
        owner.once(
            "handoff",
            cid,
            request=arm["request"],
            port=arm["port"],
            ordinal=ordinal,
            value_id=run._committed_value_id,
        )
        return
    owner.once(
        "arrival",
        cid,
        ordinal=ordinal,
        target=run._node,
        source=data["source"],
        event=data["event"],
        value_id=run._committed_value_id,
        operation=latest.operation_id,
    )
    terminal = (
        graph.timing == "terminal"
        and ordinal in graph.terminal_exports
        and run._result
        and run._result.outcome == Outcome.COMPLETED
    )
    arrival = graph.at(ordinal)
    if not (terminal or arrival):
        return
    if run._scheduler or run._reconcile or (run._cases and run._cases._next):
        return
    port = graph.port if terminal else arrival.port
    req = _pending_request(run)
    if (
        req is None
        and call.trigger
        and call.adoption != "prohibited"
        and call.edits.mode != "frozen"
    ):
        old = owner.find("trigger", cid, operation=latest.operation_id)
        if old is None:

            def triggered():
                result = call.trigger(deepcopy(run._value), arrival)
                require(type(result) is bool, "trigger must return a Boolean")
                return result, result

            value, _ = invoke_callback(
                run, "trigger", d["rank"], latest.operation_id, triggered, lambda x: x
            )
            old = dict(operation=latest.operation_id, trigger=value, request=_uid())
            log.note("trigger", cid, old)
        if old["trigger"] and not owner.find("request", cid, request=old["request"]):
            if sum(n["kind"] == "request" for n in log.notes) >= owner.limits.max_proposals:
                owner.once(
                    "proposal_refused",
                    cid,
                    request=old["request"],
                    operation=latest.operation_id,
                    mandatory=call.mandatory,
                    reason="proposal_allowance_exhausted",
                )
                if call.mandatory:
                    run._barrier = "mandatory_adaptation_unavailable"
                    return WAIT
                return
            req = dict(
                request=old["request"],
                site=d["site"],
                member=d["member"],
                adoption=d["adoption"],
                frontier=run._committed_value_id,
                port=port,
                active=None,
            )
            log.note("request", cid, req)
    # Intake is serialized with admission. Withdrawing and replacing a
    # request while paused does not waive the second request's arrival.
    while req and req["port"] in (None, port):
        rid = req["request"]
        owner.once(
            "pause", cid, request=rid, ordinal=ordinal, value_id=run._committed_value_id, port=port
        )
        await asyncio.sleep(0)
        current = _pending_request(run)
        if current == req:
            break
        req = current
    else:
        return
    try:
        arm = owner.find("arm", cid, request=rid)
        if not arm:
            require(
                d["segment"] + 1 < call.max_revisions
                and _committed_slots(log) < owner.limits.max_invocations,
                "adoption allowance exhausted",
            )
            left = run.family_budget["available"]
            require(left["turns"] >= 2 and left["dispatches"] >= 1, "no available successor grant")

            def built():
                proposal = call.builder(deepcopy(run._value))
                graph2 = (
                    call.registry.restore(proposal.manifest, proposal.digest)
                    if type(proposal) is Resolved
                    else call.registry.resolve(proposal)
                )
                return graph2, log.put(graph2.manifest)

            try:
                graph2, _ = invoke_callback(
                    run,
                    "adaptation_builder",
                    d["rank"],
                    latest.operation_id,
                    built,
                    lambda ref: call.registry.restore(log.get(ref), ref),
                    request=rid,
                )
            except (DurableRunError, CallbackHold):
                raise
            except Exception as exc:
                raise ValueError("proposal builder refused") from exc
            if _pending_request(run) != req:
                return
            call.edits.check(call.target, graph2, port=port)
            _admissible(run._parent, call, graph2, d["claims"])
            if (
                d["seconds"] is None
                and owner.runtime.scope is None
                and graph2.definition.preferences is None
            ) and any(
                isinstance(a, Agent) and a.session is not None
                for a in graph2.definition.actions.values()
            ):
                raise ManagedRefusal("retained_child_requires_bound", member=d["member"])
            capture = _capture(log, call.input_type, run._value, d["max_bytes"])
            manifest = log.put(graph2.manifest)
            require(owner.check(run), "authority lost while staging")
            sample = owner.sample(run._parent)
            at = sample["upper"]
            expires, trail = owner.structural_window(run, sample)
            if call.adoption == "approval":
                expires = min(expires, sample["lower"] + owner.consent_limit(run))
            require(
                at < expires and not owner.uncertain(run._parent, expires),
                "no proven authority interval",
            )
            arm = dict(
                request=rid,
                definition=graph2.digest,
                manifest=manifest,
                port=port,
                capture=capture,
                predecessor=d["adoption"],
                value_id=run._committed_value_id,
                ordinal=ordinal,
                authority=call.adoption,
                sample=sample,
                trail=trail,
                at=at,
                expires=expires,
            )
            log.note("arm", cid, arm)
        require(
            owner.check(run)
            and not owner.uncertain(run._parent, arm["expires"])
            and run._parent._clock() < arm["expires"],
            "adoption authority expired or uncertain",
        )
        if call.adoption == "approval":
            subject = dict(root=owner.root_id, child=cid, site=d["site"], member=d["member"], **arm)
            consent = owner.find("consent", cid, request=rid)
            if not consent:
                owner.adoptions[cid, rid] = ApprovalRequest(
                    cid,
                    rid,
                    rid,
                    d["site"],
                    "adoption",
                    "owner",
                    digest(subject),
                    subject,
                    arm["expires"],
                )
                return WAIT
            require(
                consent["approved"] and consent["digest"] == digest(subject), "adoption refused"
            )
    except (ValueError, TypeError, KeyError, RuntimeError) as exc:
        if isinstance(exc, DurableRunError):
            raise
        if _pending_request(run) != req:
            return
        owner.adoptions.pop((cid, rid), None)
        proof = exc.proof if isinstance(exc, ManagedRefusal) else dict(reason=type(exc).__name__)
        if call.mandatory:
            proof["mandatory"] = True
        log.note("refusal", cid, dict(request=rid, **proof))
        if call.mandatory:
            run._barrier = "mandatory_adaptation_unavailable"
            return WAIT
        return
    if terminal:
        owner.once(
            "handoff",
            cid,
            request=rid,
            port=port,
            ordinal=ordinal,
            value_id=run._committed_value_id,
        )
    else:
        await _cut(run, arrival, arm)


async def _drive_child(run, call):
    """Use the public Run driver, limiting only adaptation candidates to one arrival."""
    while True:
        if type(call) is Region:
            if await _boundary(run, call) is WAIT:
                return WAIT
        if run._result:
            break
        before = (run._ledger.turns, run._node, run._committed_value_id, len(run._events))
        status = await run.advance(max_activations=1 if type(call) is Region else None)
        if status.waiting or status.state == RunState.RECONCILING:
            return WAIT
        if not run._result and before == (
            run._ledger.turns,
            run._node,
            run._committed_value_id,
            len(run._events),
        ):
            if type(call) is Region and not run._activation_id and pending_cut(run):
                continue
            return WAIT
    pending = _pending_request(run)
    if pending and not run._family.find("handoff", run.run_id, request=pending["request"]):
        run._family.once(
            "unmet",
            run.run_id,
            request=pending["request"],
            reason="no_eligible_arrival",
            **({"mandatory": True} if call.mandatory else {}),
        )
        if call.mandatory:
            run._barrier = "mandatory_adaptation_unavailable"
            return WAIT
    return run._result


def _adopt(parent, cid, desc, arm, receipt, spent):
    """Bind a single decision after verified retirement, or preserve a closed hold.

    A refused export is still a segment. It cannot join, reimburse its grant,
    re-arm the old run, or become valid on a later clock observation.
    """
    owner = parent._family
    refused = owner.find("continuation_refused", cid)
    if refused:
        parent._barrier = "continuation_refused:" + refused["reason"]
        return WAIT
    adopted = owner.find("adopt", cid)
    if adopted:
        return adopted
    if arm["authority"] == "approval":
        consent = owner.find("consent", cid, request=arm["request"])
        subject = dict(
            root=owner.root_id, child=cid, site=desc["site"], member=desc["member"], **arm
        )
        if not consent or not consent["approved"] or consent["digest"] != digest(subject):
            raise DurableRunError("contradictory retirement consent")
    # Check the owner before taking the decision sample. A successful one-use
    # right and its time evidence share a single immutable publication.
    live = owner.check(parent)
    sample = owner.sample(parent)

    def uncertain(bound):
        return sample["lower"] < bound and (sample["unknown"] or sample["upper"] >= bound)

    reason = None
    invocation_expiry = desc["expires"] if arm["authority"] == "approval" else arm["expires"]
    if uncertain(invocation_expiry):
        reason = "invocation_uncertain"
    elif owner.log.stopped(parent.run_id):
        reason = "owner_stopped"
    elif _committed_slots(owner.log) >= owner.limits.max_invocations:
        reason = "allowance_exhausted"
    elif arm["authority"] == "approval" and uncertain(arm["expires"]):
        reason = "consent_uncertain"
    at = sample["upper"]
    if reason is None:
        if at >= invocation_expiry:
            reason = "invocation_expired"
        elif arm["authority"] == "approval" and at >= arm["expires"]:
            reason = "consent_expired"
        elif not live:
            parent._barrier = "ancestor_authority_unavailable"
            return WAIT
    decision = dict(
        request=arm["request"], at=at, capture=receipt["body"], port=arm["port"], spent=spent
    )
    if reason is not None:
        # Preserve the original refusal receipt shape for existing consumers.
        owner.log.note("continuation_sample", cid, dict(request=arm["request"], sample=sample))
        owner.log.note(
            "continuation_refused",
            cid,
            dict(
                decision,
                reason=reason,
                uncertain=reason in ("invocation_uncertain", "consent_uncertain"),
            ),
        )
        parent._barrier = "continuation_refused:" + reason
        return WAIT
    adoption = dict(
        decision,
        adoption=_uid(),
        definition=arm["definition"],
        manifest=arm["manifest"],
        sample=sample,
    )
    owner.log.note("adopt", cid, adoption)
    return adoption


def _publish(run):
    owner, cid = run._family, run.run_id
    log, desc, parent, call, result = (
        owner.log,
        run._descriptor,
        run._parent,
        run._delegation,
        run._result,
    )
    op = log.links[cid]["invocation"]
    if (
        result is None
        or result.requires_reconciliation
        or result.cleanup_status == CleanupStatus.UNCONFIRMED
        or owner.has_open_children(run)
    ):
        return WAIT
    segment = bool(owner.find("handoff", cid))
    body = None
    if segment:
        body = _capture(log, call.input_type, run._value, desc["max_bytes"])
    elif result.outcome == Outcome.COMPLETED:
        # Native terminal evidence stays in its own stream if the
        # family cannot admit this body. Do not interrupt other ranks.
        payload = ordered_bytes(pack(call.output_type, result.output)[0])
        if len(payload) > owner.limits.max_bytes:
            parent._barrier = "terminal_body_over_limit"
            owner.once(
                "invocation_error",
                parent.run_id,
                invocation=op,
                reason="terminal_body_over_limit",
                cid=cid,
                size=len(payload),
                limit=owner.limits.max_bytes,
            )
            return WAIT
        body = log.put(payload)
    log.seal(
        cid,
        dict(
            outcome=result.outcome.value,
            reason=result.reason,
            cleanup=result.cleanup_status.value,
            local=run.budget,
            spent=run.family_budget["family"],
            value_id=result.committed_value_id,
            body=body,
            segment=segment,
            effect=result.effect_status.value,
        ),
    )


def reconcile(parent):
    """Finish only independently final allocations, even when the parent is stopped.

    A successor right or an ambiguous descendant keeps the complete envelope.
    A terminal seal, its pull and the release can each survive a separate loss.
    """
    owner = parent._family
    log = owner.log
    rid = parent.run_id
    for row in tuple(log.notes):
        if row["kind"] != "roster" or row["run_id"] != rid:
            continue
        op = row["data"]["invocation"]
        for rank, original in enumerate(row["data"]["members"]):
            key = dict(invocation=op, rank=rank)
            if owner.find("release", rid, **key) or owner.find("closed_unused", rid, **key):
                continue
            if not owner.find("interrupted", rid, invocation=op):
                owner.once("interrupted", rid, invocation=op)
            chain = [
                link
                for link in log.links.values()
                if link["parent"] == rid and link["invocation"] == op and link["rank"] == rank
            ]
            link = chain[-1] if chain else None
            if not link or not link["enabled"]:
                if len(chain) <= 1:
                    log.note(
                        "closed_unused",
                        rid,
                        dict(
                            **key,
                            cid=link["run_id"] if link else None,
                            spent=empty(original["grant"]),
                            grant=original["grant"],
                        ),
                    )
                continue
            cid = link["run_id"]
            if link["seal"] is None:
                run = owner.runs.get(cid)
                if (
                    not run
                    or not run._result
                    or run._barrier in ("callback_recovery", "mandatory_adaptation_unavailable")
                    or owner.find("handoff", cid)
                    or _pending_request(run)
                    or any(
                        owner.find(kind, cid, mandatory=True)
                        for kind in ("proposal_refused", "refusal", "unmet")
                    )
                ):
                    continue
                if _publish(run) is WAIT:
                    continue
            if link["seal"]["segment"]:
                continue
            log.pull(cid)
            spent = empty(original["grant"])
            for part in chain:
                spent = change(spent, part["seal"]["spent"])
            owner.once("release", rid, **key, cid=cid, spent=spent, grant=original["grant"])


async def _member(parent, op, rank, original, call, gate):
    owner = parent._family
    log = owner.log
    desc = original
    spent = empty(original["grant"])
    prior = owner.find("release", parent.run_id, invocation=op, rank=rank)
    if prior:
        return prior["cid"], log.pull(prior["cid"])
    while True:
        cid = log.intent(parent.run_id, op, rank, desc)
        link = log.links[cid]
        if not link["seal"]:
            run = _birth(parent, op, desc, call, cid, gate)
            if run is WAIT:
                return WAIT
            try:
                result = await _drive_child(run, call)
            except CallbackHold:
                parent._barrier = "callback_recovery"
                return WAIT
            if (
                result is WAIT
                or result.requires_reconciliation
                or result.cleanup_status == CleanupStatus.UNCONFIRMED
            ):
                if run._barrier and run._barrier != "active":
                    parent._barrier = run._barrier
                return WAIT
            if _publish(run) is WAIT:
                return WAIT
        receipt = log.pull(cid)
        spent = change(spent, receipt["spent"])
        if not receipt["segment"]:
            owner.once(
                "release",
                parent.run_id,
                invocation=op,
                rank=rank,
                cid=cid,
                spent=spent,
                grant=original["grant"],
            )
            return cid, receipt
        handoff = owner.find("handoff", cid)
        arm = owner.find("arm", cid, request=handoff["request"])
        require(
            arm and arm["capture"] == receipt["body"] and arm["value_id"] == receipt["value_id"],
            "invalid typed continuation",
        )
        adoption = _adopt(parent, cid, desc, arm, receipt, spent)
        if adoption is WAIT:
            return WAIT
        require(
            adoption["capture"] == receipt["body"] and adoption["request"] == arm["request"],
            "contradictory export claim",
        )
        desc = dict(
            desc,
            definition=adoption["definition"],
            manifest=adoption["manifest"],
            capture=adoption["capture"],
            adoption=adoption["adoption"],
            predecessor=cid,
            port=adoption["port"],
            grant=change(original["grant"], spent, -1),
            segment=desc["segment"] + 1,
        )
        desc["native_manifest"] = _fingerprint(
            parent, call, desc, _definition(_target(call, desc, owner))
        )


async def _collect(parent, p, members, roster):
    owner = parent._family
    op = p.operation.operation_id
    rows = roster["members"]
    gate = None
    if type(p.action) is ParallelGroup:
        gate = owner.groups.setdefault(op, asyncio.Semaphore(roster["capacity"]))
    tasks = []

    async def work(rank):
        row = rows[rank]
        for predecessor in row["waits"]:
            if await tasks[predecessor] is WAIT:
                return WAIT
        if not owner.check(parent):
            raise OperationTimeout("ancestor stopped or expired")
        return await _member(parent, op, rank, row, members[rank].child, gate)

    try:
        for rank in range(len(members)):
            tasks.append(asyncio.create_task(work(rank), name=f"rw16:{op}:{rank}"))
        results = await asyncio.gather(*tasks)
    finally:
        for t in tasks:
            if not t.done():
                t.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
    if any(r is WAIT for r in results):
        parent._barrier = parent._barrier or "pending_subtree"
        return WAIT
    children = [c for c, r in results]
    require(len(set(children)) == len(rows), "aliased receipts")
    for rank, (cid, result) in enumerate(results):
        link = owner.log.links[cid]
        require(
            link["parent"] == parent.run_id
            and link["invocation"] == op
            and link["rank"] == rank
            and link["pulled"]
            and link["seal"] == result
            and not result["segment"],
            "foreign or provisional member receipt",
        )
    owner.once("join", parent.run_id, invocation=op, children=children)
    if any(result["outcome"] != Outcome.COMPLETED.value for cid, result in results):
        raise ValueError("unsuccessful managed member")
    cap = min(
        owner.limits.max_bytes,
        p.action.max_bytes,
        parent._descriptor["max_bytes"] if parent._descriptor else owner.limits.max_bytes,
    )
    old = owner.find("reduced", parent.run_id, invocation=op)
    if old:
        return _read(owner.log, p.action.output_type, old["body"], cap)
    # Prove the entire ordered vector is deliverable before decoding even
    # the first item. A recipient refusal is distinct from a missing body.
    for row, (_, result) in zip(rows, results, strict=True):
        require(
            owner.log.size(result["body"]) <= row["max_bytes"],
            "member delivery exceeds recipient limit",
        )
    values = tuple(
        _read(owner.log, m.child.output_type, result["body"], row["max_bytes"])
        for m, row, (_, result) in zip(members, rows, results, strict=True)
    )
    if type(p.action) is ParallelGroup:
        owner.once("reducing", parent.run_id, invocation=op)

        def reduce_values():
            value = p.action.validate_output(p.action.reducer(deepcopy(values)))
            return value, _capture(owner.log, p.action.output_type, value, cap)

        output, body = invoke_callback(
            parent,
            "reducer",
            None,
            digest(children),
            reduce_values,
            lambda ref: _read(owner.log, p.action.output_type, ref, cap),
        )
    else:
        output = p.action.validate_output(values[0])
        body = _capture(owner.log, p.action.output_type, output, cap)
    owner.once("reduced", parent.run_id, invocation=op, body=body)
    return output


async def invoke(parent, p, timeout):
    call = p.action
    owner = parent._family
    if parent._durable and (parent.run_id, p.operation.operation_id) in owner.log.clock_holds:
        # The native run may have no overall deadline. A finite invocation
        # remains bound to the original interval, even across a second takeover.
        parent._barrier = "invocation_clock_uncertain"
        return WAIT
    members = (
        tuple(_stable_member(m, parent, parent._node) for m in call.members)
        if type(call) is ParallelGroup
        else (Member(parent._node, call, Claims()),)
    )
    op = p.operation.operation_id
    entry = owner.find("entry", parent.run_id, operation=op)
    if entry is None:
        raise OperationTimeout("no invocation permission")
    expires = entry["window"]["expires"]
    if owner.uncertain(parent, expires):
        parent._barrier = "invocation_clock_uncertain"
        return WAIT
    remaining = min(parent._remaining(), expires - parent._clock())
    if remaining <= 0 or owner.find("interrupted", parent.run_id, invocation=op):
        owner.once("interrupted", parent.run_id, invocation=op)
        await owner.drain(parent)
        raise OperationTimeout("invocation expired")
    timer = asyncio.timeout(remaining)
    try:
        async with timer:
            roster = _roster(parent, p, members, timeout)
            return await _collect(parent, p, members, roster)
    except CallbackHold:
        parent._barrier = parent._barrier or "callback_recovery"
        return WAIT
    except TimeoutError as exc:
        if not timer.expired() and not isinstance(exc, OperationTimeout):
            raise
        owner.once("interrupted", parent.run_id, invocation=op)
        await owner.drain(parent)
        raise OperationTimeout("invocation timed out") from exc
    except (DurableRunError, asyncio.CancelledError):
        raise
    except Exception as exc:
        owner.log.note(
            "invocation_error",
            parent.run_id,
            dict(
                invocation=op,
                **(
                    exc.proof
                    if isinstance(exc, ManagedRefusal)
                    else dict(reason=type(exc).__name__)
                ),
            ),
        )
        if owner.find("roster", parent.run_id, invocation=op):
            owner.once("interrupted", parent.run_id, invocation=op)
            await owner.drain(parent)
        raise


def _stable_member(member, parent=None, site=None):
    # Membership is a genuine wrapper Run. Its active operation spans every
    # revision, approval, and pause in the member's adaptive interior.
    if type(member.child) is not Region:
        return member
    from .workflow import Workflow

    call = member.child
    inner = Region(
        call.target,
        call.registry,
        builder=call.builder,
        edits=call.edits,
        trigger=call.trigger,
        max_revisions=call.max_revisions,
        adoption=call.adoption,
        mandatory=call.mandatory,
        view=call.view,
        bindings=call.bindings,
        timeout=call.timeout,
        max_bytes=call.max_bytes,
    )
    recovery = "repeat"
    if parent is not None:
        recovery = (
            parent._definition.metadata[site].callback_recovery
            or parent._definition.callback_recovery
        )
    wrapper = (
        Workflow(
            "member." + member.key,
            input_type=call.input_type,
            output_type=call.output_type,
            callback_recovery=recovery,
        )
        .add("region", inner, initial=True)
        .add_terminal("done")
        .connect("region", "done")
    )
    return Member(
        member.key,
        Subworkflow(
            wrapper,
            grant=call.grant,
            policy=call.policy,
            timeout=call.timeout,
            bindings=call.bindings,
            max_bytes=call.max_bytes,
            view=call.view,
        ),
        member.claims,
        member.grant,
        member.input_map,
    )

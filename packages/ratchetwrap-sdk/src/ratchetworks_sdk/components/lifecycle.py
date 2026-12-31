"""Factory deployment, declared consent and explicit Run ownership.

Only the public Runtime creates and owns executions. This module has no driver,
timer, durable cache, implicit permissions, automatic choice or background task.
"""
from __future__ import annotations

import asyncio
from dataclasses import dataclass, field, replace
from typing import TYPE_CHECKING, Any

import ratchetworks as rw

if TYPE_CHECKING:
    from ..kernel import Blueprint, Built, Fragment

__all__ = ["Factory", "ApprovalGate", "ConsentPath", "AgentTurn", "SessionScope",
           "RunView", "Recover", "submit_decision"]

_INHERIT = object()


def ApprovalGate(name: str, *, subject=None, label="owner", timeout=_INHERIT, **options) -> Fragment:
    """Exactly one procedural Gate. Omitting subject preserves the native typed slot."""
    from ..kernel import Native

    explicit = {} if timeout is _INHERIT else {"timeout": timeout}
    return Native(name, rw.Gate(subject=subject, label=label, **explicit),
                  timeout_origin="explicit" if explicit else "omitted", **options)


def ConsentPath(gate: Fragment, approved: Fragment, *, rejected: Fragment | None = None,
                terminal: str | None = None) -> Fragment:
    """Route a Gate to a success branch and optionally an authored rejection branch.

    No invented join action. Rejected flow has its own exit which stays separate
    until deliberately attached by the author. Unhandled rejection uses Core.
    """
    from ..kernel import Graph

    # An exit alias by itself is no evidence that consent was requested.
    origin, event = gate.exits.get("approved", (None, None))
    if (event != "approved" or
            not any(n.name == origin and type(n.action) is rw.Gate for n in gate.nodes) or
            ("rejected" in gate.exits and gate.exits["rejected"] != (origin, "rejected"))):
        raise ValueError("ConsentPath requires native approved/rejected events on the same Gate")
    if rejected is None:
        gate = replace(gate, exits={k: v for k, v in gate.exits.items() if k != "rejected"})
    if "approved" not in gate.exits or (rejected is not None and "rejected" not in gate.exits):
        raise ValueError("expected explicit Gate exit names")
    g = Graph().add(gate, initial=True).add(approved)
    start, event = gate.exits["approved"]
    g.link(start, approved.entry, on=event)
    exits = dict(approved.exits)
    if rejected is not None:
        if "rejected" in exits or set(rejected.exits) != {"next"}:
            raise ValueError("rejection needs one next exit and its own outward label")
        start, event = gate.exits["rejected"]
        g.add(rejected).link(start, rejected.entry, on=event)
        exits["rejected"] = rejected.exits["next"]
    if terminal is not None:
        if set(approved.exits) != {"next"}:
            raise ValueError("only close a single success exit and optional explicit declined route")
        g.terminal(terminal)
        for src, event in exits.values():
            g.link(src, terminal, on=event)
        return g.fragment()
    return g.fragment(exits=exits)


def AgentTurn(name: str, binding: str, prompt, input_type=None, output_type=str,
              *, timeout=_INHERIT, session=None, last_use=False, **options) -> Fragment:
    """One native Agent. Profile, credentials and permissions belong to the deployment."""
    from ..kernel import Native

    explicit = {} if timeout is _INHERIT else {"timeout": timeout}
    action = rw.Agent(binding, prompt, input_type, output_type,
                      session=session, last_use=last_use, **explicit)
    return Native(name, action, timeout_origin="explicit" if explicit else "omitted", **options)


@dataclass(frozen=True)
class SessionScope:
    """A local retained key declaration. Actual incarnation and custody belong to Core."""
    binding: str
    key: str

    def __post_init__(self):
        if not all(type(s) is str and s.strip() for s in (self.binding, self.key)):
            raise ValueError("explicit retained binding and key required")

    def turn(self, name: str, prompt, input_type=None, output_type=str, *,
             last_use: bool, **options) -> Fragment:
        return AgentTurn(name, self.binding, prompt, input_type, output_type,
                         session=self.key, last_use=last_use, **options)

    def retire(self, name: str, *, value_type=None, timeout=_INHERIT, **options) -> Fragment:
        """A separate managed operation. Never injected into bypasses, holds or waits."""
        from ..kernel import Native

        explicit = {} if timeout is _INHERIT else {"timeout": timeout}
        action = rw.RetireSession(self.binding, self.key, value_type=value_type, **explicit)
        return Native(name, action, timeout_origin="explicit" if explicit else "omitted", **options)

    def plan(self, fragment: Fragment):
        """Conservative declared path analysis, with no guard or policy evaluation.

        A missing edge is a native outcome, never a synthetic retirement. This
        report concerns paths through authored exits. Even a reported retirement
        can fail authorization, entry or confirmation at run time.
        """
        from ..kernel import Fragment

        if not isinstance(fragment, Fragment):
            raise TypeError("SessionScope.plan requires an inspectable Fragment")
        nodes = {n.name:n.action for n in fragment.nodes}
        visited, uses, exits, crossings = set(), [], set(), set()
        queue = [(fragment.entry,False)]
        while queue:
            node, live = queue.pop()
            if (node,live) in visited:
                continue
            visited.add((node,live))
            action = nodes.get(node)
            # Core permits Agent and Gate subclasses at static workflow sites.
            # Managed kinds remain closed. This is not a registry admission rule.
            if live and (isinstance(action, rw.Gate)
                         or type(action) in (rw.Subworkflow, rw.ParallelGroup, rw.Region)):
                crossings.add(node)
            if isinstance(action, rw.Agent) and (action.binding,action.session)==(self.binding,self.key):
                intent = "last_use" if action.last_use else "retain"
            elif type(action) is rw.RetireSession and action.key==(self.binding,self.key):
                intent = "retire"
            else:
                intent = None
            if intent:
                uses.append(dict(node=node,intent=intent,possibly_open_on_entry=live))
            destinations = [(e.on,e.target) for e in fragment.links if e.source==node]
            destinations += [(event,None) for source,event in fragment.exits.values() if source==node]
            if live and not destinations:
                exits.add((node,None))
            for event,target in destinations:
                possible = live
                if intent == "retain":
                    possible = live or event != "not_entered"
                elif intent in ("retire","last_use") and event=="succeeded":
                    possible = False
                if target is None:
                    if possible:
                        exits.add((node,event))
                else:
                    queue.append((target,possible))
        return dict(binding=self.binding,key=self.key,uses=uses,
                    potential_open_exits=[dict(node=n,event=e) for n,e in sorted(exits,key=str)],
                    potential_crossings=sorted(crossings),
                    pending=["actual entry","native ownership","release confirmation"])

    def check(self, runtime: rw.Runtime):
        profile = runtime.agent_bindings.get(self.binding)
        if not isinstance(profile, rw.AgentProfile) or not profile.trusted_local or profile.session_scope != "run":
            raise ValueError("missing retained session profile")
        return profile


def submit_decision(run: rw.Run, request: rw.ApprovalRequest, *, approve: bool, source: str) -> None:
    """Submit the exact captured native request, without driving any continuation."""
    if (type(request) is not rw.ApprovalRequest or type(approve) is not bool
            or type(source) is not str or source not in ("manual", "automatic")):
        raise ValueError("native request, explicit boolean and manual or automatic provenance required")
    # Native approve/reject verifies the actual, potentially typed, subject.
    decision = (request.approve if approve else request.reject)(source=source)
    matches = [q for q in run.requests if q.run_id == request.run_id and q.request_id == request.request_id]
    if len(matches) != 1:
        raise ValueError("request no longer pending on this owner")
    # Core decisions intentionally omit some display/timer fields. Never accept
    # changed metadata from a view as if the owner reviewed the original.
    live = matches[0]
    fields = ("operation_id", "subject_digest", "ordered_digest", "node", "purpose",
              "required_by", "expires_at")
    if any(type(getattr(live, k)) is not type(getattr(request, k))
           or getattr(live, k) != getattr(request, k) for k in fields):
        raise ValueError("request metadata differs from native pending request")
    run.decide(decision)


@dataclass(frozen=True)
class Recover:
    """Access one root or linked child's original public recovery service."""
    owner: rw.Run = field(repr=False)
    child_id: str | None = None

    @property
    def service(self):
        return self.owner.recovery if self.child_id is None else self.owner.child_recovery(self.child_id)

    def inspect(self):
        s = self.service
        return dict(run_id=self.owner.run_id if self.child_id is None else self.child_id,
                    revision=s.revision, remaining=s.remaining, cases=s.cases(),
                    open_cases=s.open_cases(), allowed=s.allowed())

    def choose(self, choice: rw.Choice):
        """Core revalidates identity, authority and the time-sensitive offered act."""
        return self.service.choose(choice)

    def resolve_yield(self, evidence: rw.CaseEvidence):
        """Late evidence for a carried scheduled case never supplies result credit."""
        return self.service.resolve_yield(evidence)

    def receipt(self, identity):
        return self.service.receipt(identity)

    def reconcile(self, evidence: rw.Reconciliation):
        if self.child_id is not None:
            return self.owner.reconcile_child(self.child_id, evidence)
        return self.owner.reconcile(evidence)


@dataclass(frozen=True)
class RunView:
    """Local projections read afresh. Native payload-bearing access stays explicit."""
    owner: rw.Run = field(repr=False)

    @property
    def requests(self):
        return self.owner.requests

    def recovery(self, child_id=None):
        return Recover(self.owner, child_id)

    def snapshot(self):
        r = self.owner
        s = r.status
        t = s.result
        return {
            "run": r.run_id, "revision": s.revision, "state": s.state.value,
            "phase": s.phase, "operation": s.operation_id, "expired": s.expired,
            "holds": list(s.holds), "managed_holds": list(r.managed_holds),
            "requests": [{key: getattr(req, key) for key in (
                "run_id", "operation_id", "request_id", "node", "purpose", "required_by",
                "subject_digest", "ordered_digest", "expires_at")} for req in r.requests],
            "committed_value_id": r.application_state.value_id,
            "budget": r.budget, "family_budget": r.family_budget,
            "outcome": t.outcome.value if t is not None else None,
            "cleanup": t.cleanup_status.value if t is not None else None,
            "requires_reconciliation": t.requires_reconciliation if t is not None else None,
            "settlements": None if t is None else [
                {k: item.model_dump(mode="json")[k] for k in
                 ("operation_id", "status", "effect_status", "requires_reconciliation")}
                for item in t.settlements],
            "evidence_refs": list(s.evidence_refs),
        }

    def members(self, *, offset=0, limit=64):
        return self.owner.hierarchy(offset=offset, limit=limit)

    def operations(self):
        """Ordered native operation and consent facts, without subject or prompt."""
        result = {}
        for event in self.owner.events:
            op = event.operation_id
            if op is None:
                continue
            row = result.setdefault(op,dict(run=self.owner.run_id,operation=op,
                                            node=None,charges=None,observations=[]))
            if event.kind == "operation.prepared":
                row["node"] = event.data.get("node")
            elif event.kind == "operation.dispatched":
                row["charges"] = list(event.data["charges"])
            if event.kind.startswith(("approval.", "operation.", "acp.")):
                allowed = ("request_id", "required_by", "purpose", "source", "approved",
                           "disposition", "status", "effect_status", "requires_reconciliation",
                           "incarnation_id", "confirmed", "mode", "binding", "session_key")
                details = {k:event.data[k] for k in allowed if k in event.data
                           and type(event.data[k]) in (bool,str,int,type(None))}
                row["observations"].append(dict(sequence=event.sequence,kind=event.kind,**details))
        return tuple(result.values())

    def trace(self):
        """No subject, executable, prompt, output, external path or callback evaluation."""
        return tuple({"sequence": e.sequence, "kind": e.kind, "operation": e.operation_id}
                     for e in self.owner.events)


def _parts(rt):
    # Pin the reviewed Runtime's public construction settings by reference.
    # The owner still attests to code, mutable external state and native deployment revision.
    return (rt.policy, rt.budget, rt.max_steps, rt.scope, rt.run_preferences,
            rt.recovery_chooser, rt.retain_across_waits, rt.store, rt.clock,
            rt.deployment_revision, rt.agent_bindings, rt.composition,
            rt.unresolved_effects, rt.policy_view)


class _ReviewedLocal(str):
    """Internal binding record for the restricted in-process API only.

    Keep the public Factory constructor and ordinary reviewed identity strings intact.
    Copying the dataclass does not erase the review or authorize another runtime.
    """
    __slots__ = ("declaration", "runtime", "build", "expected")

    def __new__(cls, declaration, runtime, product):
        declaration.verify(product)
        obj = super().__new__(cls, product.identity)
        for key, value in zip(cls.__slots__, (declaration, runtime, product, _parts(runtime)), strict=True):
            object.__setattr__(obj, key, value)
        return obj

    def __setattr__(self, name, value):
        raise AttributeError("immutable local review")

    def check(self, runtime, build):
        if (runtime is not self.runtime or build is not self.build or
                any(a is not b for a,b in zip(self.expected, _parts(runtime), strict=True))):
            raise ValueError("review applies only to the original build and deployment")
        self.declaration.verify(build)


@dataclass(frozen=True)
class Factory:
    """An explicit trusted binding. Pass the reviewed product identity at authorization."""
    product: Built
    runtime: rw.Runtime = field(repr=False)
    reviewed: str = field(kw_only=True)
    _pins: tuple = field(init=False, repr=False)

    def __post_init__(self):
        from ..kernel import Built

        if type(self.product) is not Built or type(self.runtime) is not rw.Runtime:
            raise TypeError("use a Built and a native Runtime, or drive native objects directly")
        if type(self.reviewed) not in (str, _ReviewedLocal) or self.reviewed != self.product.identity:
            raise ValueError("different product requires deliberate deployment review")
        if (self.runtime.store is not None) != self.product.durable:
            raise ValueError("build for this deployment's durability")
        if self.product.durable and not self.runtime.deployment_revision:
            raise ValueError("durable deployment requires an explicit native revision")
        if type(self.reviewed) is _ReviewedLocal:
            self.reviewed.check(self.runtime,self.product)
        object.__setattr__(self, "_pins", _parts(self.runtime))

    @classmethod
    def bind(cls, blueprint: Blueprint, runtime: rw.Runtime, *, reviewed: str) -> Factory:
        return cls(blueprint.build(durable=runtime.store is not None), runtime, reviewed=reviewed)

    def _check(self):
        if any(a is not b for a, b in zip(self._pins, _parts(self.runtime), strict=True)):
            raise ValueError("deployment changed after binding")
        if type(self.reviewed) is _ReviewedLocal:
            self.reviewed.check(self.runtime,self.product)

    def describe(self):
        self._check()
        r = self.runtime
        policy = r.policy
        return dict(product=self.product.describe(), reviewed=str(self.reviewed),
                    deployment_revision=r.deployment_revision, durable=r.store is not None,
                    policy_revision=policy.revision if type(policy) is rw.Policy else None,
                    policy_present=policy is not None, scope_present=r.scope is not None,
                    composition_present=r.composition is not None,
                    retained_across_waits=r.retain_across_waits,
                    agent_scopes={k: v.session_scope for k, v in r.agent_bindings.items()
                                  if type(v) is rw.AgentProfile},
                    policy_view=r.policy_view, unresolved_effects=r.unresolved_effects)

    def family(self, root, *, products=()):
        """Read occurrence paths from this binding's stable durable history."""
        self._check()
        return self.product.family(self.runtime.store, root, products=products,
                                   deployment_revision=self.runtime.deployment_revision)

    def managed(self):
        """Use discrete durable owner operations with explicit continuation."""
        from .managed import Managed
        return Managed(self)

    def inspect(self, run_id: str):
        """Native cold projection. A family root's own request is not the child set."""
        self._check()
        if self.runtime.store is None:
            raise ValueError("cold inspection requires durable storage")
        return self.runtime.store.inspect(run_id)

    def audit(self, run_id: str):
        """Check a quiet durable prefix, including the native linked-family audit.

        Reading protected history requires owner trust. Never export full
        checkpoint bodies or claim the current binding owns older releases.
        """
        start = self.inspect(run_id)
        if start.get("format_supported") is False:
            raise ValueError("cannot attest unknown history format")
        store = self.runtime.store
        family = start.get("family")
        linked = None if family is None else store.audit_family(family["root"])
        last, declaration = -1, None
        while last < start["revision"]:
            page = store.history(run_id,after=last)
            if not page:
                raise ValueError("missing checkpoint history")
            for revision, body in page:
                if revision!=last+1 or revision>start["revision"] or body["run_id"]!=run_id:
                    raise ValueError("unstable or noncontiguous history")
                if revision==0:
                    contract = body["definition"]
                    declaration = (contract["workflow_revision"],contract["deployment"])
                last = revision
        if self.inspect(run_id)!=start:
            raise ValueError("history changed during audit")
        return dict(run=run_id, through=last, family_revision=linked["revision"] if linked else None,
                    recorded_product=declaration[0], recorded_deployment=declaration[1],
                    matches_binding=(not self.product.describe()["opaque"] and
                                     declaration==(self.product.identity,self.runtime.deployment_revision)))

    def diff(self, proposed: Built):
        return self.product.diff(proposed)

    def start(self, inputs: Any = None) -> rw.Run:
        self._check()
        return self.runtime.start(self.product.native(), inputs)

    def open(self, run_id: str) -> rw.Run:
        self._check()
        return self.runtime.resume(run_id, self.product.native())

    def _simple(self):
        self._check()
        r = self.runtime
        p = r.policy
        if (not self.product.simple or r.store is not None or r.scope is not None
                or r.composition is not None or r.agent_bindings or r.retain_across_waits
                or r.recovery_chooser is not None or r.run_preferences is not None
                or (p is not None and (type(p) is not rw.Policy or p.approvals
                    or any(rule.disposition == "approval" for rule in p.rules)))):
            raise ValueError("not a terminal-only local deployment, use async with start()")

    async def finish(self, inputs: Any = None) -> rw.RunResult:
        """The native terminal driver, only for a certified simple profile."""
        self._simple()
        return await self.runtime.run(self.product.native(), inputs)

    def run(self, inputs: Any = None) -> rw.RunResult:
        try:
            asyncio.get_running_loop()
        except RuntimeError:
            return asyncio.run(self.finish(inputs))
        raise RuntimeError("active event loop, use await finish() or async with start()")

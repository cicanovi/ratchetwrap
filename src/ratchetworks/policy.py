"""Trusted Python authorization over detached operation metadata."""
from dataclasses import dataclass, field, replace
from contextvars import ContextVar
from collections.abc import Callable, Mapping
from types import MappingProxyType
from .budget import positive_seconds


_witness = ContextVar("policy_witness", default=None)


def selector(value):
    if not isinstance(value, str):
        raise ValueError("selector must be text")
    prefix, sep, name = value.partition(":")
    if not sep or prefix not in {"node", "action", "effect"} or not name.strip():
        raise ValueError("use node:, action:, or effect: selectors")
    return prefix, name


def matches(sel, op):
    prefix, name = selector(sel)
    return (name in op.effects if prefix == "effect" else
            name == getattr(op, prefix))


@dataclass(frozen=True, slots=True)
class Rule:
    selector: str
    disposition: str
    when: Callable | None = None
    requirement: str | None = None
    approval_timeout: float | None = None
    refusal_scope: str = "global"

    def __post_init__(self):
        selector(self.selector)
        if self.disposition not in {"permit", "prohibit", "approval"}:
            raise ValueError("invalid disposition")
        if self.refusal_scope not in ("global", "local") or (self.refusal_scope == "local" and self.disposition != "prohibit"):
            raise ValueError("local refusal must be declared on a prohibition")
        if self.when is not None and not callable(self.when):
            raise ValueError("predicate must be callable")
        if self.disposition == "approval" and (
            not isinstance(self.requirement, str) or not self.requirement.strip()
        ):
            raise ValueError("approval requires an identifier")
        if self.approval_timeout is not None:
            if self.disposition != "approval":
                raise ValueError("only approval rules can cap approval lifetime")
            object.__setattr__(self, "approval_timeout", positive_seconds(self.approval_timeout))


@dataclass(frozen=True, slots=True)
class PolicyDecision:
    allowed: bool
    reason: str
    approval_required: str | None = None
    rule_ids: tuple[str, ...] = ()
    approval_timeout: float | None = None
    refusal_scope: str = "global"


@dataclass(frozen=True, slots=True)
class Policy:
    revision: str = "policy-v1"
    permits: frozenset[str] = frozenset()
    prohibits: frozenset[str] = frozenset()
    approvals: Mapping[str, str] = field(default_factory=dict)
    rules: tuple[Rule, ...] = ()
    approval_timeout: float = 300.0

    def __post_init__(self):
        if not isinstance(self.revision, str) or not self.revision.strip():
            raise ValueError("policy revision required")
        object.__setattr__(self, "approval_timeout", positive_seconds(self.approval_timeout))
        for name in ("permits", "prohibits"):
            vals = getattr(self, name)
            if isinstance(vals, str):
                raise ValueError("selectors must be a collection")
            vals = frozenset(vals)
            for v in vals:
                selector(v)
            object.__setattr__(self, name, vals)
        approvals = dict(self.approvals)
        for sel, req in approvals.items():
            Rule(sel, "approval", requirement=req)
        object.__setattr__(self, "approvals", MappingProxyType(approvals))
        rules = tuple(self.rules)
        if any(not isinstance(r, Rule) for r in rules):
            raise ValueError("expected Rule")
        object.__setattr__(self, "rules", rules)

    def evaluate(self, op, control):
        from copy import deepcopy
        rules = [Rule(s, "permit") for s in sorted(self.permits)]
        rules += [Rule(s, "prohibit") for s in sorted(self.prohibits)]
        rules += [Rule(s, "approval", requirement=r)
                  for s, r in sorted(self.approvals.items())]
        rules += list(self.rules)
        active = []
        for i, rule in enumerate(rules):
            if not matches(rule.selector, op):
                continue
            if rule.when is not None:
                answer = rule.when(deepcopy(op), deepcopy(control))
                if type(answer) is not bool:
                    raise ValueError("policy predicate must return bool")
                if not answer:
                    continue
            active.append((str(i), rule))
        ids = tuple(i for i, _ in active)
        capture = _witness.get()
        if capture is not None and capture[0] is self:
            capture[1].append(ids)
        denied = [r for _, r in active if r.disposition == "prohibit"]
        grants = [selector(r.selector) for _, r in active if r.disposition == "permit"]
        whole = any(p in {"node", "action"} for p, _ in grants)
        covered = {n for p, n in grants if p == "effect"}
        permitted = whole or bool(op.effects and op.effects <= covered)
        if denied:
            local = (permitted and op.kind == "schedule" and op.work_order is not None
                     and all(r.refusal_scope == "local" for r in denied))
            return PolicyDecision(False, "policy_denied", rule_ids=ids, refusal_scope="local" if local else "global")
        if not permitted:
            return PolicyDecision(False, "policy_denied", rule_ids=ids)
        needs = {r.requirement for _, r in active if r.disposition == "approval"}
        if len(needs) > 1 or (needs and op.kind == "gate"):
            raise ValueError("ambiguous or unsupported approval requirement")
        caps = [r.approval_timeout for _, r in active if r.disposition == "approval"
                and r.approval_timeout is not None]
        timeout = min([self.approval_timeout, *caps]) if needs else None
        return PolicyDecision(True, "permitted", next(iter(needs), None), ids, timeout)


def evaluated(policy, operation, control, *, layered=False):
    """Observe custom decisions without ever running a predicate twice.

    A custom authority with declarations must preserve the mandatory
    unconditional matches. Conditional declarations require evidence of
    the base evaluator's one pass. No configured predicate can be skipped
    to evade its approval limit.
    """
    if type(policy).evaluate is Policy.evaluate:
        return policy.evaluate(operation, control)
    observed = []
    token = _witness.set((policy, observed))
    try:
        decision = policy.evaluate(operation, control)
    finally:
        _witness.reset(token)
    if not isinstance(decision, PolicyDecision) or type(decision.allowed) is not bool:
        raise ValueError("invalid approval decision")
    if decision.approval_timeout is not None:
        positive_seconds(decision.approval_timeout)
    # A global refusal grants nothing. Local refusal, however, authorizes
    # another proposal and needs actual coverage and local-only vetoes.
    if not decision.allowed and decision.refusal_scope == "global":
        return decision
    rules = [Rule(s, "permit") for s in sorted(policy.permits)]
    rules += [Rule(s, "prohibit") for s in sorted(policy.prohibits)]
    rules += [Rule(s, "approval", requirement=r) for s, r in sorted(policy.approvals.items())]
    rules += list(policy.rules)
    matching = {str(i): r for i, r in enumerate(rules) if matches(r.selector, operation)}
    if any(r.when is not None for r in matching.values()):
        if len(observed) != 1:
            raise ValueError("active rule evidence unavailable")
        ids = observed[0]
    else:
        ids = tuple(matching)
    if decision.rule_ids and decision.rule_ids != ids:
        raise ValueError("custom rule evidence mismatch")
    vetoes = [matching[i] for i in ids if matching[i].disposition == "prohibit"]
    if not decision.allowed:
        if (decision.refusal_scope != "local" or decision.reason != "policy_denied"
                or operation.kind != "schedule" or operation.work_order is None
                or not any(matching[i].disposition == "permit" for i in ids)
                or not vetoes or any(rule.refusal_scope != "local" for rule in vetoes)):
            raise ValueError("unsubstantiated local policy refusal")
        return replace(decision, rule_ids=ids)
    if vetoes:
        raise ValueError("custom decision contradicts prohibition")
    if any(matching[i].disposition == "approval" and
           matching[i].requirement != decision.approval_required for i in ids):
        raise ValueError("custom decision bypasses approval requirement")
    if decision.approval_required is not None and (
            operation.kind == "gate" or type(decision.approval_required) is not str
            or not decision.approval_required.strip()):
        raise ValueError("invalid custom approval requirement")
    # The declaring layer owns its rule indices. A custom decision may
    # shorten this interval, but never remove a matched approval ceiling.
    # A missing custom interval must reach the historical standalone
    # resolver unchanged. Its 300 s fallback differs from a scoped grant.
    if decision.approval_required is not None and (layered or decision.approval_timeout is not None):
        caps = [positive_seconds(policy.approval_timeout)]
        caps.extend(positive_seconds(matching[k].approval_timeout) for k in ids
                    if matching[k].approval_timeout is not None)
        if decision.approval_timeout is not None:
            caps.append(positive_seconds(decision.approval_timeout))
        decision = replace(decision, approval_timeout=min(caps))
    return replace(decision, rule_ids=ids)

"""Immutable author contracts for managed work. No executor lives in an action."""

from dataclasses import dataclass, asdict, fields
from typing import Any
import inspect
from hashlib import sha256

from .budget import Budget, count, positive_seconds
from .policy import Policy
from .nodes.function import Function
from .nodes.agent import Agent, prompt_identity
from .nodes.schedule import Schedule
from ._codec import ordered_bytes, schema_shape
from .exceptions import DefinitionError


def require(condition, message):
    if not condition:
        raise DefinitionError(message)


def _name(s):
    require(
        type(s) is str
        and bool(s.strip())
        and s == s.strip()
        and "*" not in s
        and len(s.encode()) <= 256,
        "expected bounded exact identity",
    )
    return s


def _callback(fn, *, executor=False):
    if fn is None:
        return None
    require(
        callable(fn) and (executor or not inspect.iscoroutinefunction(fn)),
        "expected trusted synchronous callback",
    )
    return [
        getattr(fn, "__module__", type(fn).__module__),
        getattr(fn, "__qualname__", type(fn).__qualname__),
    ]


def _named(x):
    if x is None or type(x) in (bool, int, str, float):
        return x
    if isinstance(x, (set, frozenset)):
        return sorted(_named(i) for i in x)
    if isinstance(x, (list, tuple)):
        return [_named(i) for i in x]
    if hasattr(x, "items"):
        return {k: _named(v) for k, v in x.items()}
    if hasattr(x, "__dataclass_fields__") and not isinstance(x, type):
        return {f.name: _named(getattr(x, f.name)) for f in fields(x) if not f.name.startswith("_")}
    if hasattr(x, "value"):
        return _named(x.value)
    return _callback(x)


def policy_data(p):
    if p is None:
        return None
    require(isinstance(p, Policy), "narrowing requires Policy")
    return dict(
        kind=_callback(type(p)),
        revision=p.revision,
        permits=sorted(p.permits),
        prohibits=sorted(p.prohibits),
        approvals=dict(p.approvals),
        rules=_named(p.rules),
        approval_timeout=p.approval_timeout,
    )


def definition_data(d):
    """Ordered declaration. Deployment revision independently pins callback behavior."""
    nodes = []
    for name, a in d.actions.items():
        s = d.metadata[name]
        attrs = dict(
            node=name,
            kind=type(a).__name__,
            spec={
                f.name: (
                    schema_shape(s.mapped_type)
                    if f.name == "mapped_type"
                    else _named(getattr(s, f.name))
                )
                for f in fields(s)
            },
            explicit_timeout=getattr(a, "_explicit_timeout", False),
            timeout=getattr(a, "timeout", None),
        )
        if isinstance(a, Function):
            attrs.update(
                input=schema_shape(a.input_type),
                output=schema_shape(a.output_type),
                fn=_callback(a.fn, executor=True),
                configured=a._configuration is not None,
                configuration=a.configuration,
            )
        elif isinstance(a, Schedule):
            attrs.update(
                plan=a.plan.as_data(),
                routes=list(a.routes),
                grant=a.selection_grant,
                scope=list(a.scope),
                decision_sources=list(a.decision_sources),
                rich_decisions=a.rich_decisions,
                refusal_limit=a.refusal_limit,
                configuration=a.configuration,
                callbacks=[_callback(f) for f in (a.selector, a.settle, a.completion, a.facts)],
                schedule_binding=dict(
                    version=2,
                    limits=asdict(a.limits),
                    grant_supervision=a.grant_supervision,
                    allow_exact_history=a.allow_exact_history,
                ),
            )
        elif isinstance(a, Agent):
            attrs.update(
                binding=a.binding,
                prompt=_named(a.prompt) if callable(a.prompt) else prompt_identity(a.prompt),
                session=a.session,
                input=schema_shape(a.input_type),
                output=schema_shape(a.output_type),
            )
            if a.last_use:
                attrs["last_use"] = True
        else:
            attrs["control"] = _named(a)
        nodes.append(attrs)
    return dict(
        name=d.name,
        revision=d.revision,
        initial=d.initial,
        nodes=nodes,
        edges=[
            [e.source, e.event, e.target, _callback(e.guard), e.callback_recovery] for e in d.edges
        ],
        terminals=[[k, v.value] for k, v in d.terminals.items()],
        interface=[schema_shape(t) for t in (d.input_type, d.output_type, d.state_type)],
        recovery=d.callback_recovery,
        preferences=_named(d.preferences),
    )


def identity(d):
    return sha256(ordered_bytes(definition_data(d))).hexdigest()


@dataclass(frozen=True, slots=True)
class Composition:
    """Deployment ceilings. Smaller group limits apply within these ceilings."""

    capacity: int = 8
    max_depth: int = 12
    max_members: int = 64
    max_proposals: int = 64
    max_bytes: int = 4_194_304
    max_invocations: int = 4096

    resident_capacity: int = 64
    adoption_seconds: float = 300.0
    adoption_cap: float | None = None

    def __post_init__(self):
        limits = asdict(self)
        positive_seconds(limits.pop("adoption_seconds"))
        if limits.pop("adoption_cap") is not None:
            positive_seconds(self.adoption_cap)
        for n in limits.values():
            require(count(n) > 0, "composition bounds must be positive")
        require(self.max_depth <= 64, "excessive expansion depth")


@dataclass(frozen=True, slots=True)
class Claims:
    """Closed logical coordinates. Include effects, bindings and external resources."""

    reads: tuple[str, ...] = ()
    writes: tuple[str, ...] = ()
    aliases: tuple[tuple[str, str], ...] = ()

    def __post_init__(self):
        for group in (self.reads, self.writes):
            require(type(group) is tuple and len(set(group)) == len(group), "invalid claim set")
            for key in group:
                _name(key)
        require(
            not set(self.reads) & set(self.writes) and type(self.aliases) is tuple,
            "ambiguous claim",
        )
        for pair in self.aliases:
            require(type(pair) is tuple and len(pair) == 2, "invalid alias pair")
            for key in pair:
                _name(key)


def _never(value, configuration):
    raise RuntimeError("a composite requires a managed Run")


def _initialize(action, input_type, output_type, timeout, config, **values):
    for k, v in values.items():
        object.__setattr__(action, k, v)
    if "grant" in values:
        require(
            values["grant"] is None or type(values["grant"]) is Budget, "expected finite Budget"
        )
    Function.__init__(
        action,
        _never,
        input_type,
        output_type,
        timeout,
        ordered_bytes(dict(config, kind=type(action).__name__)),
    )


class _Managed(Function):
    __slots__ = ()
    _managed = True


@dataclass(frozen=True, slots=True, init=False, repr=False)
class Subworkflow(_Managed):
    """One fixed or late-resolved child. Freezes an authored Workflow at construction."""

    target: Any
    grant: Budget | None
    policy: Policy | None
    registry: Any
    builder: Any
    view: str
    bindings: Any
    max_bytes: int

    def __init__(
        self,
        workflow,
        *,
        grant=None,
        policy=None,
        timeout=1800,
        view="family",
        bindings=None,
        max_bytes=4_194_304,
    ):
        from .workflow import Definition, Workflow
        from .topology import Resolved

        target = workflow.freeze() if isinstance(workflow, Workflow) else workflow
        require(isinstance(target, (Definition, Resolved)), "expected workflow or resolved graph")
        d = target.definition if isinstance(target, Resolved) else target
        self._init(
            target,
            None,
            None,
            d.input_type,
            d.output_type,
            grant,
            policy,
            timeout,
            view,
            bindings,
            max_bytes,
        )

    @classmethod
    def generated(
        cls,
        registry,
        builder,
        input_type,
        output_type,
        *,
        grant=None,
        policy=None,
        timeout=1800,
        view="family",
        bindings=None,
        max_bytes=4_194_304,
    ):
        from .topology import GraphSpec, Registry

        require(
            type(registry) is Registry and (type(builder) is GraphSpec or callable(builder)),
            "generated child requires a registered vocabulary and a builder or GraphSpec",
        )
        item = object.__new__(cls)
        item._init(
            None,
            registry,
            builder,
            input_type,
            output_type,
            grant,
            policy,
            timeout,
            view,
            bindings,
            max_bytes,
        )
        return item

    def _init(
        self, target, registry, builder, inp, out, grant, policy, timeout, view, bindings, limit
    ):
        require(
            view in ("family", "local", "snapshot") and count(limit) > 0,
            "invalid delegated view or limit",
        )
        allowed = None if bindings is None else tuple(sorted({_name(k) for k in bindings}))
        key = (
            None
            if target is None
            else (target.digest if hasattr(target, "digest") else identity(target))
        )
        from .topology import GraphSpec

        cfg = dict(
            definition=key,
            grant=_named(grant),
            policy=policy_data(policy),
            view=view,
            bindings=_named(allowed),
            max_bytes=limit,
            registry=getattr(registry, "revision", None),
            builder=(
                sha256(builder.payload).hexdigest()
                if isinstance(builder, GraphSpec)
                else _callback(builder)
            ),
        )
        _initialize(
            self,
            inp,
            out,
            timeout,
            cfg,
            target=target,
            grant=grant,
            policy=policy,
            registry=registry,
            builder=builder,
            view=view,
            bindings=allowed,
            max_bytes=limit,
        )


@dataclass(frozen=True, slots=True, init=False, repr=False)
class Region(_Managed):
    """Stable invocation with replaceable child activations. No live mutation."""

    target: Any
    registry: Any
    builder: Any
    edits: Any
    trigger: Any
    adoption: str
    max_revisions: int
    grant: Budget | None
    policy: Policy | None
    max_bytes: int
    view: str
    bindings: Any
    mandatory: bool

    def __init__(
        self,
        initial,
        registry,
        *,
        builder,
        edits,
        trigger=None,
        adoption="automatic",
        max_revisions=8,
        grant=None,
        policy=None,
        timeout=1800,
        max_bytes=4_194_304,
        view="family",
        bindings=None,
        mandatory=False,
    ):
        from .topology import Resolved, EditPolicy, Registry

        require(type(initial) is Resolved and type(edits) is EditPolicy, "invalid region contract")
        require(
            adoption in ("automatic", "approval", "prohibited") and type(mandatory) is bool,
            "invalid adoption policy",
        )
        require(
            count(max_revisions) > 0
            and count(max_bytes) > 0
            and view in ("local", "family", "snapshot"),
            "invalid region allowance",
        )
        d = initial.definition
        data = edits.validate(initial)
        require(
            not mandatory
            or (
                edits.mode != "frozen"
                and adoption != "prohibited"
                and max_revisions > 1
                and (data["arrivals"] or data["terminal_exports"])
            ),
            "mandatory adaptation needs an eligible boundary and successor allowance",
        )
        require(
            type(registry) is Registry
            and data["registry"] == registry.revision
            and data["deployment"] == registry.deployment,
            "region registry mismatch",
        )
        require(
            callable(builder) or edits.mode == "frozen" or adoption == "prohibited",
            "adaptive regions require a trusted builder",
        )
        allowed = None if bindings is None else tuple(sorted({_name(k) for k in bindings}))
        cfg = dict(
            definition=initial.digest,
            builder=_callback(builder),
            edits=_named(edits),
            trigger=_callback(trigger),
            adoption=adoption,
            max_revisions=max_revisions,
            mandatory=mandatory,
            grant=_named(grant),
            policy=policy_data(policy),
            max_bytes=max_bytes,
            view=view,
            bindings=_named(allowed),
        )
        _initialize(
            self,
            d.input_type,
            d.output_type,
            timeout,
            cfg,
            target=initial,
            registry=registry,
            builder=builder,
            edits=edits,
            trigger=trigger,
            adoption=adoption,
            max_revisions=max_revisions,
            grant=grant,
            policy=policy,
            max_bytes=max_bytes,
            view=view,
            bindings=allowed,
            mandatory=mandatory,
        )


@dataclass(frozen=True, slots=True)
class Member:
    key: str
    child: Subworkflow | Region
    claims: Claims
    grant: Budget | None = None
    input_map: Any = None

    def __post_init__(self):
        _name(self.key)
        if type(self.child) not in (Subworkflow, Region):
            object.__setattr__(self, "child", Subworkflow(self.child))
        require(type(self.claims) is Claims, "each member requires explicit closed claims")
        require(self.grant is None or type(self.grant) is Budget, "invalid member grant")
        require(
            self.child.grant is None or self.grant is None or self.grant == self.child.grant,
            "conflicting member grant",
        )
        _callback(self.input_map)


@dataclass(frozen=True, slots=True, init=False, repr=False)
class ParallelGroup(_Managed):
    members: tuple[Member, ...]
    capacity: int
    reducer: Any
    max_bytes: int
    revision: str

    def __init__(
        self,
        members,
        *,
        capacity=2,
        reducer=list,
        input_type=None,
        output_type=list,
        timeout=1800,
        max_bytes=4_194_304,
        revision="join-v1",
    ):
        members = tuple(members)
        require(
            members
            and all(type(m) is Member for m in members)
            and len({m.key for m in members}) == len(members),
            "invalid group roster",
        )
        require(count(capacity) > 0 and count(max_bytes) > 0, "invalid group limit")
        cfg = dict(
            capacity=capacity,
            revision=_name(revision),
            reducer=_callback(reducer),
            max_bytes=max_bytes,
            members=[
                dict(
                    key=m.key,
                    claims=_named(m.claims),
                    grant=_named(m.grant),
                    input_map=_callback(m.input_map),
                    child=m.child.configuration,
                    seconds=m.child.timeout,
                )
                for m in members
            ],
        )
        _initialize(
            self,
            input_type,
            output_type,
            timeout,
            cfg,
            members=members,
            capacity=capacity,
            reducer=reducer,
            max_bytes=max_bytes,
            revision=revision,
        )


KINDS = (Region, Subworkflow, ParallelGroup)

"""Organization combinators. These declarations lower solely to public Core objects.

No loop, scheduler, dispatch or runtime here. Constructors with an upper-case name
return fragments unless explicitly documented as a native declaration strategy.
"""
from __future__ import annotations

from dataclasses import asdict, dataclass
from typing import Mapping

import ratchetworks as rw

__all__ = ["ForEach", "FanOut", "WorkQueue", "ClaimSet", "Ranked", "Generated",
           "AdaptiveRegion", "ParameterChain", "RosterChoice"]


def _keys(values):
    if type(values) not in (tuple, list):
        raise TypeError("declare an ordered, finite list or tuple")
    names = tuple(values)
    if any(type(k) is not str or not k for k in names) or len(set(names)) != len(names):
        raise ValueError("expected unique nonempty string keys")
    return names


def WorkQueue(name, plan, workers, *, scope, selection_grant, settle,
              landing="direct", return_name="returned", yields=(),
              configuration=None, schedule_metadata=None, **options):
    """Connect real order routes and their declared outcomes to a single Schedule.

    Each worker is a Fragment with an entry matching its route and a 'next'
    exit. Extra exits stay explicit, under 'route.exit'. 'yields' is a list
    of named worker states with a separate, unguarded native yield_case edge.
    Use an explicit Child when composing independently scheduled phases.
    """
    from ..kernel import Graph, Native
    if not isinstance(workers, Mapping) or not workers:
        raise ValueError("explicit nonempty route map required")
    names = _keys(tuple(workers))
    if landing not in ("direct", "return"):
        raise ValueError("choose direct or return")
    if configuration is not None:
        options["configuration"] = configuration
    constructor = rw.Schedule if configuration is None else rw.Schedule.configured
    point = constructor(plan, selection_grant, names, tuple(scope), settle, **options)
    g = Graph().add(Native(name, point, exits={"order": "selected", "next": "complete"},
                           **(schedule_metadata or {})), initial=True)
    target = name
    if landing == "return":
        target = return_name
        g.add(Native(target, rw.Return())).link(target, name)
    outward = {"next": (name, "complete")}
    for route, worker in workers.items():
        if worker.entry != route or "next" not in worker.exits:
            raise ValueError(f"{route}: need matching entry and declared next landing")
        g.add(worker).link(name, route, on="selected")
        for label, (source, event) in worker.exits.items():
            if label == "next":
                g.link(source, target, on=event)
            else:
                key = f"{route}.{label}"
                if key in outward:
                    raise ValueError(f"duplicate exit {key}")
                outward[key] = (source, event)
    for source in _keys(yields):
        g.link(source, target, on="yield_case")
    return g.fragment(exits=outward)


class ClaimSet:
    """Construct and check closed native claims. A logical site never rewrites a resource."""

    @staticmethod
    def declare(*, reads=(), writes=(), aliases=(), profiles=None):
        literal = list(_keys(writes))
        for binding, profile in (profiles or {}).items():
            if type(binding) is not str or not binding or not isinstance(profile, rw.AgentProfile):
                raise ValueError("real binding and deployment profile required")
            literal += ["binding:" + binding, "workspace:" + str(profile.cwd)]
        return rw.Claims(_keys(reads), tuple(dict.fromkeys(literal)), tuple(aliases))

    @classmethod
    def check(cls, member, profiles=None, *, product=None):
        """Check public declarations without inspecting opaque Definition internals.

        Native members carry explicit author-attested closed claims. Core rechecks
        actual resolved calls and binding profiles before entry. For a traversable
        SDK child use ClaimSet.member to additionally check every declared node.
        """
        seen = set()

        def visit(action, envelope, site, metadata=None):
            permitted = set(envelope.writes)
            key = (id(action), envelope)
            if metadata is not None:
                if isinstance(metadata, Mapping):
                    effects, resource = metadata.get("effects", ()), metadata.get("resource")
                else:
                    effects, resource = metadata.effects, metadata.resource
                if not set(effects) <= permitted or resource is not None and not permitted:
                    raise ValueError(f"{site}: missing literal effect or resource claim")
            if key in seen:
                return
            seen.add(key)
            if isinstance(action, rw.Agent):
                profile = (profiles or {}).get(action.binding)
                if profile is None:
                    raise ValueError(f"{site}: unresolved agent profile {action.binding}")
                required = cls.declare(profiles={action.binding: profile})
                if not set(required.writes) <= permitted:
                    raise ValueError(f"{site}: missing literal binding/workspace claim")
            elif isinstance(action, (rw.Subworkflow, rw.Region)):
                if action.registry is not None:
                    for name, component in action.registry.components.items():
                        visit(component.action, envelope, site + "/" + name, component.options)
            elif isinstance(action, rw.ParallelGroup):
                for child in action.members:
                    claim = child.claims
                    if not (set(claim.writes) <= permitted and
                            set(claim.reads) <= permitted.union(envelope.reads) and
                            all(p in envelope.aliases or p[::-1] in envelope.aliases for p in claim.aliases)):
                        raise ValueError(f"{site}/{child.key}: expanded inherited claim")
                    visit(child.child, claim, site + "/" + child.key)
        for literal in member.claims.writes:
            if literal.startswith("binding:"):
                key = literal[len("binding:"):]
                profile = (profiles or {}).get(key)
                if profile is None or "workspace:" + str(profile.cwd) not in member.claims.writes:
                    raise ValueError(f"{member.key}: missing literal binding/workspace pair")
        visit(member.child, member.claims, member.key)
        def walk(built, parent):
            if built.source.raw is not None:
                raise ValueError("opaque SDK root needs an explicit native Member attestation")
            for node in built.source.fragment.nodes:
                site = parent + "/" + node.name
                visit(node.action, member.claims, site, node.metadata)
                if node.child is not None:
                    walk(node.child, site)
        if product is not None:
            walk(product,member.key)
        return member

    @classmethod
    def member(cls, key, product, *, claims, grant, profiles=None, input_map=None, options=None):
        """Bind a compiled SDK child and independently validate its visible resources."""
        from ..kernel import Built
        if not isinstance(product, Built) or type(grant) is not rw.Budget:
            raise TypeError("a compiled SDK child and explicit grant are required")
        call = rw.Subworkflow(product.native(), **(options or {}))
        member = rw.Member(key, call, claims, grant, input_map)
        return cls.check(member, profiles, product=product)


@dataclass(frozen=True)
class Ranked:
    """Pure reducer yielding a key->value association in declared roster order."""
    keys: tuple[str, ...]

    def __post_init__(self):
        object.__setattr__(self, "keys", _keys(self.keys))

    def __call__(self, values):
        return dict(zip(self.keys, values, strict=True))


def _group(members, capacity, profiles, keyed, options):
    if type(members) not in (tuple, list) or not members:
        raise ValueError("FanOut needs a fixed nonempty ranked roster, not a runtime iterator")
    for m in members:
        if type(m) is not rw.Member or (m.grant is None and m.child.grant is None):
            raise ValueError("each member needs explicit native claims and a grant")
        ClaimSet.check(m, profiles)
    keys = _keys(tuple(m.key for m in members))
    if type(keyed) is not bool:
        raise ValueError("keyed must be boolean")
    if keyed:
        if "reducer" in options:
            raise ValueError("choose either keyed integration or an explicit reducer")
        options["reducer"] = Ranked(keys)
        options.setdefault("output_type", dict)
    return rw.ParallelGroup(members, capacity=capacity, **options)


def FanOut(name, members, *, capacity=2, profiles=None, keyed=False, metadata=None, **options):
    """One bounded native group. 'profiles' is used only to check literal claims."""
    from ..kernel import Native
    return Native(name, _group(members, capacity, profiles, keyed, options), **(metadata or {}))


@dataclass(frozen=True)
class RosterChoice:
    """Select a registered, fixed group. Never manufacture an unseen concurrent roster."""
    schema: str
    names: tuple[tuple[int, str], ...]
    field: str = "width"

    def __post_init__(self):
        pairs = tuple((width, symbol) for width, symbol in self.names)
        if (not pairs or len(dict(pairs)) != len(pairs) or
                any(type(k) is not int or k < 1 for k, _ in pairs)):
            raise ValueError("unique positive roster widths required")
        _keys(tuple(name for _, name in pairs))
        object.__setattr__(self, "names", pairs)

    def validate(self, registry):
        for width, name in self.names:
            action = registry.components[name].action
            if type(action) is not rw.ParallelGroup or len(action.members) != width:
                raise ValueError(f"{name}: expected fixed native group of width {width}")

    def __call__(self, data):
        width = data[self.field]
        if type(width) is not int or width not in dict(self.names):
            raise ValueError("no registered roster of requested width")
        symbol = dict(self.names)[width]
        return (rw.GraphBuilder("selection", "members", self.schema)
                .node("members", symbol).terminal("done").edge("members", "done").freeze())


@dataclass(frozen=True)
class ParameterChain:
    """Build a new ordered graph from inert [symbol, typed configuration] rows."""
    name: str
    schema: str
    symbols: tuple[str, ...]
    limits: rw.GraphLimits
    field: str = "steps"

    def __post_init__(self):
        object.__setattr__(self, "symbols", _keys(self.symbols))
        if type(self.limits) is not rw.GraphLimits or not self.symbols:
            raise ValueError("finite limits and explicit vocabulary required")

    def __call__(self, data):
        rows = data[self.field]
        if type(rows) is not list or not 1 <= len(rows) <= self.limits.nodes:
            raise ValueError("empty or oversized operation sequence")
        g = rw.GraphBuilder(self.name, "p0", self.schema, limits=self.limits)
        for rank, row in enumerate(rows):
            if (type(row) is not list or len(row) != 2 or
                    type(row[0]) is not str or row[0] not in self.symbols):
                raise ValueError(f"row {rank}: expected a trusted symbol and inert parameter")
            g.node(f"p{rank}", *row)
            if rank:
                g.edge(f"p{rank-1}", f"p{rank}")
        return g.terminal("done").edge(f"p{len(rows)-1}", "done").freeze()


@dataclass(frozen=True)
class Generated:
    """Declaration of a generated native child, with a separate data-only preview."""
    registry: rw.Registry
    builder: object
    input_type: object
    output_type: object

    def __post_init__(self):
        if isinstance(self.builder, RosterChoice):
            self.builder.validate(self.registry)
        if isinstance(self.builder, ParameterChain):
            if self.builder.limits != self.registry.limits:
                raise ValueError("chain and deployment limits differ")
            for symbol in self.builder.symbols:
                entry = self.registry.components[symbol]
                if type(entry.action) is not rw.Function or entry.config_type is None:
                    raise ValueError(f"{symbol}: expected a configured function")
        self.action()  # validate only, never invoke a live builder

    def preview(self, proposal):
        """Resolve inert graph data, or a built-in pure strategy. No execution or adoption."""
        if type(proposal) in (rw.GraphSpec, bytes):
            spec = proposal
        elif type(self.builder) in (ParameterChain, RosterChoice):
            spec = self.builder(proposal)
        else:
            spec = rw.GraphSpec.from_data(proposal, limits=self.registry.limits)
        return self.registry.resolve(spec)

    def action(self, **options):
        return rw.Subworkflow.generated(self.registry, self.builder, self.input_type,
                                        self.output_type, **options)

    def fragment(self, name, *, options=None, **metadata):
        from ..kernel import Native
        if isinstance(self.builder, (RosterChoice, ParameterChain)):
            # Core identifies Python callbacks by import symbol. Keep the complete
            # inert declaration in the enclosing product identity as well.
            metadata["config"] = {"strategy": asdict(self.builder), "author": metadata.get("config")}
        return Native(name, self.action(**(options or {})), **metadata)


@dataclass(frozen=True)
class AdaptiveRegion:
    """Resolve and preflight a protected envelope independently of actual adoption."""
    registry: rw.Registry
    initial: rw.Resolved
    edits: rw.EditPolicy

    def __post_init__(self):
        self.registry.restore(self.initial.manifest, self.initial.digest)
        self.edits.validate(self.initial)

    @classmethod
    def declare(cls, registry, spec, edits, *, timing="none", checkpoints=(), port="resume"):
        target = registry.resolve(spec, timing=timing, checkpoints=tuple(checkpoints), port=port)
        return cls(registry, target, edits)

    @classmethod
    def after(cls, registry, spec, edits, *, source, target, port="resume"):
        """Bind a uniquely named successful edge to its actual native ordinal."""
        rows = spec.data(limits=registry.limits)["edges"]
        ordinals = [n for n, e in enumerate(rows) if e[:3] == [source, target, "succeeded"]]
        if len(ordinals) != 1:
            raise ValueError("designated edge absent or ambiguous; use explicit Checkpoint")
        cut = rw.Checkpoint(ordinals[0], port, source, target)
        return cls.declare(registry, spec, edits, timing="designated", checkpoints=(cut,), port=port)

    def preview(self, proposal, *, port=None):
        candidate = self.registry.resolve(proposal)
        self.edits.check(self.initial, candidate, port=port)
        return candidate

    def action(self, *, builder=None, **options):
        return rw.Region(self.initial, self.registry, edits=self.edits, builder=builder, **options)

    def fragment(self, name, *, options, **metadata):
        from ..kernel import Native
        return Native(name, self.action(**options), **metadata)


def ForEach(keys, *, mode, on_empty, item=None, queue=None, generated=None,
            name=None, options=None):
    """Finite keyed authoring. Mode is a boundary decision, never a fallback.

    Serial item(key) yields Fragment. Managed serial item(key) yields a
    child workflow. Scheduled keys are exactly the supplied plan's task IDs.
    Generated keys enumerate a bounded strategy vocabulary, not data rows.
    """
    from ..kernel import Child, Fragment, Pipeline
    keys = _keys(keys)
    if mode not in ("serial", "managed_serial", "scheduled", "generated_bounded"):
        raise ValueError("choose serial, managed_serial, scheduled or generated_bounded")
    if not isinstance(on_empty, Fragment):
        raise ValueError("a real, explicit on_empty fragment is required")
    if not keys:
        return on_empty
    options = dict(options or {})
    if mode == "scheduled":
        if (not name or not queue or item is not None or generated is not None or
                tuple(t.id for t in queue["plan"].tasks) != keys):
            raise ValueError("schedule must cover exactly these ordered task IDs")
        return WorkQueue(name, **queue, **options)
    if mode == "generated_bounded":
        if not (name and type(generated) is Generated and item is None and queue is None):
            raise ValueError("declare an explicit bounded generation strategy")
        builder = generated.builder
        if not (type(builder) is ParameterChain and keys == builder.symbols or
                type(builder) is RosterChoice and keys == tuple(n for _, n in builder.names)):
            raise ValueError("generated keys must match a bounded, declared vocabulary")
        return generated.fragment(name, options=options)
    if not callable(item) or queue is not None or generated is not None:
        raise ValueError("serial item factory required, no implicit boundaries")
    if mode == "serial":
        if options:
            raise ValueError("set serial options on the individual fragments")
        return Pipeline(*(item(k) for k in keys))
    return Pipeline(*(Child(k, item(k), options=options) for k in keys))

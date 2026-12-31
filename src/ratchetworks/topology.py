"""Bounded, inert generation and admission of ordinary native workflow definitions.

A registry is a trusted deployment declaration. A proposal chooses registered
symbols and allowed data, never a Python name to import or a permission to use.
The native compiler receives a disposable translation of the admitted chart.
"""

from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, fields, replace
from hashlib import sha256
import inspect
import re
from types import MappingProxyType
from typing import Any

from ._codec import ordered_bytes, pack, read_bytes, schema_shape
from .exceptions import DefinitionError
from .integrations.statechart import compile_chart
from .nodes.agent import Agent
from .nodes.function import Function
from .nodes.gate import Gate
from .nodes.route import Route
from .outcomes import Outcome
from .profile import INHERIT
from .workflow import Definition, Edge, Workflow


def _require(ok, problem):
    if not ok:
        raise DefinitionError(problem)


def _name(value):
    _require(
        type(value) is str
        and re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,95}", value)
        and not value.startswith("rw_handoff_"),
        "invalid or reserved graph identifier",
    )
    return value


def _revision(value):
    _require(type(value) is str and value.strip() and len(value) <= 256, "missing graph revision")
    return value


def _sha(data):
    return sha256(data).hexdigest()


@dataclass(frozen=True, slots=True)
class GraphLimits:
    """Independent structural admission ceilings for this registry."""

    bytes: int = 262144
    nodes: int = 128
    edges: int = 512
    fanout: int = 32
    references: int = 16384
    depth: int = 16
    expansion: int = 4096
    manifest_bytes: int = 2097152

    def __post_init__(self):
        for f in fields(self):
            n = getattr(self, f.name)
            _require(type(n) is int and n > 0, "invalid graph bound " + f.name)
        _require(self.depth <= 64, "graph depth exceeds codec envelope")


_DEFAULTS = GraphLimits()


def _bounded(data, limits):
    """Bound input work before allocating a translation, including repeated references."""
    stack = [(data, 0)]
    remaining = limits.references
    bytes_left = limits.bytes
    while stack:
        value, depth = stack.pop()
        remaining -= 1
        _require(remaining >= 0 and depth <= limits.depth, "graph reference or depth limit")
        if type(value) is dict:
            _require(2 * len(value) <= remaining - len(stack), "graph reference limit")
            for key, item in value.items():
                _require(type(key) is str, "graph keys must be text")
                stack.extend(((key, depth + 1), (item, depth + 1)))
        elif type(value) is list:
            _require(len(value) <= remaining - len(stack), "graph reference limit")
            stack.extend((x, depth + 1) for x in value)
        elif type(value) is str:
            _require(len(value) <= limits.bytes, "graph string limit")
            bytes_left -= len(value) + 2  # lower bound per occurrence, including aliases
        else:
            _require(type(value) in (int, bool, float, type(None)), "graph data must be inert JSON")
            bytes_left -= max(1, value.bit_length() // 4) if type(value) is int else 1
        _require(bytes_left >= 0, "graph byte limit")
    payload = ordered_bytes(data)
    _require(len(payload) <= limits.bytes, "graph byte limit")
    return payload


def _parse(raw, limits):
    _require(type(raw) is bytes and len(raw) <= limits.bytes, "graph byte limit")
    obj = read_bytes(raw)
    _bounded(obj, limits)
    _require(
        type(obj) is dict and set(obj) == {"name", "initial", "schema", "nodes", "edges", "terminals"},
        "unknown or missing GraphSpec fields",
    )
    for key in ("name", "initial", "schema"):
        _name(obj[key])
    nodes, edges, terminals = obj["nodes"], obj["edges"], obj["terminals"]
    _require(
        all(type(x) is list and x for x in (nodes, edges, terminals))
        and len(nodes) + len(terminals) <= limits.nodes
        and len(edges) <= limits.edges
        and len(nodes) + len(terminals) + len(edges) <= limits.expansion,
        "graph size limit",
    )
    names = set()
    for row in nodes:
        _require(type(row) is list and len(row) == 3, "invalid graph node")
        state, component, _ = row
        _name(component)
        _require(_name(state) not in names, "duplicate graph state")
        names.add(state)
    _require(obj["initial"] in names, "invalid initial state")
    actions = names.copy()
    for row in terminals:
        _require(type(row) is list and len(row) == 2 and type(row[1]) is str, "invalid graph terminal")
        _require(_name(row[0]) not in names, "duplicate terminal")
        Outcome(row[1])
        names.add(row[0])
    fanout = Counter()
    fallback = set()
    for row in edges:
        _require(type(row) is list and len(row) == 5, "invalid graph edge")
        source, target, event, guard, param = row
        _require(_name(source) in actions and _name(target) in names, "unrecognized ingress or egress")
        _name(event)
        _require((source, event) not in fallback, "unguarded fallback must be last")
        if guard is None:
            _require(param is None, "parameter without a registered guard")
            fallback.add((source, event))
        else:
            _name(guard)
        fanout[source] += 1
        _require(fanout[source] <= limits.fanout, "graph fanout limit")
    return {k: obj[k] for k in ("name", "initial", "schema", "nodes", "terminals", "edges")}


@dataclass(frozen=True, slots=True)
class GraphSpec:
    """Data-only ordered blueprint. Use from_data or pass encoded JSON bytes."""

    payload: bytes

    def __post_init__(self):
        _require(type(self.payload) is bytes, "GraphSpec requires immutable bytes")

    @classmethod
    def from_data(cls, proposal, *, limits=_DEFAULTS):
        raw = _bounded(proposal, limits)
        return cls(ordered_bytes(_parse(raw, limits)))

    def data(self, *, limits=_DEFAULTS):
        return _parse(self.payload, limits)


class GraphBuilder:
    """Trusted Python authors and external proposals share the same admission path."""

    def __init__(self, name, initial, schema, *, limits=_DEFAULTS):
        self.limits = limits
        self._data = dict(name=name, initial=initial, schema=schema, nodes=[], terminals=[], edges=[])

    def node(self, name, component, config=None):
        self._data["nodes"].append([name, component, config])
        return self

    def terminal(self, name, outcome="completed"):
        self._data["terminals"].append([name, Outcome(outcome).value])
        return self

    def edge(self, source, target, on="succeeded", *, guard=None, parameter=None):
        self._data["edges"].append([source, target, on, guard, parameter])
        return self

    def freeze(self):
        return GraphSpec.from_data(self._data, limits=self.limits)


def _symbol(fn):
    if fn is None:
        return None
    # Implementation revisions are trusted assertions, as in durable manifests.
    return [
        getattr(fn, "__module__", type(fn).__module__),
        getattr(fn, "__qualname__", type(fn).__qualname__),
    ]


@dataclass(frozen=True, slots=True)
class Condition:
    """A registered predicate, optionally parameterized by a detached typed constant."""

    fn: Callable
    revision: str
    parameter_type: Any = None

    def __post_init__(self):
        _revision(self.revision)
        _require(callable(self.fn) and not inspect.iscoroutinefunction(self.fn), "invalid guard")
        schema_shape(self.parameter_type)

    def bind(self, value):
        if self.parameter_type is None:
            _require(value is None, "guard does not accept parameters")
            return self.fn
        _, parameter = pack(self.parameter_type, value)
        data = ordered_bytes(parameter)

        def evaluate(ctx):
            return self.fn(ctx, read_bytes(data))

        return evaluate


@dataclass(frozen=True, slots=True, init=False)
class Component:
    """Register action and Workflow.add metadata together on the trusted side.

    Set config_type only for a two-argument Function.configured template.
    A spec can then replace its settings with well-typed data, retaining the
    same action name, effects, maps, capability checks and resource selectors.
    """

    action: Any
    revision: str
    config_type: Any
    export: bool
    replaceable: bool
    options: Mapping

    def __init__(
        self, action, revision, *, config_type=None, export=True, replaceable=True, **metadata
    ):
        from .composition import ParallelGroup, Region, Subworkflow

        _require(
            type(action) in (Function, Agent, Gate, Route, Subworkflow, Region, ParallelGroup),
            "unsupported registry action",
        )
        _require(type(export) is type(replaceable) is bool, "invalid handoff permission")
        _require(
            config_type is None or type(action) is Function and action._configuration is not None,
            "settings require a configured registered Function",
        )
        _require(
            "initial" not in metadata and "order_input_map" not in metadata,
            "registry cannot assert order or initial status",
        )
        for k in ("effects", "charges", "requirements"):
            if k in metadata:
                _require(type(metadata[k]) is not str, "component declaration requires names")
                metadata[k] = tuple(metadata[k])
        schema_shape(config_type)
        for k, v in dict(
            action=action,
            revision=_revision(revision),
            config_type=config_type,
            export=export,
            replaceable=replaceable,
            options=MappingProxyType(metadata),
        ).items():
            object.__setattr__(self, k, v)

    def bind(self, config):
        if self.config_type is None:
            _require(config is None, "component does not accept settings")
            return self.action
        _, config = pack(self.config_type, config)
        timeout = self.action.timeout if self.action._explicit_timeout else INHERIT
        return replace(self.action, timeout=timeout, _configuration=ordered_bytes(config))


@dataclass(frozen=True, slots=True)
class Checkpoint:
    ordinal: int
    port: str = "resume"
    source: str | None = None
    target: str | None = None

    def __post_init__(self):
        _require(type(self.ordinal) is int and self.ordinal >= 0, "invalid arrival ordinal")
        _name(self.port)
        for name in (self.source, self.target):
            if name is not None:
                _name(name)


@dataclass(frozen=True, slots=True)
class Arrival:
    source: str
    event: str
    ordinal: int
    target: str
    port: str
    handoff_event: str
    handoff_terminal: str
    handoff_ordinal: int


@dataclass(frozen=True, slots=True)
class Resolved:
    """Immutable registered content. Invocation and adoption identities live separately."""

    definition: Definition
    manifest: bytes
    digest: str
    timing: str
    arrivals: tuple[Arrival, ...]
    port: str = "resume"
    terminal_exports: tuple[int, ...] = ()

    def at(self, ordinal):
        _require(type(ordinal) is int and ordinal >= 0, "invalid native edge")
        return next((a for a in self.arrivals if a.ordinal == ordinal), None)

    def freeze(self):
        return self.definition


def _component_identity(action, spec, component, state_type=None):
    effect = spec.effect_contract
    mapped = spec.mapped_type if spec.mapped_type is not None or spec.output_map is None else state_type
    record = dict(
        kind=type(action).__name__,
        revision=component.revision,
        action=spec.action,
        effects=sorted(spec.effects),
        charges=sorted(spec.charges),
        requirements=[asdict(r) for r in spec.requirements],
        resource=_symbol(spec.resource),
        effect=[effect.mode, effect.failure_safe, effect.interruption_safe, _symbol(effect.assess)],
        maps=[_symbol(spec.input_map), _symbol(spec.output_map), schema_shape(mapped)],
        callback_recovery=spec.callback_recovery,
        approval_timeout=spec.approval_timeout,
        timeout=getattr(action, "timeout", None),
        explicit=getattr(action, "_explicit_timeout", False),
        config_type=schema_shape(component.config_type),
        parameterized=component.config_type is not None,
        export=component.export,
        replaceable=component.replaceable,
    )
    if type(action) is Route:
        record.update(port=action.port)
    elif isinstance(action, Gate):
        record.update(label=action.label, subject=_symbol(action.subject))
    else:
        record.update(input=schema_shape(action.input_type), output=schema_shape(action.output_type))
        if isinstance(action, Agent):
            from .nodes.agent import prompt_identity
            record.update(
                binding=action.binding,
                session=action.session,
                prompt=_symbol(action.prompt) if callable(action.prompt) else prompt_identity(action.prompt),
                **({"last_use": True} if action.last_use else {}),
            )
        else:
            record.update(
                fn=_symbol(action.fn),
                configured=action._configuration is not None,
                settings=action.configuration,
            )
    return record


def _expansion(spec, declarations, timing, checkpoints, port, limits):
    _require(timing in ("none", "terminal", "designated", "all"), "unknown timing policy")
    _name(port)
    _require(
        type(checkpoints) is tuple
        and len(checkpoints) <= limits.edges
        and all(type(c) is Checkpoint for c in checkpoints),
        "invalid arrival set",
    )
    selected = {c.ordinal: c for c in checkpoints}
    _require(
        len(selected) == len(checkpoints) and bool(selected) == (timing == "designated"),
        "require exact nonempty checkpoints for designated timing only",
    )
    arrivals, excluded, terminal_exports = [], [], []
    successful = {name for name, outcome in spec["terminals"] if outcome == "completed"}
    fanout = Counter(row[0] for row in spec["edges"])
    for index, row in enumerate(spec["edges"]):
        source, target, event, guard, parameter = row
        origin, destination = declarations[source], declarations.get(target)
        # Only successful settled workers can export. A Gate has no integrated
        # result and a Route has no producer. Neither can be stepped over.
        reason = None
        if event != "succeeded" or origin["kind"] in ("Route", "Gate") or not origin["export"]:
            reason = "no-export"
        elif destination is None:
            if timing == "terminal" and target in successful:
                terminal_exports.append(index)
                continue
            reason = "terminal"
        elif destination["kind"] in ("Route", "Gate") or not destination["replaceable"]:
            reason = "protected-arrival"
        elif timing != "all" and index not in selected:
            reason = "not-designated"
        if reason:
            excluded.append([index, reason])
            continue
        checkpoint = selected.get(index)
        if checkpoint is not None:
            _require(
                checkpoint.source in (None, source) and checkpoint.target in (None, target),
                "checkpoint bound to a different branch",
            )
        terminal = f"rw_handoff_{index}"
        arrivals.append(
            Arrival(
                source,
                event,
                index,
                target,
                checkpoint.port if checkpoint else port,
                terminal,
                terminal,
                len(spec["edges"]) + len(arrivals),
            )
        )
        fanout[target] += 1
    _require(set(selected) <= {a.ordinal for a in arrivals}, "ineligible checkpoint")
    vertices = len(declarations) + len(spec["terminals"]) + len(arrivals)
    edges = len(spec["edges"]) + len(arrivals)
    _require(
        vertices <= limits.nodes
        and edges <= limits.edges
        and vertices + edges <= limits.expansion
        and max(fanout.values()) <= limits.fanout,
        "expanded graph exceeds admission limits",
    )
    return tuple(arrivals), excluded, tuple(terminal_exports)


def _expand(original, arrivals):
    edges = list(original.edges)
    terminals = dict(original.terminals)
    for a in arrivals:
        edges.append(Edge(a.target, a.handoff_terminal, a.handoff_event, None, "repeat"))
        terminals[a.handoff_terminal] = Outcome.BLOCKED
    return replace(original, edges=tuple(edges), terminals=MappingProxyType(terminals))


def _schema_check(action, metadata, schema):
    if isinstance(action, (Gate, Route)):
        return
    if metadata.input_map is None:
        _require(schema_shape(action.input_type) == schema, "incompatible component input schema")
    if metadata.output_map is not None and metadata.mapped_type is None:
        return  # output map is checked against the workflow state type at runtime
    produced = metadata.mapped_type if metadata.output_map is not None else action.output_type
    _require(schema_shape(produced) == schema, "incompatible component result schema")


@dataclass(frozen=True, slots=True, init=False)
class Registry:
    """Fixed deployed catalog. Rotate deployment and symbol revisions with implementation."""

    deployment: str
    components: Mapping
    guards: Mapping
    schemas: Mapping
    bindings: frozenset[str]
    limits: GraphLimits
    revision: str

    def __init__(self, deployment, *, components, schemas, guards=None, bindings=(), limits=_DEFAULTS):
        _revision(deployment)
        _require(type(limits) is GraphLimits and components and schemas, "missing graph vocabulary")
        _require(
            all(getattr(limits, f.name) <= getattr(_DEFAULTS, f.name) for f in fields(limits)),
            "registry exceeds passive reader envelope",
        )
        tables = dict(components=dict(components), guards=dict(guards or {}), schemas=dict(schemas))
        used = set()
        for name, entries in tables.items():
            for symbol, entry in entries.items():
                _require(_name(symbol) not in used, "ambiguous graph symbol")
                used.add(symbol)
                if name == "schemas":
                    _require(entry is not None and entry is not Any, "missing typed interface")
                    schema_shape(entry)
                else:
                    _require(
                        type(entry) is (Component if name == "components" else Condition),
                        "invalid registry entry",
                    )
            object.__setattr__(self, name, MappingProxyType(entries))
        _require(
            len({id(c.action) for c in components.values()}) == len(components),
            "aliases of the same registered action",
        )
        _require(type(bindings) is not str, "invalid binding inventory")
        object.__setattr__(self, "bindings", frozenset(_name(b) for b in bindings))
        object.__setattr__(self, "deployment", deployment)
        object.__setattr__(self, "limits", limits)
        declarations = {}
        fixture = Workflow("registry")
        for key, component in self.components.items():
            opts = dict(component.options)
            opts.setdefault("action_name", key)
            fixture.add(key, component.action, **opts)
            declarations[key] = _component_identity(component.action, fixture._metadata[key], component)
        _require(
            len({d["action"] for d in declarations.values()}) == len(declarations),
            "ambiguous registered action identity",
        )
        catalog = dict(
            deployment=deployment,
            components=declarations,
            guards={
                k: [
                    v.revision,
                    _symbol(v.fn),
                    schema_shape(v.parameter_type),
                    v.parameter_type is not None,
                ]
                for k, v in self.guards.items()
            },
            schemas={k: schema_shape(v) for k, v in self.schemas.items()},
            bindings=sorted(self.bindings),
            limits=asdict(limits),
        )
        object.__setattr__(self, "revision", _sha(ordered_bytes(catalog)))

    def build(self, builder, value, **options):
        """Invoke a synchronous trusted generator once at live admission only."""
        _require(
            callable(builder) and not inspect.iscoroutinefunction(builder), "invalid graph builder"
        )
        return self.resolve(builder(value), **options)

    def resolve(self, spec, *, timing="none", checkpoints=(), port="resume"):
        if type(spec) is GraphBuilder:
            spec = spec.freeze()
        if type(spec) is bytes:
            spec = GraphSpec(spec)
        _require(type(spec) is GraphSpec, "expected inert GraphSpec")
        data = spec.data(limits=self.limits)
        _require(data["schema"] in self.schemas, "unknown interface")
        schema = self.schemas[data["schema"]]
        shape = schema_shape(schema)
        graph = Workflow(data["name"], input_type=schema, state_type=schema, output_type=schema)
        declarations = {}
        guards = {}
        declaration_bytes = 0
        for state, key, config in data["nodes"]:
            _require(key in self.components, "unregistered component")
            component = self.components[key]
            action = component.bind(config)
            if isinstance(action, Agent):
                _require(action.binding in self.bindings, "agent binding unavailable")
            opts = dict(component.options)
            opts.setdefault("action_name", key)
            graph.add(state, action, initial=state == data["initial"], **opts)
            metadata = graph._metadata[state]
            _schema_check(action, metadata, shape)
            declarations[state] = _component_identity(action, metadata, component, schema)
            declaration_bytes += len(ordered_bytes(declarations[state]))
            _require(declaration_bytes <= self.limits.manifest_bytes, "graph manifest size limit")
        for name, outcome in data["terminals"]:
            graph.add_terminal(name, outcome=outcome)
        for source, target, event, symbol, parameter in data["edges"]:
            guard = None
            if symbol is not None:
                _require(symbol in self.guards, "unknown guard")
                choice = self.guards[symbol]
                guard = choice.bind(parameter)
                guards[symbol] = [
                    choice.revision,
                    _symbol(choice.fn),
                    schema_shape(choice.parameter_type),
                    choice.parameter_type is not None,
                ]
            graph.connect(source, target, on=event, when=guard)
        # Establish ordinary reachability, legal events, paths to termination
        # and native admissibility before adding a single handoff edge.
        original = graph.freeze()
        arrivals, excluded, terminal_exports = _expansion(
            data, declarations, timing, checkpoints, port, self.limits
        )
        record = dict(
            format="rw16.graph/1",
            deployment=self.deployment,
            registry=self.revision,
            limits=asdict(self.limits),
            spec=data,
            shape=shape,
            nodes=declarations,
            guards=guards,
            timing=timing,
            checkpoints=[asdict(c) for c in checkpoints],
            port=port,
            arrivals=[asdict(c) for c in arrivals],
            terminal_exports=list(terminal_exports),
            excluded=excluded,
            compiled=[[e.source, e.event, i, e.target] for i, e in enumerate(original.edges)]
            + [[a.target, a.handoff_event, a.handoff_ordinal, a.handoff_terminal] for a in arrivals],
        )
        manifest = ordered_bytes(record)
        _require(len(manifest) <= self.limits.manifest_bytes, "graph manifest size limit")
        compile_chart(original, acknowledge=True)
        expanded = _expand(original, arrivals)
        if arrivals:
            compile_chart(expanded, acknowledge=True)
        digest = _sha(manifest)
        return Resolved(
            replace(expanded, revision=digest),
            manifest,
            digest,
            timing,
            arrivals,
            port,
            terminal_exports,
        )

    def restore(self, manifest, digest):
        """Resolve the recorded plan, without invoking the original generator."""
        obj = audit_graph(manifest, digest, limits=self.limits)
        _require(
            obj["deployment"] == self.deployment and obj["registry"] == self.revision,
            "different graph deployment or registry",
        )
        result = self.resolve(
            GraphSpec.from_data(obj["spec"], limits=self.limits),
            timing=obj["timing"],
            checkpoints=tuple(Checkpoint(**c) for c in obj["checkpoints"]),
            port=obj["port"],
        )
        _require(result.manifest == manifest, "incompatible graph registry")
        return result


def _walk(start, links):
    seen = set(start)
    frontier = list(start)
    while frontier:
        for target in links[frontier.pop()]:
            if target not in seen:
                seen.add(target)
                frontier.append(target)
    return seen


_COMMON = frozenset(
    "kind revision action effects charges requirements resource effect maps callback_recovery "
    "approval_timeout timeout explicit config_type parameterized export replaceable".split()
)
_WORKER = frozenset("input output fn configured settings".split())
_EXTRA = {
    "Function": _WORKER,
    "Subworkflow": _WORKER,
    "Region": _WORKER,
    "ParallelGroup": _WORKER,
    "Gate": {"label", "subject"},
    "Route": {"port"},
    "Agent": {"input", "output", "binding", "session", "prompt"},
}


def _constant(value, shape):
    """Independently check primitive JSON constants without looking up application types."""
    _require(type(shape) is list and shape and type(shape[0]) is str, "invalid constant schema")
    kinds = {
        "builtins.int": int,
        "builtins.bool": bool,
        "builtins.str": str,
        "builtins.float": float,
        "builtins.list": list,
        "builtins.dict": dict,
        "builtins.NoneType": type(None),
    }
    if shape[0] in kinds:
        _require(type(value) is kinds[shape[0]], "wrong typed graph constant")


def _audit_declarations(obj, data):
    """Prove consistent repeated symbol bindings and compare typed values at each use."""
    components = {}
    actions = {}
    for state, key, config in data["nodes"]:
        item = obj["nodes"][state]
        _require(
            type(item) is dict
            and type(item.get("kind")) is str
            and item["kind"] in _EXTRA,
            "unknown graph declaration",
        )
        kind = item["kind"]
        required = _COMMON | _EXTRA[kind]
        if kind == "Agent":
            session = item.get("session")
            _require(session is None or (type(session) is str and session.strip()), "invalid session")
            if "last_use" in item:
                _require(item["last_use"] is True and session is not None, "invalid last use")
                required = required | {"last_use"}
        _require(item.keys() == required, "unknown graph declaration")
        _require(
            all(type(item[k]) is bool for k in ("explicit", "parameterized", "export", "replaceable"))
            and type(item["action"]) is str
            and item["action"].strip()
            and type(item["maps"]) is list
            and len(item["maps"]) == 3
            and type(item["effect"]) is list
            and len(item["effect"]) == 4,
            "invalid graph action",
        )
        _revision(item["revision"])
        _require(actions.setdefault(item["action"], key) == key, "aliased registered action")
        declaration = item.copy()
        if item["parameterized"]:
            _require(
                kind == "Function"
                and item["configured"] is True
                and ordered_bytes(config) == ordered_bytes(declaration.pop("settings")),
                "configuration differs from proposal",
            )
            _constant(config, item["config_type"])
        else:
            _require(config is None, "unexpected component configuration")
        if "configured" in item:
            _require(
                type(item["configured"]) is bool and (item["configured"] or item["settings"] is None),
                "invalid function settings",
            )
        if "input" in item:
            _require(
                item["maps"][0] is not None or item["input"] == obj["shape"], "incompatible graph input"
            )
            produced = item["output"] if item["maps"][1] is None else item["maps"][2]
            _require(produced == obj["shape"], "incompatible graph result")
        signature = ordered_bytes(declaration)
        _require(components.setdefault(key, signature) == signature, "conflicting symbol declarations")
    _require(
        components.keys().isdisjoint(obj["guards"])
        and data["schema"] not in components
        and data["schema"] not in obj["guards"],
        "ambiguous graph vocabulary",
    )
    for _, _, _, key, arg in data["edges"]:
        if key is None:
            continue
        guard = obj["guards"][key]
        _require(
            type(guard) is list
            and len(guard) == 4
            and type(guard[3]) is bool
            and type(guard[1]) is list
            and len(guard[1]) == 2,
            "invalid registered guard",
        )
        _revision(guard[0])
        if guard[3]:
            _constant(arg, guard[2])
        else:
            _require(arg is None, "unexpected guard argument")


def audit_graph(manifest, digest, *, limits=_DEFAULTS):
    """Passive check of the exact stored blueprint, including the original unexpanded graph.

    The registry and runtime deployment are separate authorities. This reader
    never constructs a machine, resolves a symbol or runs a guard.
    """
    _require(
        type(manifest) is bytes and len(manifest) <= limits.manifest_bytes and _sha(manifest) == digest,
        "changed graph manifest",
    )
    obj = read_bytes(manifest)
    keys = (
        "format",
        "deployment",
        "registry",
        "limits",
        "spec",
        "shape",
        "nodes",
        "guards",
        "timing",
        "checkpoints",
        "port",
        "arrivals",
        "terminal_exports",
        "excluded",
        "compiled",
    )
    _require(
        type(obj) is dict
        and tuple(obj) == keys
        and obj["format"] == "rw16.graph/1"
        and ordered_bytes(obj) == manifest,
        "unknown graph representation",
    )
    _revision(obj["deployment"])
    _require(
        type(obj["registry"]) is str and re.fullmatch("[0-9a-f]{64}", obj["registry"]),
        "invalid registry commitment",
    )
    _require(
        type(obj["limits"]) is dict and obj["limits"].keys() == asdict(limits).keys(),
        "missing graph admission limits",
    )
    bounds = GraphLimits(**obj["limits"])
    _require(
        all(getattr(bounds, f.name) <= getattr(limits, f.name) for f in fields(limits))
        and len(manifest) <= bounds.manifest_bytes,
        "graph exceeds reader limits",
    )
    data = _parse(_bounded(obj["spec"], bounds), bounds)
    nodes = obj["nodes"]
    terminals = {s for s, _ in data["terminals"]}
    _require(
        type(nodes) is dict
        and list(nodes) == [n for n, _, _ in data["nodes"]]
        and type(obj["shape"]) is list
        and obj["shape"]
        and type(obj["guards"]) is dict
        and set(obj["guards"]) == {e[3] for e in data["edges"] if e[3] is not None},
        "graph symbol/projection mismatch",
    )
    _audit_declarations(obj, data)
    routes = []
    for state, rec in nodes.items():
        if rec["kind"] == "Route":
            _name(rec["port"])
            routes.append(state)
    _require(not routes or routes == [data["initial"]], "ambiguous initial Route")
    names = terminals | set(nodes)
    forward = {s: set() for s in names}
    reverse = {s: set() for s in names}
    ordinary = []
    for i, (src, dst, event, guard, argument) in enumerate(data["edges"]):
        kind = nodes[src]["kind"]
        if kind == "Route":
            _require(event in ("fresh", "resume") and guard is None, "unsupported route branch")
        elif kind == "Gate":
            _require(event in ("approved", "rejected", "expired"), "unknown gate event")
        else:
            _require(
                event
                in ("succeeded", "failed", "timed_out", "exhausted", "interrupted", "not_entered"),
                "unknown executor event",
            )
            _require(
                event != "not_entered" or [dst, "completed"] not in data["terminals"],
                "nonentry cannot earn completion",
            )
        forward[src].add(dst)
        reverse[dst].add(src)
        ordinary.append([src, event, i, dst])
    if routes:
        entry = routes[0]
        _require(
            not reverse[entry]
            and sorted(e[2] for e in data["edges"] if e[0] == entry) == ["fresh", "resume"],
            "repeated or incomplete initial routing",
        )
    _require(
        _walk([data["initial"]], forward) == names and _walk(terminals, reverse) == names,
        "unreachable or trapped original topology",
    )
    checks = obj["checkpoints"]
    _require(
        type(checks) is list
        and len(checks) <= bounds.edges
        and all(
            type(c) is dict and tuple(c) == ("ordinal", "port", "source", "target") for c in checks
        ),
        "invalid checkpoint set",
    )
    arrivals, excluded, terminal_exports = _expansion(
        data, nodes, obj["timing"], tuple(Checkpoint(**c) for c in checks), obj["port"], bounds
    )
    compiled = ordinary + [
        [a.target, a.handoff_event, a.handoff_ordinal, a.handoff_terminal] for a in arrivals
    ]
    _require(
        ordered_bytes(compiled) == ordered_bytes(obj["compiled"])
        and ordered_bytes(list(terminal_exports)) == ordered_bytes(obj["terminal_exports"])
        and ordered_bytes([asdict(a) for a in arrivals]) == ordered_bytes(obj["arrivals"])
        and ordered_bytes(excluded) == ordered_bytes(obj["excluded"]),
        "changed source/compiled mapping",
    )
    return obj


def verify_projection(graph, definition):
    """Compare an audited graph with its recorded runtime declaration.

    Read only inert data. The reader checks the complete ordered action and
    branch declarations without reconstructing a Workflow or loading a registry.
    The deployment pins opaque callback implementations independently.
    """
    spec = graph["spec"]
    expected = dict(
        name=spec["name"],
        workflow_revision=_sha(ordered_bytes(graph)),
        initial=spec["initial"],
        input=graph["shape"],
        output=graph["shape"],
        recovery="repeat",
        nodes=[],
        terminals=list(spec["terminals"]),
        edges=[],
    )
    for state, item in graph["nodes"].items():
        row = {"node": state}
        if "last_use" in item:
            _require(
                item["kind"] == "Agent" and item["last_use"] is True
                and type(item.get("session")) is str and item["session"].strip()
                and "binding" in item and "subject" not in item,
                "invalid last use",
            )
        for key in ("kind", "action", "effects", "charges", "resource", "requirements"):
            row[key] = item[key]
        mode, safe, interruption_safe, assessor = item["effect"]
        row.update(
            effect=[mode, safe, assessor],
            maps=item["maps"][:2],
            recovery=item["callback_recovery"],
            timeout=item["timeout"],
            approval_timeout=item["approval_timeout"],
        )
        if "scope" in definition:
            row["interruption_safe"] = interruption_safe
        else:
            _require(interruption_safe is False, "unscoped graph interruption contract")
        if item["kind"] == "Route":
            row["continuation_port"] = item["port"]
        elif "subject" in item:
            row.update(label=item["label"], subject=item["subject"])
        else:
            row.update(input=item["input"], output=item["output"])
            if "binding" in item:
                row.update(binding=item["binding"], session=item["session"], prompt=item["prompt"])
                if "last_use" in item:
                    row["last_use"] = True
            else:
                row["fn"] = item["fn"]
                if item["configured"]:
                    row["configuration"] = item["settings"]
        if item["maps"][1] is not None:
            row["mapped"] = item["maps"][2]
        expected["nodes"].append(row)
    for source, target, event, symbol, argument in spec["edges"]:
        guard = None
        if symbol is not None:
            _, callback, shape, parameterized = graph["guards"][symbol]
            _require(
                type(parameterized) is bool and (parameterized or argument is None),
                "invalid guard argument declaration",
            )
            guard = [__name__, "Condition.bind.<locals>.evaluate"] if parameterized else callback
        expected["edges"].append([source, target, event, guard, None])
    for cut in graph["arrivals"]:
        expected["terminals"].append([cut["handoff_terminal"], "blocked"])
        expected["edges"].append(
            [cut["target"], cut["handoff_terminal"], cut["handoff_event"], None, "repeat"]
        )
    for key, value in expected.items():
        _require(
            key in definition and ordered_bytes(definition[key]) == ordered_bytes(value),
            "runtime graph projection mismatch in " + key,
        )
    return True


def _fixed_part(graph, editable):
    spec = graph["spec"]
    return ordered_bytes(
        [
            spec["initial"],
            spec["terminals"],
            [[s, k, cfg, graph["nodes"][s]] for s, k, cfg in spec["nodes"] if s not in editable],
            [e for e in spec["edges"] if e[0] not in editable],
        ]
    )


def _executors(node):
    """Identify directly declared workers, regardless of their state or action labels.

    Managed calls share a framework stub. Compare their actual definition or
    generator commitments, including the declared calls inside a group. This
    proof does not attempt to infer equivalence of arbitrary Python programs.
    """
    kind = node["kind"]
    if kind in ("Gate", "Route"):
        return set()
    if kind == "Function":
        return {("function", ordered_bytes(node["fn"]))}
    if kind == "Agent":
        return {("agent", node["binding"], ordered_bytes(node["prompt"]))}

    def child(config):
        _require(
            type(config) is dict and config.get("kind") in ("Region", "Subworkflow"),
            "invalid protected call",
        )
        if config.get("definition") is not None:
            return "definition", ordered_bytes(config["definition"])
        _require(config.get("registry") and config.get("builder"), "missing protected generator")
        return "generator", ordered_bytes([config["registry"], config["builder"]])

    config = node["settings"]
    _require(type(config) is dict and config.get("kind") == kind, "invalid protected worker")
    if kind != "ParallelGroup":
        return {child(config)}
    members = config.get("members")
    _require(
        type(members) is list and members and all(type(m) is dict for m in members),
        "invalid protected group",
    )
    return {child(m.get("child")) for m in members}


def _protected(graph, witness, consumer):
    """Conservative value-at-use proof.

    Approval covers the exact incumbent immediately used at a named sink.
    No intervening transformer, second ingress, aliased user action, input
    remapping or alternate native branch can stand in for this proof.
    """
    spec, nodes = graph["spec"], graph["nodes"]
    _require(
        witness in nodes
        and nodes[witness]["kind"] == "Gate"
        and consumer in nodes
        and nodes[witness]["subject"] is None
        and nodes[witness]["maps"][:2] == [None, None]
        and nodes[consumer]["kind"] not in ("Gate", "Route")
        and consumer != spec["initial"]
        and nodes[consumer]["maps"][0] is None,
        "unprovable protected use",
    )
    protected_action = nodes[consumer]["action"]
    _require(
        sum(x["action"] == protected_action for x in nodes.values()) == 1, "ambiguous protected action"
    )
    protected = _executors(nodes[consumer])
    _require(
        all(protected.isdisjoint(_executors(x)) for key, x in nodes.items() if key != consumer),
        "ambiguous protected executor",
    )
    incoming = [e for e in spec["edges"] if e[1] == consumer]
    _require(
        incoming == [[witness, consumer, "approved", None, None]],
        "protected receiver requires a direct approval on every path",
    )
    # Refuse a replacement which leaves the protected pair reachable but
    # creates a new successful ingress that silently omits its obligation.
    successes = {n for n, outcome in spec["terminals"] if outcome == "completed"}
    links = {s: set() for s in [*nodes, *(n for n, _ in spec["terminals"])]}
    for start, end, event, *_ in spec["edges"]:
        if start != consumer or event != "succeeded":
            links[start].add(end)
    _require(
        successes and successes.isdisjoint(_walk([spec["initial"]], links)),
        "path completes without protected use",
    )
    # Freeze the witness subject, receiver, settings, and native branches.
    return ordered_bytes(
        [
            [[s, key, cfg, nodes[s]] for s, key, cfg in spec["nodes"] if s in (witness, consumer)],
            [e for e in spec["edges"] if e[0] in (witness, consumer)],
        ]
    )


@dataclass(frozen=True, slots=True)
class EditPolicy:
    """Compare each proposed replacement against the immutable outer contract.

    Strict protection pairs are (Gate state, consumer state). The Gate must
    approve the incumbent directly before consumption, on every ingress.
    """

    mode: str = "frozen"
    choices: frozenset[str] = frozenset()
    editable: frozenset[str] = frozenset()
    vocabulary: frozenset[str] = frozenset()
    protected: tuple[tuple[str, str], ...] = ()

    def __post_init__(self):
        _require(
            self.mode in ("frozen", "selectable", "restricted", "broad"), "invalid structural policy"
        )
        for field in ("choices", "editable", "vocabulary"):
            value = getattr(self, field)
            _require(type(value) in (set, frozenset, tuple, list), "invalid structural permission")
            if field == "choices":
                _require(
                    all(type(k) is str and re.fullmatch("[0-9a-f]{64}", k) for k in value),
                    "choice must name a complete content digest",
                )
            else:
                for k in value:
                    _name(k)
            object.__setattr__(self, field, frozenset(value))
        _require(
            bool(self.choices) == (self.mode == "selectable")
            and bool(self.editable) == (self.mode == "restricted"),
            "inconsistent structural grant",
        )
        _require(
            type(self.protected) is tuple
            and all(
                type(pair) is tuple and len(pair) == 2 and _name(pair[0]) != _name(pair[1])
                for pair in self.protected
            ),
            "bad protection pair",
        )

    def validate(self, original):
        _require(type(original) is Resolved, "expected an admitted graph")
        initial = audit_graph(original.manifest, original.digest)
        for witness, consumer in self.protected:
            _protected(initial, witness, consumer)
        return initial

    def check(self, original, candidate, *, port=None):
        """Enforce all structural constraints. This never authorizes an adoption."""
        _require(self.mode != "frozen", "frozen region")
        initial = self.validate(original)
        proposed = self.validate(candidate)
        _require(
            initial["deployment"] == proposed["deployment"]
            and initial["registry"] == proposed["registry"]
            and initial["limits"] == proposed["limits"]
            and initial["spec"]["schema"] == proposed["spec"]["schema"]
            and ordered_bytes(initial["shape"]) == ordered_bytes(proposed["shape"]),
            "different deployed interface or expansion envelope",
        )
        if self.mode == "selectable":
            _require(candidate.digest in self.choices, "not a selected trusted graph")
        if self.mode == "restricted":
            _require(
                _fixed_part(initial, self.editable) == _fixed_part(proposed, self.editable),
                "structural change outside editable interior",
            )
        if self.vocabulary:
            _require(
                all(k in self.vocabulary for _, k, _ in proposed["spec"]["nodes"])
                and set(proposed["guards"]) <= self.vocabulary,
                "symbol outside region vocabulary",
            )
        if port is not None:
            route = proposed["nodes"][proposed["spec"]["initial"]]
            _require(
                route["kind"] == "Route" and route["port"] == _name(port),
                "no compatible continuation route",
            )
        for witness, consumer in self.protected:
            _require(
                _protected(initial, witness, consumer) == _protected(proposed, witness, consumer),
                "immutable protected suffix changed",
            )
        return True


def verify_replacement(initial, proposed, edits, port):
    """Read a recorded adoption using the original site's constraints, without a live Region.

    Both manifests must already have passed audit_graph. Compare the frozen
    data directly, without asking a Region, builder or registry to accept it.
    """
    _require(
        type(edits) is dict
        and set(edits) == {"mode", "choices", "editable", "vocabulary", "protected"}
        and edits["mode"] in ("selectable", "restricted", "broad"),
        "invalid or frozen structural contract",
    )
    for key in ("choices", "editable", "vocabulary"):
        values = edits[key]
        _require(
            type(values) is list
            and all(type(s) is str for s in values)
            and values == sorted(set(values)),
            "noncanonical structural grant",
        )
        for value in values:
            if key == "choices":
                _require(re.fullmatch("[0-9a-f]{64}", value), "invalid candidate digest")
            else:
                _name(value)
    _require(
        bool(edits["choices"]) == (edits["mode"] == "selectable")
        and bool(edits["editable"]) == (edits["mode"] == "restricted"),
        "inconsistent recorded edit policy",
    )
    for key in ("deployment", "registry", "limits", "shape"):
        _require(
            ordered_bytes(initial[key]) == ordered_bytes(proposed[key]), "incompatible successor " + key
        )
    spec = proposed["spec"]
    _require(initial["spec"]["schema"] == spec["schema"], "successor changed schema")
    route = proposed["nodes"][spec["initial"]]
    _require(
        route["kind"] == "Route" and route["port"] == _name(port), "successor lacks compatible port"
    )
    if edits["choices"]:
        _require(_sha(ordered_bytes(proposed)) in edits["choices"], "unselected successor")
    if edits["editable"]:
        permitted = set(edits["editable"])
        _require(
            _fixed_part(initial, permitted) == _fixed_part(proposed, permitted),
            "unapproved structural change",
        )
    if edits["vocabulary"]:
        used = {key for _, key, _ in spec["nodes"]} | set(proposed["guards"])
        _require(used <= set(edits["vocabulary"]), "unapproved graph symbol")
    _require(type(edits["protected"]) is list, "missing protected path contract")
    for pair in edits["protected"]:
        _require(
            type(pair) is list and len(pair) == 2 and _name(pair[0]) != _name(pair[1]),
            "invalid protected path",
        )
        _require(
            _protected(initial, *pair) == _protected(proposed, *pair),
            "unapproved change to protected path",
        )
    return True

"""Trusted deployment settings. A preference is never an allocation or permission."""
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, field, fields
from enum import Enum
from types import MappingProxyType

from .budget import count, positive_seconds


class _Omitted(Enum):
    INHERIT = 'inherit'


INHERIT = _Omitted.INHERIT


def _name(text):
    if type(text) is not str or not text.strip() or '\0' in text:
        raise ValueError('nonempty identifier required')
    text.encode('utf-8')


@dataclass(frozen=True, slots=True, kw_only=True)
class Preferences:
    """Seconds. Omit to inherit. Only a procedural gate may be explicitly timeless."""
    operation_seconds: float | _Omitted = INHERIT
    gate_seconds: float | None | _Omitted = INHERIT
    approval_seconds: float | _Omitted = INHERIT
    amendment_seconds: float | _Omitted = INHERIT

    def __post_init__(self):
        for name, value in self.items():
            if name == 'gate_seconds' and value is None:
                continue
            object.__setattr__(self, name, positive_seconds(value))

    def items(self):
        for f in fields(self):
            value = getattr(self, f.name)
            if value is not INHERIT:
                yield f.name, value


@dataclass(frozen=True, slots=True, kw_only=True)
class Caps:
    """Independent ceilings imposed by deployment, in seconds."""
    operation_seconds: float | None = None
    gate_seconds: float | None = None
    approval_seconds: float | None = None
    amendment_seconds: float | None = None

    def __post_init__(self):
        for name, value in asdict(self).items():
            if value is not None:
                object.__setattr__(self, name, positive_seconds(value))


@dataclass(frozen=True, slots=True, kw_only=True)
class Scope:
    """Explicit scoped execution settings. Keep credentials and callbacks outside this record."""
    defaults: Preferences = Preferences()
    caps: Caps = Caps()
    bindings: Mapping[str, Preferences] = field(default_factory=dict)
    nodes: Mapping[str, Preferences] = field(default_factory=dict)
    delegated: frozenset[str] = frozenset()
    decision_limit: int = 16
    actor: str = 'owner'
    chooser_revision: str | None = None
    idle_uncertainty: str = 'hold'
    failure: str = 'hold'
    mapping_failure: str = 'hold'
    preparation_failure: str = 'hold'
    terminal_policy: str = 'hold'
    provenance_limit: int = 1024
    submission_limit: int = 256
    handoff: bool = False
    local_refusal: bool = True
    service_limit: int | None = None
    recipient_limits: tuple = ()
    footprints: tuple = ()

    def __post_init__(self):
        if type(self.defaults) is not Preferences or type(self.caps) is not Caps:
            raise ValueError('expected Preferences and Caps')
        if type(self.delegated) not in (set, frozenset) or not self.delegated <= {f.name for f in fields(Caps)}:
            raise ValueError('invalid preference delegation')
        object.__setattr__(self, 'delegated', frozenset(self.delegated))
        for key in ('bindings', 'nodes'):
            table = getattr(self, key)
            if not isinstance(table, Mapping):
                raise ValueError('expected preference mapping')
            copied = dict(table)
            for identity, values in copied.items():
                _name(identity)
                if type(values) is not Preferences or values.amendment_seconds is not INHERIT:
                    raise ValueError('invalid binding or node preferences')
            object.__setattr__(self, key, MappingProxyType(copied))
        count(self.decision_limit)
        if self.service_limit is not None and not count(self.service_limit):
            raise ValueError("service limit must be positive")
        if not count(self.provenance_limit) or not count(self.submission_limit):
            raise ValueError('positive provenance length required')
        _name(self.actor)
        if self.chooser_revision is not None:
            _name(self.chooser_revision)
        if type(self.idle_uncertainty) is not str or self.idle_uncertainty not in ('hold', 'terminate'):
            raise ValueError('unsupported idle action')
        for disposition in (self.failure, self.preparation_failure, self.mapping_failure):
            if type(disposition) is not str or disposition not in ('hold', 'route', 'end'):
                raise ValueError('unsupported failure action')
        if type(self.terminal_policy) is not str or self.terminal_policy not in ('hold', 'block', 'report'):
            raise ValueError('unsupported terminal policy')
        if type(self.handoff) is not bool or type(self.local_refusal) is not bool:
            raise ValueError('schedule choices require bool')
        if type(self.footprints) is not tuple or type(self.recipient_limits) is not tuple:
            raise ValueError('expected immutable schedule declarations')
        if self.footprints or self.recipient_limits:
            from ._isolation import Footprint, RecipientLimit
            if (any(type(x) is not Footprint for x in self.footprints)
                    or any(type(x) is not RecipientLimit for x in self.recipient_limits)):
                raise ValueError('invalid schedule declarations')


@dataclass(frozen=True, slots=True)
class _Value:
    preferred_seconds: float | None
    origin: str
    deployment_cap: float | None
    seconds: float | None


def _data(value):
    """Detach a closed declaration into the inert ordered JSON domain."""
    if isinstance(value, tuple):
        return [_data(x) for x in value]
    if isinstance(value, dict):
        return {k: _data(v) for k, v in value.items()}
    return value


@dataclass(frozen=True, slots=True)
class EffectiveScope:
    """Resolved once at admission. Policies can still narrow entry during execution."""
    settings: Scope
    resolved: Mapping[str, Mapping[str, _Value]]
    amendment: _Value
    recovery_chooser: Callable | None = field(repr=False, compare=False)

    def __getattr__(self, name):
        if name in Scope.__dataclass_fields__:
            return getattr(self.settings, name)
        raise AttributeError(name)

    def operation_seconds(self, node):
        values = self.resolved[node]
        return values['gate_seconds' if 'gate_seconds' in values else 'operation_seconds'].seconds

    def gate_seconds(self, node):
        return self.resolved[node]['gate_seconds'].seconds

    def approval_seconds(self, node):
        return self.resolved[node]['approval_seconds'].seconds

    @property
    def amendment_cap(self):
        return self.amendment.deployment_cap

    @property
    def amendment_seconds(self):
        return self.amendment.seconds

    def dump(self):
        settings = self.settings
        return {
            'version': 1,
            'resolved': {node: {k: asdict(v) for k, v in values.items()}
                         for node, values in self.resolved.items()},
            'amendment': asdict(self.amendment),
            'caps': asdict(settings.caps),
            'delegated': sorted(settings.delegated),
            'decision_limit': settings.decision_limit,
            'actor': settings.actor,
            'chooser_revision': settings.chooser_revision,
            'idle_uncertainty': settings.idle_uncertainty,
            'failure': settings.failure,
            'mapping_failure': settings.mapping_failure,
            'preparation_failure': settings.preparation_failure,
            'terminal_policy': settings.terminal_policy,
            'provenance_limit': settings.provenance_limit,
            'submission_limit': settings.submission_limit,
            'handoff': settings.handoff,
            'local_refusal': settings.local_refusal,
            'service_limit': settings.service_limit,
            'recipient_limits': [_data(asdict(x)) for x in settings.recipient_limits],
            'footprints': [_data(asdict(x)) for x in settings.footprints],
        }


def resolve(definition, scope, delegated, chooser):
    from .nodes.agent import Agent
    from .nodes.function import Function
    from .nodes.gate import Gate
    from ._isolation import validate_definition
    workflow = definition.preferences
    if scope is None and workflow is None:
        if any(edge.event == "not_entered" for edge in definition.edges):
            raise ValueError("not_entered requires scoped recovery")
        validate_definition(definition, None)
        return None
    if scope is None:
        scope = Scope()
    if type(scope) is not Scope or (workflow is not None and type(workflow) is not Preferences):
        raise ValueError('expected a typed scope and workflow preferences')
    if delegated is not None and (type(delegated) is not Preferences
                                  or not dict(delegated.items()).keys() <= scope.delegated):
        raise ValueError('run preference is not delegated')
    targets = {k: a for k, a in definition.actions.items() if isinstance(a, (Agent, Function, Gate))}
    if scope.nodes.keys() - targets.keys() or scope.bindings.keys() - {
            a.binding for a in targets.values() if isinstance(a, Agent)}:
        raise ValueError('unknown preference target')

    def value(key, stock, action=None, binding=None, node=None):
        selected, origin = stock, 'stock'
        declared = None
        if action is not None and action._explicit_timeout and key != 'approval_seconds':
            declared = Preferences(**{key: action.timeout})
        for source, layer in (('deployment', scope.defaults), ('workflow', workflow),
                              ('binding', binding), ('action', declared), ('node', node),
                              ('delegated', delegated)):
            if layer is None:
                continue
            preferred = getattr(layer, key)
            if preferred is not INHERIT:
                selected, origin = preferred, source
        cap = getattr(scope.caps, key)
        bounded = selected if cap is None else cap if selected is None else min(selected, cap)
        return _Value(selected, origin, cap, bounded)

    resolved = {}
    for key, action in targets.items():
        node = scope.nodes.get(key)
        binding = scope.bindings.get(action.binding) if isinstance(action, Agent) else None
        names = ('gate_seconds',) if isinstance(action, Gate) else ('operation_seconds', 'approval_seconds')
        for layer in (node, binding):
            if layer is not None and dict(layer.items()).keys() - set(names):
                raise ValueError('preference has no consumer at this node')
        resolved[key] = MappingProxyType({
            name: value(name, 300. if name == 'approval_seconds' else float(action.timeout),
                        action, binding, node)
            for name in names})
    result = EffectiveScope(scope, MappingProxyType(resolved), value('amendment_seconds', 300.), chooser)
    validate_definition(definition, result)
    return result

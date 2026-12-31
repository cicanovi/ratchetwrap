"""Declared scheduling point. Decisions are pure, bounded trusted callbacks.

Unlike a Function or Agent this declaration has no executor. Its proposals
must be rechecked by the serial coordinator before committing a work order.
"""
from dataclasses import dataclass, field
import inspect
from typing import Callable, Any

from ..plan import Plan, WorkOrder, default_selector, ReferenceLimits, _count, _ids
from .._plan_state import Disposition
from .._codec import ordered_bytes, read_bytes


@dataclass(frozen=True, slots=True)
class OrderResult:
    order: WorkOrder
    value: Any
    value_id: str
    settlement_id: str | None
    event: str
    # Only an actually settled, applicable result may provide this reference.
    evidence: Any = None


@dataclass(frozen=True, slots=True)
class Schedule:
    plan: Plan
    selection_grant: int
    routes: tuple[str, ...]
    scope: tuple[str, ...]
    settle: Callable[[OrderResult], Disposition]
    selector: Callable = default_selector
    completion: Callable | None = None
    limits: ReferenceLimits = ReferenceLimits()
    grant_supervision: str | None = None
    allow_exact_history: bool = False
    decision_sources: tuple[str, ...] = ()
    facts: Callable | None = None
    rich_decisions: bool = False
    refusal_limit: int = 8
    _configuration: bytes | None = field(default=None, repr=False)

    def __post_init__(self):
        if type(self.plan) is not Plan:
            raise ValueError('Schedule requires an approved plan')
        _count(self.selection_grant)
        object.__setattr__(self, 'routes', _ids(self.routes))
        object.__setattr__(self, 'scope', _ids(self.scope))
        self.plan.validate_scope(routes=self.routes, scope=self.scope)
        if type(self.limits) is not ReferenceLimits:
            raise ValueError("expected immutable ReferenceLimits")
        self.limits.validate(self.plan)
        if self.grant_supervision not in (None, "advisory", "strict") or type(self.allow_exact_history) is not bool:
            raise ValueError("invalid supervision or history mode")
        if not self.allow_exact_history and any(r.exact_picks for r in self.plan.history_rules):
            raise ValueError('exact historical picks exceed declared authority')
        object.__setattr__(self, 'decision_sources', _ids(self.decision_sources))
        if (len(self.decision_sources) > self.limits.decision_sources
                or not set(self.decision_sources) <= set(self.plan.information_sources)):
            raise ValueError('decision sources exceed deployed plan authority')
        _count(self.refusal_limit)
        if type(self.rich_decisions) is not bool:
            raise ValueError('rich_decisions must be Boolean')
        if self.decision_sources or self.facts is not None:
            object.__setattr__(self, 'rich_decisions', True)
        config = self.configuration
        if type(config) is not dict or not set(config) <= {'settle', 'selector', 'completion', 'facts'}:
            raise ValueError('configuration must name declared callback roles')
        for role in ('settle', 'selector', 'completion', 'facts'):
            fn = getattr(self, role)
            if fn is not None and (not callable(fn) or inspect.iscoroutinefunction(fn)):
                raise ValueError('scheduling callbacks must be synchronous trusted logic')
            if fn is None:
                if role in config:
                    raise ValueError('configuration for absent callback')
                continue
            try:
                signature = inspect.signature(fn)
            except (ValueError, TypeError) as exc:
                if role in config:
                    raise ValueError('configured callback must have inspectable signature') from exc
                continue
            try:
                signature.bind(None, None) if role in config else signature.bind(None)
            except TypeError as exc:
                raise ValueError('callback signature disagrees with declared configuration') from exc
        if self.settle is None or self.selector is None:
            raise ValueError('scheduling selector and settlement are required')


    @classmethod
    def configured(cls, *args, configuration, **kwargs):
        return cls(*args, _configuration=ordered_bytes(configuration), **kwargs)

    @property
    def configuration(self):
        if self._configuration is None:
            return {}
        if type(self._configuration) is not bytes:
            raise ValueError('configuration must be frozen ordered bytes')
        return read_bytes(self._configuration)

    def invoke(self, role, value):
        callback = getattr(self, role)
        config = self.configuration
        # Bind once at declaration. Never catch a callback's genuine TypeError
        # and retry using an alternative signature.
        return callback(value, config[role]) if role in config else callback(value)


@dataclass(frozen=True, slots=True)
class Return:
    """Separately policy-addressable, zero-executor order return control.

    The trusted chart must declare one unguarded succeeded edge to its
    scheduling point. Policy may refuse the turn; a consent requirement must
    use an explicitly declared Gate and is not discharged by its approval.
    """

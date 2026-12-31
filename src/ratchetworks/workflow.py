"""A small flat workflow definition; transition execution belongs upstream."""
import inspect
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from types import MappingProxyType
from typing import Any

from .context import Context
from .exceptions import DefinitionError
from .nodes.agent import Agent
from .nodes.function import Function
from .nodes.gate import Gate
from .nodes.schedule import Schedule, Return
from .nodes.route import Route
from .composition import _Managed, Subworkflow, Region, ParallelGroup
from .contracts import EffectContract
from .budget import positive_seconds
from .profile import Preferences
from .capabilities import Requirement
from .outcomes import Outcome

Guard = Callable[[Context], bool]


# Declared node kinds. A node's kind in the manifest is its class name.
_KIND_NAMES = frozenset({'Function', 'Agent', 'Gate', 'Schedule', 'Return', 'Route',
                         'Subworkflow', 'Region', 'ParallelGroup'})

@dataclass(frozen=True, slots=True)
class Edge:
    source: str
    target: str
    event: str
    guard: Guard | None = None
    callback_recovery: str | None = None


@dataclass(frozen=True, slots=True)
class NodeSpec:
    action: str
    effects: frozenset[str]
    charges: frozenset[str]
    resource: Callable | None
    requirements: tuple[Requirement, ...]
    effect_contract: EffectContract
    input_map: Callable[[Any], Any] | None = None
    output_map: Callable[[Any, Any], Any] | None = None
    mapped_type: Any = None
    callback_recovery: str | None = None
    approval_timeout: float | None = None
    order_input_map: Callable[[Any, Any, Any], Any] | None = None


def _names(values):
    if isinstance(values, str):
        raise DefinitionError("expected a collection of names")
    result = frozenset(values)
    if any(not isinstance(v, str) or not v.strip() for v in result):
        raise DefinitionError("names must be nonempty strings")
    return result


@dataclass(frozen=True, slots=True)
class Definition:
    name: str
    initial: str
    actions: Mapping[str, Function | Agent | Gate | Schedule | Return | Route]
    terminals: Mapping[str, Outcome]
    edges: tuple[Edge, ...]
    input_type: Any
    output_type: Any
    metadata: Mapping[str, NodeSpec]
    revision: str
    state_type: Any = None
    callback_recovery: str = "repeat"
    preferences: Preferences | None = None


def _recovery(value, *, optional=False):
    if (optional and value is None) or (type(value) is str and value in {"repeat", "hold"}):
        return value
    raise DefinitionError("callback_recovery must be repeat or hold")


class Workflow:
    """Mutable builder; each run consumes an independent frozen snapshot.

    For each source/event, guards are tried in declaration order by
    Python StateMachine. An unguarded fallback, if present, must be last.
    """

    def __init__(self, name: str, *, input_type: Any = None, output_type: Any = None, revision: str | None = None,
                 state_type: Any = None, callback_recovery: str = "repeat", preferences: Preferences | None = None):
        if not isinstance(name, str) or not name.strip():
            raise DefinitionError("workflow name must not be empty")
        if revision is not None and (not isinstance(revision, str) or not revision.strip()):
            raise DefinitionError("invalid revision")
        if preferences is not None and type(preferences) is not Preferences:
            raise DefinitionError("expected Preferences")
        self.preferences = preferences
        self.revision = revision or name
        self.name = name
        self.input_type = input_type
        self.output_type = output_type
        self.state_type = state_type
        self.callback_recovery = _recovery(callback_recovery)
        self._initial: str | None = None
        self._actions: dict[str, Function | Agent | Gate | Schedule | Return | Route] = {}
        self._metadata: dict[str, NodeSpec] = {}
        self._terminals: dict[str, Outcome] = {}
        self._edges: list[Edge] = []

    def _check_id(self, state: str) -> None:
        if not isinstance(state, str) or not state.strip():
            raise DefinitionError("state ID must not be empty")
        if state in self._actions or state in self._terminals:
            raise DefinitionError(f"duplicate state: {state}")

    def add(self, state: str, action: Function | Agent | Gate | Schedule | Return | Route, *, initial: bool = False,
            action_name: str | None = None, effects=(), charges=(), resource=None,
            requirements=(), effect_contract=None, input_map=None, output_map=None,
            mapped_type=None, callback_recovery=None, approval_timeout=None, order_input_map=None) -> "Workflow":
        self._check_id(state)
        # Schedule and Return are closed semantic kinds: their exact types
        # only. Function, Agent and Gate keep the accepted contract that an
        # author's subclass is the same kind of node. A node's declared kind
        # is its class name, so a subclass may not take a reserved kind name.
        exact = type(action) in (Function, Agent, Gate, Schedule, Return, Route, Subworkflow, Region, ParallelGroup)
        extended = (isinstance(action, (Function, Agent, Gate)) and not isinstance(action, (Schedule, Return, Route, _Managed))
                    and not getattr(action, "_managed", False) and type(action).__name__ not in _KIND_NAMES)
        if not exact and not extended:
            raise DefinitionError("unsupported node kind")
        action_name = state if action_name is None else action_name
        if not isinstance(action_name, str) or not action_name.strip():
            raise DefinitionError("invalid action name")
        effects, charges = _names(effects), _names(charges)
        requirements = tuple(requirements)
        if any(not isinstance(r, Requirement) for r in requirements):
            raise DefinitionError("invalid requirement")
        if resource is not None and not callable(resource):
            raise DefinitionError("resource must be a trusted selector")
        if effect_contract is not None and not isinstance(effect_contract, EffectContract):
            raise DefinitionError("invalid effect contract")
        if isinstance(action, Gate) and (effects or charges or requirements or effect_contract is not None):
            raise DefinitionError("gates cannot declare executor effects, charges or requirements")
        if order_input_map is not None and (input_map is not None or isinstance(action, (Gate, Schedule, Return, Route))):
            raise DefinitionError("order input mapping is exclusive and requires a worker")
        if isinstance(action, (Schedule, Return, Route)) and (effects or charges or requirements or resource is not None
                or effect_contract is not None or input_map is not None or output_map is not None
                or mapped_type is not None or approval_timeout is not None
                or (isinstance(action, (Return, Route)) and callback_recovery not in (None, "repeat"))):
            raise DefinitionError("schedule/return is a pure control point, not an executor")
        for mapper in (input_map, output_map, order_input_map):
            if mapper is not None and (not callable(mapper) or inspect.iscoroutinefunction(mapper)):
                raise DefinitionError("mapping must be a synchronous trusted callable")
        if isinstance(action, Gate) and (input_map is not None or output_map is not None):
            raise DefinitionError("gates cannot declare executor mappings")
        if mapped_type is not None and output_map is None:
            raise DefinitionError("mapped_type requires an output mapping")
        _recovery(callback_recovery, optional=True)
        if approval_timeout is not None:
            if isinstance(action, Gate):
                raise DefinitionError("Gate uses its own procedural timeout")
            approval_timeout = positive_seconds(approval_timeout)
        if initial and self._initial is not None:
            raise DefinitionError("only one initial state is permitted")
        self._metadata[state] = NodeSpec(action_name, effects, charges, resource,
                                         requirements, effect_contract or EffectContract(), input_map, output_map,
                                         mapped_type, (callback_recovery or "repeat") if isinstance(action, (Schedule, Return, Route))
                                         else callback_recovery, approval_timeout, order_input_map)
        self._actions[state] = action
        if initial:
            self._initial = state
        return self

    def add_terminal(self, state: str, *, outcome: Outcome = Outcome.COMPLETED) -> "Workflow":
        self._check_id(state)
        self._terminals[state] = Outcome(outcome)
        return self

    def connect(self, source: str, target: str, *, on: str = "succeeded",
                when: Guard | None = None, callback_recovery=None) -> "Workflow":
        if on not in {"succeeded", "failed", "timed_out", "exhausted", "approved", "rejected", "expired", "interrupted", "not_entered", "selected", "complete", "yield_case", "fresh", "resume"}:
            raise DefinitionError("unsupported action event")
        if when is not None and not callable(when):
            raise DefinitionError("guard must be callable")
        _recovery(callback_recovery, optional=True)
        self._edges.append(Edge(source, target, on, when, callback_recovery))
        return self

    def freeze(self) -> Definition:
        if self._initial is None or not self._terminals:
            raise DefinitionError("an initial action and a terminal are required")
        states = self._actions.keys() | self._terminals.keys()
        fallbacks: set[tuple[str, str]] = set()
        schedules = {name: action for name, action in self._actions.items() if isinstance(action, Schedule)}
        returns = {name for name, action in self._actions.items() if isinstance(action, Return)}
        routes = {name for name, action in self._actions.items() if isinstance(action, Route)}
        if routes:
            if routes != {self._initial} or any(e.target in routes for e in self._edges):
                raise DefinitionError("Route is a single fresh initial control")
            choices = [e for e in self._edges if e.source in routes]
            if (sorted(e.event for e in choices) != ["fresh", "resume"]
                    or any(e.guard is not None or e.callback_recovery not in (None, "repeat") for e in choices)):
                raise DefinitionError("Route requires exactly one unguarded fresh and resume branch")
        if returns and (not schedules or self._initial in returns):
            raise DefinitionError("Return requires an active scheduled route")
        if len(schedules) > 1:
            raise DefinitionError("A workflow can declare at most one scheduling point.")
        if not schedules and any(m.order_input_map is not None for m in self._metadata.values()):
            raise DefinitionError("order input mapping requires a declared schedule")
        edges = []
        for edge in self._edges:
            if edge.source not in self._actions or edge.target not in states:
                raise DefinitionError(f"invalid edge: {edge.source} -> {edge.target}")
            action = self._actions[edge.source]
            allowed = ({"approved", "rejected", "expired"} if isinstance(action, Gate)
                       else {"fresh", "resume"} if isinstance(action, Route)
                       else {"selected", "complete"} if isinstance(action, Schedule)
                       else {"succeeded"} if isinstance(action, Return)
                       else {"succeeded", "failed", "timed_out", "exhausted", "interrupted", "not_entered", "yield_case"})
            if edge.event == "not_entered" and self._terminals.get(edge.target) == Outcome.COMPLETED:
                raise DefinitionError("nonentry cannot earn completion")
            if edge.event == "yield_case" and (
                    not isinstance(action, Function) or getattr(action, "_managed", False) or edge.guard is not None
                    or (edge.target not in schedules and edge.target not in returns)):
                raise DefinitionError("yield_case requires an explicit unguarded scheduled landing")
            if edge.event not in allowed:
                raise DefinitionError("event incompatible with source node kind")
            if isinstance(action, Schedule) and edge.event == "selected":
                if edge.target not in action.routes or edge.guard is not None or edge.callback_recovery not in (None, "repeat"):
                    raise DefinitionError("selected routes must be declared, without custom guards")
                # The upstream chart selects the exact frozen order route. No
                # parallel transition interpreter or arbitrary state jump.
                from dataclasses import replace
                target = edge.target
                def route_guard(context, target=target):
                    return context.work_order is not None and context.work_order.task.route == target
                edge = replace(edge, guard=route_guard, callback_recovery="repeat")
            if isinstance(action, Return) and (edge.target not in schedules or edge.guard is not None):
                raise DefinitionError("Return requires one unguarded succeeded edge to its schedule")
            if edge.target in returns and isinstance(action, (Schedule, Return)):
                raise DefinitionError("Return cannot be a scheduling route or chained control")
            edges.append(edge)
            key = (edge.source, edge.event)
            if key in fallbacks:
                raise DefinitionError("unguarded fallback must be last")
            if edge.guard is None:
                fallbacks.add(key)
        for name in returns:
            if sum(e.source == name for e in edges) != 1 or not any(e.target == name for e in edges):
                raise DefinitionError("Return must have an incoming route and exactly one outgoing edge")
        for name, schedule in schedules.items():
            selected = [e.target for e in edges if e.source == name and e.event == "selected"]
            if len(selected) != len(set(selected)) or set(selected) != set(schedule.routes):
                raise DefinitionError("every declared order route requires exactly one selected edge")
            if any(r == name or r not in self._actions or isinstance(self._actions[r], (Schedule, Return)) for r in selected):
                raise DefinitionError("order routes must begin at worker or gate states")
            if not any(e.source == name and e.event == "complete" for e in edges):
                raise DefinitionError("schedule requires a declared completion route")
        outgoing: dict[str, set[str]] = {name: set() for name in states}
        reverse: dict[str, set[str]] = {name: set() for name in states}
        for edge in edges:
            outgoing[edge.source].add(edge.target)
            reverse[edge.target].add(edge.source)
        for name in self._actions:
            if not outgoing[name]:
                raise DefinitionError(f"non-terminal action has no outgoing transition: {name}")
        reachable = {self._initial}
        stack = [self._initial]
        while stack:
            current = stack.pop()
            for target in outgoing[current]:
                if target not in reachable:
                    reachable.add(target)
                    stack.append(target)
        unreachable_actions = sorted(self._actions.keys() - reachable)
        if unreachable_actions:
            raise DefinitionError(f"unreachable action states: {', '.join(unreachable_actions)}")
        if not (self._terminals.keys() & reachable):
            raise DefinitionError("workflow has no reachable terminal state")
        unreachable_terminals = sorted(self._terminals.keys() - reachable)
        if unreachable_terminals:
            raise DefinitionError(f"unreachable terminal states: {', '.join(unreachable_terminals)}")
        terminating = set(self._terminals)
        stack = list(self._terminals)
        while stack:
            current = stack.pop()
            for source in reverse[current]:
                if source not in terminating:
                    terminating.add(source)
                    stack.append(source)
        trapped = sorted(self._actions.keys() - terminating)
        if trapped:
            raise DefinitionError(f"action states cannot reach any terminal: {', '.join(trapped)}")
        return Definition(self.name, self._initial,
                          MappingProxyType(dict(self._actions)),
                          MappingProxyType(dict(self._terminals)),
                          tuple(edges), self.input_type, self.output_type,
                          MappingProxyType(dict(self._metadata)), self.revision, self.state_type,
                          _recovery(self.callback_recovery), self.preferences)

    def to_dot(self) -> str:
        from .integrations.visualization import to_dot
        return to_dot(self.freeze())

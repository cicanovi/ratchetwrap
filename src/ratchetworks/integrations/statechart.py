"""Compile definitions through the public Python StateMachine API."""
from types import SimpleNamespace

from statemachine.exceptions import InvalidDefinition
from statemachine.io import create_machine_class_from_definition

from ..context import Context
from ..exceptions import DefinitionError
from ..workflow import Definition, Guard
from ..nodes.schedule import Schedule


def _condition(predicate: Guard):
    def evaluate(rw_context: Context) -> bool:
        result = predicate(rw_context)
        if type(result) is not bool:
            raise TypeError("guard must return bool")
        return result
    return evaluate


def _acknowledge_edge(ordinal):
    # StateMachine invokes this action only on its actual winning transition.
    # Invocation-local carrier; no hidden application Context field or guard
    # pre-selection. The caller validates one exact acknowledgement.
    def acknowledge(rw_edge_trace):
        rw_edge_trace.append(ordinal)
    return acknowledge


class _Chart:
    """Keep upstream values separate from attribute names and public state IDs."""

    def __init__(self, machine):
        self._machine = machine
        self.send = machine.send

    @property
    def configuration_values(self) -> list[str]:
        return [name for (name,) in self._machine.configuration_values]


def compile_chart(definition: Definition, *, restored: str | None = None, acknowledge: bool = False):
    if restored is not None and restored not in definition.actions and restored not in definition.terminals:
        raise ValueError("unsupported stored chart configuration")
    # Internal identifiers cannot collide with user IDs or upstream attributes.
    ids = {state: f"rw_state_{i}" for i, state in
           enumerate((*definition.actions, *definition.terminals))}
    states = {
        ids[state]: {
            # StateChart also checks attribute assignments against state values.
            "value": (state,),
            "initial": state == definition.initial,
            "final": state in definition.terminals,
        }
        for state in ids
    }
    trace = acknowledge or any(isinstance(a, Schedule) for a in definition.actions.values())
    for ordinal, edge in enumerate(definition.edges):
        transition = {"target": ids[edge.target]}
        if trace:
            transition["on"] = _acknowledge_edge(ordinal)
        if edge.guard is not None:
            transition["cond"] = _condition(edge.guard)
        states[ids[edge.source]].setdefault("on", {}).setdefault(
            edge.event, []).append(transition)
    # The factory consumes transition dictionaries and registers classes by
    # qualified name. Keep one shared key and dispose of each translation.
    try:
        cls = create_machine_class_from_definition("RatchetWorksChart", states=states)
    except InvalidDefinition as exc:
        raise DefinitionError(str(exc)) from exc
    cls.allow_event_without_transition = False
    cls.catch_errors_as_events = False
    if restored is None:
        return _Chart(cls())
    chart = _Chart(cls(model=SimpleNamespace(state=(restored,))))
    if tuple(chart.configuration_values) != (restored,):
        raise ValueError("upstream chart restoration disagrees with checkpoint")
    return chart

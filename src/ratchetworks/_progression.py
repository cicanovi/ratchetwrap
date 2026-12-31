"""Exact native edge identity and immutable scheduled return origin.

This module validates facts emitted by the chart, never selects a transition
or evaluates a guard. The same relation is used for live and cold paths.
"""
from dataclasses import dataclass, asdict, replace

from .plan import PlanError


def check_edge(edges, ordinal, source, event, target):
    if type(ordinal) is not int or not 0 <= ordinal < len(edges):
        raise PlanError('invalid native edge ordinal')
    edge = edges[ordinal]
    if isinstance(edge, (list, tuple)):
        triple = (edge[0], edge[2], edge[1])
    else:
        triple = (edge.source, edge.event, edge.target)
    if triple != (source, event, target):
        raise PlanError('native edge identity differs from declared transition')


@dataclass(frozen=True, slots=True)
class PendingOrigin:
    order_id: str
    operation_id: str
    source: str
    event: str
    edge_ordinal: int
    landing: str
    value_id: str
    producer_operation_id: str | None
    control_operation_id: str | None = None
    control_edge_ordinal: int | None = None

    def __post_init__(self):
        if (type(self.edge_ordinal) is not int or self.edge_ordinal < 0
                or any(type(x) is not str or not x for x in
                       (self.order_id, self.operation_id, self.source, self.event, self.landing, self.value_id))
                or any(x is not None and (type(x) is not str or not x)
                       for x in (self.producer_operation_id, self.control_operation_id))
                or (self.control_operation_id is None) != (self.control_edge_ordinal is None)
                or self.control_edge_ordinal is not None and (
                    type(self.control_edge_ordinal) is not int or self.control_edge_ordinal < 0)):
            raise ValueError('invalid typed native origin')

    def as_data(self):
        return asdict(self)


def advance_origin(origin, *, order_id, operation_id, source, event, ordinal,
                   target, value_id, producer, schedule, returns):
    if source in returns:
        if (origin is None or origin.landing != source or origin.order_id != order_id
                or origin.control_operation_id is not None or target != schedule or event != 'succeeded'
                or origin.value_id != value_id or origin.producer_operation_id != producer
                or operation_id == origin.operation_id):
            raise PlanError('return control lacks exact pending origin')
        return replace(origin, control_operation_id=operation_id, control_edge_ordinal=ordinal)
    if origin is not None:
        raise PlanError('new chart choice before pending origin discharged')
    if source != schedule and (target == schedule or target in returns) and order_id is not None:
        return PendingOrigin(order_id, operation_id, source, event, ordinal, target, value_id, producer)
    if target in returns:
        raise PlanError('Return requires active order origin')
    return None


def matches_origin(value, expected):
    if expected is None:
        return value is None
    return (type(value) is dict and tuple(value) == tuple(expected)
            and all(type(value[k]) is type(v) and value[k] == v for k, v in expected.items()))

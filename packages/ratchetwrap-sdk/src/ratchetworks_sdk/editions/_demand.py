"""The most a definition can use (L1). A request: Core still reserves, debits and refuses."""
from __future__ import annotations

from collections.abc import Iterable, Mapping
import math
from types import MappingProxyType, SimpleNamespace
from typing import Any

import ratchetworks as rw

from ..components.systems import Scope
from ..kernel import Blueprint, Built, Fragment, Graph, Pipeline, Step
from ..kernel._structure import structure
from ._values import Row, require

_WORDS = ("turns", "dispatches", "decisions", "named", "capacity", "bytes", "seconds", "bindings")
# Native turn, dispatch and decision costs for one visit, by action type.
COSTS: dict[type, tuple[int, int, int]] = {
    rw.Function: (2, 1, 0), rw.Agent: (2, 1, 0), rw.Subworkflow: (2, 1, 0), rw.ParallelGroup: (2, 1, 0), rw.Gate: (2, 0, 1)}


def _count(name: str, value: object, least: int = 0) -> int:
    require(type(value) is int and value >= least, name)
    return value  # type: ignore[return-value]


def _names(value: Iterable[str]) -> frozenset[str]:
    require(not isinstance(value, (str, bytes, Mapping)), "bindings")
    entries = tuple(value)
    require(all(type(v) is str and v.strip() for v in entries), "bindings")
    return frozenset(entries)


def _seconds(value: Any) -> float:
    try:
        require(type(value) in (int, float) and math.isfinite(value) and value >= 0, "seconds")
        return float(value)
    except OverflowError as e:
        raise ValueError("seconds") from e


class Demand:
    """Native debit bounds and ancillary estimates, never an authorization.

    Authored numbers are declarations. For derived work, numeric ancillary
    subtotals retain known contributions only. Consult describe() or excess()
    before treating them as bounds. unknown concerns native finiteness.
    """
    _unmeasured: bool
    __slots__ = ("turns", "dispatches", "decisions", "named", "capacity", "bytes", "seconds", "bindings", "unknown", "_unmeasured", "_price", "_reserved", "_coupled")
    turns: int
    dispatches: int
    decisions: int
    named: Mapping[str, int]
    capacity: int
    bytes: int
    seconds: float
    bindings: frozenset[str]
    unknown: tuple[str, ...]

    def __init__(self, turns: int, dispatches: int, named: Mapping[str, int] | None = None, /, *, decisions: int = 0,
                 capacity: int = 1, bytes: int = 0, seconds: float = 0.0, bindings: Iterable[str] = (),
                 **charges: int) -> None:
        require(named is None or isinstance(named, Mapping), "named")
        given = {} if named is None else dict(named)
        require(not given.keys() & charges.keys(), "named")
        given.update(charges)
        for name, value in given.items():
            require(type(name) is str and name.strip(), "named")
            _count(name, value)
        put = object.__setattr__
        put(self, "turns", _count("turns", turns))
        put(self, "dispatches", _count("dispatches", dispatches))
        put(self, "decisions", _count("decisions", decisions))
        put(self, "capacity", _count("capacity", capacity, 1))
        put(self, "bytes", _count("bytes", bytes))
        put(self, "seconds", _seconds(seconds))
        put(self, "bindings", _names(bindings))
        put(self, "named", MappingProxyType(given))
        put(self, "unknown", ())
        put(self, "_unmeasured", False)
        put(self, "_price", None)
        put(self, "_reserved", frozenset())
        put(self, "_coupled", frozenset())

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError("a demand cannot be changed")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("a demand cannot be changed")

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Demand) and self.describe() == other.describe()

    def __hash__(self) -> int:
        if self._price is not None or self._reserved:
            return hash((_freeze(_raw(self)), self._price, self._reserved, self._coupled,
                         self.capacity, self.bytes, self.seconds, self.bindings, self._unmeasured))
        return hash((self.turns, self.dispatches, self.decisions, tuple(sorted(self.named.items())),
                     self.capacity, self.bytes, self.seconds, self.bindings, self.unknown, self._unmeasured))

    @staticmethod
    def open(*reasons: str) -> Demand:
        require(reasons and all(type(r) is str and r for r in reasons), "unknown")
        result = Demand(0, 0)
        object.__setattr__(result, "unknown", tuple(dict.fromkeys(reasons)))
        return result

    def _join(self, other: Demand, *, debit: Any, capacity: Any, seconds: Any) -> Demand:
        if self.unknown or other.unknown:
            return _unknown((*self.unknown, *other.unknown), self.named.keys() | other.named.keys())
        a, left, ga, sa = _parts(self)
        b, right, gb, sb = _parts(other)
        prices = {k: _combine(left.get(k, {}), right.get(k, {}), max) for k in left.keys() | right.keys()}
        coupled = self._coupled | other._coupled
        if debit is _add and capacity is max:
            coupled |= _at_risk(left, other._reserved)
        return _priced(_combine(a, b, debit), prices, _combine(ga, gb, debit), sa or sb,
                       self._unmeasured or other._unmeasured, capacity=capacity(self.capacity, other.capacity),
                       bytes=max(self.bytes, other.bytes), seconds=seconds(self.seconds, other.seconds),
                       bindings=self.bindings | other.bindings,
                       reserved=self._reserved | other._reserved, coupled=coupled)

    def then(self, other: Demand) -> Demand:
        return self._join(other, debit=_add, capacity=max, seconds=_add)

    def either(self, other: Demand) -> Demand:
        return self._join(other, debit=max, capacity=max, seconds=max)

    def beside(self, other: Demand) -> Demand:
        return self._join(other, debit=_add, capacity=_add, seconds=max)

    def times(self, n: int | None) -> Demand:
        if n is None:
            return _unknown((*self.unknown, "repeat without a limit"), self.named)
        _count("times", n)
        if self.unknown:
            return self
        b, columns, grants, slot = _parts(self)
        return _priced(_scale(b, n), columns if n else {}, _scale(grants, n), bool(n and slot),
                       self._unmeasured and n != 0, capacity=self.capacity, bytes=self.bytes,
                       seconds=self.seconds*n, bindings=self.bindings,
                       reserved=self._reserved if n else frozenset(),
                       coupled=self._coupled | _at_risk(columns, self._reserved) if n > 1 else
                               self._coupled if n else frozenset())

    def excess(self, ceilings: Mapping[str, Any]) -> tuple[str, ...]:
        if self.unknown:
            return tuple("unknown: " + reason for reason in self.unknown)
        require(isinstance(ceilings, Mapping), "ceilings")
        allowed = ceilings.get("named", {})
        require(isinstance(allowed, Mapping), "named")
        for name, value in allowed.items():
            require(type(name) is str and name.strip(), "named")
            _count(name, value)
        over = [k for k in ("turns", "dispatches", "decisions") if getattr(self, k) > _count(k, ceilings.get(k, 0))]
        over += [f"named.{k}" for k in sorted(self.named) if self.named[k] > allowed.get(k, 0)]
        over += [k for k in ("capacity", "bytes") if getattr(self, k) > _count(k, ceilings.get(k, 0))]
        if "seconds" in ceilings and self.seconds > _seconds(ceilings["seconds"]):
            over.append("seconds")
        over += [f"bindings.{k}" for k in sorted(self.bindings - _names(ceilings.get("bindings", ())))]
        if self._unmeasured:
            over.append("unknown: bytes")  # omitted byte limit means zero
            if "seconds" in ceilings:
                over.append("unknown: seconds")
        return tuple(over)

    def budget(self, *, deadline: float | None = None) -> rw.Budget:
        require(not self.unknown, "unknown demand: " + ", ".join(self.unknown))
        return rw.Budget(self.turns, self.dispatches, dict(self.named), deadline_seconds=deadline)

    def describe(self) -> Row:
        row: Row = {k: getattr(self, k) for k in _WORDS}
        if self._unmeasured:
            row.update(unknown_dimensions={"bytes": "opaque transfer", "seconds": "opaque duration"})
        if self._price is not None or self._reserved:
            b, columns, grants, slot = _parts(self)
            row["pricing_v1"] = dict(base=dict(sorted(b.items())), unit=dict(sorted(columns.items())),
                                     nominal=dict(sorted(grants.items())), slot=slot)
            if self._reserved:
                row["pricing_v1"].update(reserved=sorted(self._reserved), coupled=sorted(self._coupled))
        return dict(row, named=dict(self.named), bindings=sorted(self.bindings), unknown=list(self.unknown))


# Sparse private vectors. Three fixed coordinates, with a separate namespace
# for allocations. No solver objects, actions or caller mappings survive.
def _combine(a, b, op):
    return {k: op(a.get(k, 0), b.get(k, 0)) for k in dict.fromkeys((*a, *b))}


def _scale(v, n):
    return {k: x * n for k, x in v.items()}


def _freeze(v):
    return tuple(sorted(v.items()))


def _vector(t, d, r=0, named=None):
    result = {"turns": t, "dispatches": d, "decisions": r}
    if named is not None:
        result.update((":" + k, v) for k, v in named.items())
    return result


def _raw(d):
    return _vector(d.turns, d.dispatches, d.decisions, d.named)


def _parts(d):
    if d._price is None:
        return _raw(d), {}, dict(d.named), False
    b, columns, grants, slot = d._price
    return dict(b), {k: dict(v) for k, v in columns}, dict(grants), slot


def _evaluate(base, columns, grants, slot):
    cost = dict(base)
    cost["dispatches"] += int(slot)
    for k, column in columns.items():
        for axis, amount in column.items():
            cost[axis] = cost.get(axis, 0) + amount * grants[k]
    # A capped coordinate governs payment. Do not feed its induced use
    # back into the pool (or into another operand at the next join).
    names = {k: v if k in columns else max(v, cost.get(":" + k, 0))
             for k, v in grants.items()}
    return cost, names


def _at_risk(columns, required):
    # A sponsored payment can deplete other keys too. Carry these
    # constraints until *all* sponsors of the composed request are known.
    return frozenset(k for k in required if any(v.get(":" + k, 0) for v in columns.values()))


def _priced(base, columns, grants, slot, unmeasured, *, reserved=frozenset(), coupled=frozenset(), **resources):
    if coupled.intersection(columns):
        return _unknown(("child reservation competes with a prior ranking payment",), grants)
    cost, names = _evaluate(base, columns, grants, slot)
    if columns:
        names = dict(sorted(names.items()))
    result = Demand(cost["turns"], cost["dispatches"], names, decisions=cost["decisions"], **resources)
    object.__setattr__(result, "_reserved", reserved)
    object.__setattr__(result, "_coupled", coupled)
    if columns or slot:
        frozen = (_freeze(base), _freeze({k: _freeze(v) for k, v in columns.items()}),
                  _freeze(grants), slot)
        object.__setattr__(result, "_price", frozen)
    return _projection(result, unmeasured)


def _unknown(reasons, names):
    result = Demand.open(*reasons)
    object.__setattr__(result, "named", MappingProxyType(dict.fromkeys(names, 0)))
    return result


def _projection(fresh: Demand, unmeasured: bool) -> Demand:
    # Internal construction only, never update one of the operands.
    object.__setattr__(fresh, "_unmeasured", unmeasured)
    return fresh


def _add(a: Any, b: Any) -> Any:
    return a + b


def demand(definition: object, /, *, scope: Scope | None = None, limits: Mapping[str, int] | None = None) -> Demand:
    """Walk the native lowering without guessing a state, revision, worker or order."""
    from ._parts import ExecutionPlan
    from ._station import _scoped
    from ._systems import BoundSeries, ReviewedSeries, Series
    from ._pattern import Binding

    if scope is not None and type(scope) is not Scope:
        raise TypeError("expected Scope")
    require(limits is None or isinstance(limits, Mapping), "limits")
    finite = {} if limits is None else dict(limits)
    for k, count in finite.items():
        require(type(k) is str and k.strip(), "limits")
        _count(k, count)
    if isinstance(definition, Series):
        return Demand.open("Series needs a worker")
    if isinstance(definition, (ReviewedSeries, Binding)):
        return Demand.open("reviewed work needs its plan and mode")
    if isinstance(definition, Built):
        definition = definition.source
    if isinstance(definition, Blueprint):
        if definition.fragment is None:
            return Demand.open("opaque blueprint")
        definition = definition.fragment
    if isinstance(definition, Graph):
        definition = definition.fragment()
    if isinstance(definition, BoundSeries):
        definition = definition.lower()
    elif isinstance(definition, ExecutionPlan):
        if scope is None:
            return Demand.open("ExecutionPlan needs a Scope")
        probe, work = definition.lower(scope)
        definition = work if probe is None else Pipeline(probe, work)
    elif callable(getattr(definition, "lower", None)):
        if scope is None:
            return Demand.open(f"{type(definition).__name__} needs a Scope")
        definition = _scoped(definition, scope)
    if isinstance(definition, Fragment):
        fragment = definition
    elif callable(definition) and not callable(getattr(definition, "__parts__", None)):
        fragment = Step("step", definition)
    else:
        fragment = structure(definition).lower()
    return _graph(fragment, finite)


def _child(action, grant, limits, cache, active, repeated=False):
    if type(action) is not rw.Subworkflow:
        return Demand.open("opaque child")
    target = getattr(action.target, "definition", action.target)
    if target is None or not hasattr(target, "actions"):
        return Demand.open("opaque child")
    # Each call is a separate grant boundary. Explicit limits describe this
    # child's ledger, never a cap on its parent or another placement.
    fixed = grant is not None
    effective = grant.named if fixed else limits
    key = (id(target), _freeze(effective))
    if id(target) in active:
        return Demand.open("recursive child")
    if key not in cache:
        nodes = [SimpleNamespace(name=k, action=a, metadata={"charges": sorted(target.metadata[k].charges)})
                 for k, a in target.actions.items()]
        links = [SimpleNamespace(source=e.source, target=e.target, on=e.event) for e in target.edges]
        graph = SimpleNamespace(nodes=nodes, links=links, entry=target.initial, terminals=target.terminals.items())
        cache[key] = _graph(graph, effective, cache, active | {id(target)})
    sub = cache[key]
    if sub.unknown:
        return _unknown(sub.unknown, sub.named.keys() | grant.named.keys()) if fixed else sub
    if fixed:
        if not grant.turns or not sub.named.keys() <= grant.named.keys():
            return _unknown(("missing child turns or allocation",), sub.named.keys() | grant.named.keys())
        base, columns, nominal, slot = _parts(sub)
        # Reprice lap opportunities against the *actual* grant, including
        # surplus units and explicit zeros. Reservations include headroom.
        grant_pool = {k: grant.named[k] if k in columns else v for k, v in nominal.items()}
        cost, need = _evaluate(base, columns, grant_pool, slot)
        # Capping a payment does not cap a fixed nested reservation.
        # The base includes earlier non-ranked debits on that coordinate.
        if (any(base.get(":" + k, 0) > grant.named[k] for k in sub._reserved)
                or cost["turns"] > grant.turns or cost["dispatches"] > grant.dispatches
                or any(v > grant.named[k] for k, v in need.items())):
            return _unknown(("insufficient child grant",), sub.named.keys() | grant.named.keys())
        sub = _projection(Demand(grant.turns, grant.dispatches, grant.named, decisions=cost["decisions"],
                                 capacity=sub.capacity, bytes=sub.bytes, seconds=sub.seconds, bindings=sub.bindings),
                          sub._unmeasured)
        # This explicit reservation replaces *all* descendant constraints.
        # An implicit call, in contrast, passes its floors through unchanged.
        object.__setattr__(sub, "_reserved", frozenset(k for k, n in grant.named.items() if n))
    elif repeated and sub._price:
        return _unknown(("repeated implicit child depends on remaining pool",), sub.named)
    elif not sub.turns:
        sub = sub.then(Demand(1, 0))
    return sub.then(Demand(0, 0, bytes=action.max_bytes, bindings=action.bindings or ()))


def _members(group, limits, cache, active, repeated):
    explicit, implicit = [], []
    for m in group.members:
        grant = m.grant or m.child.grant
        (explicit if grant else implicit).append(_child(m.child, grant, limits, cache, active, repeated))
    if not explicit and not implicit:
        return Demand.open("empty group")
    all_costs = explicit + implicit
    total = all_costs[0]
    for member in all_costs[1:]:
        total = total.beside(member)
    if total.unknown:
        return total
    if len(implicit) > 1:
        if any(child._price for child in implicit):
            return _unknown(("implicit division depends on the remaining pool",), total.named)
        # After explicit reservations the first n % m members get one
        # extra. Member i (one-based) requiring d needs m*(d-1)+i left.
        floor, used = {}, {}
        for i, child in enumerate(implicit, 1):
            v = _raw(child)
            del v["decisions"]
            used = _combine(used, v, _add)
            floor = _combine(floor, {k: len(implicit)*(x-1)+i for k, x in v.items() if x}, max)
        delta = {k: floor.get(k, 0) - x for k, x in used.items()}
        total = total.then(Demand(delta["turns"], delta["dispatches"],
                                  {k[1:]: v for k, v in delta.items() if k.startswith(":")}))
    # Fresh object, with serial child peaks kept distinct from local width.
    result = total.then(Demand(0, 0, bytes=group.max_bytes))
    object.__setattr__(result, "capacity", min(total.capacity, group.capacity))
    return result


def _visit(node, limits, cache, active, repeated):
    action = node.action
    if type(action) is rw.Schedule:
        if action.selection_grant == 0 and action.plan.required:
            return Demand(0, 0)
        return Demand.open("schedule admits service without selection")
    cost = COSTS.get(type(action))
    if cost is None:
        return Demand.open(f"no native cost for {type(action).__name__}")
    turns, dispatches, decisions = cost
    binding = getattr(action, "binding", None)
    own = Demand(turns, dispatches, {c: 1 for c in node.metadata.get("charges", ())}, decisions=decisions,
                 bindings=(binding,) if type(binding) is str else ())
    if type(action) is rw.Subworkflow:
        return own.then(_child(action, action.grant, limits, cache, active, repeated))
    if type(action) is rw.ParallelGroup:
        return own.then(_members(action, limits, cache, active, repeated))
    return _projection(own, True)


def _graph(fragment, limits, cache=None, active=frozenset()):
    nodes = {n.name: n for n in fragment.nodes}
    declarations = Demand(0, 0, {c: 0 for n in nodes.values() for c in n.metadata.get("charges", ())})
    ends = {name for name, _ in fragment.terminals}
    if fragment.entry in ends and fragment.entry not in nodes:
        return declarations
    cache = {} if cache is None else cache
    after = {name: [] for name in nodes}
    edges = {name: [] for name in nodes}
    for i, link in enumerate(fragment.links):
        # All scheduler outcomes are covered by the admission proof or
        # its explicit refusal above. Never cost a filtered poll as a task.
        if type(nodes[link.source].action) is rw.Schedule:
            continue
        if link.target not in ends:
            if link.target not in nodes:
                return declarations.then(Demand.open("opaque target"))
            after[link.source].append(link.target)
        edges[link.source].append((link.on, i, link.target))
    group = _components(fragment.entry, after)
    members = {}
    for name, number in group.items():
        members.setdefault(number, []).append(name)
    done = {}
    for number in sorted(members):
        names = members[number]
        repeated = len(names) > 1 or names[0] in after[names[0]]
        cost = {n: _visit(nodes[n], limits, cache, active, repeated) for n in names}
        total = _cycle(names, cost, edges, nodes, limits) if repeated else cost[names[0]]
        onward = {group[t] for name in names for t in after[name]} - {number}
        rest = [done[n] for n in sorted(onward)]
        for choice in rest[1:]:
            rest[0] = rest[0].either(choice)
        done[number] = total.then(rest[0]) if rest else total
    return done[group[fragment.entry]].then(declarations)


def _paid(action, event):
    # This concerns routed events of exact direct actions, never a
    # diagnostic. Local not_entered is downstream of the intent debit.
    # A preparation hold for failed is unpaid unless prepare cannot fail.
    return event in ("succeeded", "not_entered", "timed_out", "interrupted") or (
        event == "failed" and type(action) is rw.Function and action.input_type is None)


def _cycle(names, cost, edges, nodes, limits):
    # A segment between two certified payments cannot revisit a vertex.
    # Guards are never invoked. Preserve parallel free alternatives.
    residual = {n: [] for n in names}
    incoming = dict.fromkeys(names, 0)
    ranks, sponsor = set(), {}
    for n in names:
        node = nodes[n]
        if type(node.action) in (rw.Function, rw.Agent):
            candidates = [c for c in node.metadata.get("charges", ()) if c in limits]
            if candidates:
                sponsor[n] = min(candidates, key=lambda c: (limits[c], c))
        for event, ordinal, target in edges[n]:
            if target not in incoming:
                continue
            if n in sponsor and _paid(node.action, event):
                ranks.add(sponsor[n])
            else:
                residual[n].append(target)
                incoming[target] += 1
    ready = [n for n, degree in incoming.items() if not degree]
    while ready:
        for target in residual[ready.pop()]:
            incoming[target] -= 1
            if not incoming[target]:
                ready.append(target)
    aggregate = Demand(0, 0)
    for n in names:
        aggregate = aggregate.then(cost[n])
    if any(incoming.values()):
        return aggregate.then(Demand.open(f"cycle through {min(names)} has no proven paid cut"))
    if aggregate.unknown:
        return aggregate

    passes = 1 + sum(limits[k] for k in ranks)
    grants, limited, payments = {}, {}, {}
    # Co-occurring encounters add. A unit of a given sponsor can pay at
    # most one worker, so that one-payment vector uses coordinate maxima.
    segment = _vector(0, 0)
    for n in names:
        if n in sponsor:
            k = sponsor[n]
            segment["turns"] += 1
            payments[k] = _combine(payments.get(k, {}), _vector(1, 1, named=cost[n].named), max)
            for c in cost[n].named:
                if c in limits:
                    limited[c] = min(limits[c], limited.get(c, 0) + min(passes, limits[k]))
                else:
                    grants[c] = grants.get(c, 0) + min(passes, limits[k])
        else:
            segment = _combine(segment, _raw(cost[n]), _add)
            grants = _combine(grants, _scale(cost[n].named, passes), _add)
    grants = _combine(grants, limited, _add)
    columns = {k: _combine(segment if k in ranks else {}, payments.get(k, {}), _add)
               for k in ranks | payments.keys()}
    return _priced(segment, columns, grants, True, aggregate._unmeasured, capacity=aggregate.capacity,
                   bindings=aggregate.bindings, bytes=aggregate.bytes, seconds=aggregate.seconds * passes,
                   reserved=aggregate._reserved,
                   coupled=aggregate._coupled | _at_risk(columns, aggregate._reserved))


def _components(start: str, after: Mapping[str, list[str]]) -> dict[str, int]:
    """Tarjan without recursion. A component's number is larger than that of every component it reaches."""
    index: dict[str, int] = {}
    low: dict[str, int] = {}
    held: list[str] = []
    found: dict[str, int] = {}
    number = 0
    work: list[tuple[str, int]] = [(start, 0)]
    while work:
        name, position = work.pop()
        if position == 0:
            index[name] = low[name] = len(index)
            held.append(name)
        elif position > 0:
            low[name] = min(low[name], low[after[name][position-1]])
        for i in range(position, len(after[name])):
            target = after[name][i]
            if target not in index:
                work += [(name, i+1), (target, 0)]
                break
            if target not in found:
                low[name] = min(low[name], index[target])
        else:
            if low[name] == index[name]:
                while True:
                    member = held.pop()
                    found[member] = number
                    if member == name:
                        break
                number += 1
    return found

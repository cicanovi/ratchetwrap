"""Composed systems (L4): offers and a decision desk, work over keys, and one reviewed child per key."""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from dataclasses import KW_ONLY, dataclass
from functools import partial
import json
from pathlib import Path
import shutil
from typing import TYPE_CHECKING, Any, Literal

import ratchetworks as rw
from ratchetworks import Criterion, Disposition, OrderResult

from .. import Assembly, Batch, Blueprint, Cell, Eligible, Fragment, Pipeline, Refinement, Scope, SubjectReview, WorkQueue, pin
from ..components.managed import Specialization
from ..components.systems import _next, _part, _port
from ..infra.material import plain
from ._demand import Demand, demand as measure
from ._parts import Part
from ._pattern import Direct, Mode, Revised
from ._peers import Edited, Evaluator, Single
from ._records import Book
from ._values import Begin, Row, digest, require, sha

if TYPE_CHECKING:
    from ._apps import Application

ROSTER, ACCEPTED, DECLINED = "items", "accepted", "rejected"


def empty() -> Row:
    """An undecided roster: the only initial value a reviewed series accepts."""
    return {ROSTER: [], ACCEPTED: {}, DECLINED: []}


def _unordered(keys: tuple[str, ...], routes: tuple[str, ...], scope: tuple[str, ...], criterion: Criterion,
               plan: tuple[str, str]) -> rw.Plan:
    tasks = tuple(rw.Task(key, route=route, scope=scope, criteria=(criterion,), prerequisites=())
                  for key, route in zip(keys, routes, strict=True))
    return rw.Plan(*plan, tasks, required=keys)


def _keys(keys: Sequence[str]) -> tuple[str, ...]:
    require(not isinstance(keys, (str, bytes)), "distinct nonempty keys required")
    names = tuple(keys)
    require(names and all(type(k) is str and k.strip() for k in names) and len(set(names)) == len(names), "distinct nonempty keys required")
    return names


@dataclass(frozen=True)
class ReviewPlan(Part):
    _authority = frozenset(("gate", "label", "timeout", "statuses"))
    eligible: Eligible
    validate: Callable[[Row], Row]
    gate: str
    label: str
    timeout: int
    revision: str
    statuses: tuple[str, ...]

    def __post_init__(self) -> None:
        _keys(self.statuses)

    @classmethod
    def from_offers(cls, eligible: Eligible, validate: Callable[[Row], Row], gate: str, label: str, timeout: int, revision: str,
                    *, statuses: tuple[str, ...]) -> ReviewPlan:
        return cls(eligible, validate, gate, label, timeout, revision, statuses)

    def _desk(self) -> Any:
        return SubjectReview.from_offers(self.eligible, self.validate, self.gate, self.label, self.timeout, self.revision)

    def serial(self, name: str, keys: Sequence[str], child: Blueprint, *, route: str, start: Begin, scope: tuple[str, ...],
               criterion: Criterion, bindings: tuple[str, ...], timeout: float, max_bytes: int) -> Blueprint:
        return self._desk().serial(_keys(keys), route=route, product=child.build(durable=True), start=start, scope=scope,
                                   criterion=criterion, bindings=bindings, statuses=self.statuses, timeout=timeout,
                                   max_bytes=max_bytes).blueprint(name)

    def independent(self, name: str, keys: Sequence[str], child: Blueprint, *, route: str, start: Callable[[str], Row],
                    scope: tuple[str, ...], criterion: Criterion, bindings: tuple[str, ...], timeout: float,
                    max_bytes: int) -> Blueprint:
        names, desk, group, product = _keys(keys), self._desk(), self.eligible.group, child.build(durable=True)
        config = dict(keys=names, statuses=self.statuses, criterion=criterion, revision=self.revision)
        routes = tuple(f"{route}_{i}" for i in range(len(names)))

        def undecided(value: Row) -> tuple[str, ...]:
            require(type(value) is dict and set(value) == {ROSTER, ACCEPTED, DECLINED} and value[ACCEPTED] == {}
                    and value[DECLINED] == [], "expected undecided parent")
            return desk._validate(value[ROSTER])

        def visit(key: str, name: str) -> Fragment:
            def begin(previous: Row, order: Any, resolve: Any) -> Row:
                prior = undecided(previous)
                require(order.task.id == key and key not in prior and set(prior) <= set(names), "unexpected child")
                return start(key)

            def integrate(previous: Row, item: Row) -> Row:
                require(desk._validate([item]) == (key,) and key not in undecided(previous), "unexpected child group")
                result = {**previous, ROSTER: [*previous[ROSTER], item]}
                undecided(result)
                return result
            own = dict(config, key=key)
            return Batch.child(name, product, state=dict, start=pin(begin, revision="offer-1", config=own),
                               integrate=pin(integrate, revision="offer-1", config=own), bindings=bindings, timeout=timeout,
                               max_bytes=max_bytes)

        def settle(result: OrderResult) -> Disposition:
            item = result.value[ROSTER][-1]
            status = item.get("status")
            return Batch.judgment(result, criterion=criterion, key=item[group], reason=status if status in self.statuses else None,
                                  invalid="no attributable production outcome")

        def restore(value: Row) -> Row:
            require(set(undecided(value)) == set(names), "incomplete roster")
            found = {item[group]: item for item in value[ROSTER]}
            return {**value, ROSTER: [found[key] for key in names]}

        queue = WorkQueue("queue", _unordered(names, routes, scope, criterion, ("batch", "1")),
                          {r: visit(k, r) for k, r in zip(names, routes, strict=True)}, scope=scope, selection_grant=len(names),
                          settle=pin(settle, revision="attributed-1", config=config), landing="return", return_name="settle")
        order = Scope(dict, digest([self.revision, list(names)])).step("restore", restore)
        return Blueprint(name, Pipeline(queue, order, desk.desk.compose()), input_type=dict, output_type=dict)


@dataclass(frozen=True)
class Series(Part):
    _authority = frozenset(("scope", "criterion"))
    keys: tuple[str, ...]
    _: KW_ONLY
    scope: tuple[str, ...]
    criterion: Criterion
    settle: Callable[[OrderResult], Disposition]
    mode: Literal["serial", "independent"]
    name: str = "queue"
    returned: str = "settle"
    plan: tuple[str, str] = ("batch", "1")

    def __post_init__(self) -> None:
        _keys(self.keys)
        require(self.mode in ("serial", "independent"), "serial or independent; overlap is FanOut")

    def over(self, worker: Fragment | Cell | Refinement | Assembly, /) -> BoundSeries:
        return BoundSeries(self, worker)

    @staticmethod
    def reviewed(name: str, start: Begin, validate: Callable[[Row], Row], *, scope: tuple[str, ...], criterion: tuple[str, str],
                 limits: Mapping[str, str | Callable[[Row], int]], attempts: Callable[[Row], int], owner: str,
                 horizon: Callable[[Row], float], modes: tuple[Mode, ...], capacity: int = 1, deadline: float | None = None,
                 mode: Literal["serial", "independent"] = "serial") -> ReviewedSeries:
        return ReviewedSeries(name, start, validate, scope, criterion, limits, attempts, owner, horizon, modes, capacity,
                              deadline, mode)


@dataclass(frozen=True)
class BoundSeries(Part):
    """A complete native schedule. The worker is a named constituent from binding onward."""
    __structure_family__ = "workflow"
    series: Series
    worker: Fragment | Cell | Refinement | Assembly

    def __post_init__(self) -> None:
        if not isinstance(self.series, Series) or not isinstance(self.worker, (Fragment, Cell, Refinement, Assembly)):
            raise TypeError("bind a Series to a Fragment, Cell, Refinement or Assembly")
        body = _part(self.worker)
        last = _next(body)
        nodes = {n.name: n for n in body.nodes}
        entry, output = _port(nodes[body.entry])[0], _port(nodes[last])[1]
        if entry is not None and output is not None and entry != output and "order_input_map" not in nodes[body.entry].metadata:
            raise ValueError("worker does not preserve the scheduled carrier")
        self.lower()

    def lower(self) -> Fragment:
        spec = self.series
        if spec.mode == "serial":
            return Batch.serial(spec.keys, worker=self.worker, scope=spec.scope, criterion=spec.criterion,
                                settle=spec.settle, name=spec.name, plan=spec.plan, returned=spec.returned).compose()
        body = _part(self.worker)
        plan = _unordered(spec.keys, (body.entry,)*len(spec.keys), spec.scope, spec.criterion, spec.plan)
        return WorkQueue(spec.name, plan, {body.entry: body}, scope=spec.scope, selection_grant=len(spec.keys),
                         settle=spec.settle, landing="return", return_name=spec.returned)

    def compose(self) -> Fragment:
        return self.lower()

    def demand(self, *, limits: Mapping[str, int] | None = None) -> Demand:
        return measure(self.lower(), limits=limits)


@dataclass(frozen=True)
class ReviewedSeries(Part):
    _authority = frozenset(("scope", "criterion", "limits", "owner", "capacity", "deadline"))
    name: str
    start: Begin
    validate: Callable[[Row], Row]
    scope: tuple[str, ...]
    criterion: tuple[str, str]
    limits: Mapping[str, str | Callable[[Row], int]]
    attempts: Callable[[Row], int]
    owner: str
    horizon: Callable[[Row], float]
    modes: tuple[Mode, ...]
    capacity: int
    deadline: float | None
    mode: Literal["serial", "independent"]

    def __post_init__(self) -> None:
        if self.mode not in ("serial", "independent") or type(self.capacity) is not int or self.capacity < 1:
            raise ValueError("invalid scheduling policy")
        if not self.modes or any(m.definition.station is not self.modes[0].definition.station for m in self.modes):
            raise TypeError("every mode places work with one station and one record book")
        if type(self.limits.get("items")) is not str:
            raise TypeError("limits.items names the plan field that holds the keys")

    @property
    def station(self) -> Any:
        return self.modes[0].definition.station

    @property
    def book(self) -> Book:
        return self.station.records

    def _items(self, plan: Row) -> list[str]:
        return plan[self.limits["items"]]  # type: ignore[index]

    def verify(self, root: Path, value: Row) -> Row:
        for item in value[ROSTER]:
            self.book.verify_item(root, item)
            for row in item["options"]:
                self.book.check(root, row)
        return value

    def select(self, mode: str) -> Mode:
        for choice in self.modes:
            if isinstance(choice.definition, Revised) and mode in choice.definition.peer.modes:
                return choice
        for choice in self.modes:
            if isinstance(choice.definition, Direct):
                return choice
        raise ValueError("unregistered mode")

    def design(self, root: Path, plan: Row, mode: str, agent: Row | None = None) -> Blueprint:
        plan, agent = json.loads(plain([plan, agent]))
        choice, station, book = self.select(mode), self.station, self.book
        definition = choice.definition
        child = definition(root, plan, agent) if isinstance(definition, Revised) else definition(root, plan)  # type: ignore[arg-type]
        eligible = Eligible(partial(book.check, root), key="identity", group=book.records.subject)
        desk = ReviewPlan.from_offers(eligible, partial(self.verify, root), "owner", self.owner, station.window,
                                      digest([mode, plan, agent]), statuses=station.statuses)
        peer = definition.peer
        terms: Any = dict(route=station.route, scope=self.scope, criterion=Criterion(*self.criterion),
                          bindings=(peer.recipient,) if peer is not None else (), timeout=self.horizon(plan),
                          max_bytes=choice.bytes)
        if self.mode == "serial":
            return desk.serial(self.name, self._items(plan), child, start=self.start, **terms)
        return desk.independent(self.name, self._items(plan), child, start=partial(_begin, self.start), **terms)

    def demand(self, plan: Row, mode: str) -> Demand:
        n = len(_keys(self._items(plan)))
        attempts = self.attempts(plan)
        require(type(attempts) is int and attempts > 0, "positive attempts required")
        m, station = n*attempts, self.station
        choice = self.select(mode)
        peer = choice.definition.peer
        total = choice.budget(n, m).then(Demand(0, 0, capacity=self.capacity, bytes=choice.bytes,
                                               bindings=() if peer is None else (peer.recipient,)))
        return total.then(Demand(m, m, {station.probe.charge: m})) if station.probing(plan) else total

    def runtime(self, root: Path, plan: Row, mode: str, config: Row | None, revision: str, *, new: bool) -> rw.Runtime:
        choice = self.select(mode)
        definition, peer = choice.definition, choice.definition.peer
        bound = {}
        if peer is not None:
            late = definition.profile if isinstance(definition, Direct) else None
            bound = {peer.recipient: (late() if late is not None else peer.profile)(root, mode=mode, config=config)}
        return rw.Runtime(store=rw.SQLiteStore(root/"private/run.db", create=new), deployment_revision=revision,
                          composition=rw.Composition(capacity=self.capacity, max_bytes=choice.bytes), agent_bindings=bound,
                          budget=self.demand(plan, mode).budget(deadline=self.deadline), unresolved_effects="hold")

    def _measure(self, plan: Row, rule: str | Callable[[Row], int]) -> int:
        if callable(rule):
            return rule(plan)
        value = plan[rule]
        return len(value) if type(value) is list else value

    def host(self, executable: str | None = None, *, source: str, without_host: tuple[str, ...] = (),
             only_in: Mapping[str, tuple[tuple[str, ...], str]] | None = None) -> Application:
        from ._apps import Application
        only_in = dict(only_in or {})
        without_host = tuple(without_host)

        def specialize(spec: Row) -> Specialization:
            plan, mode, agent = self.validate(spec["plan"]), spec["mode"], spec.get("agent")
            peer: Evaluator | None = self.select(mode).definition.peer
            terms = peer.terms if peer is not None else None
            checked = terms.configured if isinstance(terms, Single) and terms.configured is not None else None
            configured = checked is not None and mode == checked[0]
            revising = isinstance(terms, Edited)
            require(set(spec) == ({"mode", "plan", "agent"} if revising or configured else {"mode", "plan"}),
                    "unregistered order field")
            if isinstance(terms, Edited):
                terms.validate(plan, mode, agent)  # type: ignore[arg-type]
            else:
                for name, (modes, issue) in (only_in or {}).items():
                    require(mode in modes or not plan.get(name), issue)
                if configured and checked is not None:
                    checked[1](agent)  # type: ignore[arg-type]
            environment: Row = {"source": source}
            if executable is not None:
                found = shutil.which(executable) if mode not in without_host else None
                environment[executable] = sha(found) if found else None
            limits = {name: self._measure(plan, rule) for name, rule in self.limits.items()}
            return Specialization(mode, limits, (plan, mode, agent), environment)
        return Application.of_series(self, specialize)


def _begin(start: Begin, key: str) -> Row:
    """An independent start sees only its own key, because no earlier result may shape it."""
    from types import SimpleNamespace
    return start(empty(), SimpleNamespace(task=SimpleNamespace(id=key)), None)

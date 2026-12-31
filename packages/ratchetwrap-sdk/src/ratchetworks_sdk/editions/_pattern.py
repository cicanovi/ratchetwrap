"""The opt-in pattern (L3) for recorded, assessed attempts, in two shapes. The plain unit is in _station.py."""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass, replace
from functools import partial
from copy import deepcopy
from pathlib import Path
from threading import Event
from typing import Any, Self

from pydantic import BaseModel
from ratchetworks import AgentProfile, Context

from .. import (Allowance, Blueprint, Cell, Eligible, Fragment, Native, Pipeline, Projection, Quota, Refinement, Retain, Revision,
                Scope, Trial)
from ._demand import Demand, demand as measure
from ._parts import Bound, ExecutionPlan, Part, Site
from ._peers import Edited, Evaluator, Reading
from ._records import Book
from ._values import Guard, Rank, Row, digest, is_pin, require

issue, incumbent = Trial.issue, Trial.incumbent


@dataclass(frozen=True)
class Probe(Part):
    _authority = frozenset(("charge",))
    option: str
    charge: str
    check: Callable[..., Row | None]


@dataclass(frozen=True, kw_only=True)
class Outcomes(Part):
    rejected: str = "TECHNICAL_REJECTION"
    unassessed: tuple[str, str] = ("UNASSESSED", "ASSESSMENT_UNAVAILABLE")
    repeated: tuple[str, str] = ("UNCHANGED", "UNCHANGED_SOURCE")


class Rule:
    """Made by the SDK for one placement. Applications add hooks, not a constructor."""
    _cut: int | None = None

    def __init__(self, root: Path, plan: Row, config: Row, book: Book, trial: Trial) -> None:
        self.root, self.plan, self.config, self.trial, self._book = root, plan, config, trial, book

    def subject(self, v: Row, /) -> Row: raise NotImplementedError
    def more(self, c: Context, /) -> bool: raise NotImplementedError
    def ready(self, v: Row, best: Row, /) -> object: raise NotImplementedError
    def allowance_used(self, c: Context, /) -> bool: raise NotImplementedError

    def diagnose(self, v: Row, category: str, code: str, detail: str, diagnostics: list[Row] | None,
                 proposal: bool) -> list[Row]:
        raise NotImplementedError

    def failure(self, v: Row, category: str, code: str, *, provenance: Row | None = None,
                diagnostics: list[Row] | None = None, proposal: bool = False, reported: str | None = None,
                detail: str | None = None) -> Row:
        text = (detail or code)[:self._cut]
        rows = self.diagnose(v, category, code, text, diagnostics, proposal)
        row = self._book.freeze(self.root, v, category, rows, provenance=provenance, proposal=proposal, reported=reported)
        return dict(v, issues=[*v.get("issues", []), row], defect=text)


class ParameterRule(Rule):
    _cut = 500
    def packet(self, v: Row, /) -> tuple[Any, ...]: raise NotImplementedError
    def interpret(self, v: Row, answer: Any, /) -> Row: raise NotImplementedError
    def revise(self, v: Row, /) -> Row: raise NotImplementedError


class SourceRule(Rule):
    def seed(self, v: Row, /) -> Row: raise NotImplementedError
    def refused(self, v: Row, exc: Exception, /) -> Row: raise NotImplementedError
    def judge(self, v: Row, answer: Row, reply: Any, info: Row, /) -> Row: raise NotImplementedError
    def fixable(self, c: Context, /) -> bool: raise NotImplementedError
    def quota_stopped(self, c: Context, /) -> bool: raise NotImplementedError
    def paused_edit(self, c: Context, /) -> bool: raise NotImplementedError


def _hooks(rule: type[Rule], base: type[Rule], *names: str | None) -> None:
    if not isinstance(rule, type) or not issubclass(rule, base):
        raise TypeError(f"the rule must extend {base.__name__}")
    absent = [name for name in names if name is not None and getattr(rule, name) is getattr(base, name)]
    if absent:
        raise TypeError(f"{rule.__name__} is missing {', '.join(absent)}")


@dataclass(frozen=True)
class Reviewed(Part):
    _authority = frozenset(("route", "claim", "work", "assessment", "statuses", "waiting", "refusal"))
    records: Book
    route: str
    window: int
    claim: str
    work: tuple[str, str]
    assessment: tuple[str, str]
    statuses: tuple[str, str, str]
    waiting: Mapping[str, str]
    refusal: type[Exception]
    settings: str | None = None
    probe: Probe | None = None

    def __post_init__(self) -> None:
        if set(self.waiting) != {"owner", "allowance", "quota", "skip"} or self.probe is not None and self.settings is None:
            raise TypeError("a word for each kind of open decision, and a settings field for a probe")

    def options(self, plan: Row) -> Row:
        return {"settings": plan[self.settings]} if self.settings is not None and self.settings in plan else {}

    def probing(self, plan: Row) -> bool:
        return self.probe is not None and bool(plan.get(self.settings, {}).get(self.probe.option))  # type: ignore[arg-type]

    def place(self, scope: Scope, root: Path, plan: Row, placement: Any, timeout: float, build: Any, refused: Any) -> Row:
        """The work, and before it the probe when this order asks for one. ``build`` takes ``capability`` out of the packet,
        so it never becomes part of the state that a later version starts from."""
        name, charge = self.work
        probe = self.probe if self.probing(plan) else None


        def check(v: Row, /, *, stop: Event) -> Any:
            assert probe is not None and self.settings is not None
            return probe.check(plan[self.settings], placement, stop=stop)
        plan_ = ExecutionPlan(root/"private", (self.route,), self.claim, self.records.records.subject, "revision",
                              Site(name, charge, timeout, "provenance"), build, refusal=self.refusal, decline=refused,
                              probe=Site("probe", probe.charge, timeout, "capability") if probe is not None else None,
                              check=check if probe is not None else None)
        before, work = plan_.lower(scope)
        return dict(prerequisite=before, work=work)

    def item(self, v: Row, rows: list[Row], ready: bool, **extra: Any) -> Row:
        subject, issues = self.records.records.subject, v.get("issues", [])
        good, open_, skipped = self.statuses
        return {subject: v[subject], "status": skipped if not rows else good if ready else open_, "options": rows,
                "issues": issues, **extra, "recommended": rows[0]["identity"] if rows else None, "defect": v.get("defect"),
                "attempts": self.records.inventory(rows, issues)}

    def trial(self, root: Path, rank: Callable[[Row], Rank], channel: Any = None) -> Trial:
        eligible = Eligible(partial(self.records.check, root), key="identity", group=self.records.records.subject)
        return Trial(eligible, self.records.records, root.name, rank, "verified-record", channel)

    def direct(self, name: str, rule: type[ParameterRule], peer: Evaluator | None, perform: Callable[[], Callable[..., Row]],
               inspect: Callable[[], Callable[..., Row]], *, source: Path, request: Callable[[Row, Row], tuple[Any, ...]],
               rank: Callable[[Row], Rank], timeout: Callable[[Row], float], failed: str, lost: str, declined: str, skipped: str,
               skip: str, profile: Callable[[], Callable[..., AgentProfile]] | None = None, keep: tuple[str, ...] = (),
               announce: str | None = None, allowance: str | None = None, quota: str | None = None, refresh: Guard | None = None,
               preserve: Guard | None = None, outcomes: Outcomes = Outcomes()) -> Direct:
        if (quota is None) != (refresh is None):
            raise TypeError("quota and refresh come together")
        _hooks(rule, ParameterRule, "subject", "more", "ready", "diagnose", "interpret", "revise",
               "packet" if peer is not None else None, "allowance_used" if allowance is not None else None)
        return Direct(self, name, rule, peer, perform, inspect, source, request, rank, timeout, failed, lost, declined, skipped,
                      skip, profile, keep, announce, allowance, quota, refresh, preserve, outcomes)

    def revised(self, name: str, rule: type[SourceRule], peer: Evaluator, perform: Callable[[], Callable[..., Row]],
                inspect: Callable[[], Callable[..., Row]], *, source: Callable[[Path, str, int], Path],
                request: Callable[[Row, Row], tuple[Any, ...]], placement: str | None = None, forward: tuple[str, ...] = (),
                packet: Callable[[Path, Row, Row, Row], tuple[Row, list[bytes]]], judge: Reading | None = None,
                reject: Callable[[Exception], str], invalid: str, debit: str, timeout: Callable[[Row], float], turns: float,
                checks: float, skip: str, lost: str, announce: str | None = None, progress: str | None = None,
                allowance: str | None = None, quota: str | None = None, outcomes: Outcomes = Outcomes()) -> Revised:
        if not isinstance(peer.terms, Edited):
            raise TypeError("this participant answers questions; it proposes no version")
        if judge is not None and rule.judge is not SourceRule.judge:
            raise TypeError("a reading is declared or written, not both")
        _hooks(rule, SourceRule, "subject", "more", "ready", "diagnose", "seed", "refused", "fixable",
               "judge" if judge is None else None, "allowance_used" if allowance is not None else None,
               *(("quota_stopped", "paused_edit") if quota is not None else ()))
        return Revised(self, name, rule, peer, perform, inspect, source, request, placement, forward, packet, judge, reject,
                       invalid, debit, timeout, turns, checks, skip, lost, announce, progress, allowance, quota, outcomes)


def _say(text: str | None, plan: Row, v: Row, **more: object) -> None:
    if text is not None:
        print(text.format(**{**plan, **v, **more}), flush=True)


@dataclass(frozen=True)
class Mode(Part):
    _authority = frozenset(("bytes",))
    definition: Direct | Revised
    budget: Callable[[int, int], Demand]
    bytes: int


class Binding(Part):
    station: Reviewed
    name: str

    @property
    def participant(self) -> Evaluator | None:
        return getattr(self, "peer", None)

    def limit(self, demand: Callable[[int, int], Demand], *, bytes: int | None = None) -> Mode:
        if bytes is None:
            if self.participant is None:
                raise TypeError("without a participant the largest transfer must be stated")
            bytes = self.participant.largest
        return Mode(self, demand, bytes)  # type: ignore[arg-type]

    def demand(self, plan: Row, config: Row | None = None, *, limits: Mapping[str, int] | None = None) -> Demand:
        blueprint = self(Path("/demand"), plan, *(() if config is None else (config,)))  # type: ignore[operator]
        return measure(blueprint.fragment, limits=limits)


@dataclass(frozen=True)
class Direct(Binding):
    _authority = frozenset(("allowance", "quota", "skip", "outcomes"))
    station: Reviewed
    name: str
    rule: type[ParameterRule]
    peer: Evaluator | None
    perform: Callable[[], Callable[..., Row]]
    inspect: Callable[[], Callable[..., Row]]
    source: Path
    request: Callable[[Row, Row], tuple[Any, ...]]
    rank: Callable[[Row], Rank]
    timeout: Callable[[Row], float]
    failed: str
    lost: str
    declined: str
    skipped: str
    skip: str
    profile: Callable[[], Callable[..., AgentProfile]] | None
    keep: tuple[str, ...]
    announce: str | None
    allowance: str | None
    quota: str | None
    refresh: Guard | None
    preserve: Guard | None
    outcomes: Outcomes

    def __call__(self, root: Path, plan: Row) -> Blueprint:
        plan = deepcopy(plan)
        station, book, peer, words = self.station, self.station.records, self.peer, self.outcomes
        perform, look, subject, options = Bound(self.perform), Bound(self.inspect), book.records.subject, station.options(plan)
        trial = station.trial(root, self.rank)
        rule = self.rule(root, plan, {}, book, trial)
        local = book.producer.program.local if book.producer is not None else None

        def build(v: Row, *, stop: Event) -> Row:
            run = perform.current()
            path = book.destination(root, v)
            _say(self.announce, plan, v, path=path.relative_to(root))
            extra = dict(options, capability=v.pop("capability")) if station.probing(plan) else options
            return run(self.source, path, *self.request(plan, v), stop=stop, **extra)

        def inspect(v: Row) -> Row:
            check, state = look.current(), dict(v)
            provenance = state.pop("provenance")
            try:
                requested = {} if book.producer is None else dict(
                    requested=book.producer.recipe(self.source, *self.request(plan, state), **options))
                report = check(book.path(root, state[subject], state["revision"]), state[subject], provenance, source=self.source,
                               **requested)
            except ValueError as error:
                return rule.failure(state, words.rejected, str(error), provenance=provenance)
            kept = {k: state[k] for k in self.keep}
            value = dict(state, identity=book.commit(root, state, report, provenance, **kept))
            if peer is not None and peer.exchange.media is not None:
                peer.media.issue(root, [(value["identity"], book.check(root, value, read=True))])
            return value

        def account(v: Row) -> Row:
            if not trial.loss(v)[0]:
                return v
            provenance = book.record_only(root, v)["provenance"]
            return rule.failure(v, words.unassessed[0], v.get("defect", self.declined), provenance=provenance)

        def finish(v: Row) -> Row:
            v = account(v)
            rows = trial.select(v)
            return station.item(v, rows, bool(rule.ready(v, rows[0] if rows else {})))

        def skipped(v: Row) -> Row:
            v = account(v)
            return station.item(dict({"defect": self.skipped}, **v), [], False)

        scope = Scope(dict, digest(plan), rule.subject, station.window)
        step, gate, (node, charge) = scope.step, scope.gate, station.assessment
        assess = step(node, lambda v: rule.interpret(v, None)) if peer is None else Native(
            node, peer.action(root, rule.packet, issued=True), config=scope.config, output_map=rule.interpret, mapped_type=dict,
            charges=(charge,))
        cell = Cell.of(
            scope, **station.place(scope, root, plan, local, self.timeout(plan), build,
                                   lambda v, error: rule.failure(v, self.failed, str(error))),
            inspect=inspect, evaluate=assess, finish=finish, issue=issue,
            allowance=None if self.allowance is None else Allowance(
                gate("allow", self.allowance), scope.guard(rule.allowance_used), retain_on_decline=True),
            quota=None if self.quota is None or self.refresh is None else Quota(
                gate("refresh", self.quota), step("charged", lambda v: dict(v, refreshed=True)), self.refresh, on="failed"),
            fallback=Retain(step("lost", lambda v: dict(v, defect=v.get("defect", self.lost))), incumbent, gate("skip", self.skip),
                            step("skipped", skipped), inspect_incumbent=self.preserve))
        return Refinement.of(cell, change=step("revise", rule.revise), again=scope.guard(rule.more)).blueprint(self.name)


@dataclass(frozen=True)
class Revised(Binding):
    _authority = frozenset(("placement", "debit", "allowance", "quota", "skip", "outcomes"))
    station: Reviewed
    name: str
    rule: type[SourceRule]
    peer: Evaluator
    perform: Callable[[], Callable[..., Row]]
    inspect: Callable[[], Callable[..., Row]]
    source: Callable[[Path, str, int], Path]
    request: Callable[[Row, Row], tuple[Any, ...]]
    placement: str | None
    forward: tuple[str, ...]
    packet: Callable[[Path, Row, Row, Row], tuple[Row, list[bytes]]]
    judge: Reading | None
    reject: Callable[[Exception], str]
    invalid: str
    debit: str
    timeout: Callable[[Row], float]
    turns: float
    checks: float
    skip: str
    lost: str
    announce: str | None
    progress: str | None
    allowance: str | None
    quota: str | None
    outcomes: Outcomes
    seeded: tuple[tuple[str, Callable[[Any, Row], Row]], ...] = ()       # steps added after the seed
    seed: Callable[[Any, Row], Row] | None = None                        # what replaces it

    def after_seed(self, name: str, check: Callable[[Any, Row], Row]) -> Self:
        return replace(self, seeded=(*self.seeded, (name, check)))

    def replace_seed(self, action: Callable[[Any, Row], Row]) -> Self:
        return replace(self, seed=action)

    def _read(self, rule: SourceRule, v: Row, answer: Row, reply: Any, info: Row, editing: bool) -> Row:
        if self.judge is not None:
            return self.judge(answer, reply.source, info, editing=editing)
        judged = rule.judge(deepcopy(v), answer, reply, deepcopy(info))
        require(type(judged) is dict, "judgment outside its fields")
        patch = {k: x for k, x in judged.items() if k not in v or v[k] != x}
        allowed = ({"defect"}, {"defect", "rejection"}, {"note"} if editing else {"review"})
        require(set(patch) in allowed and judged.keys() >= v.keys(), "judgment outside its fields")
        return patch

    def __call__(self, root: Path, plan: Row, config: Row) -> Blueprint:
        plan = deepcopy(plan)
        station, book, peer, words = self.station, self.station.records, self.peer, self.outcomes
        config = deepcopy(config)
        terms = peer.terms
        assert isinstance(terms, Edited)
        group, (edit, judge, first) = terms.group, terms.stages
        perform, look, options = Bound(self.perform), Bound(self.inspect), station.options(plan)
        channel = peer.exchange.bind(root, lambda state: self.packet(root, state, plan, config))
        trial = station.trial(root, terms.rank, channel)
        rule = self.rule(root, plan, config, book, trial)
        placement = config[self.placement] if self.placement is not None else None

        def build(v: Row, *, stop: Event) -> Row:
            run = perform.current()
            path = book.destination(root, v)
            _say(self.announce, plan, v)
            extra = dict(options, capability=v.pop("capability")) if station.probing(plan) else dict(options)
            if self.placement is not None:
                extra["image"] = placement
            if self.progress is not None:
                extra["progress"] = lambda: _say(self.progress, plan, v)
            try:
                return run(self.source(root, v[group], v["revision"]), path, *self.request(plan, v), expected=v["source"],
                           stop=stop, **extra)
            except ValueError as error:
                raise station.refusal(self.invalid) from error

        def inspect(v: Row) -> Row:
            check, state = look.current(), dict(v)
            provenance, revision = state.pop("provenance"), state["revision"]
            baseline = book.record_only(root, state["reviews"][0])[book.lower.report] if revision else None
            passed = {k: plan[k] for k in self.forward if k in plan}
            try:
                report = check(self.source(root, state[group], revision), book.path(root, state[group], revision),
                               *self.request(plan, state), expected=state["source"], provenance=provenance, baseline=baseline,
                               **options, **passed)
            except ValueError as error:
                details = getattr(error, "diagnostics", None)
                return rule.failure(state, words.rejected, details[0]["code"] if details else self.reject(error),
                                    provenance=provenance, diagnostics=details)
            identity = book.commit(root, state, report, provenance, source=state["source"], note=state["note"],
                                   proposal=state.get("proposal"), plan_sha256=digest(plan))
            return channel.issue(dict(state, identity=identity, stage=judge if revision else first, refresh=0))

        def contribution(v: Row, reply: Any, info: Row) -> Row:
            if reply.status != "ok" or not reply.answer:
                return dict(defect=reply.error or "missing review")
            answer = reply.answer.model_dump() if isinstance(reply.answer, BaseModel) else dict(reply.answer)
            editing = v["stage"] == edit
            read = self._read(rule, v, answer, reply, info, editing)
            if set(read) == {"defect"}:
                return read
            history = [*v["history"], dict(stage=v["stage"], revision=v["revision"], **answer)]
            if "rejection" in read:
                return dict(read, history=history)
            if editing:
                if not is_pin(reply.source) or reply.source in v["lineage"]:
                    return dict(history=history, defect="unchanged or repeated proposal", rejection=[*words.repeated, reply.source])
                return dict(history=history, proposal=reply.ticket, proposed=reply.source, note=read["note"])
            row = {group: v[group], "revision": v["revision"], "identity": v["identity"], "source": v["source"],
                   "ticket": reply.ticket, "applied": v["source"] if v["revision"] else None}
            require(not row.keys() & read["review"].keys(), "judgment outside its fields")
            return dict(history=history, reviews=[*v["reviews"], {**row, **read["review"]}])

        def lost(v: Row) -> Row:
            state = dict(v)
            missing, proposal = trial.loss(state)
            detail = state.get("defect", self.lost)
            if not missing and "rejection" not in state:
                return dict(state, defect=detail)
            category, code, reported = state.pop("rejection", (*words.unassessed, None))
            provenance = None if proposal else book.record_only(root, state)["provenance"]
            return rule.failure(state, category, code, proposal=proposal, reported=reported, detail=detail, provenance=provenance)

        def finish(v: Row) -> Row:
            rows = trial.select(v)
            return station.item(v, rows, bool(rule.ready(v, rows[0] if rows else {})), turns=v["turns"])

        added = [name for name, _ in self.seeded] + (["seed"] if self.seed is not None else [])
        scope = Scope(dict, digest([plan, config, *added]), rule.subject, station.window)
        step, gate, guard = scope.step, scope.gate, scope.guard
        fields = Projection(dict, "opinion-1", (group, "stage", "revision", "source", "identity", "lineage", "reviews", "history"),
                            ("reviews", "history", "defect", "rejection", "proposal", "proposed", "note"))
        integrate = trial.mapper(fields, contribution, revision=scope.revision)
        if self.quota is None:
            integrate = _no_quota(integrate, self.lost)

        def turn(name: str, charge: str) -> Fragment:
            return scope.exchange(name, channel, binding=peer.recipient, integrate=integrate, charge=charge, timeout=self.turns)
        action = self.seed
        opening = [step("seed", rule.seed if action is None else partial(action, rule)),
                   *(step(name, partial(check, rule)) for name, check in self.seeded)]
        cell = Cell.of(
            scope, **station.place(scope, root, plan, placement, self.timeout(plan), build, rule.refused),
            initial=opening[0] if len(opening) == 1 else Pipeline(*opening), inspect=step("inspect", inspect, timeout=self.checks),
            evaluate=turn("assess", station.assessment[1]), finish=finish, issue=issue,
            allowance=None if self.allowance is None else Allowance(gate("allow", self.allowance), guard(rule.allowance_used)),
            quota=None if self.quota is None else Quota(gate("usage", self.quota), step("refreshquota", trial.refresh),
                                                        guard(rule.quota_stopped), interrupted_edit=guard(rule.paused_edit)),
            fallback=Retain(step("lost", lost), incumbent, gate("skip", self.skip)))
        change = Revision.charged(
            turn("edit", self.debit), charge=self.debit, prepare=step("prepare", trial.prepare),
            capture=step("capture", partial(trial.capture, transfer=partial(book.capture, root))),
            repair=step("repair", trial.rebase), fixable=guard(rule.fixable))
        return Refinement.of(cell, change=change, again=guard(rule.more)).blueprint(self.name)


def _no_quota(integrate: Any, text: str) -> Any:
    """Without a quota gate a participant that reports one has simply not answered. It must not look like progress."""
    from ..kernel import fingerprint, pin

    def closed(value: Row, reply: Any) -> Row:
        result = dict(integrate(value, reply))
        return dict(result, defect=text) if result.pop("quota", None) else result
    return pin(closed, revision="closed-1", config=dict(integration=fingerprint(integrate), lost=text))

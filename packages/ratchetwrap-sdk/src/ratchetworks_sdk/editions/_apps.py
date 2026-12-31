"""Installed applications (L5): a dormant recipe over any order reader, and an operator command line. No authority here."""
from __future__ import annotations

from argparse import ArgumentParser, Namespace
from collections.abc import Callable, Mapping
from dataclasses import KW_ONLY, dataclass
from importlib import import_module
import json
from pathlib import Path
import shutil
from typing import TYPE_CHECKING, Any, cast

from .. import Blueprint
from ..components.managed import Deployment, ManagedRecipe, Operator, Report, Specialization, read
from ._isolation import Isolation
from ._parts import Part
from ._values import Row, require

if TYPE_CHECKING:
    from ratchetworks import Runtime

    from ._systems import ReviewedSeries


@dataclass(frozen=True)
class Application(Part):
    specialize: Callable[[Row], Specialization]
    _: KW_ONLY
    initial: Callable[[], Row]
    check: Callable[[Path, Row], object]
    check_request: Callable[[Path, Any], object]
    report: Report

    @classmethod
    def of(cls, specialize: Callable[[Row], Specialization], *, initial: Callable[[], Row],
           validate: Callable[[Path, Row], object], check_request: Callable[[Path, Any], object], report: Report) -> Application:
        return cls(specialize, initial=initial, check=validate, check_request=check_request, report=report)

    @classmethod
    def of_series(cls, series: ReviewedSeries, specialize: Callable[[Row], Specialization]) -> Application:
        """What a reviewed series already knows about its own requests, waiting words and unfinished work."""
        from ._systems import ROSTER, empty
        book, words = series.book, series.station.waiting
        subject = book.records.subject

        def request(root: Path, asked: Any) -> None:
            if asked.node in ("owner", "allow", "refresh", "usage"):
                book.check(root, asked.subject["subject"])

        def locate(node: str, v: Row) -> tuple[int, str | None]:
            if node in ("prepare", "edit", "capture") or node == "usage" and v.get("stage") == "edit":
                return v["attempt"] + 1, v.get("proposed") if node == "capture" else None
            return v["revision"], v.get("source")

        def pending(root: Path, packet: Row, child: Row) -> Row | None:
            value = (child.get("value") or {}).get("envelope", {}).get("payload")
            if not isinstance(value, dict) or value.get(subject) in {item[subject] for item in packet[ROSTER]}:
                return None
            return book.pending(root, child, locate=locate)

        wait = dict(usage=words["quota"], owner=words["owner"], refresh=words["quota"], allow=words["allowance"],
                    skip=words["skip"])
        return cls(specialize, initial=empty, check=series.verify, check_request=request,
                   report=Report(wait, pending if book.lower.rejection is not None else None))

    def validate(self, spec: Row) -> Specialization:
        return self.specialize(spec)

    def install(self, namespace: str, validate: Callable[[Row], Specialization], design: Callable[..., Blueprint],
                runtime: Callable[..., Runtime], extend: Callable[[Row, Row], Row] | None = None,
                render: Callable[[Path, Row], str] | None = None, *, workspace: bool = False) -> ManagedRecipe:
        report = Report(dict(self.report.wait), self.report.pending, extend or self.report.extend, render or self.report.render)
        return Deployment.recipe(namespace, validator=validate, template=design, runtime=runtime, initial=self.initial,
                                 validate=self.check, check_request=self.check_request, report=report, workspace=workspace)


@dataclass(frozen=True)
class Start(Part):
    _authority = frozenset(("consent", "engine", "private"))
    read: Callable[[Namespace], Row | tuple[Any, ...]] | None = None
    _: KW_ONLY
    config: tuple[str, ...] | Callable[[Namespace, str, str | None], Row] | None = None
    consent: str | None = None
    engine: Isolation | None = None
    variable: str | None = None
    private: str | None = None
    notice: str | None = None
    checks: tuple[Callable[[str], object], ...] = ()
    needs: tuple[str, str] | None = None

    def __post_init__(self) -> None:
        if self.engine is None and (self.variable or self.private or self.checks or callable(self.config)):
            raise TypeError("an image, a private folder and image checks need an engine")
        if self.consent is not None and not self.consent.startswith("--"):
            raise ValueError("consent is a flag")


@dataclass(frozen=True)
class Preview(Part):
    verb: str
    read: Callable[[Namespace], tuple[Any, ...]]
    names: tuple[str, ...]
    facts: Callable[[Row], Row] | None = None


@dataclass(frozen=True)
class Console(Part):
    recipe: ManagedRecipe
    root: Path
    show: Callable[[Path, Row], int]
    options: Callable[[str, ArgumentParser], None]
    _: KW_ONLY
    order: Callable[[Row, Namespace], Row] | None = None
    starts: Mapping[str, Start]
    preview: Preview | None = None
    verbs: tuple[str, ...] = ()
    plans: tuple[Any, ...] | None = None
    reserved: tuple[str, ...] = ()
    qualify: str | None = None

    def __post_init__(self) -> None:
        if (self.plans is not None and (len(self.plans) < 2 or
                any(type(n) is not str or not n or Path(n).name != n for n in self.plans[1:]))):
            raise ValueError("name each plan inside its directory")
        if any(not isinstance(s, Start) for s in self.starts.values()):
            raise TypeError("expected Start")
        words = [*self.starts, *self.verbs, *([self.preview.verb] if self.preview else []), *(["test"] if self.qualify else [])]
        if len(set(words)) != len(words) or set(words) & {"resume", "decide", "cancel", "status"}:
            raise ValueError("each verb once, and none of the operator's own")

    @property
    def operator(self) -> Operator:
        return Operator(self.root, tuple(self.starts))

    def _flags(self, verb: str) -> Callable[[ArgumentParser], None]:
        start = self.starts.get(verb)

        def add(command: ArgumentParser) -> None:
            self.options(verb, command)
            if self.plans is not None:
                names = self.plans[1:]
                command.add_argument("--plan", default=names[0], help=", ".join(names) + " or path to owner plan")
            if start is not None and start.engine is not None:
                command.add_argument("--image")
            if start is not None and start.consent is not None:
                command.add_argument(start.consent, action="store_true", required=True)
        return add

    def _plain(self, verb: str) -> Callable[[ArgumentParser], None]:
        def add(command: ArgumentParser) -> None:
            self.options(verb, command)
        add.batch = False                                                    # type: ignore[attr-defined]  # Operator.parser reads it
        return add

    def parser(self) -> ArgumentParser:
        extra: dict[str, Any] = {"test": None} if self.qualify is not None else {}
        extra.update({verb: self._plain(verb) for verb in self.verbs})
        extra.update({verb: self._flags(verb) for verb in (*([self.preview.verb] if self.preview else []), *self.starts)})
        return self.operator.parser(extra)

    def plan(self, args: Namespace) -> Row:
        if self.plans is None:
            raise TypeError("this console declares no plans")
        folder, *names = self.plans
        value: Any = read(folder/(args.plan + ".json") if args.plan in names else Path(args.plan))
        require(type(value) is dict, "a plan is one JSON object")
        return value

    def _spec(self, root: Path, args: Namespace) -> Row:
        start = self.starts[args.action]
        if start.read is not None:
            given = start.read(args)
        else:
            given = self.plan(args)
            given = self.order(given, args) if self.order is not None else given
        plan, *more = given if isinstance(given, tuple) else (given,)
        image, login, engine = "", None, start.engine
        if engine is not None:
            image = engine.select(args.image, start.variable) if start.variable is not None else engine.resolve(args.image)
        worker = engine.worker(private=True) if engine is not None and start.private is not None else None
        if worker is not None and start.private is not None and worker.private is not None:
            login = str(Path(getattr(args, start.private)).absolute()/Path(worker.private).name)
        spec: Row = dict(mode=args.action, plan=plan)
        if start.consent is not None and getattr(args, start.consent[2:].replace("-", "_"), False) is not True:
            raise ValueError("explicit start consent required")
        if start.config is not None:
            named: Any = start.config
            config: Row = (cast(Callable[..., Row], named)(args, image, login) if callable(named)
                           else {k: getattr(args, k) for k in named})
            for part in more:
                require(not config.keys() & part.keys(), "an order field given twice")
                config = {**config, **part}
            spec["agent"] = config
        elif more:
            raise TypeError("this start has nowhere to put the second part of its order")
        cast(Callable[[Row], object], self.recipe.validator)(spec)
        if start.needs is not None:
            require(shutil.which(start.needs[0]), start.needs[1])
        if engine is not None and worker is not None and worker.private is not None and login is not None:
            engine.mount(worker.name, worker.private, login)
        if start.notice is not None:
            print(start.notice, flush=True)
        for check in start.checks:
            check(image)
        return spec

    def operate(self, args: Namespace) -> int:
        preview = self.preview
        if preview is not None and args.action == preview.verb:
            Operator.batch(args.batch)
            parts = preview.read(args)
            facts = preview.facts(parts[0]) if preview.facts is not None else {}
            shown = dict(batch=args.batch, **dict(zip(preview.names, parts, strict=True)), **facts)
            print(json.dumps(shown, ensure_ascii=False, indent=2))
            return 0
        if args.action in self.verbs:
            raise ValueError(f"the application handles {args.action} itself")
        return self.recipe.operate(self.operator, args, resolve=self._spec, show=self.show, reserved=frozenset(self.reserved))

    def _test(self) -> int:
        require(self.qualify is not None, "no qualification entry")
        module, _, name = str(self.qualify).partition(":")
        entry: Any = getattr(import_module(module), name)
        return entry(self.root)

    def run(self, operate: Callable[[Namespace], int] | None = None) -> int:
        return Operator.run(self.parser().parse_args(), operate or self.operate, test=self._test)

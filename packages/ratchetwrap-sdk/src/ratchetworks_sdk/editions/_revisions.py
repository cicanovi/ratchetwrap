"""Editable versions of a library, framed runs over one version, and the box in which a participant edits it (L2)."""
from __future__ import annotations

import base64
from collections.abc import Callable, Iterator
from contextlib import AbstractContextManager, contextmanager
from dataclasses import dataclass, field
import io
import json
from pathlib import Path
import re
from threading import Event
import time
from typing import Any, Protocol

from ..infra import frames, guest
from ..infra.checks import decode
from ..infra.facility import Facility
from ..infra.material import Inventory, checked
from ._isolation import Isolation, RunMounted
from ._library import Index
from ._parts import Part
from ._program import Inspection, Outputs, readable
from ._records import Book, WorkingSet
from ._values import Files, FrameResult, Pins, Row, Stop, canonical, is_image, load_object, read_absolute, require, sha

FRAMES, GUEST = "ratchetworks_frames.py", "ratchetworks_guest.py"


@dataclass(frozen=True)
class Codes(Part):
    incomplete: str
    invalid: str
    report: str
    signature: str


@dataclass(frozen=True)
class Versions(Part, WorkingSet):  # type: ignore[misc]
    book: Book
    base: Path
    initial: str

    @property
    def outputs(self) -> Outputs:
        if self.book.producer is None:
            raise ValueError("a book without a producer has no origin; use WorkingSet")
        return self.book.producer

    @property
    def inventory(self) -> Inventory:  # type: ignore[override]
        return self.book.editable

    @property
    def observe(self) -> Callable[[Path], str]:  # type: ignore[override]
        return self.outputs.library.digest

    @property
    def origin(self) -> str:  # type: ignore[override]
        pin = self.outputs.library.origin
        if pin is None:
            raise ValueError("a versioned library needs a reviewed origin")
        return pin

    def framed(self, location: str, *, tools: tuple[str, str] | tuple[str, str, str], recipe: Callable[..., Row],
               omit: tuple[str, ...] = (), switch: tuple[str, str] | None = None, catalog: Index,
               encoder: Callable[[bytes], bytes], fixture: Callable[[Files, str], Files] | None = None,
               direct: Callable[[], Callable[..., FrameResult]] | None = None, codes: Codes,
               errors: tuple[str, str, str], source: str = "source") -> Framed:
        return Framed(self, Path(location).resolve().parent, tools, recipe, omit, switch, catalog, encoder, fixture, direct,
                      codes, errors, source)


@dataclass(frozen=True)
class Framed(Part):
    versions: Versions
    home: Path
    scripts: tuple[str, ...]
    recipe: Callable[..., Row]
    omit: tuple[str, ...]
    switch: tuple[str, str] | None
    catalog: Index
    encoder: Callable[[bytes], bytes]
    fixture: Callable[[Files, str], Files] | None
    direct: Callable[[], Callable[..., FrameResult]] | None
    codes: Codes
    errors: tuple[str, str, str]
    source: str

    def __post_init__(self) -> None:
        if (type(self.source) is not str or not re.fullmatch(r"[a-zA-Z0-9_][a-zA-Z0-9._-]*", self.source)
                or self.source in ("tools", "out", "observed")):
            raise ValueError("expected a distinct staging directory basename")
        if len(self.scripts) not in (2, 3) or any(len(frames.relative(k).parts) != 1 for k in self.scripts):
            raise ValueError("expected two or three staged scripts")
        Inventory((*self.scripts, FRAMES))
        if (self.fixture is None) != (self.direct is None):
            raise TypeError("fixture and direct come together")
        if isinstance(self.catalog, Index) and self.catalog.library != self.versions.outputs.library:
            raise ValueError("catalog refers to another library")
        if self.versions.outputs.program.channel is None:
            raise TypeError("a framed run needs a channel")

    @property
    def tools(self) -> dict[str, Path]:
        return {**{name: self.home/name for name in self.scripts}, FRAMES: Path(frames.__file__)}

    def plan(self, *request: Any, settings: Row | None = None) -> Row:
        *job, expected, image = request
        keys, program = self.versions.outputs.keys, self.versions.outputs.program
        recipe = self.recipe(*job, settings=settings)
        require(is_image(image) or type(image) is str and image == program.local, "unpinned " + keys.placement.replace("_", " "))
        plan = {k: v for k, v in recipe.items() if k not in self.omit}
        return dict(plan, **{keys.source: expected, keys.placement: image}, tools={n: sha(p) for n, p in self.tools.items()})

    def _facility(self, plan: Row) -> Any:
        book, keys = self.versions.book, self.versions.outputs.keys
        return Facility(book.editable, records=book.lower, selection=(book.track, plan[keys.subject], plan[keys.count]),
                        source=self.source)

    def _fixed(self) -> Files:
        library = self.versions.outputs.library
        return library.fixed(self.versions.base, without=library.names)

    def _switch(self, plan: Row) -> dict[str, object]:
        return {self.switch[0]: plan[self.switch[0]]} if self.switch is not None else {}

    def stage(self, home: Path, files: Files, plan: Row) -> tuple[Path, Path]:
        self._check_tools(plan)
        return self._facility(plan).stage(home, files, subject=plan[self.versions.outputs.keys.source], tools=self.tools,
                                          pins=plan["tools"], fixed=self._fixed())

    def _check_tools(self, plan: Row) -> None:
        require(plan["tools"] == {name: sha(path) for name, path in self.tools.items()}, "different tools")

    def verify(self, source: Path, tools: Path, plan: Row) -> None:
        self._check_tools(plan)
        require(source.name == self.source and tools.name == "tools" and source.parent == tools.parent,
                "different staging layout")
        self._facility(plan).verify(source, tools, subject=plan[self.versions.outputs.keys.source], fixed=self._fixed(),
                                    pins=plan["tools"])

    def _clean(self, name: str, raw: bytes) -> bytes:
        if name == self.versions.outputs.keys.manifest:
            return canonical(decode(raw, limit=1_000_000))
        return self.encoder(raw)

    def receive(self, data: bytes, out: Path, subject: str, count: int) -> Pins:
        outputs = self.versions.outputs
        assert outputs.program.channel is not None
        return outputs.program.channel.channel(subject, count).receive(io.BytesIO(data), out, sanitize=self._clean,
                                                                       preserve_rejected=(outputs.keys.manifest,))

    def trusted(self, home: Path, plan: Row, stop: Stop) -> FrameResult:
        outputs = self.versions.outputs

        if (self.fixture is None or outputs.program.local is None
                or plan[outputs.keys.placement] != outputs.program.local):
            raise TypeError("this run declares no direct route")
        source = home / self.source
        self.verify(source, home / "tools", plan)
        observed = self.versions.inventory.project(source)
        require(self.fixture(dict(observed), plan[outputs.keys.subject]) == observed, "unauthorized subject")

        def command(tools: Path, target: Path) -> list[str]:
            return [outputs.program.executable, *outputs.method.arguments(plan, tools/self.scripts[0], target, **self._switch(plan))]
        return self._facility(plan).direct(outputs.program.launch, command)(home, stop)

    def signature(self, files: Files, profile: str, *, settings: Row | None = None) -> str:
        self.versions.inventory.hashes(files)
        return self.versions.outputs.method.signature.over(files, self.versions.base, profile, settings=settings)

    def _work(self, facility: Any, plan: Row, image: str, progress: Callable[[], None] | None) -> Callable[..., FrameResult]:
        outputs = self.versions.outputs
        program, channel = outputs.program, outputs.program.channel
        assert channel is not None
        if not is_image(image):                              # plan() already refused every other word but the direct one
            if self.direct is None or program.local is None or image != program.local:
                raise TypeError("this run declares no direct route")
            chosen = self.direct
            return lambda home, halt: chosen()(home, plan, halt)
        flag = (self.switch[1],) if self.switch is not None and plan[self.switch[0]] else ()
        argv = frames.program(f"/tools/{self.scripts[1]}", *flag, *(str(plan[k]) for k in outputs.method.positional),
                              python="python3", entry_mode="guarded")
        refusals = {1: self.codes.incomplete, **{k: v[0] for k, v in channel.status.items()}}
        return facility.mounted(program.container(), image, program.role, argv, stall=program.stall(), limit=channel.maximum,
                                refusals=refusals, rejected=program.refusal, progress=progress)

    def run(self, src: Path, out: Path, /, *request: Any, expected: str, image: str, stop: Stop = None,
            progress: Callable[[], None] | None = None, settings: Row | None = None, capability: Row | None = None) -> Row:
        started = time.monotonic()
        outputs = self.versions.outputs
        keys, method, program = outputs.keys, outputs.method, outputs.program
        plan = self.plan(*request, expected, image, settings=settings)
        facility = self._facility(plan)
        evidence = method.approve(plan, image, capability, stop=stop)
        subject, fixture = plan[keys.subject], self.fixture

        def signed(staged: Path) -> str:
            # Facility independently closed the overlay. Verify the editable projection's
            # identity and sign it with a new read of the original fixed inputs.
            captured = self.versions.inventory.project(staged)
            require(self.versions.inventory.digest(captured) == expected, "stale subject")
            return method.signature.recorded(self.versions.base, plan, files=captured)

        def check(folder: Path, signature: str) -> str | None:
            return self.codes.signature if load_object(folder/keys.manifest).get(keys.signature) != signature else None

        receipt, log, binary = facility.framed(
            src, out, subject=expected, protect=(self.versions.base,), fixed=self._fixed, tools=self.tools, pins=plan["tools"],
            recipe=canonical(plan), work=self._work(facility, plan, image, progress),
            authorize=None if is_image(image) or fixture is None else lambda files: fixture(files, subject),
            prepare=signed, inspect=check, sanitize=self._clean,
            preserve=(keys.manifest,), rejected=program.refusal, invalid=self.codes.invalid,
            evidence={keys.source: expected}, stop=stop, started=started)
        report: Row = {}
        if outputs.proof is not None:
            try:
                report = {keys.report: outputs.proof.observe(log, plan, binary, evidence)}
            except ValueError as exc:
                raise program.refusal(self.codes.report) from exc
        return dict(receipt, **{keys.executable: binary, keys.placement: image}, **report)

    @contextmanager
    def open(self, src: Path, out: Path, /, *request: Any, expected: str, receipt: Row, prior: Row | None,
             settings: Row | None = None) -> Iterator[Inspection]:
        outputs = self.versions.outputs
        keys = outputs.keys
        with readable(self.errors[2]):
            out = checked(out)
            files = self.versions.read(src)
            require(self.versions.inventory.digest(files) == expected == receipt[keys.source], self.errors[0])
            plan = self.plan(*request, expected, receipt[keys.placement], settings=settings)
            item = self.catalog()[plan[keys.subject]]
            names = self._facility(plan).reopen(out, receipt, prior=prior, recipe=canonical(plan))
            manifest = load_object(out/keys.manifest)
            signature = outputs.method.signature.recorded(self.versions.base, plan, files=files)
            require(manifest[keys.signature] == signature, self.errors[1])
            observation = outputs.recheck(receipt, plan) if outputs.proof is not None else {}
            delivery = Inspection(outputs, out, names, item, plan, manifest,
                                  observation=observation, signature=signature, prior=prior)
            try:
                yield delivery
            finally:
                delivery._closed = True


class BoxCall(Protocol):
    def __call__(self, kind: str, image: str, seed: Files, images: list[bytes], request: Row, /, *, login: str | None = None,
                 stop: Stop = None) -> Row: ...


@dataclass(frozen=True)
class EditBox(Part):
    _authority = frozenset(("mounts", "modes"))
    versions: Versions
    app: Path
    scripts: tuple[str, ...]
    entry: str = field(kw_only=True)
    modes: tuple[str, str, str] = field(kw_only=True)
    mounts: Isolation = field(kw_only=True)
    launch: Callable[[], RunMounted] = field(kw_only=True)
    broker: Callable[[], Callable[[], AbstractContextManager[Path]]] = field(kw_only=True)
    attachment: str = field(kw_only=True)
    maximum: int = field(kw_only=True)
    stall: float = field(kw_only=True)
    fixed: tuple[str, ...] = field(kw_only=True)
    listing: str = field(kw_only=True)

    def __post_init__(self) -> None:
        Inventory((*self.scripts, GUEST))
        if (self.entry not in self.scripts or any(len(frames.relative(k).parts) != 1 for k in self.scripts)
                or len(set(self.modes)) != 3):
            raise ValueError("the entry is one of the tools, and the SDK adds its own module")

    @property
    def tools(self) -> tuple[str, ...]:
        return (*self.scripts, GUEST)

    def _paths(self) -> dict[str, Path]:
        return {**{name: self.app/name for name in self.scripts}, GUEST: Path(guest.__file__)}

    def stage(self, folder: Path) -> None:
        for name, path in self._paths().items():
            frames.put(checked(folder), name, read_absolute(path))

    def contribution(self, files: Files, *, unchanged: Files | None = None) -> dict[str, str]:
        return guest.contribution(files, unchanged=unchanged)

    def reply(self, kind: str, image: str, seed: Files, images: list[bytes], request: Row, *, login: str | None = None,
              stop: Stop = None) -> Row:
        _, check, connected = self.modes
        require(kind in self.modes and (login is not None) == (kind == connected), "invalid credential policy")
        worker = self.mounts.worker(private=login is not None)
        extras: dict[str, Path] = {}
        if login is not None:
            assert worker.private is not None
            require(Path(login).is_absolute() and Path(login).name == Path(worker.private).name, "dedicated login required")
            extras[worker.private] = Path(login)
        inputs = {self.attachment.format(i): data for i, data in enumerate(images)}
        library, base = self.versions.outputs.library, self.versions.base
        if kind != check:
            verified = library.fixed(base, without=())
            Inventory((*inputs, *library.names, *self.fixed, self.listing))
            # Explicit supplementary documents need not be generator members.
            supplemental = Inventory(tuple(k for k in self.fixed if k not in verified))
            verified.update(supplemental.project(base))
            inputs.update({name: verified[name] for name in (*library.names, *self.fixed)})
            if library.folder is not None:
                names = sorted(p.relative_to(base).as_posix() for p in (base/library.folder).rglob("*")
                               if not p.is_symlink() and p.is_file())
                inputs[self.listing] = "\n".join(names).encode()

        def mounts(folder: Path) -> dict[str, Path]:
            socket = {str(Path(worker.socket).parent): folder} if worker.socket is not None and folder is not None else {}
            return {**extras, **socket}
        argv = guest.program(f"/runner/{self.entry}", kind, python="python3", entry_mode="call_main")
        return Facility(self.versions.book.editable, source="seed", tools="runner").reply(
            self.launch(), image, worker.name, argv, seed=seed,
            tools=self._paths(), inputs=inputs, auxiliary=self.broker() if login is not None else None,
            extras=mounts if login is not None else None, request=json.dumps(request, ensure_ascii=False).encode(), stop=stop,
            stall=self.stall, limit=self.maximum)

    def handler(self, call: Callable[[], BoxCall], brief: Callable[[Row], str], schema: Row,
                scripted: Callable[[Row, Row, Files, Row], tuple[Row, Files] | Row], *, modes: tuple[str, str], edit: str,
                request: Callable[[Row], Row], invalid: str, require: tuple[str, str]) -> Handler:
        return Handler(self, call, brief, schema, scripted, modes, edit, request, invalid, require)


@dataclass(frozen=True)
class Handler(Part):
    """The served side of an ``Evaluator.edited``: one packet in, one checked reply out, at most one worker entry."""
    box: EditBox
    call: Callable[[], BoxCall]
    brief: Callable[[Row], str]
    schema: Row
    scripted: Callable[[Row, Row, Files, Row], tuple[Row, Files] | Row]
    modes: tuple[str, str]
    edit: str
    request: Callable[[Row], Row]
    invalid: str
    need: tuple[str, str]

    def __call__(self, root: Path, mode: str, config: Row, info: Row, images: list[bytes], stop: Event) -> Row:
        from ._parts import _plain
        box, book = self.box, self.box.versions.book
        script, _, connected = box.modes
        seed = book.seed(root, info)
        editing = info["stage"] == self.edit
        query = dict(mode="edit" if editing else "read", prompt=self.brief(info), schema=_plain(self.schema),
                     images=[f"/inputs/{box.attachment.format(i)}" for i in range(len(images))], **self.request(config))
        quota: Row = {}
        if mode == self.modes[0]:
            given = self.scripted(info, config, seed, query)
            if isinstance(given, dict):
                return given
            answer, files = given
            if config["image"] != box.versions.outputs.program.local:
                sent = box.contribution(files)
                back = self.call()(script, config["image"], seed, images, dict(scripts=sent), stop=stop)
                require(back.get("status") == "ok" and back["scripts"] == sent, "scripted transfer failed")
        elif mode == self.modes[1]:
            field_name, issue = self.need
            require(info.get(field_name), issue)
            back = self.call()(connected, config["image"], seed, images, query, login=config["login"], stop=stop)
            quota = back["quota"]
            if back["status"] == "quota":
                return dict(status="quota", quota=quota)
            require(back["status"] == "ok", "unconfirmed worker")
            answer = back["answer"]
            files = {name: base64.b64decode(data, validate=True) for name, data in back["scripts"].items()}
        else:
            raise ValueError(self.invalid)
        guest.validate(answer, _plain(self.schema))
        source = book.contribute(root, info, files, editable=editing)
        return dict(status="ok", quota=quota, answer=answer, source=source)

"""Supervised external programs and the independent reading of what they deliver (L2)."""
from __future__ import annotations

from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from functools import cached_property
import json
from pathlib import Path
import struct
import time
from typing import Any, Protocol
import zlib

from ..infra.facility import Facility
from ..infra.frames import Collector, FrameSet
from ..infra.material import Artifacts, Derivatives, Evidence, Inventory, checked, destination
from ..infra.records import Records
from ..infra.supervision import Direct
from ._isolation import Isolation, RunMounted
from ._library import Index, Library, Signature
from ._parts import Part
from ._records import Book, Layout
from ._values import Files, Pins, Row, Stop, is_image, is_pin, load_object, require, sha

RECIPE, INCOMPLETE = "recipe.json", "incomplete.json"
UNREADABLE = (OSError, AttributeError, TypeError, KeyError, IndexError, OverflowError, struct.error, zlib.error, RecursionError)


class Audit(Protocol):
    def __call__(self, log: bytes, recipe: Row, executable: str | None, capability: Row | None, /) -> Row: ...


class Approve(Protocol):
    def __call__(self, recipe: Row, image: str, capability: Row | None, /, *, stop: Stop = None,
                 **executable: str) -> Row | None: ...


@dataclass(frozen=True)
class Method(Part):
    build: Callable[..., Row]
    signature: Signature
    approve: Approve
    command: Callable[..., list[str]]
    positional: tuple[str, ...]
    options: Mapping[str, object] | None = None

    def arguments(self, recipe: Row, script: str | Path, out: str | Path, **options: object) -> list[str]:
        return self.command(*(recipe[k] for k in self.positional), script, out, **options)


@dataclass(frozen=True)
class Proof(Part):
    observe: Audit
    fields: tuple[str, ...]
    prefix: bytes
    require: Callable[[bool], None]


@dataclass(frozen=True, kw_only=True)
class Fields(Part):
    subject: str
    count: str
    placement: str
    executable: str
    report: str
    source: str
    signature: str
    log: str | None = None
    manifest: str = "manifest.json"
    index: str | None = "index.html"


@dataclass(frozen=True)
class Program(Part):
    _authority = frozenset(("local", "role"))
    channel: Collector | None
    started: bytes
    refusal: type[Exception]
    local: str | None = field(kw_only=True)
    role: str = field(kw_only=True)
    stall: Callable[[], float] = field(kw_only=True)
    name: str | None = field(default=None, kw_only=True)
    progress: tuple[str, ...] | None = field(default=None, kw_only=True)
    sample: str | None = field(default=None, kw_only=True)
    isolation: Isolation | None = field(default=None, kw_only=True)
    mounted: Callable[[], RunMounted] | None = field(default=None, kw_only=True)

    def __post_init__(self) -> None:
        if ((self.local is not None and (type(self.local) is not str or not self.local.strip() or is_image(self.local)))
                or type(self.started) is not bytes or not self.started):
            raise ValueError("the direct word is not an image, and a program announces its start")

    @property
    def executable(self) -> str:
        name = self.name or (self.channel.program if self.channel is not None else None)
        if name is None:
            raise TypeError("a program without a channel states its name")
        return name

    def launch(self, command: list[str], home: Path, log: Path, stop: Stop, *, pin: str | None = None) -> tuple[str, int]:
        if self.local is None:
            raise TypeError("this program has no direct route")
        shared = (self.isolation.progress, self.isolation.sample) if self.isolation is not None else ((), "")
        direct: Any = Direct(shared[0] if self.progress is None else self.progress,
                        shared[1] if self.sample is None else self.sample, self.stall())
        return direct.launch(command, home, log, stop, started=self.started, rejected=self.refusal, pin=pin)

    def container(self) -> RunMounted:
        if self.mounted is None:
            raise TypeError("this program declares no container")
        return self.mounted()

    def comparison(self, tool: Path, report: Callable[[bytes], Row], *, limit: int, owner: str, arguments: tuple[str, ...],
                   require: Callable[[bool], None], required: tuple[str, str], success: str,
                   refusals: tuple[str, ...]) -> Comparison:
        return Comparison(self, tool, report, limit, owner, arguments, require, required, success, refusals)

    def outputs(self, library: Library, worker: Path, observer: Path | None, method: Method, proof: Proof | None = None, *,
                keys: Fields, preview: str | None = None, optional_empty: tuple[str, ...] = (), mismatch: str,
                members: Callable[[Row], Iterable[str]] | None = None) -> Outputs:
        return Outputs(self, library, worker, observer, method, proof, keys, preview, optional_empty, mismatch, members)


@dataclass(frozen=True)
class Comparison(Part):
    program: Program
    tool: Path
    report: Callable[[bytes], Row]
    limit: int
    owner: str
    arguments: tuple[str, ...]
    require: Callable[[bool], None]
    required: tuple[str, str]
    success: str
    refusals: tuple[str, ...]

    def __call__(self, image: str | None = None, *, stop: Stop = None, **executable: str) -> Row:
        program, need = self.program, self.require
        image = program.local if image is None else image
        direct = image is not None and image == program.local
        need(direct or is_image(image))
        name = program.executable
        chosen = executable.pop(name, name)
        if executable:
            raise TypeError(f"unexpected option {', '.join(executable)}")
        pin = sha(self.tool)
        raw, binary = Facility.value(
            {self.tool.name: self.tool}, pins={self.tool.name: pin}, limit=self.limit, stop=stop,
            command=lambda tools: [chosen if direct else name, *self.arguments, str(tools/self.tool.name)],
            launch=program.launch if direct else None,
            mounted=None if direct else (program.container(), image, program.role, program.stall()))
        data = self.report(raw)
        option, wanted = self.required
        need(type(data) is dict and type(data.get(self.owner)) is dict
             and is_pin(data[self.owner].get("binary")) and (not direct or binary == data[self.owner]["binary"]))
        need(set(data) == {self.owner, option, "supported", "reason", "trial", "control"} and data[option] == wanted
             and type(data["supported"]) is bool and is_pin(data["control"]))
        if data["supported"]:
            need(data["reason"] == self.success and is_pin(data["trial"]) and data["trial"] != data["control"])
        else:
            need(data["reason"] in self.refusals and data["trial"] is None)
        return dict(data, image=image, observer_sha256=pin)


@contextmanager
def readable(error: str) -> Iterator[None]:
    """One place for "this delivery cannot be read". Refusals the application worded itself pass unchanged."""
    try:
        yield
    except UNREADABLE as exc:
        raise ValueError(error.format(error=exc)) from exc


class Inspection:
    def __init__(self, outputs: Outputs, folder: Path, names: Pins, item: Row, recipe: Row, manifest: Row, *,
                 observation: Row | None = None, signature: str | None = None, prior: Row | None = None,
                 library: tuple[Path, Index] | None = None) -> None:
        self._outputs, self._folder, self._names, self._prior, self._library = outputs, folder, names, prior, library
        self.item, self.recipe, self.manifest = item, recipe, manifest
        self._observation, self._signature, self._done = observation, signature, False
        self._closed = False
        self._expected = library is None  # framed inventories are checked by Facility.reopen

    def _active(self) -> None:
        if self._closed:
            raise RuntimeError("inspection closed")

    @property
    def observation(self) -> Row:
        self._active()
        if self._observation is None:
            raise RuntimeError("a tree is not rechecked for you; call Outputs.recheck")
        return self._observation

    @property
    def signature(self) -> str:
        self._active()
        if self._signature is None:
            raise RuntimeError("sign first")
        return self._signature

    def sign(self, error: str) -> str:
        self._active()
        if self._library is None:
            raise RuntimeError("this delivery was signed when it was opened")
        root, catalog = self._library
        library, method = self._outputs.library, self._outputs.method
        if isinstance(catalog, Index):
            require(catalog.library == library
                    and (library.count is None or len(library.members(root)) == len(library.names) + library.count)
                    and (catalog.content is None or library.content(root) == catalog.content), catalog.errors[2])
        value = method.signature.recorded(root, self.recipe)
        require(self.manifest[self._outputs.keys.signature] == value, error)
        self._signature = value
        return value

    def expect(self, members: Iterable[str]) -> None:
        self._active()
        require(set(self._names) == set(self._outputs.roster(members)), "Unexpected worker output inventory")
        self._expected = True

    def complete(self, derived: Files, report: Row) -> Row:
        self._active()
        if self._done:
            raise RuntimeError("a delivery is completed once")
        if not self._expected:
            outputs, recipe = self._outputs, self.recipe
            if outputs.members is not None:
                self.expect(outputs.members(recipe))
            else:
                self.expect(outputs.named(recipe[outputs.keys.subject], recipe[outputs.keys.count]))
        if self._signature is None:
            self.sign(self._outputs.mismatch)
        self._done = True
        return self._outputs.files.complete(self._folder, self._names, derived, report, prior=self._prior)


@dataclass(frozen=True)
class Outputs(Part):
    program: Program
    library: Library
    worker: Path
    observer: Path | None
    method: Method
    proof: Proof | None
    keys: Fields
    preview: str | None
    optional_empty: tuple[str, ...]
    mismatch: str
    members: Callable[[Row], Iterable[str]] | None = None

    def __post_init__(self) -> None:
        if isinstance(self.method.signature, Signature) and self.method.signature.library != self.library:
            raise ValueError("signature refers to another library")
        if self.observer is not None and self.worker.name == self.observer.name:
            raise ValueError("worker and observer names must differ")
        if self.members is None and self.program.channel is None:
            raise TypeError("a program without a channel states the members of its delivery")

    @property
    def log(self) -> str:
        return self.keys.log or self.program.executable + ".log"

    @cached_property
    def files(self) -> Artifacts:
        return Artifacts((("recipe_sha256", RECIPE), ("manifest_sha256", self.keys.manifest)), self.preview, self.optional_empty)

    def roster(self, members: Iterable[str]) -> tuple[str, ...]:
        """Recipe, log, optional index, manifest and the members of one delivery, each once."""
        index = (self.keys.index,) if self.keys.index is not None else ()
        return tuple(dict.fromkeys((RECIPE, self.log, *index, self.keys.manifest, *members)))

    def named(self, subject: str, count: int) -> tuple[str, ...]:
        if self.members is not None:
            return tuple(self.members({self.keys.subject: subject, self.keys.count: count}))
        assert self.program.channel is not None
        return tuple(name for name, _ in self.program.channel.members(subject, count))

    def recipe(self, source: Path, /, *request: Any, **options: Any) -> Row:
        return self.method.build(source, *request, **options)

    def produce(self, source: Path, out: Path, /, *request: Any, stop: Stop = None, capability: Row | None = None,
                **options: Any) -> Row:
        started = time.monotonic()
        program, keys, method = self.program, self.keys, self.method
        if program.local is None:
            raise TypeError("this program has no direct route")
        executable = options.pop(program.executable, program.executable)
        base, out = checked(source), destination(out, source)
        recipe = self.recipe(base, *request, **options)
        evidence = method.approve(recipe, program.local, capability, stop=stop, **{program.executable: executable})
        tools = {path.name: path for path in (self.worker, self.observer) if path is not None}
        pins = {name: sha(path) for name, path in tools.items()}
        require(all(pin in recipe.values() for pin in pins.values()), "the recipe does not name this worker")

        def inspect(folder: Path, log: bytes, binary: str) -> Row:
            manifest = load_object(folder/keys.manifest)
            require(manifest[keys.signature] == method.signature.recorded(base, recipe), self.mismatch)
            facts = {keys.executable: binary}
            return facts if self.proof is None else {**facts, keys.report: self.proof.observe(log, recipe, binary, evidence)}

        members = self.members(recipe) if self.members is not None else self.named(recipe[keys.subject], recipe[keys.count])
        return Facility(self.library.inventory(base), artifacts=self.files).tree(
            base, out, subject=self.library.origin or self.library.digest(base), tools=tools, pins=pins,
            recipe=(json.dumps(recipe, sort_keys=True, indent=2) + "\n").encode(), log=self.log, executable=executable,
            command=lambda home, target: method.arguments(recipe, home/self.worker.name, target, **(method.options or {})),
            launch=program.launch, inspect=inspect, expected_outputs=self.roster(members), stop=stop, started=started)

    def recheck(self, receipt: Row, recipe: Row) -> Row:
        proof, keys, channel = self.proof, self.keys, self.program.channel
        if proof is None:
            raise TypeError("these outputs declare no proof")
        data, binary = receipt[keys.report], receipt[keys.executable]
        event = {k: data[k] for k in proof.fields}
        proof.require(is_pin(data["launcher_sha256"]))
        lead = b""
        if binary is None:
            if channel is None:
                raise TypeError("only a channel measures a program inside a container")
            lead = channel.marker + data["launcher_sha256"].encode() + b"\n"
        again = proof.observe(lead + proof.prefix + json.dumps(event).encode(), recipe, binary, data["capability"])
        proof.require(json.dumps(again, sort_keys=True) == json.dumps(data, sort_keys=True))
        return data

    @contextmanager
    def open(self, out: Path, subject: str, receipt: Row, source: Path, catalog: Index, *, error: str) -> Iterator[Inspection]:
        with readable(error):
            item = catalog(source)[subject]
            names = self.files.inspect(out, receipt)
            recipe, manifest = load_object(out/RECIPE), load_object(out/self.keys.manifest)
            require(recipe[self.keys.subject] == subject, "Different candidate recipe")
            delivery = Inspection(self, out, names, item, recipe, manifest, library=(Path(source), catalog))
            try:
                yield delivery
            finally:
                delivery._closed = True

    def records(self, *, group: tuple[str, str], phase: tuple[str, str], tracks: tuple[str, str], layout: Layout, editable: int,
                derivatives: Callable[[str], Derivatives], transform: Callable[..., Any],
                rejected_count: Callable[[str], int]) -> Book:
        keys, channel = self.keys, self.program.channel

        def inventory(track: str, subject: str, count: int) -> Inventory | FrameSet:
            if track == tracks[0]:
                return Inventory(self.roster(self.named(subject, count)), optional_empty=self.optional_empty)
            if track == tracks[1] and channel is not None:
                return channel.channel(subject, count)
            raise ValueError("unknown production profile")

        def snapshot(folder: Path, subject: str) -> Pins:
            members = self.named(subject, rejected_count(subject))
            return Evidence.observe(folder, dict.fromkeys((RECIPE, self.log, INCOMPLETE, *members)))

        source = Inventory(self.library.names, member=editable, text=True)
        adverse: Any = dict(rejection=layout.rejection, phase=phase, snapshot=snapshot, views=derivatives, transform=transform)
        plan = Records(*group, keys.subject, "revision").plan(
            layout.directory, artifacts=self.files, report=layout.report, order=layout.order, layout=inventory,
            source=(*layout.source, keys.source, source) if layout.source is not None else None,
            fallback=self.library.origin, **(adverse if layout.rejection is not None else {}))
        return Book(plan, self, tracks[1])

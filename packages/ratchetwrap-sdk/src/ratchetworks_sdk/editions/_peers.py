"""Participants (L2): what is disclosed, to whom, under which limits, and how an answer is read. One object for both sides."""
from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import KW_ONLY, dataclass, replace
import json
import os
from pathlib import Path
import re
from threading import Event
from typing import Any, Protocol, TypeAlias

from pydantic import BaseModel
from ratchetworks import Agent, AgentProfile

from ..infra.guest import _json_copy
from ..infra.exchange import Exchange
from ..infra.material import digest as raw_digest, plain
from ..infra.peer import Media
from ..infra.records import Records
from ._parts import Part
from ._records import Book
from ._values import Rank, Row, digest, require

SERVICE = Path(__file__).with_name("_serve.py")

def _config(config: Row) -> str:
    require(type(config) is dict, "configuration object required")
    return json.dumps(_json_copy(config, 1 << 20), allow_nan=False, sort_keys=True)



@dataclass(frozen=True)
class SingleWire(Part):
    _authority = frozenset(("media",))
    session: str
    message: str
    refs: str
    media: Media
    signature: bytes


@dataclass(frozen=True)
class BundleWire(Part):
    _authority = frozenset(("media", "counts"))
    session: str
    message: str
    refs: str
    media: Media
    signature: bytes
    counts: tuple[int, int]


@dataclass(frozen=True)
class TextWire(Part):
    _authority = frozenset(("recipient", "frame", "limit"))
    session: str
    recipient: str
    message: str
    _: KW_ONLY
    frame: int
    limit: int
    key: str = "ticket"

    def __post_init__(self) -> None:
        require(all(type(n) is int and n > 0 for n in (self.frame, self.limit)), "positive explicit transport limits required")


Wire: TypeAlias = SingleWire | BundleWire | TextWire


@dataclass(frozen=True)
class Channel(Part):
    _authority = frozenset(("producer", "recipient"))
    session: str
    directory: str
    store: str
    producer: str
    recipient: str
    mime: str
    signature: bytes = b""

    def __post_init__(self) -> None:
        require(type(self.mime) is str and self.mime.startswith(("image/", "audio/")), "reviewed media type required")

    def _media(self, blocks: int, frame: int, turn: int, frames: int, *limits: int) -> Media:
        member, decoded, encoded, wire, characters = limits
        return Media(self.directory, self.store, self.producer, self.recipient, self.mime.partition("/")[0], self.mime, frame,
                     turn, frames, blocks, member, decoded, encoded, wire, characters)

    def single(self, message: str, refs: str, frame: int, turn: int, frames: int, member: int, decoded: int, encoded: int,
               wire: int, characters: int) -> SingleWire:
        media = self._media(2, frame, turn, frames, member, decoded, encoded, wire, characters)
        return SingleWire(self.session, message, refs, media, self.signature)

    def bundle(self, message: str, refs: str, frame: int, turn: int, frames: int, counts: tuple[int, int], member: int,
               decoded: int, encoded: int, wire: int, characters: int) -> BundleWire:
        least, most = counts
        require(type(least) is int and type(most) is int and 0 < least <= most, "ordered attachment counts required")
        media = self._media(most + 1, frame, turn, frames, member, decoded, encoded, wire, characters)
        return BundleWire(self.session, message, refs, media, self.signature, counts)


@dataclass(frozen=True)
class Permission(Part):
    when: Callable[[Row], bool]
    call: str
    title: str
    option: str
    label: str


@dataclass(frozen=True)
class FailurePacket(Part):
    fields: Row
    exited: str
    invalid: str


@dataclass(frozen=True)
class Reading(Part):
    decision: str
    hold: str
    _: KW_ONLY
    text: str
    items: tuple[str, int] | None = None
    unusable: str
    held: tuple[str, str]
    flag: tuple[str, str] | None = None

    def __call__(self, answer: Row, source: str | None, info: Row, *, editing: bool) -> Row:
        """The changed fields only: ``defect``, ``defect`` and ``rejection``, ``note``, or ``review``."""
        if (not answer[self.text].strip() or editing != (source is not None)
                or self.items is not None and any(not x.strip() or len(x) > self.items[1] for x in answer[self.items[0]])):
            return dict(defect=self.unusable)
        code, stopped = self.held
        if answer[self.decision] == self.hold:
            return dict(defect=stopped if editing else code, rejection=["HELD", code, source])
        if editing:
            return dict(note=answer[self.text])
        if self.flag is None:
            return dict(review=dict(answer))
        section, name = self.flag
        require(name not in answer, "judgment outside its fields")
        return dict(review={name: bool(info[section].get(name)), **answer})


class Assigned(Protocol):
    ticket: str
    status: Any
    quota: Any
    answer: Any
    source: str | None
    error: str | None


@dataclass(frozen=True)
class Single(Part):
    """What a one-question participant adds."""
    scripted: Callable[[str, Row], tuple[str, str | None]]
    explain: Callable[..., Row] | None
    configured: tuple[str, Callable[[Row], Row], Callable[[Row, str, str], tuple[str, str | None]]] | None
    initial: str
    missing: str | None
    invalid: str
    key: str
    pattern: str
    timeout: int


@dataclass(frozen=True)
class Edited(Part):
    """What a participant that proposes the next version adds."""
    validate: Callable[[Row, str, Row], None]
    respond: Callable[[Path, str, Row, Row, list[bytes], Event], Row]
    brief: Callable[[Row], str]
    group: str
    stages: tuple[str, str, str]
    sealed: tuple[str, ...]
    rank: Callable[[Row], Rank]
    record: tuple[str, ...]
    send: Callable[[Row], Row]
    environment: tuple[str, ...]
    permission: Permission | None
    failure: FailurePacket


@dataclass(frozen=True)
class Evaluator(Part):
    _authority = frozenset(("modes", "exchange"))
    location: Path
    name: str
    modes: frozenset[str]
    exchange: Exchange
    wire: Wire
    terms: Single | Edited

    @property
    def media(self) -> Media:
        if isinstance(self.wire, TextWire):
            raise TypeError("a text-only evaluator discloses no media")
        return self.wire.media

    @property
    def recipient(self) -> str:
        return self.wire.recipient if isinstance(self.wire, TextWire) else self.wire.media.recipient

    @property
    def largest(self) -> int:
        """The largest transfer of one turn: decoded media, or the text limit when there is none."""
        return self.wire.limit if isinstance(self.wire, TextWire) else self.wire.media.decoded

    @classmethod
    def single(cls, location: str, name: str, modes: Iterable[str], result: type[BaseModel],
               scripted: Callable[[str, Row], tuple[str, str | None]], *, describe: Callable[..., Row] | None = None,
               configured: tuple[str, Callable[[Row], Row], Callable[[Row, str, str], tuple[str, str | None]]] | None = None,
               initial: str, missing: str | None = None, invalid: str, key: str, pattern: str, timeout: int,
               wire: SingleWire | TextWire) -> Evaluator:
        if isinstance(wire, TextWire):
            exchange = Exchange(None, result, wire.recipient, key=wire.key, text_limit=wire.limit)
        else:
            exchange = Exchange(wire.media, result, key="identity", refs=wire.refs, occurrence=True, signature=wire.signature,
                                text_limit=wire.media.characters)
        if not isinstance(wire, (SingleWire, TextWire)) or key in ("revision", "identity", exchange.key, exchange.refs):
            raise ValueError("invalid review envelope")
        require(type(timeout) is int and timeout > 0, "positive explicit transport limits required")
        re.compile(pattern)
        words = frozenset(modes) | ({configured[0]} if configured is not None else frozenset())
        require(initial in words and (missing is None or missing in words), "name declared modes")
        terms = Single(scripted, describe, configured, initial, missing, invalid, key, pattern, timeout)
        return cls(Path(location).resolve(), name, words, exchange, wire, terms)

    @classmethod
    def edited(cls, location: str, name: str, modes: tuple[str, ...], result: type[BaseModel],
               validate: Callable[[Row, str, Row], None],
               respond: Callable[[Path, str, Row, Row, list[bytes], Event], Row], *, brief: Callable[[Row], str], group: str,
               stages: tuple[str, str, str], sealed: tuple[str, ...] = (), rank: Callable[[Row], Rank],
               record: tuple[str, ...] = (), send: Callable[[Row], Row], environment: tuple[str, ...] = (),
               permission: Permission | None = None, failure: FailurePacket, wire: BundleWire | TextWire) -> Evaluator:
        """Fresh ACP v1 session. Only ``respond``, on the trusted side, touches the candidate staging slots."""
        if isinstance(wire, TextWire):
            exchange = Exchange(None, result, wire.recipient, key=wire.key, text_limit=wire.limit)
        else:
            exchange = Exchange(wire.media, result, refs=wire.refs, signature=wire.signature)
        require(isinstance(wire, (BundleWire, TextWire)) and len(stages) == len(set(stages)) == 3 and stages[0] == "edit" and modes,       # Trial.prepare writes "edit".
                "three distinct stages, the first of them edit, and at least one mode")
        require(len(set(sealed)) == len(sealed) and len(set(record)) == len(record)
                and not (set(record) & set(sealed)), "protected packet field")
        terms = Edited(validate, respond, brief, group, stages, sealed, rank, record, send, environment, permission, failure)
        return cls(Path(location).resolve(), name, frozenset(modes), exchange, wire, terms)

    def profile(self, root: Path, mode: str | None = None, config: Row | None = None) -> AgentProfile:
        """Bind the profile under the reviewed participant name. Use only nonsecret configuration and environment values.
        Selected values can appear in process arguments and durable declarations."""
        terms = self.terms
        environment: tuple[tuple[str, str], ...] = ()
        if isinstance(terms, Single):
            mode = terms.initial if mode is None else mode
            if terms.configured is not None and mode == terms.configured[0]:
                if type(config) is not dict:
                    raise ValueError(terms.invalid)
                sent = [_config(terms.configured[1](config))]
            elif mode in self.modes and config is None:
                sent = []
            else:
                raise ValueError(terms.invalid)
        else:
            if mode not in self.modes or type(config) is not dict:
                raise ValueError("unregistered mode")
            sent = [_config(terms.send(config))]
            environment = tuple((name, os.getenv(name, "")) for name in terms.environment)
        profile = self.exchange.local(root, self.name, "peer", SERVICE, str(self.location), self.name, mode, *sent,
                                      environment=environment)
        if isinstance(self.wire, TextWire):
            comm = profile.communication
            profile = replace(profile, communication=replace(
                comm, max_characters=self.wire.limit, wire=replace(comm.wire, frame_bytes=self.wire.frame)))
        return profile

    def action(self, root: Path, make_input: Callable[[Row], tuple[Any, ...]], *, issued: bool = False) -> Agent:
        terms, wire = self.terms, self.wire
        if not isinstance(terms, Single):
            raise TypeError("a revising participant is used through Station.revised")
        text = isinstance(wire, TextWire)

        def packet(state: Row) -> tuple[Row, list[bytes]]:
            projected = make_input(state)
            if type(projected) is not tuple or len(projected) < 3:
                raise ValueError("invalid review envelope")
            value, revision, identity, *rest = projected
            block = None if text else rest.pop(0) if rest else None
            if (type(value) is not str or not re.fullmatch(terms.pattern, value) or type(revision) is not int or revision < 0
                    or not text and type(block) is not bytes or len(rest) > 1):
                raise ValueError("invalid review envelope")
            info: Row = {terms.key: value, "revision": revision, "identity": identity}
            extra = terms.explain(value, *rest) if terms.explain is not None else {}
            require(type(extra) is dict and not extra.keys() & {*info, self.exchange.refs, self.exchange.key},
                    "invalid review envelope")
            info.update(extra)
            if isinstance(wire, TextWire):
                return dict(info, **{wire.key: digest(info)}), []
            assert block is not None
            return dict(info, **{wire.refs: raw_digest(block)}), [block]

        if text:
            def prompt(state: Row) -> Any:
                info, _ = packet(state)
                return plain(_json_copy(info, self.exchange.text_limit)).decode()
        else:
            channel = self.exchange.bind(root, packet)

            def prompt(state: Row) -> Any:
                return channel.direct(state, issued=issued)
        return Agent(self.recipient, prompt, dict, self.exchange.schema, timeout=terms.timeout)

    def dossier(self, book: Book, root: Path, state: Row, *, lookup: Callable[[Path, Row], Row]) -> Dossier:
        if not isinstance(self.terms, Edited):
            raise TypeError("a dossier belongs to a revising participant")
        return Dossier(self, self.terms, book, root, state, lookup)


class Dossier:
    def __init__(self, peer: Evaluator, terms: Edited, book: Book, root: Path, state: Row,
                 lookup: Callable[[Path, Row], Row]) -> None:
        self._peer, self._terms, self._book, self._root, self._state, self._lookup = peer, terms, book, root, state, lookup
        self._record = lookup(root, state)
        self.report: Row = self._record[book.lower.report]
        self.folder = book.path(root, state[terms.group], state["revision"])
        self._views: list[Row] = []
        self._blocks: list[bytes] = []

    def add(self, folder: Path, report: Row, key: str, label: str) -> None:
        media = self._peer.media                                             # TypeError for a text-only participant
        require(not Path(key).is_absolute() and ".." not in Path(key).parts, "untrusted member")
        pin = report["files"][key]
        self._blocks.append(Records.require(folder/key, pin, limit=media.block_bytes))
        self._views.append(dict(name=label, sha256=pin))

    def compare(self, *, original: Iterable[tuple[str, str]], previous: str, label: str) -> None:
        reviews, pairs = self._state["reviews"], tuple(original)
        if not reviews:
            return
        chosen = {row["revision"]: row for row in (reviews[0], min(reviews, key=self._terms.rank))}
        for revision, row in chosen.items():
            if revision == self._state["revision"]:
                continue
            report = self._lookup(self._root, row)[self._book.lower.report]
            folder = self._book.path(self._root, self._state[self._terms.group], revision)
            for name, words in pairs if revision == 0 else ((previous, label % revision),):
                self.add(folder, report, name, words)

    def ticket(self, order: Row, /, *, history: int, **fields: Any) -> tuple[Row, list[bytes]]:
        state, terms, wire = self._state, self._terms, self._peer.wire
        require(type(history) is int and history >= 0, "invalid history count")
        if isinstance(wire, BundleWire):
            require(wire.counts[0] <= len(self._blocks) <= wire.counts[1], "bad assignment")
        info: Row = {k: state[k] for k in (terms.group, "stage", "revision", "attempt", "refresh", "identity")}
        info["source"] = self._record["source"]
        if not isinstance(wire, TextWire):
            info[wire.refs] = self._views
        info["history"] = state["history"][-history:] if history else []
        require(set(terms.sealed) <= set(fields), "missing sealed field")
        given: Row = {}
        for name, value in fields.items():
            given[name] = value
            if name in terms.sealed:
                given[name + "_sha256"] = digest(value)
        given["order_sha256"] = digest(order)
        reserved = {*info, "repair", self._peer.exchange.key}
        require(not reserved & given.keys() and len(given) == len(fields) + len(terms.sealed) + 1, "protected packet field")
        info.update(given)
        if state.get("repair") and state["stage"] == terms.stages[0]:
            issue = state["repair"]
            self._book.rejected(self._root, issue)
            info["repair"] = dict(issue, verified_incumbent=state["identity"], verified_source=state["source"])
        terms.brief(info)                                                    # its own size limit applies before anything is issued
        info[self._peer.exchange.key] = digest(info)
        return _json_copy(info, self._peer.exchange.text_limit), list(self._blocks)

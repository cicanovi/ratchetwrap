"""Recorded attempts and closed sets of editable files (L2). No producer, station, evaluator or score is known here."""
from __future__ import annotations

from collections.abc import Callable, Iterator
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from ..infra.material import Inventory, destination
from ..infra.records import RecordPlan, Records
from ._parts import Part
from ._values import Files, Pins, Row, require

if TYPE_CHECKING:
    from ._program import Outputs
    from ._revisions import Versions


class WorkingSet:
    def __init__(self, inventory: Inventory, base: Path, initial: str, observe: Callable[[Path], str], origin: str) -> None:
        self.inventory, self.base, self.initial, self.observe, self.origin = inventory, base, initial, observe, origin

    def read(self, path: Path) -> Files:
        return self.inventory.capture(path, closed=True)

    def identity(self, path: Path) -> str:
        return self.inventory.digest(self.read(path))

    def start(self, dest: Path, *, source: Path | None = None) -> str:
        base = self.base if source is None else source
        require(self.observe(base) == self.origin, "unverified baseline")
        files = self.inventory.project(base)
        require(self.inventory.digest(files) == self.initial, "editor baseline drift")
        require(self.observe(base) == self.origin, "unverified baseline")
        return self.inventory.publish(files, destination(dest, base))

    def copy(self, src: Path, dest: Path, *, expected: str | None = None) -> str:
        return self.inventory.copy(src, dest, closed=True, expected=expected)


@dataclass(frozen=True)
class Layout(Part):
    directory: str
    report: str
    order: str | None = None
    source: tuple[str, str] | None = None
    rejection: tuple[str, str] | None = None


class Material:
    __slots__ = ("subject", "revision", "identity", "folder", "report", "receipt", "_pins")

    def __setattr__(self, name: str, value: object) -> None:
        if hasattr(self, name):
            raise AttributeError("read-only material")
        object.__setattr__(self, name, value)

    def __init__(self, subject: str, revision: int, identity: str, folder: Path, report: Row, receipt: Row) -> None:
        self.subject, self.revision, self.identity = subject, revision, identity
        self.folder, self.report, self.receipt = folder, report, receipt
        self._pins = dict(report["files"])

    def read(self, name: str, *, limit: int) -> bytes:
        return Records.require(self.folder/name, self._pins[name], limit=limit)


@dataclass(frozen=True)
class Book(Part):
    lower: RecordPlan
    producer: Outputs | None = field(default=None)
    track: str | None = None                                 # the word under which this plan lists framed deliveries

    @classmethod
    def from_plan(cls, plan: RecordPlan) -> Book:
        if not isinstance(plan, RecordPlan):
            raise TypeError("expected the result of Records.plan")
        return cls(plan)

    @property
    def records(self) -> Records:
        return self.lower.records

    @property
    def editable(self) -> Inventory:
        source = self.lower.source
        if source is None or not isinstance(source[3], Inventory):
            raise AttributeError("this record plan declares no source inventory")
        return source[3]

    # Each method is a real function called on the Book, so a trace on ``PLAN.capture`` sees the Book itself.
    def path(self, root: Path, subject: str, revision: int) -> Path:
        return self.lower.path(root, subject, revision)

    def destination(self, root: Path, state: Row) -> Path:
        return self.lower.destination(root, state)

    def commit(self, root: Path, state: Row, report: Row, provenance: Row, **extra: Any) -> str:
        return self.lower.commit(root, state, report, provenance, **extra)

    def check(self, root: Path, row: Row, *, read: bool = False, record_only: bool = False) -> Any:
        return self.lower.check(root, row, read=read, record_only=record_only)

    def record_only(self, root: Path, row: Row) -> Row:
        return self.lower.check(root, row, record_only=True)

    def view(self, root: Path, row: Row) -> Material:
        receipt = self.record_only(root, row)
        subject, revision = row[self.records.subject], row[self.records.revision]
        return Material(subject, revision, row["identity"], self.path(root, subject, revision), receipt[self.lower.report], receipt)

    def seed(self, root: Path, state: Row) -> Files:
        return self.lower.seed(root, state)

    def contribute(self, root: Path, packet: Row, files: Files, *, editable: bool) -> str | None:
        return self.lower.contribute(root, packet, files, editable=editable)

    def capture(self, root: Path, state: Row, revision: int) -> str:
        return self.lower.capture(root, state, revision)

    def freeze(self, root: Path, state: Row, category: str, details: list[Row], *, provenance: Row | None = None,
               proposal: bool = False, reported: str | None = None) -> Row:
        return self.lower.freeze(root, state, category, details, provenance=provenance, proposal=proposal, reported=reported)

    def rejected(self, root: Path, row: Row) -> Row:
        return self.lower.rejected(root, row)

    def issues(self, root: Path, item: Row) -> Iterator[tuple[Row, Row]]:
        for row in item.get("issues", ()):
            yield row, self.rejected(root, row)

    def inventory(self, verified: list[Row], rejected: list[Row]) -> list[Row]:
        return self.lower.inventory(verified, rejected)

    def verify_item(self, root: Path, item: Row) -> Any:
        return self.lower.verify_item(root, item)

    def pending(self, root: Path, payload: Row, *, locate: Callable[[str, Row], tuple[int, str | None]]) -> Row | None:
        return self.lower.pending(root, payload, locate=locate)

    def snapshot(self, folder: Path, subject: str) -> Pins:
        observe: Any = self.lower.snapshot
        if observe is None:
            raise ValueError("this record plan declares no adverse snapshot")
        return observe(folder, subject)

    def versions(self, source: Path, initial: str) -> Versions:
        from ._revisions import Versions
        if self.producer is None:
            raise ValueError("a book without a producer has no origin; use WorkingSet")
        return Versions(self, source, initial)

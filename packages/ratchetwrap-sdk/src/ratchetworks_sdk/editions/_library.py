"""Pinned input folders and their content signature (L2)."""
from __future__ import annotations

from dataclasses import KW_ONLY, dataclass
from hashlib import sha256
from pathlib import Path
from string import Formatter
from typing import Any, Protocol

from ..infra.checks import decode
from ..infra.frames import relative
from ..infra.material import Inventory, checked, digest as raw_digest
from ._parts import Part
from ._values import Files, Row, is_pin, read_absolute, require


class Settings(Protocol):
    def __call__(self, profile: str, settings: Row | None = None) -> Row: ...


@dataclass(frozen=True)
class Signature(Part):
    library: Library
    settings: Settings
    label: str

    def _seal(self, files: Files | None, root: Path, values: Row, *, verify: bool = True) -> str:
        # These bytes express a computation only. Authority to use an edited
        # set is proved separately by Framed against the occurrence digest.
        if files is not None:
            Inventory(self.library.names).hashes(files)
        observed = self.library._snapshot(root, verify=verify)
        if files is not None:
            observed.update(files)
        seal = sha256()
        for name, raw in observed.items():
            if name not in self.library.extras:
                seal.update(raw)
        names = [name for _, name, _, _ in Formatter().parse(self.label) if name]
        seal.update(self.label.format(**{name: values[name] for name in names}).encode())
        return seal.hexdigest()

    def __call__(self, root: Path, profile: str, /, *, settings: Row | None = None) -> str:
        # A standalone measurement can also be made over a closed, revised
        # staging tree. The recorded and override APIs require the origin.
        return self._seal(None, root, self.settings(profile, settings), verify=False)

    def over(self, files: Files, root: Path, profile: str, /, *, settings: Row | None = None) -> str:
        if files is None:
            raise ValueError("different material set")
        return self._seal(files, root, self.settings(profile, settings))

    def recorded(self, root: Path, recipe: Row, /, *, files: Files | None = None) -> str:
        return self._seal(files, root, recipe)


@dataclass(frozen=True)
class Index(Part):
    """Reads the list on every call, so a changed library is seen the next time it matters."""
    library: Library
    root: Path
    name: str
    key: str
    pin: str
    content: str | None
    limit: int
    errors: tuple[str, str, str]

    def __call__(self, source: Path | None = None) -> dict[str, Row]:
        try:
            data = read_absolute((self.root if source is None else Path(source))/self.name, self.limit)
        except OSError as exc:
            raise ValueError(self.errors[0]) from exc
        require(raw_digest(data) == self.pin, self.errors[1])
        rows: Any = decode(data, limit=self.limit)
        require(type(rows) is list and all(type(row) is dict and type(row.get(self.key)) is str
                                           for row in rows), self.errors[1])
        table = {row[self.key]: row for row in rows}
        require(len(table) == len(rows), self.errors[1])
        return table


@dataclass(frozen=True)
class Library(Part):
    names: tuple[str, ...]
    _: KW_ONLY
    extras: tuple[str, ...] = ()
    folder: str | None = None
    pattern: str | None = None
    count: int | None = None
    origin: str | None = None

    def __post_init__(self) -> None:
        if (self.folder is None) != (self.pattern is None):
            raise TypeError("a folder needs a pattern")
        Inventory((*self.names, *self.extras))
        if self.folder is not None and self.pattern is not None:
            relative(self.folder)
            if len(relative(self.pattern).parts) != 1:
                raise ValueError("one folder pattern required")
        if self.count is not None and (type(self.count) is not int or not 0 <= self.count <= 1024):
            raise ValueError("invalid member count")
        if self.origin is not None and not is_pin(self.origin):
            raise ValueError("invalid library digest")

    def _gathered(self, root: Path) -> list[Path]:
        if self.folder is None or self.pattern is None:
            return []
        folder = root/self.folder
        require(not folder.is_symlink(), f"symlinked {self.folder}")
        checked(folder)
        found = []
        for path in folder.glob(self.pattern):
            require(len(found) < 1024, "excessive layout")
            found.append(path)
        return sorted(found)

    def members(self, root: Path) -> list[Path]:
        root = Path(root)
        return [*(root/name for name in self.names), *self._gathered(root)]

    def inventory(self, root: Path) -> Inventory:
        root = Path(root).absolute()
        gathered = tuple(path.relative_to(root).as_posix() for path in self._gathered(root))
        return Inventory((*self.names, *self.extras, *gathered))

    def digest(self, root: str | Path) -> str:
        root = Path(root).absolute()
        inventory = self.inventory(root)
        return inventory.digest(inventory.project(root))

    def fixed(self, root: Path, *, without: tuple[str, ...]) -> Files:
        data = self._snapshot(root)
        require(set(without) <= data.keys(), "unknown library member")
        return {name: raw for name, raw in data.items() if name not in without}

    def _snapshot(self, root: Path, *, verify: bool = True) -> Files:
        # Return the very bytes checked against the pin. A second, unpinned
        # read would permit a replacement between verification and staging.
        policy = self.inventory(root)
        if self.count is not None:
            require(len(policy.layout) == len(self.names) + len(self.extras) + self.count, "baseline changed")
        data = policy.project(root)
        require(policy == self.inventory(root), "baseline changed")
        if verify and self.origin is not None:
            require(policy.digest(data) == self.origin, "baseline changed")
        return data

    def index(self, root: Path, name: str, key: str, pin: str, *, content: str | None = None, limit: int,
              errors: tuple[str, str, str]) -> Index:
        relative(name)
        return Index(self, Path(root), name, key, pin, content, limit, errors)

    def content(self, root: Path) -> str:
        """The members alone, without label or extras: what ``Index.content`` pins."""
        seal = sha256()
        for path in self.members(root):
            seal.update(read_absolute(path))
        return seal.hexdigest()

    def signer(self, settings: Settings, label: str) -> Signature:
        return Signature(self, settings, label)

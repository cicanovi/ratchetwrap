"""Release inputs (L5): build-time presets, the archive's contents and the ceilings a person will be asked to grant."""
from __future__ import annotations

from collections.abc import Mapping
from dataclasses import KW_ONLY, dataclass
import json
from pathlib import Path

from ..components.managed import Deployment
from ..infra.checks import decode
from ._parts import Part, _plain
from ._values import Row, require


@dataclass(frozen=True)
class Presets(Part):
    folder: str
    names: tuple[str, ...]
    _: KW_ONLY
    after: str
    common: Row

    def __post_init__(self) -> None:
        if (not self.names or len(set(self.names)) != len(self.names)
                or any(not n or Path(n).name != n or n in (".","..") for n in (self.folder, *self.names))):
            raise ValueError("presets require unique local names")
        json.dumps(_plain(self.common), allow_nan=False)

    def expand(self, name: str, source: bytes) -> bytes:
        require(name in self.names, "not a shared preset")
        value: Row = decode(source, limit=1 << 20)                           # repeated keys are refused here
        require(type(value) is dict and self.after in value, f"missing {self.after}")
        require(not value.keys() & self.common.keys(), "already expanded or overridden")
        result: Row = {}
        for key, item in value.items():
            result[key] = item
            if key == self.after:
                result.update(_plain(self.common))
        return (json.dumps(result, ensure_ascii=False, indent=2) + "\n").encode()


@dataclass(frozen=True)
class CarrierPlan(Part):
    _authority = frozenset(("namespace", "settings"))
    source: str
    namespace: str
    work: str
    _: KW_ONLY
    overlay: tuple[str, str] | None = None
    settings: tuple[str, ...] = ()
    presets: Presets | None = None


@dataclass(frozen=True)
class Envelope(Part):
    template: str
    validator: str
    runtime: str
    _: KW_ONLY
    workspace: bool
    live: tuple[str, ...]
    offline: tuple[str, ...]
    limits: Mapping[str, int]
    bindings: tuple[str, ...]
    capacity: int
    bytes: int
    turns: int
    dispatches: int
    named: Mapping[str, int]

    def __post_init__(self) -> None:
        for field in (self.turns, self.dispatches, self.capacity, self.bytes, *self.named.values(), *self.limits.values()):
            if type(field) is not int or field < 0:
                raise ValueError("invalid deployment limit")
        if len(set(self.bindings)) != len(self.bindings) or any(not b for b in self.bindings):
            raise ValueError("require distinct binding names")

    def __call__(self, release: str, app: Path, *, production: bool = False) -> Row:
        ceilings = dict(turns=self.turns, dispatches=self.dispatches, capacity=self.capacity, bytes=self.bytes,
                        bindings=sorted(self.bindings), named=dict(self.named))
        return Deployment.proposal(release, app, template=self.template, validator=self.validator, runtime=self.runtime,
                                   workspace=self.workspace, profiles=list(self.live if production else self.offline),
                                   limits=dict(self.limits), ceilings=ceilings)

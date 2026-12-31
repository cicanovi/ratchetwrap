"""Plain data (L1): digests, checks that speak the caller's words, and closed reply schemas."""
from __future__ import annotations

from collections.abc import Callable, Mapping, Sequence
from copy import deepcopy
from dataclasses import dataclass, field
import json
from pathlib import Path
from threading import Event
from types import NoneType, UnionType
from typing import Any, TypeAlias, get_args

from ratchetworks import Context

from ..infra import guest
from ..infra.checks import decode
from ..infra.material import digest as raw_digest, plain, read as _read
from ..infra.mounted import PIN
from ..infra.supervision import file_digest

Json: TypeAlias = None | bool | int | float | str | list["Json"] | dict[str, "Json"]
JsonIn: TypeAlias = None | bool | int | float | str | Sequence["JsonIn"] | Mapping[str, "JsonIn"]
StrictRow: TypeAlias = dict[str, Json]
RowIn: TypeAlias = Mapping[str, JsonIn]
Row: TypeAlias = dict[str, Any]                 # Local callback carrier, NOT a validated wire shape.

Files: TypeAlias = dict[str, bytes]
Pins: TypeAlias = dict[str, str]
Keys: TypeAlias = tuple[str | int, ...]
Stop: TypeAlias = Event | None
Rank: TypeAlias = int | float | str | tuple[bool | int | float | str, ...]
Guard: TypeAlias = Callable[[Context], bool]
FrameResult: TypeAlias = tuple[bytes, bytes, str | None, int | None]
Begin: TypeAlias = Callable[[Any, Any, Any], Row]
_HEX = frozenset("0123456789abcdef")


def digest(value: Any) -> str:
    return raw_digest(plain(value))


def canonical(value: Any) -> bytes:
    return json.dumps(value, sort_keys=True, allow_nan=False, separators=(",", ":")).encode()


def sha(path: str | Path) -> str:
    return file_digest(Path(path))


def is_pin(value: object) -> bool:
    return type(value) is str and len(value) == 64 and _HEX.issuperset(value)


def is_image(value: object) -> bool:
    return type(value) is str and PIN.fullmatch(value) is not None


def require(ok: object, issue: str) -> None:
    if not ok:
        raise ValueError(issue)


def expect(row: Row, issue: str, /, **values: object) -> Row:
    for name, wanted in values.items():
        found = row.get(name)
        if callable(wanted):
            require(name in row and wanted(found), issue)
        else:
            require(name in row and type(found) is type(wanted) and found == wanted, issue)
    return row


def order(plan: Row, required: tuple[str, ...], *, optional: tuple[str, ...] = ()) -> None:
    if not required or len({*required, *optional}) != len(required) + len(optional):
        raise TypeError("name each field once")
    *first, last = required
    require(type(plan) is dict and set(plan) - set(optional) == set(required),
            "expect " + (", ".join(first) + " and " + last if first else last))


def bounds(plan: Row, **caps: int) -> None:
    for name, cap in caps.items():
        require(type(plan[name]) is int and 0 <= plan[name] <= cap, name)


Schema: TypeAlias = (type[int] | type[float] | type[str] | type[bool] | UnionType | tuple[str | None, ...]
                     | list["Schema"] | dict[str, "Schema | OptionalField"])


@dataclass(frozen=True, slots=True, init=False)
class OptionalField:
    """Keep nested declarations detached from both the author and subsequent readers."""
    _source: Schema = field(repr=False)

    def __init__(self, field: Schema) -> None:
        _shape(field, 0)
        object.__setattr__(self, "_source", deepcopy(field))

    @property
    def field(self) -> Schema:
        return deepcopy(self._source)


def optional(field: Schema, /) -> OptionalField:
    return OptionalField(field)


def validate_schema(value: object, schema: Mapping[str, object], /, *, limit: int = 65536) -> None:
    guest.validate(value, schema, limit=limit)


def closed_schema(**fields: Schema | OptionalField) -> StrictRow:
    return guest._declaration(_shape(fields, 0))


def _shape(value: object, depth: int) -> Row:
    if depth > 64:
        raise TypeError("nested or cyclic declaration")
    names = ((int, "integer"), (str, "string"), (bool, "boolean"), (float, "number"))
    for kind, key in names:
        if value is kind:
            return dict(type=key)
        if isinstance(value, UnionType) and get_args(value) == (kind, NoneType):
            return dict(type=[key, "null"])
    if type(value) is tuple:
        words = value[:-1] if value and value[-1] is None else value
        if words and all(type(x) is str and x for x in words) and len(set(words)) == len(words):
            return dict(type="string" if words is value else ["string", "null"], enum=list(value))
    if type(value) is list and len(value) == 1:
        return dict(type="array", items=_shape(value[0], depth + 1))
    if type(value) is dict and len(value) <= 128 and all(type(k) is str and k for k in value):
        properties = {}
        required = []
        for key, spec in value.items():
            if type(spec) is OptionalField:
                spec = spec.field
            else:
                required.append(key)
            properties[key] = _shape(spec, depth + 1)
        return dict(type="object", additionalProperties=False, properties=properties, required=required)
    raise TypeError("a reply field is int, str, bool, float, one of these or None, a tuple of words, a list of one shape or a dict")


def read_absolute(path: Path, limit: int = 10_000_000) -> bytes:
    return _read(path.absolute(), limit)


def load_object(path: Path) -> Row:
    return decode(read_absolute(path, 1_000_000), limit=1_000_000)

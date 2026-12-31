"""Immutable declarations with named constituents (L2), and the one way to name a function late."""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import KW_ONLY, dataclass, fields, replace
from pathlib import Path
from threading import Event
from types import MappingProxyType, MethodType
from typing import Any, ClassVar, Protocol, Self, cast

from ..components.systems import Scope
from ..infra.material import Workspace
from ..kernel import Fragment, fingerprint, structure
from ..kernel._structure import _Adapter
from ._values import Keys, Row

# A selector is a function without arguments that names a module attribute: ``lambda: handlers.process``.


class Bound:
    """What a selector named when a design was built. That object runs; a later replacement of the name is refused.

    The pin lives in this process only. A release is identified by its archive digest, not by a function's name here.
    """
    __slots__ = ("select", "target")

    def __init__(self, select: Callable[[], Any]) -> None:
        self.select, self.target = select, select()
        if not callable(self.target):
            raise TypeError("a selector must name a callable")

    def current(self) -> Callable[..., Any]:
        """The pinned object. Not a ``ValueError``: a replaced function is a fault, never a technical rejection of the work."""
        current = self.select()
        if current is self.target or (
            isinstance(current, MethodType) and isinstance(self.target, MethodType)
            and current.__self__ is self.target.__self__ and current.__func__ is self.target.__func__
        ):
            return self.target
        raise RuntimeError("callable changed after review")


class _Snapshot(Mapping):
    """Own the backing mapping; even an incoming proxy can alias a mutable dictionary."""
    __slots__ = ("_items",)

    def __init__(self, items: dict) -> None:
        object.__setattr__(self, "_items", MappingProxyType(dict(items)))

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError("immutable declaration")

    def __getitem__(self, key: Any) -> Any:
        return self._items[key]

    def __iter__(self):
        return iter(self._items)

    def __len__(self) -> int:
        return len(self._items)


def _plain(value: Any) -> Any:
    """Detach a frozen JSON term for a wire boundary. Callers still validate the schema."""
    if isinstance(value, Mapping):
        return {k: _plain(v) for k, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [_plain(v) for v in value]
    return value


def _segment(key: Any) -> bool:
    return (type(key) is int and key >= 0) or (type(key) is str and bool(key.strip()))


def _own(value: Any, stack: tuple[int, ...] = ()) -> Any:
    if isinstance(value, (_Snapshot, Part, Fragment)):
        return value
    if id(value) in stack:
        raise ValueError("recursive declaration")
    active = (*stack, id(value))
    if isinstance(value, Mapping):
        owned: dict[Any, object] = {}
        for k, v in value.items():
            if not _segment(k) or k in owned:
                raise TypeError("expected distinct literal names or indices")
            owned[k] = _own(v, active)
        return _Snapshot(owned)
    if isinstance(value, (list, tuple)):
        items = tuple(_own(v, active) for v in value)
        if type(value) is tuple and all(x is y for x, y in zip(value, items, strict=True)):
            return value
        return items
    if isinstance(value, set):
        return frozenset(value)
    if not isinstance(value, type) and callable(getattr(value, "__parts__", None)):
        structure(value)  # validates custom declarations on their active ancestor chain
    return value


def _constituent(value: object) -> bool:
    if isinstance(value, type):
        return False
    if isinstance(value, (Part, Fragment)) or callable(getattr(value, "__parts__", None)) or callable(value):
        return True
    if type(value) is tuple:
        return any(map(_constituent, value))
    return isinstance(value, Mapping) and any(map(_constituent, value.values()))


class _Group(_Adapter):
    """A tuple or mapping among the constituents. Its own names are indices or keys."""
    __structure_family__ = "partial"

    def __init__(self, value: Any) -> None:
        self.value = value

    def items(self) -> tuple[tuple[Any, Any], ...]:
        return tuple(self.value.items()) if isinstance(self.value, Mapping) else tuple(enumerate(self.value))

    def __parts__(self) -> tuple[tuple[Any, object], ...]:
        return tuple((k, _adapt(v)) for k, v in self.items() if _constituent(v))

    def __boundary__(self) -> Any:
        return tuple((k, v) for k, v in self.items() if not _constituent(v))

    def __replace_part__(self, name: Any, new: object) -> _Group:
        return _Group(_own(_put(self.value, name, _raw(new))))


class _Leaf(_Adapter):
    """A function in the structure. Its definition is its public name; two lambdas are told apart by ``changes``."""
    __structure_family__ = "partial"

    def __init__(self, value: Callable[..., Any]) -> None:
        self.value = value

    def __parts__(self) -> tuple[tuple[str, object], ...]:
        return ()

    def __boundary__(self) -> Any:
        return ()

    def __replace_part__(self, name: Any, new: object) -> _Leaf:
        raise ValueError("a function has no named parts")

    def __structure_implementation__(self) -> Any:
        return self.value


def _adapt(value: Any) -> Any:
    if isinstance(value, (Part, Fragment)) or callable(getattr(value, "__parts__", None)):
        return value
    return _Group(value) if type(value) is tuple or isinstance(value, Mapping) else _Leaf(value)


def _raw(value: Any) -> Any:
    return value.value if isinstance(value, (_Group, _Leaf)) else value


def _put(value: Any, name: Any, new: object) -> Any:
    if isinstance(value, Part):
        return replace(value, **{name: new})  # type: ignore[type-var]
    if isinstance(value, Mapping):
        return {k: new if k == name else v for k, v in value.items()}
    if type(value) is tuple:
        return tuple(new if i == name and type(name) is int else v for i, v in enumerate(value))
    return _raw(value.__replace_part__(name, _adapt(new)))


def _children(value: Any) -> dict[str | int, Any]:
    if isinstance(value, Part):
        return dict(value.parts())
    if isinstance(value, Mapping):
        return dict(value.items())
    if type(value) is tuple:
        return dict(enumerate(value))
    named: Any = getattr(value, "__parts__", None)
    return {k: _raw(v) for k, v in cast(Callable[[], Any], named)()} if callable(named) else {}


def _step(value: Any, name: str | int) -> Any:
    known = _children(value)
    if not _segment(name):
        raise TypeError("a path has nonblank names and nonnegative indices")
    found = [v for k, v in known.items() if k == name and type(k) is type(name)]
    if not found:
        raise ValueError(f"no part {name!r}; there are {', '.join(map(repr, known)) or 'none'}")
    return found[0]


def _role(old: Any, new: Any, path: Keys) -> None:
    plain = (Part, Fragment)
    same = (callable(old) and callable(new) and not isinstance(old, (*plain, type)) and not isinstance(new, (*plain, type))
            or type(old) is type(new))
    if not same:
        raise TypeError(f"{path!r}: {type(new).__name__} cannot fill the role of {type(old).__name__}")


@dataclass(frozen=True)
class Part:
    __structure_family__: ClassVar[str] = "partial"
    _authority: ClassVar[frozenset[str]] = frozenset()       # fields that carry charges, bindings, claims, limits or words

    def __init_subclass__(cls, **kw: Any) -> None:
        super().__init_subclass__(**kw)
        # Dataclasses call the most-derived hook. Apply the common ownership rule
        # before any class-specific checks, including for third-party Parts.
        check = vars(cls).get("__post_init__")
        if check is not None:
            def validate(self: Part, *args: Any) -> None:
                Part.__post_init__(self)
                check(self, *args)
            cls.__post_init__ = validate

    def __post_init__(self) -> None:
        for name, value in self._terms():
            owned = _own(value, (id(self),))
            if owned is not value:
                object.__setattr__(self, name, owned)

    def _terms(self) -> tuple[tuple[str, Any], ...]:
        return tuple((f.name, getattr(self, f.name)) for f in fields(self) if f.init)

    def parts(self) -> tuple[tuple[str | int, object], ...]:
        return tuple((k, v) for k, v in self._terms() if _constituent(v))

    def __parts__(self) -> tuple[tuple[str, object], ...]:
        return tuple((k, _adapt(v)) for k, v in self._terms() if _constituent(v))

    def __boundary__(self) -> Any:
        return tuple((k, v) for k, v in self._terms() if not _constituent(v))

    def __replace_part__(self, name: str, new: object) -> Self:
        return replace(self, **{name: _raw(new)})

    def describe(self) -> Row:
        return structure(self).describe()

    def at(self, path: Keys) -> object:
        if type(path) is not tuple:
            raise TypeError("a path is a tuple")
        value: Any = self
        for name in path:
            value = _step(value, name)
        return value

    def replacing(self, path: Keys, value: object) -> Self:
        if type(path) is not tuple or not path:
            raise TypeError("a nonempty path is required")
        value = _own(value)
        _role(self.at(path), value, path)
        result = _exchange(self, path, value)
        structure(result)
        return result

    def changes(self, other: Self) -> tuple[Row, ...]:
        if type(other) is not type(self):
            raise TypeError("compare two definitions of one kind")
        return tuple(_compare(self, other, ()))


def _exchange(value: Any, path: Keys, new: object) -> Any:
    head, *rest = path
    return _put(value, head, _exchange(_step(value, head), tuple(rest), new) if rest else new)


def _compare(a: Any, b: Any, path: Keys) -> list[Row]:
    if a is b:
        return []
    left, right = _children(a), _children(b)
    if type(a) is not type(b) or list(left) != list(right):
        return [dict(path=path, before=a, after=b, kind="shape")]
    if not left and not isinstance(a, Part):
        if isinstance(a, Fragment):
            from ..kernel._structure import compatible_fragment
            if a == b:
                return []
            try:
                compatible_fragment(a, b)
                kind = "implementation"
            except ValueError:
                kind = "authority"
        else:
            kind = "implementation" if callable(a) else "policy"
            if not callable(a) and a == b:
                return []
        return [dict(path=path, before=a, after=b, kind=kind)]
    rows: list[Row] = []
    if isinstance(a, Part):
        plain = dict(b._terms())
        rows += [dict(path=(*path, k), before=v, after=plain[k], kind="authority" if k in a._authority else "policy")
                 for k, v in a._terms() if k not in left and fingerprint(v) != fingerprint(plain[k])]
    for name in left:
        changed = _compare(left[name], right[name], (*path, name))
        if isinstance(a, Part) and name in a._authority:
            for row in changed:
                row["kind"] = "authority"
        rows += changed
    return rows


class Perform(Protocol):
    def __call__(self, state: Row, /, *, stop: Event) -> Row: ...


@dataclass(frozen=True)
class Site(Part):
    _authority = frozenset(("charge",))
    name: str
    charge: str
    timeout: float
    result_key: str


@dataclass(frozen=True)
class ExecutionPlan(Part):
    _authority = frozenset(("private", "parent", "claim", "subject", "visit"))
    private: Path
    parent: tuple[str, ...]
    claim: str
    subject: str
    visit: str
    site: Site
    perform: Perform
    _: KW_ONLY
    refusal: type[Exception] | None = None
    decline: Callable[[Row, Exception], Row] | None = None
    probe: Site | None = None
    check: Perform | None = None

    def __post_init__(self) -> None:
        if (self.refusal is None) != (self.decline is None) or (self.probe is None) != (self.check is None):
            raise TypeError("refusal goes with decline, and probe with check")

    def lower(self, scope: Scope) -> tuple[Fragment | None, Fragment]:
        if type(scope) is not Scope:
            raise TypeError("expected Scope")
        def place(site: Site, perform: Perform) -> Fragment:
            workspace = Workspace(self.private, scope.revision, (*self.parent, site.name), self.claim)
            return scope.physical(site.name, perform, workspace=workspace, timeout=site.timeout, charge=site.charge,
                                  subject=self.subject, visit=self.visit, result_key=site.result_key,
                                  released_refusal=self.refusal, decline=self.decline)
        probe = place(self.probe, self.check) if self.probe is not None and self.check is not None else None
        return probe, place(self.site, self.perform)

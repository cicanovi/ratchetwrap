"""The plain unit of work (L3): any role may be a function, a fragment, physical work or another unit."""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import KW_ONLY, dataclass
from inspect import getattr_static, signature
from typing import TYPE_CHECKING, Any, Generic, Protocol, TypeAlias, TypeVar

from .. import Allowance, Assembly, Cell, Fragment, Quota, Refinement, Retain, Revision, Scope
from ..components.systems import _part, _typed
from ._demand import Demand, demand as measure
from ._parts import ExecutionPlan, Part
from ._values import Guard

if TYPE_CHECKING:
    from ._pattern import Probe, Reviewed
    from ._records import Book

S = TypeVar("S")
Role: TypeAlias = "Callable[[S], S] | Fragment | Cell | Refinement | Assembly | ExecutionPlan | Station[S] | Lowerable"


class Lowerable(Protocol):
    def lower(self, scope: Scope) -> Fragment | Cell | Refinement: ...
    def demand(self, scope: Scope, /, *, limits: Mapping[str, int] | None = None) -> Demand: ...


def _scoped(value: Any, scope: Scope) -> Fragment | Cell | Refinement:
    if type(scope) is not Scope:
        raise TypeError("expected Scope")
    if not callable(getattr(value, "lower", None)) or not callable(getattr(value, "demand", None)):
        raise TypeError("expected scope-lowerable role")
    signature(value.lower).bind(scope)
    signature(value.demand).bind(scope, limits=None)
    made = value.lower(scope)
    if not isinstance(made, (Fragment, Cell, Refinement)):
        raise TypeError("expected a Fragment, Cell or Refinement")
    _typed(_part(made), scope.state)
    return made


@dataclass(frozen=True)
class Station(Part, Generic[S]):
    _authority = frozenset(("fallback", "allowance", "quota"))
    work: Role[S]
    _: KW_ONLY
    initial: Role[S] | None = None
    prerequisite: Role[S] | None = None
    inspect: Role[S] | None = None
    evaluate: Role[S] | None = None
    finish: Role[S] | None = None
    issue: Guard | None = None
    fallback: Retain | None = None
    allowance: Allowance | None = None
    quota: Quota | None = None
    change: Revision | Role[S] | None = None
    again: Guard | None = None

    def __post_init__(self) -> None:
        if (self.change is None) != (self.again is None):
            raise TypeError("change and again come together")

    def lower(self, scope: Scope) -> Cell | Refinement:
        if type(scope) is not Scope:
            raise TypeError("expected Scope")
        roles: dict[str, Any] = {}
        for name in ("work", "initial", "prerequisite", "inspect", "evaluate", "finish"):
            role: Any = getattr(self, name)
            if isinstance(role, ExecutionPlan):
                probe, role = role.lower(scope)
                if probe is not None:
                    if name != "work" or self.prerequisite is not None:
                        raise TypeError("one prerequisite, and only the work may bring it")
                    roles["prerequisite"] = probe
            elif callable(getattr(role, "lower", None)):
                role = _scoped(role, scope)
            elif isinstance(role, Part):
                raise TypeError("unbound or differently parameterized role")
            if role is not None:
                roles[name] = role
        cell = Cell.of(scope, **roles, issue=self.issue, fallback=self.fallback, allowance=self.allowance, quota=self.quota)
        if self.change is None or self.again is None:
            cell.compose()
            return cell
        change: Any = self.change
        if isinstance(change, ExecutionPlan):
            probe, change = change.lower(scope)
            if probe is not None:
                raise TypeError("only the work may bring a prerequisite")
        elif callable(getattr(change, "lower", None)):
            change = _part(_scoped(change, scope))
        elif isinstance(change, (Cell, Refinement, Assembly)):
            change = change.compose()
        elif isinstance(change, Part) or not isinstance(change, (Revision, Fragment)) and not callable(change):
            raise TypeError("invalid change role")
        elif not isinstance(change, (Revision, Fragment)):
            change = scope.step("change", change)
        result = Refinement.of(cell, change=change, again=scope.guard(self.again))
        result.compose()
        return result

    def demand(self, scope: Scope, /, *, limits: Mapping[str, int] | None = None) -> Demand:
        return measure(self.lower(scope), limits=limits)

    @staticmethod
    def reviewed(records: Book, *, route: str, window: int, claim: str, work: tuple[str, str], assessment: tuple[str, str],
                 statuses: tuple[str, str, str], waiting: Mapping[str, str], refusal: type[Exception],
                 settings: str | None = None, probe: Probe | None = None) -> Reviewed:
        """Both patterns and all modes commit the same sealed envelope."""
        from ._pattern import Reviewed                                   # the pattern builds on this file, not the reverse
        return Reviewed(records, route, window, claim, work, assessment, statuses, waiting, refusal, settings, probe)


class Workshop(Generic[S]):
    @staticmethod
    def work(state: S) -> S:
        raise NotImplementedError("override work")

    def station(self) -> Station[S]:
        if not isinstance(getattr_static(type(self), "work"), staticmethod) or type(self).work is Workshop.work:
            raise TypeError("declare a static work function")
        return Station(type(self).work)

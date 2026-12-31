"""Pure descriptions of domain evidence. Nothing here admits an operation or authorizes release."""
from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Callable, Iterable, Literal, Protocol
import re


__all__ = ["Basis", "Diagnostic", "Candidate", "AttemptRecord", "Selection", "Preference", "choose", "Retention"]


def _text(*values):
    if any(type(v) is not str or not v.strip() for v in values):
        raise ValueError("a nonblank identifier or description is required")


@dataclass(frozen=True, slots=True)
class Basis:
    """A reference supplied by a trusted application. Equal bytes need not have equal lineage."""
    owner: str
    producer: str
    occurrence: str
    revision: str
    digest: str

    def __post_init__(self):
        _text(self.owner, self.producer, self.occurrence, self.revision)
        if type(self.digest) is not str or not re.fullmatch("[0-9a-f]{64}", self.digest):
            raise ValueError("expected SHA-256 in lowercase hexadecimal")

    @property
    def occurrence_key(self) -> tuple[str,str,str,str]:
        return self.owner, self.producer, self.occurrence, self.revision

    def require(self, current: Basis) -> Basis:
        if type(current) is not Basis or self != current:
            raise ValueError("evidence is missing or belongs to another occurrence")
        return self


@dataclass(frozen=True, slots=True)
class Diagnostic:
    code: str
    field: str
    detail: str
    severity: Literal["info", "warning", "error"] = "error"
    causes: tuple[Basis, ...] = ()

    def __post_init__(self):
        _text(self.code, self.field, self.detail)
        if self.severity not in ("info", "warning", "error"):
            raise ValueError("unknown severity")
        if type(self.causes) is not tuple or any(type(x) is not Basis for x in self.causes):
            raise ValueError("causes must be a tuple of exact references")


@dataclass(frozen=True, slots=True)
class Candidate:
    """One produced revision. A check is current only for this exact subject."""
    key: str
    subject: Basis
    predecessor: Basis | None = None

    def __post_init__(self):
        _text(self.key)
        if type(self.subject) is not Basis or (
                self.predecessor is not None and type(self.predecessor) is not Basis):
            raise ValueError("invalid candidate subject")
        if self.predecessor and self.subject.occurrence_key == self.predecessor.occurrence_key:
            raise ValueError("candidate cannot precede itself")


@dataclass(frozen=True, slots=True)
class AttemptRecord:
    """Application-owned observation. Availability is separate from technical eligibility."""
    candidate: Candidate
    disposition: Literal["eligible", "rejected", "abstained", "incomplete", "unassessed", "failed", "held"]
    criterion: str
    checked: Basis | None
    observations: tuple[Basis, ...] = ()
    issues: tuple[Diagnostic, ...] = ()

    def __post_init__(self):
        _text(self.criterion)
        if type(self.candidate) is not Candidate or self.disposition not in (
                "eligible", "rejected", "abstained", "incomplete", "unassessed", "failed", "held"):
            raise ValueError("invalid domain disposition")
        if type(self.observations) is not tuple or any(type(x) is not Basis for x in self.observations):
            raise ValueError("invalid observation references")
        if type(self.issues) is not tuple or any(type(x) is not Diagnostic for x in self.issues):
            raise ValueError("invalid diagnostic references")
        if len({x.occurrence_key for x in self.observations}) != len(self.observations):
            raise ValueError("repeated evidence does not create an independent contribution")
        if self.checked is not None:
            self.candidate.subject.require(self.checked)
        if self.disposition == "eligible":
            self.candidate.subject.require(self.checked)
            if not self.observations or any(i.severity == "error" for i in self.issues):
                raise ValueError("eligibility requires current evidence and no blocking issue")


class Preference(Protocol):
    """Return better, worse, or equal when comparing a technically eligible contender."""
    def __call__(self, contender: AttemptRecord, incumbent: AttemptRecord, /) -> Literal["better", "worse", "equal"]: ...


@dataclass(frozen=True, slots=True)
class Selection:
    attempts: tuple[AttemptRecord, ...]
    eligible: tuple[AttemptRecord, ...]
    preferred: AttemptRecord | None
    reason: Literal["selected", "tie", "no_eligible"]

    def __post_init__(self):
        if (type(self.attempts) is not tuple or type(self.eligible) is not tuple
                or not all(type(x) is AttemptRecord for x in self.attempts)
                or len({x.candidate.subject.occurrence_key for x in self.attempts}) != len(self.attempts)
                or any(x not in self.attempts or x.disposition != "eligible" for x in self.eligible)
                or len(set(self.eligible)) != len(self.eligible)):
            raise ValueError("invalid selection roster")
        if self.preferred is not None and type(self.preferred) is not AttemptRecord:
            raise TypeError("a preference must identify a real attempt")
        if not ((self.reason == "selected" and self.preferred in self.eligible)
                or (self.reason == "tie" and self.preferred is None and len(self.eligible) > 1)
                or (self.reason == "no_eligible" and self.preferred is None and not self.eligible)):
            raise ValueError("selection cannot promote ineligible work")


    def require_preferred(self, current: Basis) -> AttemptRecord:
        """A retained answer may be older than the working copy. Require an exact match."""
        if self.preferred is None:
            raise ValueError("no selected candidate")
        self.preferred.candidate.subject.require(current)
        return self.preferred


def choose(attempts: Iterable[AttemptRecord], *, prefer: Preference, criterion: str,
           eligible: Callable[[AttemptRecord], bool] | None = None,
           tie: Literal["first", "last", "abstain"] = "first") -> Selection:
    """Retain every attempt. Domain callbacks must be pure and preference transitive."""
    _text(criterion)
    if (not callable(prefer) or (eligible is not None and not callable(eligible))
            or tie not in ("first", "last", "abstain")):
        raise ValueError("invalid preference or tie policy")
    rows = tuple(attempts)
    if any(type(x) is not AttemptRecord for x in rows):
        raise TypeError("expected domain observations")
    if len({x.candidate.subject.occurrence_key for x in rows}) != len(rows):
        raise ValueError("duplicate candidate occurrence")
    observed={}
    for rec in rows:
        for basis in (rec.candidate.subject, rec.candidate.predecessor, *rec.observations):
            if basis is not None and observed.setdefault(basis.occurrence_key,basis.digest)!=basis.digest:
                raise ValueError("conflicting bytes for the same occurrence")
    options, best, ambiguous = [], None, False
    for rec in rows:
        if rec.disposition != "eligible" or rec.criterion != criterion:
            continue
        if eligible is not None:
            ok = eligible(rec)
            if type(ok) is not bool:
                raise ValueError("an eligibility predicate must return bool")
            if not ok:
                continue
        options.append(rec)
        relation = "better" if best is None else prefer(rec, best)
        if relation not in ("better", "equal", "worse"):
            raise ValueError("preference must be better, equal or worse")
        if relation == "better" or (relation == "equal" and tie == "last"):
            best, ambiguous = rec, False
        elif relation == "equal" and tie == "abstain":
            ambiguous = True
    return Selection(rows, tuple(options), None if ambiguous else best,
                     "tie" if ambiguous else "selected" if options else "no_eligible")

@dataclass(frozen=True, slots=True)
class Retention:
    """Bridge application data to a pure choice, then explicitly project the whole decision.

    The application owns schema, history, eligibility and disclosure. Supplied
    callbacks must be deterministic. This is an ordinary callable for a Step.
    A durable deployment must pin the implementation and callback configuration.
    """
    collect: Callable[[Any], Iterable[AttemptRecord]]
    integrate: Callable[[Any, Selection], Any]
    prefer: Preference
    criterion: str
    eligible: Callable[[AttemptRecord], bool] | None = None
    tie: Literal["first","last","abstain"] = "first"

    def __post_init__(self):
        _text(self.criterion)
        if not all(callable(f) for f in (self.collect,self.integrate,self.prefer)):
            raise TypeError("declare a reader, integrator and preference")
        if self.eligible is not None and not callable(self.eligible):
            raise TypeError("invalid eligibility predicate")
        if self.tie not in ("first","last","abstain"):
            raise ValueError("invalid tie policy")

    def __call__(self, value: Any) -> Any:
        selection=choose(self.collect(value), prefer=self.prefer, criterion=self.criterion,
                         eligible=self.eligible, tie=self.tie)
        return self.integrate(value, selection)

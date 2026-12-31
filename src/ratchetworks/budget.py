from dataclasses import dataclass, field
from collections.abc import Mapping
from types import MappingProxyType
import math


def count(value):
    if type(value) is not int or value < 0:
        raise ValueError("budget limits must be nonnegative integers")
    return value


def positive_seconds(value):
    try:
        valid = type(value) in (int, float) and math.isfinite(value) and value > 0
    except OverflowError:
        valid = False
    if not valid:
        raise ValueError("duration must be positive and finite")
    return float(value)


@dataclass(frozen=True, slots=True)
class Budget:
    turns: int = 100
    dispatches: int = 100
    named: Mapping[str, int] = field(default_factory=dict)
    deadline_seconds: float | None = 1800

    def __post_init__(self):
        count(self.turns)
        count(self.dispatches)
        named = dict(self.named)
        for name, limit in named.items():
            if not isinstance(name, str) or not name.strip():
                raise ValueError("invalid allocation name")
            count(limit)
        object.__setattr__(self, "named", MappingProxyType(named))
        if self.deadline_seconds is not None:
            positive_seconds(self.deadline_seconds)


class Ledger:
    """Private serial accounting. No application payload can replenish it."""
    def __init__(self, budget):
        self.budget = budget
        self.turns = self.dispatches = 0
        self.named = dict.fromkeys(budget.named, 0)

    def snapshot(self):
        return {"turns": self.turns, "dispatches": self.dispatches,
                "named": dict(self.named)}

    def available(self, charges):
        if self.dispatches >= self.budget.dispatches:
            return "dispatch_budget_exhausted"
        if any(self.named[n] >= self.budget.named[n] for n in charges):
            return "named_budget_exhausted"
        return None

    def enter(self, charges):
        if self.available(charges):
            raise RuntimeError("entry allocation unavailable")
        self.dispatches += 1
        for name in charges:
            self.named[name] += 1

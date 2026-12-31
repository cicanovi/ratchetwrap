"""Small governance contracts; application values are not authority."""
from collections.abc import Callable
from dataclasses import dataclass
from enum import StrEnum
from hashlib import sha256
import json
import math
from typing import Any


def canonical(value: Any) -> bytes:
    """Narrow local JSON encoding; never stringify unsupported objects."""
    def check(v, active):
        if type(v) in (str, int, bool, type(None)):
            return
        if type(v) is float and math.isfinite(v):
            return
        if type(v) not in (list, dict) or id(v) in active:
            raise ValueError("unsupported approval subject")
        active.add(id(v))
        try:
            if type(v) is dict:
                for k, item in v.items():
                    if type(k) is not str:
                        raise ValueError("approval keys must be strings")
                    check(item, active)
            else:
                for item in v:
                    check(item, active)
        finally:
            active.remove(id(v))
    check(value, set())
    return json.dumps(value, sort_keys=True, separators=(",", ":"),
                      ensure_ascii=False, allow_nan=False).encode("utf-8")


def digest(value):
    return sha256(canonical(value)).hexdigest()


def optional_digest(value):
    try:
        return digest(value)
    except (ValueError, TypeError, UnicodeError, RecursionError):
        return None


class EffectStatus(StrEnum):
    NOT_DISPATCHED = "not_dispatched"
    UNKNOWN = "unknown"
    CONFIRMED_ABSENT = "confirmed_absent"
    CONFIRMED_PRESENT = "confirmed_present"


@dataclass(frozen=True, slots=True)
class EffectObservation:
    """Trusted application assessment of the relevant material effect."""
    status: EffectStatus
    complete: bool = False

    def __post_init__(self):
        if not isinstance(self.status, EffectStatus) or type(self.complete) is not bool:
            raise ValueError("invalid effect observation")
        if self.status == EffectStatus.NOT_DISPATCHED or (
            self.complete and self.status != EffectStatus.CONFIRMED_PRESENT
        ):
            raise ValueError("invalid entered effect observation")


@dataclass(frozen=True, slots=True)
class EffectContract:
    mode: str = "unspecified"
    failure_safe: bool = False
    assess: Callable[[Any], EffectObservation] | None = None
    interruption_safe: bool = False

    def __post_init__(self):
        if (type(self.interruption_safe) is not bool or
                self.interruption_safe and (self.mode != 'result_only' or self.assess is not None)):
            raise ValueError("interruption_safe requires unassessed result_only")
        if self.mode not in {"unspecified", "result_only", "material"}:
            raise ValueError("unknown effect mode")
        if type(self.failure_safe) is not bool or (
            self.failure_safe and self.mode != "result_only"
        ):
            raise ValueError("failure_safe requires result_only")
        if self.assess is not None and not callable(self.assess):
            raise ValueError("assess must be callable")
        if self.mode == "material" and self.assess is None:
            raise ValueError("material effects require an explicit assessor")


@dataclass(frozen=True, slots=True)
class SessionIntent:
    binding: str
    key: str | None
    intent: str
    incarnation_id: str
    peer_session_id: str | None
    prior_turn_ordinal: int


@dataclass(frozen=True, slots=True)
class Operation:
    """Detached policy view, not the private invocation."""
    run_id: str
    operation_id: str
    node: str
    action: str
    kind: str
    effects: frozenset[str]
    charges: frozenset[str]
    resource: Any
    input: Any
    prompt: str | dict | None
    profile: Any
    workflow_revision: str
    policy_revision: str
    requirements: tuple
    timeout: float | None
    session: SessionIntent | None = None
    work_order: Any = None


@dataclass(frozen=True, slots=True)
class Assessment:
    operation: Operation
    status: str
    output: Any

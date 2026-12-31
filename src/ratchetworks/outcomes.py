from enum import StrEnum
from typing import Any

from pydantic import BaseModel, ConfigDict, Field
from .contracts import EffectStatus
from .events import Event, Settlement, ValueRecord


class Outcome(StrEnum):
    COMPLETED = "completed"
    FAILED = "failed"
    BLOCKED = "blocked"
    TIMED_OUT = "timed_out"
    CANCELLED = "cancelled"


class CleanupStatus(StrEnum):
    NOT_REQUIRED = "not_required"
    OBSERVED = "observed"
    UNCONFIRMED = "unconfirmed"


class AgentReceipt(BaseModel):
    """A successfully negotiated ACP session; not proof of confinement."""
    model_config = ConfigDict(frozen=True)
    binding: str
    profile_id: str
    session_id: str
    protocol_version: int
    capabilities: dict[str, Any]
    stop_reason: str
    operation_id: str | None = None
    session_key: str | None = None
    incarnation_id: str | None = None
    turn_ordinal: int | None = None
    evidence: dict[str, Any] | None = Field(default=None, exclude_if=lambda v: v is None)


class RunResult(BaseModel):
    model_config = ConfigDict(frozen=True)
    outcome: Outcome
    state: str
    steps: int
    output: Any = None
    detail: str | None = None
    agent_receipts: tuple[AgentReceipt, ...] = ()
    run_id: str | None = None
    reason: str | None = None
    turns: int = 0
    budget: dict[str, Any] = Field(default_factory=dict)
    events: tuple[Event, ...] = ()
    settlements: tuple[Settlement, ...] = ()
    values: tuple[ValueRecord, ...] = ()
    effect_status: EffectStatus = EffectStatus.NOT_DISPATCHED
    requires_reconciliation: bool = False
    committed_value_id: str | None = None
    cleanup_status: CleanupStatus = CleanupStatus.NOT_REQUIRED

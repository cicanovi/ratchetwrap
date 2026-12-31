from pydantic import BaseModel, ConfigDict
from typing import Any
from .contracts import EffectStatus


class Event(BaseModel):
    model_config = ConfigDict(frozen=True)
    sequence: int
    run_id: str
    kind: str
    operation_id: str | None = None
    elapsed: float
    data: dict[str, Any]


class ValueRecord(BaseModel):
    model_config = ConfigDict(frozen=True)
    value_id: str
    producer_operation_id: str | None = None
    producer_kind: str
    parents: tuple[str, ...] = ()
    content_digest: str | None = None


class Settlement(BaseModel):
    model_config = ConfigDict(frozen=True)
    operation_id: str
    status: str
    effect_status: EffectStatus
    requires_reconciliation: bool = False
    reason: str | None = None

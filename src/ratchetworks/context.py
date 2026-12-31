from dataclasses import dataclass
from typing import Any
from .contracts import EffectStatus


@dataclass(frozen=True, slots=True)
class TransitionEvidence:
    """Runtime-produced facts bound to a pending event, not application authority."""
    operation_id: str
    status: str
    effect_status: EffectStatus
    effect_complete: bool
    result_origin: str
    origin: str
    evidence_revision: int
    session_available: bool | None = None
    node: str | None = None


@dataclass(frozen=True, slots=True)
class Context:
    """Per-activation data passed to trusted, synchronous transition guards."""
    inputs: Any
    value: Any
    steps: int
    evidence: TransitionEvidence | None = None
    work_order: Any = None
    reason: str | None = None

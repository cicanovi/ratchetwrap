from dataclasses import dataclass, field
from typing import Any, Literal

from .contracts import digest


@dataclass(frozen=True, slots=True)
class ApprovalDecision:
    run_id: str
    request_id: str
    operation_id: str
    purpose: str
    subject_digest: str
    approved: bool
    source: Literal["unspecified", "manual", "automatic"] = field(default="unspecified", compare=False)

    def __post_init__(self):
        if type(self.source) is not str or self.source not in {"unspecified", "manual", "automatic"}:
            raise ValueError("invalid approval source")


@dataclass(frozen=True, slots=True)
class ApprovalRequest:
    run_id: str
    request_id: str
    operation_id: str
    node: str
    purpose: str
    required_by: str
    subject_digest: str
    subject: Any
    expires_at: float | None
    ordered_digest: str | None = None

    def approve(self, *, source="unspecified"):
        return self._decision(True, source)

    def reject(self, *, source="unspecified"):
        return self._decision(False, source)

    def _decision(self, approved, source):
        try:
            intact = digest(self.subject) == self.subject_digest
            if self.ordered_digest is not None:
                from hashlib import sha256
                from ._codec import ordered_bytes
                intact = intact and sha256(ordered_bytes(self.subject)).hexdigest() == self.ordered_digest
        except (ValueError, TypeError, UnicodeError, RecursionError):
            intact = False
        if not intact:
            raise ValueError("approval subject has changed; inspect a fresh request")
        return ApprovalDecision(self.run_id, self.request_id, self.operation_id,
                                self.purpose, self.subject_digest, approved, source)

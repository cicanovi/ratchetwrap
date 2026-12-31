from ..profile import INHERIT
from dataclasses import dataclass, field
from collections.abc import Callable
from typing import Any
from ..budget import positive_seconds


@dataclass(frozen=True, slots=True)
class Gate:
    subject: Callable[[Any], Any] | None = None
    timeout: float = INHERIT
    _explicit_timeout: bool = field(init=False, repr=False, compare=False)
    label: str = "owner"

    def __post_init__(self):
        if self.subject is not None and not callable(self.subject):
            raise ValueError("subject must be callable")
        object.__setattr__(self, "_explicit_timeout", self.timeout is not INHERIT)
        if not self._explicit_timeout:
            object.__setattr__(self, "timeout", 300)
        positive_seconds(self.timeout)
        if not isinstance(self.label, str) or not self.label.strip():
            raise ValueError("gate label required")

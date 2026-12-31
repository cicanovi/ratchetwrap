"""An initial native control point, outside the executor vocabulary."""

from dataclasses import dataclass
import re


@dataclass(frozen=True, slots=True)
class Route:
    """Enter fresh or via the named, separately admitted continuation port."""

    port: str = "resume"

    def __post_init__(self):
        if (
            type(self.port) is not str
            or not re.fullmatch(r"[A-Za-z][A-Za-z0-9_.-]{0,95}", self.port)
            or self.port.startswith("rw_handoff_")
        ):
            raise ValueError("invalid continuation port")

    def event(self, admitted_port: str | None) -> str:
        """Caller supplies trusted birth evidence, never an application field."""
        if admitted_port is None:
            return "fresh"
        if type(admitted_port) is not str or self.port != admitted_port:
            raise ValueError("wrong continuation port")
        return "resume"

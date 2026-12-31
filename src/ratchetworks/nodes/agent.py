"""Provider-neutral ACP bindings. No agent is launched until runtime dispatch."""
from collections.abc import Callable
from dataclasses import dataclass, asdict, field
import math
from pathlib import Path
from typing import Any

from pydantic import TypeAdapter

from ..outcomes import AgentReceipt
from ..profile import INHERIT
from ..budget import positive_seconds
from ..exceptions import InvalidResult
from .function import validate_value


@dataclass(frozen=True, slots=True)
class TransportLimits:
    """Scoped, trusted per-binding ceilings. Durations are measured in seconds.

    The environment is an explicit selection of variable names. The trusted
    deployment owner must rotate environment_revision on material changes.
    Raw values and hashes of values never enter transport declarations.
    """
    response_chars: int = 1_000_000
    response_bytes: int = 4_000_000
    require_nonblank: bool = False
    startup_seconds: float = 120.
    lease_seconds: float = 1800.
    idle_seconds: float | None = None
    poll_seconds: float = 1.
    retain_across_waits: bool = True
    spawn_join_seconds: float = 2.
    cancel_seconds: float = 2.
    close_seconds: float = 2.
    terminate_seconds: float = 2.
    kill_seconds: float = 2.
    environment_keys: tuple[str, ...] = ()
    environment_revision: str = "empty"
    diagnostic_bytes: int = 0

    def __post_init__(self):
        for name in ("response_chars", "response_bytes", "diagnostic_bytes"):
            value = getattr(self, name)
            if type(value) is not int or value < 0:
                raise ValueError(f"invalid {name}")
        for name in ("startup", "lease", "poll", "spawn_join", "cancel", "close", "terminate", "kill"):
            positive_seconds(getattr(self, name + "_seconds"))
        if self.idle_seconds is not None:
            positive_seconds(self.idle_seconds)
            if self.idle_seconds > self.lease_seconds:
                raise ValueError("idle limit cannot exceed absolute lease")
        if not math.isfinite(self.cleanup_seconds):
            raise ValueError("cleanup aggregate is not finite")
        if type(self.require_nonblank) is not bool or type(self.retain_across_waits) is not bool:
            raise ValueError("transport switches must be Boolean")
        if (type(self.environment_keys) is not tuple or
                any(type(key) is not str or not key or "=" in key or "\x00" in key
                    for key in self.environment_keys)
                or len(set(self.environment_keys)) != len(self.environment_keys)
                or type(self.environment_revision) is not str or not self.environment_revision.strip()
                or (self.environment_keys and self.environment_revision == "empty")):
            raise ValueError("explicit environment selection requires a deployment revision")

    @property
    def cleanup_seconds(self):
        return sum(float(value) for value in (self.spawn_join_seconds, self.cancel_seconds,
                   self.close_seconds, self.terminate_seconds, self.kill_seconds))

    def declaration(self):
        return {**asdict(self), "environment_keys": list(self.environment_keys)}


@dataclass(frozen=True, slots=True)
class AgentProfile:
    """Owner-configured executable; ACP does not constrain its local privileges.

    Run scope permits explicitly keyed retention. Authentication is managed
    outside the framework. The command is argv, never a shell expression.
    """
    id: str
    command: tuple[str, ...]
    cwd: str
    trusted_local: bool = False
    session_scope: str = "operation"
    transport: TransportLimits | None = None
    communication: Any = None

    def declaration(self, scoped):
        # Frozen legacy projection. New fields must never leak into 3/5.
        data = {"id": self.id, "command": list(self.command), "cwd": self.cwd,
                "trusted_local": self.trusted_local, "session_scope": self.session_scope}
        if self.communication is not None:
            data["communication"] = self.communication.declaration()
        if scoped:
            data["transport"] = (self.transport or TransportLimits()).declaration()
        return data

    def __post_init__(self):
        if self.communication is not None:
            from ..communication import Communication
            if type(self.communication) is not Communication:
                raise ValueError("expected an immutable communication contract")
        if type(self.trusted_local) is not bool:
            raise ValueError("trusted_local requires a Boolean")
        if self.transport is not None and type(self.transport) is not TransportLimits:
            raise ValueError("invalid transport profile")
        if not isinstance(self.id, str) or not self.id.strip():
            raise ValueError("profile id must not be empty")
        if not isinstance(self.command, (tuple, list)) or not self.command:
            raise ValueError("command must contain executable argv")
        if any(not isinstance(arg, str) or not arg or "\x00" in arg for arg in self.command):
            raise ValueError("command arguments must be nonempty strings")
        if not Path(self.cwd).is_absolute():
            raise ValueError("workspace must be an absolute path")
        if self.communication is not None:
            workspace = Path(self.cwd).resolve()
            for store in self.communication.stores:
                root = Path(store.root).resolve()
                if root.is_relative_to(workspace) or workspace.is_relative_to(root):
                    raise ValueError("private artifact roots and peer workspaces must be disjoint")
        if self.session_scope not in {"operation", "run"}:
            raise ValueError("invalid session scope")
        object.__setattr__(self, "command", tuple(self.command))


@dataclass(frozen=True, slots=True)
class Agent:
    binding: str
    prompt: str | Callable[[Any], str]
    input_type: Any = None
    output_type: Any = str
    timeout: float = INHERIT
    _explicit_timeout: bool = field(init=False, repr=False, compare=False)
    session: str | None = None
    last_use: bool = False

    def __post_init__(self):
        if not isinstance(self.binding, str) or not self.binding.strip():
            raise ValueError("agent binding must not be empty")
        if not isinstance(self.prompt, str) and not callable(self.prompt):
            from ..communication import Packet
            if type(self.prompt) is not Packet:
                raise TypeError("prompt must be text, Packet or a trusted callable")
        if type(self.last_use) is not bool or (self.last_use and self.session is None):
            raise ValueError("last use requires a retained session")
        if self.session is not None and (type(self.session) is not str or not self.session.strip()):
            raise ValueError("session must be a nonempty static string")
        object.__setattr__(self, "_explicit_timeout", self.timeout is not INHERIT)
        if not self._explicit_timeout:
            object.__setattr__(self, "timeout", 120.0)
        positive_seconds(self.timeout)

    def prepare(self, value: Any):
        data = validate_value(self.input_type, value)
        prompt = self.prompt(data) if callable(self.prompt) else self.prompt
        if not isinstance(prompt, str):
            from ..communication import Packet, capture_prompt
            if type(prompt) is Packet:
                return data, capture_prompt(prompt)
        if not isinstance(prompt, str) or not prompt.strip():
            raise ValueError("prompt must produce nonempty text")
        return data, prompt

    async def execute_prepared(self, prompt, profile, timeout, *, requirements=(), observe=None):
        if self.session is not None:
            raise ValueError("retained sessions require a managed Run")
        positive_seconds(timeout)
        if not isinstance(profile, AgentProfile) or profile.trusted_local is not True:
            raise ValueError("explicit local trust acknowledgement required")
        if profile.communication is not None:
            from ..communication import check_prompt
            check_prompt(prompt, profile.communication, self.binding)
        elif type(prompt) is not str:
            raise ValueError("a Packet requires a communication contract")
        from ..integrations.acp import exchange
        raw, receipt = await exchange(self.binding, profile, prompt, timeout,
                                      requirements=requirements, observe=observe)
        if profile.communication is not None and self.output_type not in (str, None):
            from ..communication import strict_json
            strict_json(raw)
        return self.validate_output(raw), receipt

    def validate_output(self, raw):
        if self.output_type is str or self.output_type is None:
            return raw
        try:
            output = TypeAdapter(self.output_type).validate_json(raw)
        except Exception:
            raise InvalidResult("ACP agent output did not satisfy the JSON result contract") from None
        return output

    async def execute(self, value: Any, profile: AgentProfile) -> tuple[Any, AgentReceipt]:
        if self.session is not None:
            raise ValueError("retained sessions require a managed Run")
        if not isinstance(profile, AgentProfile) or profile.trusted_local is not True:
            raise ValueError("explicit local trust acknowledgement required")
        _, prompt = self.prepare(value)
        return await self.execute_prepared(prompt, profile, self.timeout)



def prompt_identity(prompt):
    if isinstance(prompt, str):
        return prompt
    from ..communication import prompt_manifest
    return prompt_manifest(prompt)


def _retirement_boundary(value, configuration):
    raise RuntimeError("retirement requires its owning Run")


from .function import Function


class RetireSession(Function):
    """A governed local lifecycle operation. Forward the committed value without prompting."""
    __slots__ = ()

    def __init__(self, binding, session, *, value_type=None, timeout=60.):
        from .._codec import ordered_bytes
        if not all(type(k) is str and k.strip() for k in (binding, session)):
            raise ValueError("exact retained binding and key required")
        super().__init__(_retirement_boundary, value_type, value_type, timeout,
                         ordered_bytes(dict(lifecycle="retire/v1", binding=binding, session=session)))

    @property
    def key(self):
        spec = self.configuration
        return spec["binding"], spec["session"]

"""Optional rootless local containers for named roles (L2)."""
from __future__ import annotations

from collections.abc import Callable, Mapping
from contextlib import AbstractContextManager
from dataclasses import KW_ONLY, dataclass
from functools import partial
import os
import re
from pathlib import Path
from socket import socket
from typing import Any, Protocol

from ..infra.guest import scoped_socket
from ..infra.mounted import Mounted, MountProfile
from ._parts import Part
from ._values import Stop


class RunMounted(Protocol):
    def __call__(self, image: str, role: str, argv: list[str], mounts: Mapping[str, Path], /, *, data: bytes = b"", stop: Stop = None,
                 stall: float = 300, limit: int = ..., cwd: str = "/tmp",
                 progress: Callable[[], None] | None = None) -> tuple[bytes, bytes]: ...


@dataclass(frozen=True)
class Worker(Part):
    _authority = frozenset(("mounts", "private", "socket"))
    name: str
    mounts: tuple[str, ...]
    gb: int = 4
    pids: int = 128
    private: str | None = None
    socket: str | None = None
    _: KW_ONLY
    meter: bool = False

    def __post_init__(self) -> None:
        if type(self.name) is not str or not self.name.strip() or type(self.meter) is not bool:
            raise ValueError("invalid worker")
        if self.socket is not None:
            path = Path(self.socket)
            if str(path) != self.socket or path.name in ("", ".", ".."):
                raise ValueError("invalid worker socket")
        if self.private is not None and not self.private:
            raise ValueError("invalid private file")
        self.profile()

    def profile(self, **common: Any) -> MountProfile:
        port = Path(self.socket) if self.socket is not None else None
        aliases = (*self.mounts, *(x for x in (self.private, port and str(port.parent)) if x))
        return MountProfile(aliases, self.gb, self.pids, private=(self.private,) if self.private else (),
                            sockets=((str(port.parent), port.name),) if port else (), meter=self.meter, **common)


class Isolation(Mounted):
    """The engine and its private folder are looked up when they are used, so importing or describing touches neither."""
    __structure_family__ = "partial"

    def __init__(self, prefix: str, default: str, *, workers: tuple[Worker, ...], runtime_env: str, path: str,
                 env: tuple[str, ...] = (), progress: tuple[str, ...] = (), sample: str = "",
                 notices: tuple[str, ...] = (), binary: str | None = None) -> None:
        workers, progress, notices, env = tuple(workers), tuple(progress), tuple(notices), tuple(env)
        if (not all(isinstance(w, Worker) for w in workers)
                or not all(type(s) is str for s in (*progress, *notices, sample))
                or not re.fullmatch("[a-zA-Z_][a-zA-Z_0-9]*", runtime_env)):
            raise ValueError("invalid mounted configuration")
        common: Any = dict(path=path, environment=env, markers=(*progress, *notices), sample=sample)
        roles = tuple((w.name, w.profile(**common)) for w in workers)
        if len(dict(roles)) != len(roles) or not workers:
            raise ValueError("one worker for each role name")
        if not re.fullmatch("[a-zA-Z0-9_-]+", prefix) or binary is not None and not Path(binary).is_absolute():
            raise ValueError("invalid mounted configuration")
        for name, value in dict(prefix=prefix, default=default, workers=workers, profiles=roles, runtime_env=runtime_env,
                                binary=binary, progress=progress, sample=sample, _terms=(prefix, default, runtime_env, roles, binary)).items():
            object.__setattr__(self, name, value)

    default: str
    workers: tuple[Worker, ...]
    runtime_env: str
    progress: tuple[str, ...]
    sample: str
    binary: str | None
    _terms: tuple[Any, ...]

    def __setattr__(self, name: str, value: object) -> None:
        raise AttributeError("immutable mounted configuration")

    def __delattr__(self, name: str) -> None:
        raise AttributeError("immutable mounted configuration")

    @property
    def engine(self) -> str:  # type: ignore[override]
        if self.binary is not None:
            return self.binary
        first, second = "/usr/bin/podman", "/usr/local/bin/podman"
        return first if Path(first).is_file() else second

    @property
    def xdg(self) -> str:  # type: ignore[override]
        return os.environ.get(self.runtime_env, "")

    def __parts__(self) -> tuple[tuple[str, object], ...]:
        return ()

    def __boundary__(self) -> Any:
        return self._terms

    def __replace_part__(self, name: str, new: object) -> Isolation:
        raise ValueError("make a new Isolation; its workers are authority")

    def __eq__(self, other: object) -> bool:
        return isinstance(other, Isolation) and self._terms == other._terms

    def __hash__(self) -> int:
        return hash(self._terms)

    def resolve(self, image: str | None = None) -> str:
        return super().resolve(self.default if image is None else image)

    def select(self, image: str | None, variable: str) -> str:
        return self.resolve(image or os.environ.get(variable) or self.default)

    def worker(self, *, private: bool) -> Worker:
        """The one worker that may receive the private file, or the last one declared."""
        if not private:
            return self.workers[-1]
        able = [w for w in self.workers if w.private]
        if len(able) != 1:
            raise ValueError("exactly one worker may receive a private file")
        return able[0]

    def broker(self, handler: Callable[[socket], None]) -> Callable[[], AbstractContextManager[Path]]:
        served = [w.socket for w in self.workers if w.socket]
        if len(served) != 1:
            raise TypeError("exactly one worker must declare a socket")
        return partial(scoped_socket, Path(served[0]).name, handler)

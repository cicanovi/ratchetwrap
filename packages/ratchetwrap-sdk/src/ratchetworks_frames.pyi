"""ratchetworks_frames: the bounded frame channel, on the host and in a worker.

One source, ``infra/frames.py``. On the host this module is an alias of ``ratchetworks_sdk.infra.frames``, so ``Collector``
returns the very ``FrameSet`` class that ``Facility`` checks with ``isinstance`` (infra/facility.py). A second, generated
copy would fail that check. In a worker the SDK stages the bytes of ``infra/frames.py`` under this name. It runs with
``python3 -I -B -S``; running it with a file name starts that file with its folder on the path, as ``ratchetworks_guest``
does."""
from __future__ import annotations
from collections.abc import Sequence, Callable, Iterable, Mapping
from pathlib import Path
from typing import BinaryIO, Literal
from ratchetworks_sdk.infra.frames import FrameSet as FrameSet, relay as relay

class Collector:
    """Runs one program inside a worker and returns a fixed, bounded list of its files. No name or path is built in."""
    marker: bytes
    program: str
    maximum: int
    status: Mapping[int, tuple[str, tuple[bytes, ...]]]
    def __init__(self, magic: bytes, members: Callable[[str, int], Iterable[tuple[str, int]]], maximum: int, program: str,
                 marker: bytes, status: Mapping[int, tuple[str, tuple[bytes, ...]]], rejected: int, unmapped: int,
                 interrupted: int, *, fallback: str | None = None) -> None:
        """``members(subject, count)`` yields (name, largest size). ``status`` maps an exit code to (word, line
        prefixes)."""
    def channel(self, subject: str, count: int) -> FrameSet:
        """``FrameSet(magic, tuple(members(subject, count)), maximum)`` from ``infra.frames``."""
    def send(self, directory: Path, subject: str, count: int, stream: BinaryIO) -> None:
        """``channel(subject, count).send(directory, stream)`` via ``FrameSet.send``."""
    def invoke(self, args: list[str], diagnostic: BinaryIO) -> None:
        """Calls ``infra.frames.relay`` with the program, its arguments and diagnostic stream.
        It passes the known status codes and prefixes along with the rejected, unmapped and interrupted codes."""
    def run(self, args: list[str], directory: Path, subject: str, count: int) -> None:
        """1. Resolve ``program`` on PATH, else ``fallback``; ``FileNotFoundError`` when neither exists. 2. Write ``marker``
        and the SHA-256 of that file, one line, to the diagnostic stream *before* running anything the caller edited.
        3. ``invoke``. 4. ``send`` to standard output, only after success. The fallback is measured, never executed in
        place of the program named."""

def program(file: str, *args: str, python: str | None = None, entry_mode: Literal["guarded", "call_main"] = "guarded") -> list[str]:
    """Build the pinned isolated staged invocation with explicit entry_mode. Guarded runs as __main__ once; call_main runs under non-main name and calls main once. No heuristic or fallback."""

def start(argv: Sequence[str]) -> None: ...

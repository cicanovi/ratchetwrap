"""ratchetworks_guest: standard-library tools for one confined worker.

One source, ``infra/guest.py``, reached by two routes. On the host this module is an alias that hands out the objects of
``ratchetworks_sdk.infra.guest``. In a worker the SDK stages the bytes of ``infra/guest.py`` under this name. Both name one
file with one digest, and the host never holds a second copy of a class. Everything here runs with the worker's authority
and adds none. Tool names, network policy, quotas and prompts belong to the files staged beside it."""
from __future__ import annotations
from collections.abc import Sequence, Callable
from pathlib import Path
from socket import socket
from subprocess import Popen
from typing import Any, TypeAlias, Literal
from ratchetworks_sdk.infra.guest import (exchange as exchange, progress as progress, relay as relay, unique as unique,
                                          validate as validate)
Row: TypeAlias = dict[str, Any]
Files: TypeAlias = dict[str, bytes]
Send: TypeAlias = Callable[[list[str], str, dict[str, str]], None]

def requiring(issue: str) -> Callable[..., None]:
    """Returns ``check(ok, message=issue)``, which raises ``ValueError(message)``. The kit has no refusal text of its
    own."""
def stdin_command(observe: Callable[[Popen[bytes]], None], *, directory: Callable[[], Path]) -> Send:
    """The prompt goes to standard input. The supplied observer must handle stdout and stderr while the process runs.
    On exit the session attempts bounded process-group cleanup. Verify release through the outer custodian before
    reusing resources."""
def structured(run: Send, command: Callable[[str, Row, Path, Path, int | None], list[str]], state: Path, binary: str,
               query: Row, env: dict[str, str], *, port: int | None = None, limit: int) -> Row:
    """``guest.checked_reply(state, query["schema"], produce, limit=limit)``, where ``produce(schema, result)`` runs
    ``command(binary, query, schema, result, port)`` once with ``query["prompt"]``. The caller checked the query first."""
def program(file: str, *args: str, python: str | None = None, entry_mode: Literal["guarded", "call_main"] = "guarded") -> list[str]:
    """Build the pinned isolated staged invocation with explicit entry_mode. Guarded runs as __main__ once; call_main runs under non-main name and calls main once. No heuristic or fallback."""
def endpoint(handler: Callable[[socket], None], *, capacity: int, notice: str) -> Callable[[], None]:
    """A ``main``: reads ``--socket`` and ``--ready`` (both required), prints ``notice`` to standard error, then
    ``guest.private_endpoint(socket, ready, handler, capacity=capacity)``. Making it opens nothing."""
def forward(endpoint: str, *, port: int, capacity: int, refusal: bytes, usage: str) -> Callable[[], None]:
    """A ``main``: ``SystemExit(usage)`` unless the arguments are ``--`` and a command. Otherwise ``sys.exit(guest.accompany(
    command, tunnel, port=port, capacity=capacity))``. The command runs beside a loopback listener whose connections
    are relayed to the Unix socket ``endpoint``. When that socket cannot be reached, ``refusal`` is sent and the connection
    closed. Making it opens nothing."""

class Edits:
    """A one-turn worker over a read-only seed and a writable copy of a closed set of text files.

    The four modes are scripted, self-check, connecting and connected. Connecting prepares local state and calls the
    application's connect callback, which is expected to transfer control. The connected entry skips preparation.
    It checks the expected working directory, socket, files and proxy setting before serving a request. The launcher
    controls who may enter this mode. ``paths()`` supplies the seed, candidate, state, login and broker paths."""
    def __init__(self, names: tuple[str, ...], maximum: int, *, paths: Callable[[], tuple[Path, Path, Path, Path, Path]],
                 home: tuple[str, str, str], modes: tuple[str, str, str, str], proxy: str, unsupported: str, request: int,
                 connect: Callable[[], None], serve: Callable[[Row], Row], probe: Callable[[], Row]) -> None:
        """``home`` is (environment variable, folder under the state directory, login file name in it) for a tool that keeps
        its login in a private folder. ``unsupported`` is text that marks a missing sandbox feature. ``request`` is the
        largest request, in bytes."""
    def snapshot(self, path: Path) -> Files:
        """Uses ``guest.snapshot(path, names, maximum, check)``. Each file is nonempty UTF-8 without NUL."""
    def prepare(self, mode: str) -> None:
        """1. Refuse a mode that is not scripted, self-check or connecting. 2. Unless connecting, refuse when the login or
        the broker exists at all. 3. ``umask 077``; create state and its home folder, 0700; set ``HOME`` and the home
        variable. 4. ``guest.stage(seed, candidate, names, maximum, check)``; change to the candidate folder.
        5. When connecting, call the application's connect callback. Order 1, 2, 3 is observable and fixed."""
    def apply(self, mode: str, query: Row) -> Row:
        """Self-check: refuse a nonempty query, return ``probe()``. Connected: refuse unless the working folder, broker
        socket, login file, private copy and ``HTTPS_PROXY == proxy`` are all as prepared; ``result = serve(query)``;
        return a ``quota`` result as it is. Scripted: the query is ``scripts`` with an optional ``answer``;
        ``guest.update`` applies the scripts. The result is ``{status: "ok", answer, quota: {}}``. Then add ``scripts`` using
        ``guest.contribution``. The candidate must equal the seed when a connected query has mode ``read``."""
    def main(self) -> None:
        """``guest.serve(prepare, task, maximum=self.request, failure=self.failure)`` for exactly one mode argument. Exit
        status: 117 timeout; 114 ``RuntimeError`` naming ``unsupported``, 115 any other; 116 invalid data; 118 otherwise."""

def start(argv: Sequence[str]) -> None: ...

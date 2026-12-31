"""Immutable declarations for one trusted direct local operation.

No scheduler. Inspection and composition never execute a command. The caller owns
the private root, worker review, claim choice, evidence retention and admission.
All arguments and results must be nonsecret. No shell, shared target or daemon.
"""
from __future__ import annotations

import hashlib
import json
import math
import os
from dataclasses import dataclass, replace
from pathlib import Path
import re
import secrets
import stat
import sys
from typing import Protocol, TypedDict, Literal


class Report(TypedDict):
    """Common wire fields. Profiles may add independent physical diagnostics."""
    ticket: str
    binding: str
    mode: Literal['ACT', 'OBS']
    subject: str
    E: Literal['exited', 'failed', 'signalled', 'timed_out', 'oversized', 'not_entered',
               'unavailable', 'conflict', 'io_error', 'uncertain', 'cancelled', 'unverified']
    M: Literal['not_dispatched', 'result_only', 'absent', 'present', 'complete', 'unknown']
    R: Literal['not_acquired', 'released', 'unknown']
    V: Literal['n/a', 'missing', 'invalid', 'valid', 'unknown']
    exit: int | None
    pid: int | None
    value: str | None
    sha256: str | None


def _sha(data):
    return hashlib.sha256(data).hexdigest()


def _wire(value):
    return json.dumps(value, ensure_ascii=True, allow_nan=False, separators=(',', ':')).encode()


def _digest(s):
    return type(s) is str and re.fullmatch('[a-f0-9]{64}', s)


def _sync(path):
    fd = os.open(path, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def _create(path, data):
    # A torn record is never replaced or treated as a fresh namespace.
    with path.open('xb') as stream:
        stream.write(_wire(data))
        stream.flush()
        os.fsync(stream.fileno())
    _sync(path.parent)


def _read(path, bound):
    with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), 'rb') as stream:
        st = os.fstat(stream.fileno())
        if not stat.S_ISREG(st.st_mode) or st.st_nlink != 1 or st.st_size > bound:
            raise ValueError('unsupported or oversized local observation')
        raw = stream.read(bound + 1)
        if len(raw) != st.st_size or st.st_mtime_ns != os.fstat(stream.fileno()).st_mtime_ns:
            raise ValueError('unstable local observation')
        return raw


def _read_record(path):
    raw = _read(path, 2_000_000)
    value = json.loads(raw)
    if raw != _wire(value):
        raise ValueError('noncanonical attempt record')
    return value


def _private(path):
    st = path.lstat()
    if (not stat.S_ISDIR(st.st_mode) or st.st_mode & 0o077 or st.st_uid != os.getuid()
            or path.resolve(strict=True) != path):
        raise ValueError('expected private stable local directory')
    return path


@dataclass(frozen=True, slots=True)
class Worker:
    """Reviewed literal argv, private workspace. Payload is on stdin, never argv.

    Default executable authority is this trusted Python installation only.
    For another direct executable supply its independently reviewed SHA-256.
    A file result means the literal basename 'result'. When release_note=True
    the trusted protocol additionally requires a final 'released' attestation
    equal to the current ticket. This cannot prove death of arbitrary writers.
    """
    argv: tuple[str, ...]
    executable_sha256: str | None = None
    file_result: bool = False
    release_note: bool = False

    def __post_init__(self):
        args = self.argv
        if (type(args) is not tuple or not args or not all(type(a) is str and '\0' not in a for a in args)
                or not os.path.isabs(args[0]) or len(_wire(args)) > 32768
                or type(self.file_result) is not bool or type(self.release_note) is not bool):
            raise ValueError('expected bounded literal direct argv and explicit options')
        if self.executable_sha256 is None:
            if args[0] != sys.executable or args[1:2] != ('-I',):
                raise ValueError('non-runtime executable requires reviewed SHA-256')
        elif not _digest(self.executable_sha256):
            raise ValueError('invalid reviewed digest')

    __structure_family__ = "worker"

    def __parts__(self):
        return ()

    def __boundary__(self):
        return (self.argv[0], self.executable_sha256, self.file_result, self.release_note,
                getattr(self, "image", None), getattr(self, "engine", None))

    def __structure_implementation__(self):
        return self.describe()

    def __replace_part__(self, name, new):
        raise ValueError("worker is elementary")

    def describe(self):
        return dict(kind='direct', argv=list(self.argv), executable_sha256=self.executable_sha256,
                    file_result=self.file_result, release_note=self.release_note)


class WorkerRecipe(Protocol):
    """Caller-defined trusted pure lowering. The recipe cannot replace custody."""
    def direct(self) -> Worker: ...


def _leaf(value):
    if type(value) is Worker:
        return value
    if isinstance(value, Worker):
        from .podman import Podman
        if type(value) is Podman:
            return value
    if not hasattr(value, 'direct'):
        raise TypeError('one direct worker required')
    worker = value.direct()
    if type(worker) is not Worker:
        raise TypeError('recipe must lower to exactly one Worker')
    return worker


@dataclass(frozen=True, slots=True)
class Operation:
    """A unary tree. Each wrapper consumes precisely one inner operation."""
    child: Worker | WorkerRecipe | Operation
    root: Path
    claim: str
    kind: str = 'run'
    seconds: float = 30.
    bytes_limit: int = 65536
    expected: str | None = None
    material_digest: str | None = None

    def __post_init__(self):
        root = Path(self.root)
        if (not root.is_absolute() or '..' in root.parts or type(self.claim) is not str
                or not re.fullmatch('[A-Za-z0-9_.:-]{1,128}', self.claim)):
            raise ValueError('absolute private root and stable claim required')
        object.__setattr__(self, 'root', root)
        if (type(self.seconds) not in (int, float) or not 0 < self.seconds
                or not math.isfinite(self.seconds) or type(self.bytes_limit) is not int
                or not 1 <= self.bytes_limit <= 131072):
            raise ValueError('invalid operation resource bound')
        if type(self.kind) is not str:
            raise ValueError('unknown operation kind')
        if self.kind == 'run':
            object.__setattr__(self, 'child', _leaf(self.child))
            if type(self.child) is not Worker and self.material_digest is not None:
                raise ValueError('material effect only supported for local worker')
        else:
            inner = self.child
            if (type(inner) is not Operation or inner.claim != self.claim or inner.root != root
                    or self.seconds > inner.seconds or self.bytes_limit > inner.bytes_limit):
                raise ValueError('operation scope or limits widened')
            if self.kind == 'expect':
                if inner.expected is not None or self.expected is None:
                    raise ValueError('conflicting verification')
            elif self.kind != 'limit' or self.expected != inner.expected:
                raise ValueError('unsupported decorator')
            if self.material_digest != inner.material_digest:
                raise ValueError('changed material proposition')
        if any(d is not None and not _digest(d) for d in (self.expected, self.material_digest)):
            raise ValueError('expected reviewed SHA-256')

    def limit(self, *, seconds=None, bytes_limit=None):
        return Operation(self, self.root, self.claim, 'limit',
                         self.seconds if seconds is None else seconds,
                         self.bytes_limit if bytes_limit is None else bytes_limit,
                         self.expected, self.material_digest)

    def expect(self, value: bytes):
        if type(value) is not bytes or len(value) > self.bytes_limit:
            raise ValueError('expected bounded UTF-8 bytes')
        value.decode()
        return Operation(self, self.root, self.claim, 'expect', self.seconds, self.bytes_limit,
                         _sha(value), self.material_digest)

    @property
    def worker(self):
        return self.child if self.kind == 'run' else self.child.worker

    @property
    def profile(self):
        return 'A' if self.material_digest is None else 'B'

    __structure_family__ = "operation"

    def __parts__(self):
        # parts() is a recursive, root-inclusive walk. Read just the direct
        # slot so a cycle is rejected by the caller's recursion stack.
        return (("child", self.child),)

    def __boundary__(self):
        return self.kind, self.root, self.claim, self.seconds, self.bytes_limit, self.expected, self.material_digest

    def __replace_part__(self, name, new):
        return self.replace((name,), new)

    def at(self, path=()):
        if type(path) is not tuple:
            raise TypeError("use a tuple of roles")
        return dict(self.parts())[path]

    def describe(self):
        return self.inspect()

    def parts(self):
        yield (), self
        if self.kind == 'run':
            yield ('child',), self.child
        else:
            for path, part in self.child.parts():
                yield ('child', *path), part

    def replace(self, path, other):
        """Persistent compatible substitution, requiring a new reviewed binding."""
        if not path:
            if (type(other) is not Operation or self.claim != other.claim or self.root != other.root
                    or self.material_digest != other.material_digest or self.expected != other.expected
                    or other.seconds > self.seconds or other.bytes_limit > self.bytes_limit):
                raise ValueError('incompatible operation')
            replacement = other
        else:
            if path[0] != 'child':
                raise KeyError(path)
            if self.kind == 'run':
                if len(path) != 1:
                    raise KeyError(path)
                replacement = replace(self, child=_leaf(other))
            else:
                replacement = replace(self, child=self.child.replace(path[1:], other))
        if (type(replacement.worker) is not type(self.worker)
                or getattr(replacement.worker, 'image', None) != getattr(self.worker, 'image', None)
                or getattr(replacement.worker, 'engine', None) != getattr(self.worker, 'engine', None)):
            raise ValueError('changed backend')
        for key in ('file_result', 'release_note', 'executable_sha256'):
            if getattr(replacement.worker, key) != getattr(self.worker, key):
                raise ValueError('changed worker boundary')
        if replacement.worker.argv[0] != self.worker.argv[0]:
            raise ValueError('changed executable')
        return replacement

    def inspect(self):
        return dict(version='local/1', root=str(self.root), claim=self.claim, profile=self.profile,
                    input='utf8-stdin', output='utf8-result' if self.worker.file_result else 'utf8-stdout',
                    material=self.material_digest, worker=self.worker.describe(),
                    layers=[dict(path=list(p), kind=x.kind, seconds=x.seconds,
                                 bytes=x.bytes_limit, expected=x.expected)
                            for p, x in self.parts() if type(x) is Operation])

    def identity(self, mode):
        if type(mode) is not str or mode not in ('ACT', 'OBS') or mode == 'OBS' and self.profile != 'A':
            raise ValueError('only result-only work permits OBS')
        return _sha(_wire([mode, self.inspect()]))

    def issue(self, data='', *, mode='ACT', subject=''):
        """Trusted preparation outside the run. Not for use in a pure mapper."""
        if (type(data) is not str or len(data.encode()) > self.bytes_limit
                or type(subject) is not str or len(subject.encode()) > 512):
            raise ValueError('invalid request')
        binding = self.identity(mode)
        self.root.mkdir(mode=0o700, exist_ok=True)
        root = _private(self.root)
        _sync(root.parent)
        token = secrets.token_hex(32)
        ticket = dict(ticket=token, binding=binding, mode=mode, subject=subject, data=data)
        attempt = root / token
        attempt.mkdir(mode=0o700)
        _sync(root)
        _create(attempt / 'issued', ticket)
        return ticket

    def directory(self, ticket):
        token = ticket['ticket']
        if (list(ticket) != ['ticket', 'binding', 'mode', 'subject', 'data']
                or not _digest(token) or ticket['binding'] != self.identity(ticket['mode'])
                or type(ticket['subject']) is not str or len(ticket['subject'].encode()) > 512
                or type(ticket['data']) is not str or len(ticket['data'].encode()) > self.bytes_limit):
            raise ValueError('ticket or binding mismatch')
        directory = _private(_private(self.root) / token)
        if _wire(ticket) != _wire(_read_record(directory / 'issued')):
            raise ValueError('issuance mismatch')
        return directory

    @property
    def lock(self):
        return self.root / ('held-' + _sha(self.claim.encode()))

    def evidence(self, ticket):
        """Bounded protected factual observations only. Never recovery authority."""
        slot = self.directory(ticket)
        seen = {}
        for key in ('spent', 'launch', 'child', 'observed'):
            try:
                item = _read_record(slot / key)
            except FileNotFoundError:
                continue
            if item['ticket'] != ticket['ticket'] or item['binding'] != ticket['binding']:
                raise ValueError('foreign attempt evidence')
            seen[key] = item
        if seen and 'spent' not in seen or 'child' in seen and 'launch' not in seen:
            raise ValueError('inconsistent attempt prefix')
        if 'observed' in seen:
            report = seen['observed']
            if (report['mode'] != ticket['mode'] or report['subject'] != ticket['subject']
                    or report['pid'] != seen.get('child', {}).get('pid')
                    or (report['R'] == 'released' and ('child' not in seen
                        or report.get('direct_reaped') is not True))
                    or (report['V'] == 'valid' and (type(report['value']) is not str
                        or _sha(report['value'].encode()) != report['sha256']
                        or self.expected is not None and self.expected != report['sha256']))):
                raise ValueError('contradictory attempt evidence')
        return seen

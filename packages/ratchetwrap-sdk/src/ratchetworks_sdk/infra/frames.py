"""Standard library only. May be staged byte-for-byte for an offline guest."""
from dataclasses import KW_ONLY, dataclass
import hashlib
import os
from pathlib import Path, PurePosixPath
import stat
import struct
from types import MappingProxyType
from typing import Any, Literal


def relative(name):
    if type(name) is not str or not name or not name.isprintable() or "\\" in name:
        raise ValueError("invalid relative name")
    path = PurePosixPath(name)
    if path.is_absolute() or not path.parts or str(path) != name or ".." in path.parts:
        raise ValueError("unconfined frame name")
    return path


def put(root, key, data):
    path = Path(root) / relative(key)
    if not path.is_absolute() or path.resolve() != path:
        raise ValueError("indirect destination")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    with path.open("xb") as writer:
        writer.write(data)


@dataclass(frozen=True)
class FrameSet:
    """The reader defines all names and limits. Partial output never earns a return."""
    magic: bytes
    layout: tuple[tuple[str, int], ...]
    total: int

    def __post_init__(self):
        if (type(self.magic) is not bytes or not 1 <= len(self.magic) <= 256
                or type(self.layout) is not tuple or not 0 < len(self.layout) <= 4096
                or type(self.total) is not int or not 0 < self.total <= 1 << 30):
            raise ValueError("invalid framing bounds")
        names = set()
        for pair in self.layout:
            if type(pair) is not tuple:
                raise ValueError("immutable layout required")
            name, cap = pair
            p = relative(name)
            if type(cap) is not int or not 0 < cap <= 1 << 28 or p in names:
                raise ValueError("duplicate or invalid frame")
            names.add(p)
        if any(any(parent in names for parent in p.parents) for p in names):
            raise ValueError("frame and directory collide")

    def send(self, root, stream):
        """Project the fixed named files only. Never trust the guest's complete inventory."""
        root = Path(root)
        stream.write(self.magic)
        left = self.total - len(self.magic)
        for name, limit in self.layout:
            path = root / name
            if path.resolve(strict=True) != path:
                raise ValueError("linked output")
            ref = os.open(path, os.O_PATH | os.O_NOFOLLOW)
            try:
                info = os.fstat(ref)
                if not (stat.S_ISREG(info.st_mode) and info.st_nlink == 1
                        and 0 < info.st_size <= min(limit, left-4)):
                    raise ValueError("wrong file type or size")
                stream.write(struct.pack(">I", info.st_size))
                left -= 4 + info.st_size
                remaining = info.st_size
                with open(f"/proc/self/fd/{ref}", "rb") as f:
                    while remaining:
                        chunk = f.read(min(remaining, 1 << 16))
                        if not chunk:
                            raise ValueError("truncated input")
                        stream.write(chunk)
                        remaining -= len(chunk)
                if (os.fstat(ref).st_ctime_ns != info.st_ctime_ns
                        or not os.path.samestat(info, path.lstat()) or path.resolve() != path):
                    raise ValueError("unstable frame")
            finally:
                os.close(ref)

    def receive(self, stream, root, *, sanitize=None, preserve_rejected=()):
        """Bounded stream decoder to a trusted exclusive destination.

        The optional sanitizer validates or re-encodes each member independently.
        Rejected bytes retained by explicit policy never produce a success result.
        """
        def take(n):
            raw = bytearray()
            while len(raw) < n:
                part = stream.read(min(n-len(raw), 1 << 16))
                if not part or len(part) > n-len(raw):
                    raise ValueError("invalid frame length")
                raw.extend(part)
            return bytes(raw)
        if take(len(self.magic)) != self.magic:
            raise ValueError("wrong frame identifier")
        remaining = room = self.total-len(self.magic)
        results = {}
        for name, limit in self.layout:
            size, = struct.unpack(">I", take(4))
            if not 0 < size <= min(limit, remaining-4):
                raise ValueError("invalid member size")
            remaining -= size + 4
            raw = take(size)
            try:
                data = sanitize(name, raw) if sanitize else raw
                if type(data) is not bytes or not 0 < len(data) <= min(limit, room-4):
                    raise ValueError("invalid verified size")
            except Exception:
                if name in preserve_rejected:
                    put(root, name, raw)
                raise
            put(root, name, data)
            room -= len(data) + 4
            results[name] = hashlib.sha256(data).hexdigest()
        if stream.read(1) != b"":
            raise ValueError("trailing worker data")
        return results


def relay(argv, diagnostics, *, known, rejected, unmapped, interrupted):
    """Inside the supervised boundary only. Forward a bounded line at a time.

    Failed-worker details remain untrusted. Only a declared rejection exit may
    carry one caller-selected fixed classification. Signal loss never can.
    """
    import subprocess
    status_hint = unmapped
    with subprocess.Popen(argv,stdout=subprocess.PIPE,stderr=subprocess.STDOUT) as process:
        for line in iter(lambda: process.stdout.readline(8192), b""):
            diagnostics.write(line)
            diagnostics.flush()
            for code, prefixes in known:
                if line.lstrip().startswith(prefixes):
                    status_hint = code
                    break
        status = process.wait()
    if status:
        raise SystemExit(status_hint if status == rejected else interrupted)


@dataclass(frozen=True)
class Collector:
    """Runs one program inside a worker and returns a fixed, bounded list of its files. No name or path is built in."""
    magic: bytes
    members: Any                                             # (subject, count) -> iterable of (name, largest size)
    maximum: int
    program: str
    marker: bytes
    status: Any                                              # exit code -> (word, line prefixes)
    rejected: int
    unmapped: int
    interrupted: int
    _: KW_ONLY
    fallback: str | None = None

    def __post_init__(self):
        status = {}
        for code, (word, prefixes) in self.status.items():
            if (type(code) is not int or not 1 <= code <= 255 or type(word) is not str or not word
                    or type(prefixes) is not tuple or any(type(p) is not bytes or not p for p in prefixes)):
                raise ValueError("invalid collector status")
            status[code] = (word, prefixes)
        if (not callable(self.members) or type(self.marker) is not bytes or not self.marker or b"\n" in self.marker
                or not self.program or self.interrupted in status
                or any(type(k) is not int or not 1 <= k <= 255 for k in (self.interrupted, self.unmapped, self.rejected))):
            raise ValueError("invalid collector")
        object.__setattr__(self, "status", MappingProxyType(status))

    def channel(self, subject, count):
        return FrameSet(self.magic, tuple(self.members(subject, count)), self.maximum)

    def send(self, directory, subject, count, stream):
        self.channel(subject, count).send(directory, stream)

    def invoke(self, args, diagnostic):
        relay([self.program, *args], diagnostic, rejected=self.rejected, unmapped=self.unmapped,
              interrupted=self.interrupted, known=tuple((code, prefixes) for code, (_, prefixes) in self.status.items()))

    def measure(self, diagnostic):
        """Digest of the executable, written before anything a caller may have edited can run."""
        import shutil
        resolved = shutil.which(self.program) or self.fallback
        if not resolved:
            raise FileNotFoundError(self.program)
        path = Path(resolved).resolve(strict=True)
        with path.open("rb") as stream:
            value = hashlib.file_digest(stream, "sha256").hexdigest()
        diagnostic.write(self.marker + value.encode() + b"\n")
        diagnostic.flush()

    def run(self, args, directory, subject, count):
        import sys
        self.measure(sys.stderr.buffer)
        self.invoke(args, sys.stderr.buffer)
        self.send(directory, subject, count, sys.stdout.buffer)


def program(file: str, *args: str, python: str | None = None,
            entry_mode: Literal["guarded", "call_main"] = "guarded") -> list[str]:
    """Explicitly name both the absolute staged script and its startup convention."""
    import sys
    path = PurePosixPath(file)
    if (not path.is_absolute() or path.suffix != ".py" or str(path) != file
            or ".." in path.parts or path.name == "ratchetworks_frames.py"):
        raise ValueError("an absolute staged Python file is required")
    if type(entry_mode) is not str or entry_mode not in ("guarded", "call_main"):
        raise ValueError("unknown staged entry mode")
    return [python or sys.executable, "-I", "-S", "-B", str(path.with_name("ratchetworks_frames.py")),
            entry_mode, str(path), *args]


def start(argv):
    """Run one reviewed sibling. Never infer startup semantics from the worker text."""
    import runpy
    import sys
    if len(argv) < 2 or argv[0] not in ("guarded", "call_main"):
        raise SystemExit("name the entry mode and staged file")
    mode, file, *args = argv
    path = Path(file)
    if (not path.is_absolute() or path.resolve(strict=True) != path or not path.is_file()
            or path.suffix != ".py" or path.name == "ratchetworks_frames.py" or path.stat().st_nlink != 1):
        raise SystemExit("an absolute, unlinked file is required")
    sys.path.insert(0, str(path.parent))
    sys.argv = [str(path), *args]
    if mode == "guarded":
        runpy.run_path(str(path), run_name="__main__")
    else:
        entry = runpy.run_path(str(path), run_name="__staged__").get("main")
        if not callable(entry):
            raise SystemExit("call_main requires a callable main")
        entry()


if __name__ == "__main__":
    from sys import argv as _argv
    start(_argv[1:])

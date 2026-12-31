"""Linux direct supervision of a trusted offline command. Standard library only.

A private subreaper owns the launch. The user process never reaps unrelated work.
This profile establishes local process custody for trusted, reviewed commands.
It is not confinement of arbitrary code or proof of the material it produced.
"""
from contextlib import suppress
from dataclasses import dataclass
from pathlib import Path
import ctypes
import errno
import hashlib
import json
import math
import os
import re
import resource
import shutil
import signal
import stat
import subprocess
import tempfile
import sys
import time

MIB = 1 << 20


class Unreleased(RuntimeError):
    pass


def resolve(name):
    path = shutil.which(name)
    if not path:
        raise FileNotFoundError("trusted executable unavailable")
    return Path(path).resolve(strict=True)


def file_digest(path):
    with Path(path).open("rb") as src:
        return hashlib.file_digest(src,"sha256").hexdigest()


def subreaper():
    if ctypes.CDLL(None).prctl(36, 1, 0, 0, 0):
        raise Unreleased("subreaper unavailable")


def finish(proc):
    """Called only under a dedicated single-purpose Linux subreaper."""
    if proc.poll() is None:
        with suppress(ProcessLookupError):
            proc.terminate()
        with suppress(subprocess.TimeoutExpired):
            proc.wait(3)
    with suppress(ProcessLookupError):
        proc.kill()
    try:
        proc.wait(5)
    except subprocess.TimeoutExpired:
        raise Unreleased("child did not stop") from None
    wait = os.WNOHANG | 0x40000000  # Linux __WALL, including adopted clone children
    surplus = False
    deadline = time.monotonic()+5
    while True:
        try:
            child, _ = os.waitpid(-1,wait)
        except ChildProcessError:
            break
        surplus = True
        if child:
            continue
        if time.monotonic()>deadline:
            raise Unreleased("descendant still present")
        orphans = Path(f"/proc/self/task/{os.getpid()}/children")
        try:
            pids = [int(x) for x in orphans.read_text().split()]
        except FileNotFoundError:
            pids = [int(x) for x in os.listdir("/proc") if x.isdecimal()]
        for pid in pids:
            # Sole reaper, no stale ID after status collection.
            with suppress(ProcessLookupError,ChildProcessError):
                if pid>0 and os.waitpid(pid,wait)[0]==0:
                    os.kill(pid,signal.SIGKILL)
        time.sleep(.01)
    if surplus:
        raise Unreleased("unexpected descendant at worker exit")
    try:
        os.killpg(proc.pid,0)
    except ProcessLookupError:
        return
    raise Unreleased("process group still present")


def _offline(parent):
    """Single-threaded child only. No inherited sockets. Fail closed before exec."""
    libc = ctypes.CDLL(None, use_errno=True)
    if (libc.prctl(1, signal.SIGKILL, 0, 0, 0) or os.getppid() != parent
            or libc.prctl(38, 1, 0, 0, 0)):
        raise RuntimeError("worker supervision unavailable")
    sec = ctypes.CDLL("libseccomp.so.2")
    sec.seccomp_init.restype = ctypes.c_void_p
    ctx = ctypes.c_void_p(sec.seccomp_init(0x7fff0000))  # SCMP_ACT_ALLOW
    if not ctx:
        raise RuntimeError("seccomp unavailable")
    try:
        for name in (b"socket", b"connect", b"bind", b"io_uring_setup"):
            nr = sec.seccomp_syscall_resolve_name(name)
            if nr < 0 or sec.seccomp_rule_add(ctx, 0x50000 | errno.EPERM, nr, 0):
                raise RuntimeError("offline worker policy unsupported")
        if sec.seccomp_load(ctx):
            raise RuntimeError("could not activate offline worker policy")
    finally:
        sec.seccomp_release(ctx)
    for key, limit in ((resource.RLIMIT_CORE, 0), (resource.RLIMIT_FSIZE, 32*MIB),
                       (resource.RLIMIT_AS, 4096*MIB)):
        current = resource.getrlimit(key)[0]
        bound = min(current, limit) if current != resource.RLIM_INFINITY else limit
        resource.setrlimit(key, (bound, bound))
    cpus = sorted(os.sched_getaffinity(0))
    os.sched_setaffinity(0, cpus[:2])


def _before(stop):
    if stop is not None and stop.is_set():
        raise InterruptedError("cancelled before dispatch")


def _private(stream):
    state = os.fstat(stream.fileno())
    if (not stat.S_ISREG(state.st_mode) or state.st_nlink or state.st_uid != os.geteuid()
            or state.st_mode & 0o077):
        raise ValueError("private unlinked request required")
    return state


def _fill(stream, chunks, check):
    """Stage the original bytes once. A short write advances only by its result."""
    size = 0
    digest = hashlib.sha256()
    _private(stream)
    for chunk in chunks:
        digest.update(chunk)
        pending = memoryview(chunk)
        last = time.monotonic()
        while pending:
            check()
            part = pending[:256*1024]
            try:
                n = stream.write(part)
            except InterruptedError:
                if time.monotonic()-last >= 30:  # no local write progress
                    raise
                continue
            if type(n) is not int or not 0 < n <= len(part):
                raise OSError("incomplete request write")
            size += n
            pending = pending[n:]
            last = time.monotonic()
    stream.flush()
    if _private(stream).st_size != size or stream.seek(0) != 0:
        raise OSError("incomplete request file")
    check()
    return size, digest.hexdigest()


def _stage(chunks, stop):
    """Return a verified anonymous handle. Never give a watcher a pending writer."""
    _before(stop)
    source = tempfile.TemporaryFile(mode="w+b")
    try:
        size, digest = _fill(source, chunks, lambda: _before(stop))
        try:
            reader = open(f"/proc/self/fd/{source.fileno()}", "rb")
        except (FileNotFoundError, PermissionError):
            # Restricted procfs. The original handle also has no path or peers.
            pass
        else:
            original, source = source, reader
            with original:
                if not os.path.samestat(_private(original), _private(source)):
                    raise OSError("request identity changed")
        if (source.tell() != 0 or hashlib.file_digest(source, "sha256").hexdigest() != digest
                or source.tell() != size or source.seek(0) != 0 or source.tell() != 0):
            raise OSError("request verification failed")
        _before(stop)
        return source, (str(size), digest)
    except BaseException:
        source.close()
        raise


def _receive(length, digest):
    stream = sys.stdin.buffer
    size = _private(stream).st_size
    if str(size) != length or stream.tell() or not re.fullmatch("[0-9a-f]{64}", digest):
        raise ValueError("invalid request descriptor")
    data = stream.read(size+1)
    if (len(data) != size or stream.read(1) or _private(stream).st_size != size
            or hashlib.sha256(data).hexdigest() != digest):
        raise ValueError("invalid request content")
    # sys.stdin.close() alone need not close fd 0. Retire it before any dispatch.
    with open(os.devnull, "rb") as empty:
        os.dup2(empty.fileno(), 0, inheritable=False)
    return data


def _collect(proc, source, stop, grace, unresolved, tick=None, entered=None):
    """Poll only for output. A stop bounds cleanup, never productive execution."""
    until = None
    try:
        source.close()
        if entered is not None:
            entered()
        while True:
            try:
                result = proc.communicate(timeout=.25)
            except subprocess.TimeoutExpired:
                if until is None and stop is not None and stop.is_set():
                    until = time.monotonic()+grace
                    proc.terminate()
                if until is not None and time.monotonic() >= until:
                    raise unresolved("watcher release unresolved") from None
            else:
                if tick is not None:
                    tick()
                return *result, until is not None
            if tick is not None:
                tick()
    except BaseException as primary:
        # Never blindly kill the sole reaper. Preserve the originating fault and
        # surface uncertain cleanup separately, including failure of output I/O.
        if proc.poll() is None:
            if until is None:
                until = time.monotonic()+grace
                try:
                    proc.terminate()
                except OSError as exc:
                    primary.add_note(f"watcher stop: {type(exc).__name__}")
            try:
                proc.communicate(timeout=max(0, until-time.monotonic()))
            except Exception as exc:
                primary.add_note(f"watcher drain: {type(exc).__name__}")
                for pipe in (proc.stdout, proc.stderr):
                    if pipe is not None:
                        with suppress(OSError):
                            pipe.close()
                try:
                    proc.wait(timeout=max(0, until-time.monotonic()))
                except (OSError, subprocess.TimeoutExpired):
                    raise unresolved("watcher release unresolved") from primary
        # Mounted callers independently adjudicate the dedicated report pipe.
        # Direct has only the watcher terminal and its stdout protocol.
        if unresolved is Unreleased and proc.returncode not in (0, 251, 252):
            raise Unreleased("direct watcher release unresolved") from primary
        raise
    finally:
        for pipe in (proc.stdout, proc.stderr):
            if pipe is not None:
                pipe.close()


class _Cancelled(InterruptedError):
    pass


class _Stalled(TimeoutError):
    pass


def _watch(owner):
    stopped = False
    def cancel(*args):
        nonlocal stopped
        stopped = True
    signal.signal(signal.SIGTERM,cancel)
    def lost():
        return stopped or os.getppid()!=owner
    subreaper()
    raw = _receive(*sys.argv[3:])
    marks, sample, stall, log, command = json.loads(raw.decode("ascii"))
    if (type(marks) is not list or any(type(s) is not str or not s for s in marks)
            or type(sample) is not str or type(stall) not in (int,float) or not math.isfinite(stall)
            or stall <= 0 or not Path(log).is_absolute() or type(command) is not list or not command
            or not Path(command[0]).is_absolute() or not all(type(s) is str and "\0" not in s for s in command)):
        raise ValueError("invalid direct configuration")
    if lost():
        raise _Cancelled
    marks = tuple(s.encode() for s in marks)
    sample = sample.encode()
    home, log = Path.cwd(), Path(log)
    cmd = [sys.executable, "-I", "-B", "-S", __file__, "exec", str(os.getpid()), *command]
    def check():
        if lost():
            raise _Cancelled
        if log.stat().st_size > 16*MIB or shutil.disk_usage(home).free < 128*MIB:
            raise RuntimeError("log or free disk guard")
    with log.open("xb") as stream, log.open("rb") as reader:
        check()
        proc = subprocess.Popen(cmd, stdin=subprocess.DEVNULL, stdout=stream,
                                stderr=subprocess.STDOUT,start_new_session=True)
        try:
            progress = time.monotonic()
            peak = 0
            seen = set()
            frame = b""
            while proc.poll() is None:
                check()
                with suppress(FileNotFoundError,ProcessLookupError):
                    status = Path(f"/proc/{proc.pid}/status").read_bytes()
                    if match := re.search(rb"VmHWM:\s+(\d+)",status):
                        peak = max(peak,int(match[1]))
                for line in reader:
                    if line.startswith(marks):
                        frame = line.strip()
                    elif not sample or sample not in line:
                        continue
                    key = (frame,line.rsplit(sample,1)[-1].strip() if sample else frame)
                    if key not in seen:
                        seen.add(key)
                        progress = time.monotonic()
                if time.monotonic()-progress>stall:
                    raise _Stalled
                with suppress(subprocess.TimeoutExpired):
                    proc.wait(.25)
        finally:
            finish(proc)
        check()
        return proc.returncode, peak


@dataclass(frozen=True)
class Direct:
    markers: tuple[str, ...] = ()
    sample: str = ""
    stall: float = 300

    def launch(self, command, home, log, stop=None, *, started=None, rejected=RuntimeError, pin=None):
        """One trusted local execution, bound to measured executable and its recheck.

        Only a worker's positive exit code, after a caller-declared startup marker
        and established custody, can become a domain rejection. No retry is implied.
        """
        if not command or (started is not None and (type(started) is not bytes or not started)):
            raise ValueError("explicit command and nonempty startup marker required")
        executable = resolve(command[0])
        before = file_digest(executable)
        if pin is not None and before != pin:
            raise RuntimeError("unapproved local executable")
        code,peak = self.run([str(executable),*command[1:]],home,log,stop)
        if file_digest(executable)!=before or resolve(command[0])!=executable:
            raise RuntimeError("local executable changed")
        if code:
            failure = RuntimeError
            if started and code>0:
                with log.open("rb") as stream:
                    if any(line.startswith(started) for line in stream):
                        failure = rejected
            raise failure(f"worker exit {code}, see {log.name}")
        return before,peak

    def run(self, command, home, log, stop=None):
        if (type(self.stall) not in (int,float) or not math.isfinite(self.stall) or self.stall <= 0
                or type(self.markers) is not tuple or any(type(s) is not str or not s for s in self.markers)
                or type(self.sample) is not str or not command or not Path(command[0]).is_absolute()
                or not all(type(s) is str and "\0" not in s for s in command)
                or not log.is_absolute() or log.resolve()!=log or not home.is_absolute() or home.resolve()!=home):
            raise ValueError("review explicit local outlines and positive bounds")
        if stop is not None and stop.is_set():
            raise InterruptedError("cancelled before dispatch")
        env = {"HOME":str(home),"TMPDIR":str(home),"PATH":"/usr/bin:/bin","LANG":"C.UTF-8",
               "OMP_NUM_THREADS":"2","OPENBLAS_NUM_THREADS":"1"}
        config = [self.markers, self.sample, self.stall, str(log), command]
        source, proof = _stage((json.dumps(config).encode(),), stop)
        with source:
            args = [sys.executable,"-I","-S","-B",__file__,"watch",str(os.getpid()),*proof]
            _before(stop)
            proc = subprocess.Popen(args, cwd=home,env=env,stdin=source,
                                    stdout=subprocess.PIPE,start_new_session=True)
            # Allow finish() its 3+5+5 seconds plus watcher teardown.
            raw, _, requested = _collect(proc, source, stop, 16, Unreleased)
        if proc.returncode == 252 and requested:
            raise InterruptedError("cancelled")
        if proc.returncode == 251:
            raise TimeoutError("progress stalled")
        if proc.returncode:
            raise Unreleased("direct worker supervision unresolved")
        if stop is not None and stop.is_set():
            raise InterruptedError("late cancellation")
        try:
            code, peak = json.loads(raw)
            if type(code) is not int or type(peak) is not int or peak < 0:
                raise ValueError()
        except (ValueError, TypeError) as exc:
            raise Unreleased("invalid direct watcher result") from exc
        return code, peak


if __name__ == "__main__":
    owner = int(sys.argv[2])
    if sys.argv[1]=="exec":
        _offline(owner)
        os.execv(sys.argv[3],sys.argv[3:])
    try:
        print(json.dumps(_watch(owner)))
    except _Cancelled:
        sys.exit(252)
    except _Stalled:
        sys.exit(251)

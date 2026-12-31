"""Optional mounted local rootless profile. Explicit targets and a dedicated watcher.
No provider policy, credentials, network endpoints or tool commands are built in.
"""
from contextlib import ExitStack
from dataclasses import dataclass, asdict
import hashlib
import json
import math
import os
from pathlib import Path
import pwd
import re
import secrets
import selectors
import signal
import stat
import subprocess
import sys
import tempfile
import textwrap
import time

MIB = 1 << 20
PIN = re.compile(r"sha256:[a-f0-9]{64}")


@dataclass(frozen=True)
class MountProfile:
    aliases: tuple[str,...]
    gb: int = 4
    pids: int = 128
    private: tuple[str,...] = ()
    sockets: tuple[tuple[str,str],...] = ()
    markers: tuple[str,...] = ()
    sample: str = ""
    path: str = "/usr/local/bin:/usr/bin:/bin"
    environment: tuple[str,...] = ()
    meter: bool = False

    def __post_init__(self):
        if (type(self.gb) is not int or not 1 <= self.gb <= 8
                or type(self.pids) is not int or not 1 <= self.pids <= 512
                or any(not re.fullmatch(r"/[a-zA-Z0-9_-]+(/[a-zA-Z0-9_.-]+)?",s)
                    or ".." in Path(s).parts or str(Path(s))!=s
                    or Path(s).parts[1] in {"proc","sys","dev","etc","run","tmp","out","work"}
                    for s in self.aliases)
                or len(self.aliases)!=len(set(self.aliases))
                or set(self.private) & set(dict(self.sockets))
                or (set(self.private) | set(dict(self.sockets))) - set(self.aliases)
                or any(not re.fullmatch("[a-zA-Z0-9_.-]+",v) for k,v in self.sockets)
                or any(not re.fullmatch("[A-Z_][A-Z_0-9]*=[a-zA-Z0-9./_-]+",v) for v in self.environment)
                or any(not v for v in self.markers)):
            raise ValueError("invalid reviewed mount profile")


class Unavailable(RuntimeError):
    """The rootless engine or the approved local image cannot be verified."""


class WorkerFailed(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__(f"Isolated worker exit {code}, removal verified")


class CustodyError(RuntimeError):
    """Do not retry work with an unresolved execution or cleanup."""


def _host(engine, xdg):
    uid = os.getuid()
    if not uid or os.geteuid() != uid or not os.access(engine, os.X_OK):
        raise Unavailable("local rootless Podman required")
    runtime = Path(xdg or f"/run/user/{uid}")
    if (not runtime.is_absolute() or runtime.resolve() != runtime or not runtime.is_dir()
            or runtime.stat().st_uid != uid or runtime.stat().st_mode & 0o077):
        raise Unavailable("private Podman XDG runtime directory required")
    env = dict(HOME=pwd.getpwuid(uid).pw_dir, PATH="/usr/local/bin:/usr/bin:/bin",
               XDG_RUNTIME_DIR=str(runtime), LC_ALL="C.UTF-8")
    if (runtime / "bus").is_socket():
        env["DBUS_SESSION_BUS_ADDRESS"] = "unix:path=" + str(runtime / "bus")
    return env


def _engine(engine, xdg, *args):
    # Only short, fixed engine metadata/cleanup requests have this bound.
    return subprocess.run([engine, "--remote=false", *args], cwd="/", env=_host(engine, xdg), timeout=30,
                          stdin=subprocess.DEVNULL, stdout=subprocess.PIPE, stderr=subprocess.DEVNULL)


def _resolve(engine, xdg, image):
    """Resolve one owner-selected local reference once, then dispatch only by ID."""
    if (not isinstance(image, str) or ":/" in image
            or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9.:/@_-]{0,255}", image)):
        raise ValueError("invalid local image")
    try:
        result = _engine(engine, xdg, "info", "--format", "json")
        result.check_returncode()
        info = json.loads(result.stdout)["host"]
        if info["security"]["rootless"] is not True or info["cgroupVersion"] != "v2":
            raise Unavailable("need rootless Podman and delegated cgroup v2")
        result = _engine(engine, xdg, "image", "inspect", image.removeprefix("sha256:") if PIN.fullmatch(image) else image)
        result.check_returncode()
        row, = json.loads(result.stdout)
        digest = "sha256:" + (row.get("Id") or row["ID"]).removeprefix("sha256:")
        if not PIN.fullmatch(digest) or (PIN.fullmatch(image) and digest != image):
            raise Unavailable("image identity mismatch")
        return digest
    except (OSError, subprocess.SubprocessError, IndexError, KeyError, AttributeError, ValueError, TypeError):
        raise Unavailable("cannot inspect local Podman or approved image") from None


def _mount_id(path):
    fd = os.open(path,os.O_PATH | os.O_NOFOLLOW)
    try:
        info = Path(f"/proc/self/fdinfo/{fd}").read_text()
        entry, = [x for x in info.splitlines() if x.startswith("mnt_id:")]
        return entry
    finally:
        os.close(fd)


def _mount(profile, target, source):
    p = Path(source)
    if (target not in profile.aliases or not p.is_absolute() or p.resolve(strict=True) != p
            or not str(p).isprintable() or any(c in str(p) for c in ":,") or p.stat().st_uid != os.getuid()):
        raise ValueError("unexpected Podman mount")
    if target in profile.private:
        if not p.is_file() or p.stat().st_nlink != 1 or p.stat().st_mode & 0o077:
            raise ValueError("private input file required")
    elif not p.is_dir() or p == Path("/"):
        raise ValueError("expected private staging directory")
    elif target in dict(profile.sockets):
        sock, = p.iterdir()
        if sock.name != dict(profile.sockets)[target] or sock.is_symlink() or not sock.is_socket() or sock.stat().st_uid != os.getuid():
            raise ValueError("expected one owned broker socket")
    else:
        remaining, count = 512*MIB, 4096
        root = _mount_id(p)
        for entry in p.rglob("*"):
            st = entry.lstat()
            count -= 1
            if stat.S_ISREG(st.st_mode):
                remaining -= st.st_size
            if (count < 0 or remaining < 0 or len(entry.relative_to(p).parts)>32
                    or not (stat.S_ISDIR(st.st_mode) or stat.S_ISREG(st.st_mode) and st.st_nlink==1)
                    or _mount_id(entry) != root):
                raise ValueError("unsupported staged data")

    # Never chown or relabel owner data. An incompatible host policy must block.
    return f"{p}:{target}:ro,nodev,nosuid,noexec,rprivate"


# Check the effective namespace inside the image before dispatching any editable code.
_PREFLIGHT = r"""
import json, os, sys
from pathlib import Path
targets, mb, pids = json.loads(sys.argv[1])[:3]
targets = set(targets)
def need(ok):
    if not ok: raise SystemExit(119)
flags = dict(line.split(':',1) for line in Path('/proc/self/status').read_text().splitlines())
need(os.getuid() != 0 and int(flags['CapEff'], 16) == 0 and int(flags['NoNewPrivs']) == 1)
cgroup = Path('/sys/fs/cgroup')
def cap(filename, ceiling):
    value = (cgroup / filename).read_text().strip()
    need(value.isdigit() and int(value) <= ceiling)
cap('memory.max', mb << 20)
cap('memory.swap.max', 0)
cap('pids.max', pids)
quota, period = (cgroup / 'cpu.max').read_text().split()
need(quota.isdigit() and 0 < int(quota) <= 2 * int(period))
mounts = {}
for line in Path('/proc/self/mountinfo').read_text().splitlines():
    fields = line.split()
    dst = fields[4]
    if dst in targets or dst in ('/', '/work','/tmp','/out'):
        need(dst not in mounts)
    elif dst not in ('/run/.containerenv', '/etc/hosts', '/etc/hostname', '/etc/resolv.conf',
                     '/etc/passwd', '/etc/group', '/etc/mtab', '/run', '/var/tmp',
                     '/dev', '/proc', '/sys') and not dst.startswith(('/dev/', '/proc/', '/sys/')):
        need(False)
    mounts[dst] = (set(fields[5].split(',')), line.split(' - ',1)[1].split()[0])
for dst in targets | {'/'}:
    need('ro' in mounts[dst][0])
for dst in ('/tmp','/work','/out'):
    need(mounts[dst][1] == 'tmpfs' and {'rw','nosuid','nodev'} <= mounts[dst][0])
    need(os.access(dst, os.W_OK))
need(set(os.listdir('/sys/class/net')) <= {'lo'})
need(not any(Path(x).exists() for x in ('/run/podman/podman.sock','/var/run/docker.sock','/run/secrets')))
"""
# The public command preview remains directly executable. Mounted.run
# additionally binds the launch to the watcher and requires a handoff.
MOUNT_CHECK = "try:\n" + textwrap.indent(_PREFLIGHT + "os.execvp(sys.argv[2],sys.argv[2:])\n","    ") + """
except Exception:
    raise SystemExit(119)
"""


# PID 1 keeps the two control ends private. The exec error pipe inside
# Popen distinguishes pre-exec errors from a program returning the same
# integer. No user byte is visible on the control stream unframed.
_GUEST = r"""
import os, sys, json, struct, ctypes, subprocess, selectors
def send(fd, data):
    while data:
        n = os.write(fd, data)
        if not n:
            raise OSError("short transfer")
        data = data[n:]
attempt = json.loads(sys.argv[1])[3].encode("ascii")
prefix = b"RW_START " + attempt
try:
""" + textwrap.indent(_PREFLIGHT, "    ") + r"""
    # Even a same-uid guest may not reopen the relay's control descriptor.
    need(ctypes.CDLL(None).prctl(4, 0, 0, 0, 0) == 0)
    worker = subprocess.Popen(sys.argv[2:], close_fds=True, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
except (Exception, SystemExit):
    send(2, prefix + b" wrapper\n")
    os._exit(119)
send(2, prefix + b" exec\n")
sel = selectors.DefaultSelector()
sel.register(worker.stdout, selectors.EVENT_READ, 1)
sel.register(worker.stderr, selectors.EVENT_READ, 2)
sizes = [0, 0, 0]
while sel.get_map():
    for key, _ in sel.select():
        chunk = os.read(key.fd, 65536)
        if not chunk:
            sel.unregister(key.fd)
            continue
        sizes[key.data] += len(chunk)
        if key.data == 2:
            chunk = struct.pack("!I",len(chunk)) + chunk
        send(key.data,chunk)
code = worker.wait()
send(2, b"\0"*4 + b"RW_END %s %d %d %d\n" % (attempt,code,sizes[1],sizes[2]))
os._exit(code if code>=0 else 128-code)
"""


def _command(engine, profile, job, name, hooks):
    image, role, argv, mounts, cwd = (job[k] for k in ("image", "role", "argv", "mounts", "cwd"))
    if (not PIN.fullmatch(image) or not role or type(argv) not in (list,tuple) or not argv or not argv[0]
            or not all(type(arg) is str and "\0" not in arg for arg in argv)
            or cwd not in {"/work","/tmp","/out", *mounts}):
        raise ValueError("invalid isolated launch")
    gb, pids = profile.gb,profile.pids
    command = [engine, "--remote=false", "--hooks-dir", str(hooks), "run", "--rm", "-i",
               "--name", name, "--pull=never", "--image-volume=ignore", "--network=none",
               "--http-proxy=false", "--read-only", "--cap-drop=ALL", "--security-opt=no-new-privileges",
               "--userns=keep-id", "--user", f"{os.getuid()}:{os.getgid()}", "--pid=private",
               "--ipc=private", "--uts=private", "--cgroupns=private", "--log-driver=none",
               "--cpus=2", f"--pids-limit={pids}", f"--memory={gb}g", "--cgroup-conf=memory.swap.max=0",
               "--ulimit=core=0:0", "--unsetenv-all", "--env=HOME=/tmp", "--env=LANG=C.UTF-8",
               "--env=PATH="+profile.path, *("--env="+v for v in profile.environment),
               "--env=PYTHONDONTWRITEBYTECODE=1",
               "--env=OMP_NUM_THREADS=2", "--env=OPENBLAS_NUM_THREADS=1", "--env=XDG_CACHE_HOME=/tmp",
               "--tmpfs=/tmp:rw,nosuid,nodev,noexec,size=512m,mode=1777",
               "--tmpfs=/work:rw,nosuid,nodev,noexec,size=256m,mode=1777",
               "--tmpfs=/out:rw,nosuid,nodev,noexec,size=256m,mode=1777"]
    for target, src in sorted(mounts.items()):
        command += ["--volume", _mount(profile, target, src)]
    # A bare full ID is unambiguous to local Podman. Keep the sha256 prefix on receipts.
    return command + ["--workdir", cwd, "--entrypoint=python3", image.removeprefix("sha256:"),
                      "-I", "-S", "-B", "-c", MOUNT_CHECK,
                      json.dumps([sorted(mounts), gb*1024, pids]), *argv]


_HINTS = {
    "permission": (b"permission denied", b"operation not permitted"),
    "resource": (b"out of memory", b"no space", b"limit exceeded"),
    "unsupported": (b"unknown flag", b"not supported"),
    "missing": (b"not found", b"no such file"),
    "runtime": (b"runtime error", b"oci runtime"),
}


def _hint(raw):
    # Only vocabulary from this table may cross the diagnostic channel. Even
    # an exact engine phrase on the shared worker stream is an untrusted hint.
    sample = raw[:8192].lower()
    return next((kind for kind, words in _HINTS.items() if any(w in sample for w in words)),
                "other" if raw else "none")


def _control(engine, xdg, record, key, *args, drain=None):
    """Run one bounded control. During a stop, service both attached pipes too.

    Waiting for Podman before reading the attached output can deadlock the
    monitor. Continue accounting and bounding both pipes throughout control.
    """
    record["stage"] = key
    deadline = time.monotonic() + 30
    with selectors.DefaultSelector() as sel:
        if drain is not None:
            for item in drain[0].get_map().values():
                sel.register(item.fileobj, selectors.EVENT_READ)
        cli = subprocess.Popen([engine, "--remote=false", *args], cwd="/", env=_host(engine,xdg),
                               stdin=subprocess.DEVNULL, stdout=subprocess.DEVNULL, stderr=subprocess.PIPE)
        log = bytearray()
        try:
            sel.register(cli.stderr, selectors.EVENT_READ)
            eof = False
            while not eof or cli.poll() is None:
                left = deadline - time.monotonic()
                if left <= 0:
                    raise CustodyError("engine metadata timeout")
                for item, _ in sel.select(min(left, .02) if eof else left):
                    chunk = os.read(item.fd, 65536)
                    if not chunk:
                        sel.unregister(item.fileobj)
                        if item.fileobj is cli.stderr:
                            eof = True
                        else:
                            drain[0].unregister(item.fileobj)
                    elif item.fileobj is cli.stderr:
                        if len(log) + len(chunk) > 8*MIB:
                            raise CustodyError("engine metadata limit")
                        log.extend(chunk)
                    else:
                        drain[1].read(item.fileobj,chunk)
            record[key] = cli.returncode
            return cli.returncode
        finally:
            if cli.poll() is None:
                cli.kill()
                cli.wait(5)
            cli.stderr.close()
            if key in ("before","image_check"):
                # A preflight descendant cannot become an eligible monitor
                # by appearing in a later run's record.
                supervise["finish"](cli)
            if log and cli.returncode != (0 if key in ("cleanup","kill","image_check") else 1):
                record["hint"] = _hint(log)


def _cleanup(engine, xdg, name, record):
    # Always try the independent absence check, including after rm failure.
    try:
        code = _control(engine, xdg, record, "cleanup", "rm", "--force", "--ignore", "--time=2", name)
    finally:
        absent = _control(engine, xdg, record, "absence", "container", "exists", name)
        if record["cleanup"] is None:
            record["stage"] = "cleanup"
    if code or absent != 1:
        record["stage"] = "cleanup" if code else "absence"
        raise CustodyError("Podman removal unconfirmed")


def _identity(path, bound):
    """Read one single-link provider record in the fresh private run directory."""
    try:
        initial = path.lstat()
    except FileNotFoundError:
        return None
    if not stat.S_ISREG(initial.st_mode):
        raise CustodyError("invalid provider identity file")
    if initial.st_size == 0:
        return b"", initial
    fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK | os.O_CLOEXEC)
    try:
        meta = os.fstat(fd)
        if (not os.path.samestat(initial, meta) or not stat.S_ISREG(meta.st_mode)
                or initial.st_ctime_ns != meta.st_ctime_ns or meta.st_uid != os.getuid()
                or meta.st_nlink != 1 or meta.st_size > bound):
            raise CustodyError("invalid provider identity file")
        data = os.read(fd, bound+1)
        again = path.lstat()
        if (len(data) != meta.st_size or not os.path.samestat(meta, again)
                or meta.st_ctime_ns != again.st_ctime_ns or again.st_nlink != 1):
            raise CustodyError("provider identity changed")
        return data, again
    finally:
        os.close(fd)


class _Binding:
    """Provider files live in a fresh private directory, never in a worker mount.

    Record both identities as they become available. A provider can retire
    files before the client drains, but cannot replace them or redirect
    control. Only a running, positively bound subject can earn a stop.
    """
    def __init__(self, path, proc, record):
        self.paths = (path, path.with_name("monitor"))
        self.proc, self.record = proc, record
        self.files = {}
        self.retired = set()
        self.cid = self.monitor = self.fd = None
        self.bad = False

    def refresh(self, *, final=False):
        if self.bad:
            raise CustodyError("provider binding invalid")
        try:
            for path, limit in zip(self.paths, (65,11)):
                try:
                    entry = _identity(path,limit)
                except FileNotFoundError:
                    # Unlinked during provider teardown. A prior binding
                    # remains necessary, just as on an absent first stat.
                    entry = None
                if entry is None:
                    if path in self.files:
                        self.retired.add(path)
                    continue
                raw, st = entry
                if not raw and not final and path not in self.files:
                    continue   # an empty unpublished record is not an identity
                stamp = (st.st_dev, st.st_ino, st.st_ctime_ns, raw)
                if path in self.retired or self.files.setdefault(path,stamp)!=stamp:
                    raise CustodyError("provider identity replaced")
                if path==self.paths[0]:
                    if not re.fullmatch(rb"[a-f0-9]{64}\n?",raw):
                        raise CustodyError("invalid container identity")
                    self.cid = raw[:64].decode("ascii")
                    self.record["cid_sha256"] = hashlib.sha256(raw[:64]).hexdigest()
                elif self.monitor is None:
                    if not re.fullmatch(rb"[1-9][0-9]{0,9}\n?",raw):
                        raise CustodyError("invalid monitor record")
                    pid = int(raw)
                    if pid<=1 or pid>2147483647 or pid in (os.getpid(),self.proc.pid):
                        raise CustodyError("invalid monitor identity")
                    self.fd = os.pidfd_open(pid)
                    self.monitor = pid
        except (CustodyError, OSError) as exc:
            self.bad = True
            raise CustodyError("provider identity unavailable") from exc

    def live(self):
        if self.fd is None:
            return False
        import select
        poll=select.poll()
        poll.register(self.fd,select.POLLIN)
        return not poll.poll(0)

    def attached(self):
        # The selected rootless profile keeps the guest init directly below
        # its own monitor. A living monitor alone (e.g. drain/teardown) does
        # not establish that the guest is live. Never signal by these PIDs.
        if not self.live():
            return False
        try:
            meta = Path(f"/proc/{self.monitor}/stat").read_bytes().rsplit(b")",1)[1].split()
            if int(meta[1]) not in (os.getpid(),self.proc.pid):
                return False
            try:
                pids = set()
                for task in Path(f"/proc/{self.monitor}/task").iterdir():
                    pids.update((task/"children").read_text().split())
            except FileNotFoundError:
                # Linux may omit CONFIG_CHECKPOINT_RESTORE. PPid from
                # procfs is the same relationship, not a numeric heuristic.
                pids = {p for p in os.listdir("/proc") if p.isdecimal()}
            children = 0
            for pid in pids:
                try:
                    stat = Path(f"/proc/{pid}/stat").read_bytes()
                    state, parent, *_ = stat.rsplit(b")",1)[1].split()
                    if int(parent)==self.monitor and state not in (b"Z",b"X",b"x"):
                        children += 1
                except OSError:
                    continue
            return children==1 and self.live()
        except (OSError, ValueError, IndexError):
            return False

    def close(self):
        if self.fd is not None:
            os.close(self.fd)

    def adopted(self):
        if self.monitor is None:
            return None
        # Match the held descriptor to an actual adopted child. The PID
        # remains reserved until _finish performs the one consuming wait.
        try:
            os.waitid(os.P_PIDFD,self.fd,os.WEXITED|os.WNOHANG|os.WNOWAIT|0x40000000)
        except ChildProcessError:
            raise CustodyError("monitor is not an owned child") from None
        return self.monitor


def _finish(proc, record, monitor):
    """Collect actual wait statuses. A valid release can accompany a failed operation."""
    record["stage"] = "processes"
    try:
        if proc.returncode is not None:
            while True:
                try:
                    pid, status = os.waitpid(-1, os.WNOHANG | 0x40000000)
                except ChildProcessError:
                    break
                if not pid:
                    raise CustodyError("live engine descendant")
                record["helpers"] += 1
                code = os.waitstatus_to_exitcode(status)
                if pid == monitor:
                    record.update(monitor=pid, monitor_status=code)
                if pid != monitor or not os.WIFEXITED(status) or code != proc.returncode:
                    record["helpers_bad"] += 1
                    record.setdefault("first_bad", code)
    finally:
        # A living descendant remains adverse even if forced cleanup works.
        supervise["finish"](proc)
        record["processes"] = True
    if record["helpers_bad"]:
        raise CustodyError("engine descendant outcome unresolved")
    if monitor is not None and record["monitor"] != monitor:
        raise CustodyError("monitor wait missing")


class _Streams:
    """Bound the two original worker streams, including bytes seen during control.

    The terminal receipt and reported lengths are independent of the worker
    payload. Even a worker that writes protocol-shaped strings cannot create
    the trusted start, end or wait observation.
    """
    def __init__(self, job, profile, proc, record, meter):
        self.record, self.proc, self.meter = record, proc, meter
        self.limit = job["limit"]
        self.stdout, self.stderr = bytearray(),bytearray()
        self.pending = bytearray()
        self.end = None
        self.seen, self.frame, self.partial = set(), b"", b""
        self.markers = tuple(s.encode() for s in profile.markers)
        self.sample = profile.sample.encode()
        self.progress = time.monotonic()
        self.attempt = record["attempt"].encode()

    def advance(self):
        self.progress = time.monotonic()
        if self.meter>=0:
            os.eventfd_write(self.meter,1)

    def log(self,chunk):
        r=self.record
        r["stderr_bytes"] += len(chunk)
        if r["stderr_bytes"]>8*MIB:
            r["breach"] = True
            return
        self.stderr.extend(chunk)
        if r["requested"] is not None:
            return
        lines=(self.partial+chunk).split(b"\n")
        self.partial=lines.pop()[-2048:]
        for line in lines:
            if line.startswith(self.markers):
                self.frame=hashlib.sha256(line).digest()
                milestone=self.frame
            elif self.sample and self.sample in line:
                milestone=self.frame+line.rsplit(self.sample,1)[1][:40]
            else:
                continue
            if milestone not in self.seen:
                self.seen.add(milestone)
                self.advance()

    def read(self,pipe,chunk):
        r=self.record
        if pipe is self.proc.stdout:
            total=r["stdout_bytes"]+len(chunk)
            if total>self.limit:
                r["breach"]=True
            else:
                self.stdout.extend(chunk)
                if r["requested"] is None and r["stdout_bytes"]//MIB!=total//MIB:
                    self.advance()
            r["stdout_bytes"]=total
            return
        self.pending.extend(chunk)
        while self.pending:
            if self.end is not None or r["origin"]=="wrapper":
                raise CustodyError("unexpected guest control tail")
            if r["origin"]=="unknown":
                split=self.pending.find(b"\n")
                if split<0 and len(self.pending)<64:
                    return
                prefix=b"RW_START "+self.attempt+b" "
                if split<0 or self.pending[:split] not in (prefix+b"exec",prefix+b"wrapper"):
                    raise CustodyError("unknown guest origin")
                r["origin"]="worker" if self.pending[:split]==prefix+b"exec" else "wrapper"
                del self.pending[:split+1]
                continue
            if len(self.pending)<4:
                return
            length=int.from_bytes(self.pending[:4],"big")
            if length>65536:
                raise CustodyError("invalid guest frame")
            if length:
                if len(self.pending)<4+length:
                    return
                self.log(bytes(self.pending[4:4+length]))
                del self.pending[:4+length]
            else:
                if len(self.pending)<128 and not self.pending.endswith(b"\n"):
                    return
                end=re.fullmatch(rb"RW_END "+self.attempt+rb" (-?[0-9]{1,3}) ([0-9]{1,19}) ([0-9]{1,19})\n",
                                 self.pending[4:])
                if not end:
                    raise CustodyError("invalid terminal frame")
                self.end=tuple(map(int,end.groups()))
                r["worker_status"]=self.end[0]
                self.pending.clear()

    def settle(self):
        r=self.record
        status,request=r["status"],r["requested"]
        stage="stream"
        if "signalled_client" in r:
            if r["origin"]!="unknown" or self.end or self.pending or r["stdout_bytes"]:
                raise CustodyError("uncertain direct stop")
            # This proves only a pre-ID client interruption. It never
            # establishes that work was not performed.
            r["delivery"]="withheld"
        elif r["origin"]=="wrapper":
            if self.pending or status!=119 or r["stdout_bytes"] or r["helpers_bad"]:
                raise CustodyError("uncertain wrapper exit")
            r.update(stage="client",terminal="prestart",delivery="withheld")
            raise Unavailable("isolated preflight or worker exec failed")
        elif r["origin"]!="worker":
            raise CustodyError("worker handoff unconfirmed")
        elif self.end is not None:
            code,out,err=self.end
            if not 0<=code<=255 or code!=status or self.pending:
                raise CustodyError("worker wait disagrees")
            r["terminal"]="natural"
            if (out,err)!=(r["stdout_bytes"],r["stderr_bytes"]):
                raise CustodyError("incomplete worker result")
            if not r["breach"]:
                r["delivery"]="complete"
                return status,self.stdout,self.stderr
            request="bounds"
        elif (request and not self.pending and r["active"] and r.get("kill")==0 and status==137
              and r["monitor_status"]==137 and not r["helpers_bad"]):
            # A normally ended wrapper *must* provide the framed wait.
            # The designated provider accepted an action on the still live,
            # positively bound operation. The guest relay was interrupted.
            r.update(terminal="stopped",delivery="withheld")
            if r["breach"]:
                # Intent remains observable, but never masks a real resource
                # failure seen while draining the controlled operation.
                request="bounds"
        else:
            raise CustodyError("unresolved stop, worker or output")
        r["stage"]=stage
        if request=="stall":
            raise TimeoutError("no worker progress")
        if request=="bounds":
            raise OverflowError("worker stream exceeded limit")
        raise _Cancelled("worker cancelled")


def _release(engine, xdg, name, proc, bound, record):
    """The final release proof never depends on an interruption or its outcome."""
    monitor = None
    record["stage"] = "processes"
    try:
        bound.refresh(final=True)
        monitor = bound.adopted()
        if "signalled_client" in record:
            if bound.cid or monitor or proc.returncode != -signal.SIGTERM:
                raise CustodyError("uncertain client stop")
        elif not monitor or not bound.cid or proc.returncode is None or proc.returncode < 0:
            raise CustodyError("uncorroborated provider outcome")
    finally:
        bound.close()
        try:
            _cleanup(engine, xdg, name, record)
        finally:
            prior = record["stage"]
            _finish(proc, record, monitor)
            if prior in ("cleanup", "absence") and (record["cleanup"] != 0 or record["absence"] != 1):
                record["stage"] = prior


class _Cancelled(InterruptedError):
    """Explicit watcher decision. An OS interruption is not a cancellation."""


def _interrupt(engine, xdg, proc, bound, record, sel, streams):
    # Only a pinned direct child may be signalled before any provider record.
    # If an identity turns up later, that interruption remains unresolved.
    record["stage"] = "kill"
    try:
        bound.refresh()
        if (not bound.files and record["origin"]=="unknown" and record["requested"]=="cancelled"
                and not any(os.path.lexists(p) for p in bound.paths)):
            fd = os.pidfd_open(proc.pid)
            try:
                signal.pidfd_send_signal(fd, signal.SIGTERM)
                record["signalled_client"] = True
            finally:
                os.close(fd)
            return
        if not bound.cid or bound.retired or not bound.attached():
            return
        if "kill" in record:
            record["initial_kill"] = record["kill"]
        record["active"] = record["origin"]=="worker"
        record["kill"] = None
        _control(engine, xdg, record, "kill", "kill", "--signal=KILL", bound.cid, drain=(sel,streams))
    except (OSError, subprocess.SubprocessError) as exc:
        raise CustodyError("worker control unavailable") from exc


def _observe(engine, xdg, proc, bound, record, sel, streams, stopped, job):
    """Order refers to observations, not inferred times of events in other processes.

    During startup a provider may decline its first action. Permit a second
    control of the *same* subject after corroborated handoff, never a relaunch.
    Keep draining through every control window and through provider teardown.
    """
    deadline = startup = None
    while sel.get_map() or proc.poll() is None:
        now = time.monotonic()
        try:
            bound.refresh()
        except CustodyError:
            # Do not act on an untrusted binding. Still collect natural
            # terminal and cleanup facts; final release will reject it.
            pass
        ended = proc.poll() is not None
        if record["requested"] is None:
            reason = ("bounds" if record["breach"] else
                      "stall" if not ended and now-streams.progress>job["stall"] else
                      "cancelled" if stopped() else None)
            if reason:
                known = streams.end is not None or record["origin"]=="wrapper"
                record.update(requested=reason, order="terminal-first" if known else "request-first")
                deadline = now + 30
                if not ended and not known:
                    startup = now + 5
        if ended or streams.end is not None or record["origin"]=="wrapper":
            startup = None
            if deadline is None:
                deadline = now + 30
        if startup is not None:
            if not bound.bad and ("kill" not in record or record["kill"]==125 and
                                  record["origin"]=="worker" and record["initial_kill"] is None):
                initial = record["origin"]=="unknown"
                _interrupt(engine, xdg, proc, bound, record, sel, streams)
                if "signalled_client" in record:
                    startup, deadline = None, time.monotonic()+3
                elif "kill" in record:
                    if not (initial and record["kill"]==125):
                        startup = None
                    deadline = time.monotonic()+30
            if startup is not None and now>=startup:
                startup = None
        if deadline is not None and now>deadline:
            raise CustodyError("attached client or stream did not finish")
        for key, _ in sel.select(.01 if startup or not (bound.cid and bound.monitor) else .1):
            chunk = os.read(key.fd, 65536)
            if not chunk:
                sel.unregister(key.fileobj)
            else:
                streams.read(key.fileobj,chunk)
    if record["requested"] is None and (record["breach"] or stopped()):
        record.update(requested="bounds" if record["breach"] else "cancelled",
                      order="terminal-first" if streams.end is not None else "unresolved")


def _capture(engine, xdg, profile, cmd, data, stopped, job, meter, name, record, cidfile):
    def check():
        if stopped():
            record.update(requested="cancelled",order="unresolved")
            raise _Cancelled()
    with tempfile.TemporaryFile() as source, selectors.DefaultSelector() as sel:
        supervise["_fill"](source, (data,), check)
        env = _host(engine, xdg)
        check()
        record["stage"] = "launch"
        try:
            proc = subprocess.Popen(cmd, cwd="/", env=env, start_new_session=True,
                                    stdin=source, stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        except OSError:
            try:
                _cleanup(engine, xdg, name, record)
            except Exception as exc:
                raise CustodyError("release check failed") from exc
            record["stage"] = "launch"
            raise
        bound = _Binding(cidfile, proc, record)
        streams = _Streams(job,profile,proc,record,meter)
        try:
            record["stage"] = "stream"
            sel.register(proc.stdout, selectors.EVENT_READ)
            sel.register(proc.stderr, selectors.EVENT_READ)
            _observe(engine,xdg,proc,bound,record,sel,streams,stopped,job)
        finally:
            stage = record["stage"]
            if record["hint"] == "none":
                record["hint"] = _hint(streams.stderr)
            try:
                # Escalation is for cleanup, never proof of effective interruption.
                record["stage"] = "client"
                try:
                    if proc.poll() is None:
                        proc.terminate()
                        try:
                            proc.wait(3)
                        except subprocess.TimeoutExpired:
                            proc.kill()
                            proc.wait(5)
                finally:
                    record["status"] = proc.returncode
                    proc.stdout.close()
                    proc.stderr.close()
                    _release(engine, xdg, name, proc, bound, record)
            except Exception as exc:
                raise CustodyError("release check failed") from exc
            record["stage"] = stage
        return streams.settle()


def _watch(owner, meter, record):
    global supervise
    import runpy
    cancelled = False
    def cancel(*_):
        nonlocal cancelled
        cancelled = True
    signal.signal(signal.SIGTERM, cancel)
    def stopped():
        return cancelled or os.getppid() != owner
    supervise = runpy.run_path(str(Path(__file__).with_name("supervision.py")))
    supervise["subreaper"]()
    record["stage"] = "request"
    frame = supervise["_receive"](*sys.argv[5:])
    split = frame.index(b"\n")
    job = json.loads(frame[:split].decode("ascii"))
    data = memoryview(frame)[split+1:]
    if (job.keys() != {"engine","prefix","profile","image","role","argv","mounts","cwd","stall","limit"}
            or not Path(job["engine"]).is_absolute() or not re.fullmatch("[a-zA-Z0-9_-]+",job["prefix"])
            or type(job["role"]) is not str or type(job["mounts"]) is not dict
            or type(job["stall"]) not in (int,float) or not math.isfinite(job["stall"]) or job["stall"] <= 0
            or type(job["limit"]) is not int or not 0 < job["limit"] <= 230*MIB or len(data) > 16*MIB):
        raise ValueError("invalid mounted request")
    if stopped():
        record.update(requested="cancelled",order="unresolved")
        raise _Cancelled()
    engine, xdg = job["engine"],os.environ["XDG_RUNTIME_DIR"]
    profile = MountProfile(**job["profile"])
    name = job["prefix"] + "-" + record["attempt"]
    with tempfile.TemporaryDirectory() as directory:
        record["stage"] = "command"
        hooks = Path(directory) / "hooks"
        hooks.mkdir(mode=0o700)
        cidfile = Path(directory) / "cid"
        cmd = _command(engine,profile,job, name, hooks)
        pos = cmd.index("-c")
        cmd[pos+1] = _GUEST
        cmd[pos+2] = json.dumps([*json.loads(cmd[pos+2]),record["attempt"]])
        cmd[cmd.index("--name"):cmd.index("--name")] = [
            "--cidfile", str(cidfile), "--conmon-pidfile", str(cidfile.with_name("monitor"))]
        if stopped():
            record.update(requested="cancelled",order="unresolved")
            raise _Cancelled()
        if _control(engine, xdg, record, "before", "container", "exists", name) != 1:
            raise CustodyError()
        if stopped():
            record.update(requested="cancelled",order="unresolved")
            raise _Cancelled()
        # Only a positive observation that prevents launch can prove a
        # provider refusal here. No later image snapshot can classify 125.
        result = _control(engine,xdg,record,"image_check","image","exists",job["image"].removeprefix("sha256:"))
        if result==1:
            record.update(stage="image",origin="provider",terminal="prestart",delivery="withheld")
            raise Unavailable("pinned local image absent")
        if result!=0:
            raise CustodyError("uncertain image observation")
        if stopped():
            record.update(requested="cancelled",order="unresolved")
            raise _Cancelled()
        code, out, log = _capture(engine,xdg,profile,cmd,data,stopped,job,meter,name,record,cidfile)
    if code:
        record.update(stage="client", reason="nonzero")
        sys.stdout.buffer.write(str(code).encode())
        return 1
    record.update(stage="complete", reason="ok")
    sys.stdout.buffer.write(out)
    sys.stderr.buffer.write(log)
    return 0


def _record(attempt):
    return dict(version=3, monitor=None, monitor_status=None,
                cid_sha256=None, origin="unknown", terminal="unknown", delivery="invalid",
                requested=None, order="none", breach=False, image_check=None, worker_status=None,
                stdout_bytes=0, stderr_bytes=0, active=False, initial_kill=None,
                attempt=attempt, stage="setup", reason="failure", exception=None, hint="none", status=None,
                before=None, cleanup=None, absence=None, processes=False, helpers=0, helpers_bad=0)


def _wire(row):
    return json.dumps(row, sort_keys=True, separators=(",", ":")).encode("ascii")


_EXCEPTIONS = {"CustodyError", "Unreleased", "InterruptedError", "TimeoutError", "OverflowError",
               "Unavailable", "OSError", "PermissionError", "FileNotFoundError", "TimeoutExpired",
               "ValueError", "TypeError", "RuntimeError", "KeyError", "ProcessLookupError", "Other"}


def _report(raw, code, attempt, image, role):
    """Validate one atomic watcher frame. No log text is a lifecycle fact."""
    release = False
    prestart = False
    try:
        r = json.loads(raw)
        if type(r) is not dict or type(code) is not int or code not in (0,1,250,251,252,253,254):
            raise ValueError()
        keys = set(_record(attempt))
        direct = "signalled_client" in r
        action = "kill" in r
        if direct:
            keys.add("signalled_client")
            if action or r["signalled_client"] is not True or code not in (252,254):
                raise ValueError()
        if action:
            keys.add("kill")
        if r.get("helpers_bad"):
            keys.add("first_bad")
            if r.get("first_bad") is None:
                raise ValueError()
        statuses=("before","status","cleanup","absence","monitor_status","worker_status",
                  "image_check","first_bad","kill","initial_kill")
        good = (r.keys()==keys and r["attempt"]==attempt and raw==_wire(r)
                and type(r["version"]) is int and r["version"]==3
                and r["stage"] in ("setup","request","command","before","launch","stream","image_check",
                                   "client","cleanup","absence","processes","complete","kill","image")
                and r["reason"] in ("ok","nonzero","failure","cancelled","stall","bounds","unavailable")
                and r["exception"] in {*_EXCEPTIONS,None}
                and r["hint"] in {*_HINTS,"none","other"}
                and r["origin"] in ("worker","wrapper","provider","unknown")
                and r["terminal"] in ("natural","stopped","prestart","unknown")
                and r["delivery"] in ("complete","withheld","invalid")
                and r["requested"] in (None,"cancelled","stall","bounds")
                and r["order"] in ("none","terminal-first","request-first","unresolved")
                and (r["requested"] is None)==(r["order"]=="none")
                and all(r.get(k) is None or type(r[k]) is int and -127<=r[k]<=255 for k in statuses)
                and all(type(r[k]) is bool for k in ("processes","active","breach"))
                and all(type(r[k]) is int and 0<=r[k]<=2**63-1
                        for k in ("helpers","helpers_bad","stdout_bytes","stderr_bytes"))
                and (r["cid_sha256"] is None or re.fullmatch("[a-f0-9]{64}",r["cid_sha256"])))
        if not good:
            raise ValueError()
        pid, monitor, status = r["monitor"],r["monitor_status"],r["status"]
        if pid is None:
            if monitor is not None:
                raise ValueError()
        elif (type(pid) is not int or not 1 < pid <= 2147483647 or monitor is None or not r["helpers"]):
            raise ValueError()
        match = monitor is not None and monitor >= 0 and monitor == status
        if (r["helpers_bad"] != r["helpers"] - int(match)
                or pid is not None and r["helpers"] == 1 and not match and r.get("first_bad") != monitor):
            raise ValueError()
        if r["stage"] in ("setup","request","command","before","image","image_check","launch"):
            if (direct or action or r["cid_sha256"] or r["processes"] or status is not None or r["helpers"]
                    or r["stage"] != "launch" and (r["cleanup"] is not None or r["absence"] is not None)):
                raise ValueError()
        elif r["before"] != 1 or (r["processes"] and status is None):
            raise ValueError()
        release = (r["processes"] and status is not None and r["cleanup"] == 0
                   and r["absence"] == r["before"] == 1 and
                   (not direct and pid is not None and r["cid_sha256"] is not None or
                    direct and status==-15 and pid is None and not r["cid_sha256"] and not r["helpers"]
                    and r["origin"]=="unknown"))
        ended = (release and match and not r["helpers_bad"] and r["cid_sha256"] is not None
                 and r["image_check"]==0)
        natural = (ended and r["origin"]=="worker" and r["terminal"]=="natural"
                   and status==r["worker_status"])
        complete = (natural and r["delivery"]=="complete" and not r["breach"]
                    and r["stdout_bytes"]<=230*MIB and r["stderr_bytes"]<=8*MIB)
        if code!=254:
            if (action and (r["cid_sha256"] is None or r["order"]!="request-first" or r["kill"] is None)
                    or r["active"] and (not action or r["origin"]!="worker")
                    or r["initial_kill"] is not None and (not r["active"] or r["initial_kill"]!=125)
                    or r["requested"]=="bounds" and not r["breach"]):
                raise ValueError()
        if code in (0,1) and not (r["exception"] is None and complete and
                ((code==0 and status==0 and r["reason"]=="ok" and r["stage"]=="complete") or
                 (code==1 and status and r["reason"]=="nonzero" and r["stage"]=="client"))):
            raise ValueError()
        if code not in (0,1) and (r["reason"]!={250:"unavailable",251:"stall",252:"cancelled",
                                               253:"bounds",254:"failure"}[code]
                                  or r["exception"] is None or r["stage"]=="complete"):
            raise ValueError()
        if code==250:
            prestart = (r["origin"]=="provider" and r["image_check"]==1 and r["before"]==1
                        and r["stage"]=="image" and not r["requested"])
            wrapper = (ended and r["origin"]=="wrapper" and status==119 and r["stage"]=="client")
            if not ((prestart or wrapper) and r["exception"]=="Unavailable"
                    and r["terminal"]=="prestart" and r["delivery"]=="withheld" and not r["breach"]
                    and r["worker_status"] is None and not (r["stdout_bytes"] or r["stderr_bytes"])):
                raise ValueError()
        if code in (251,252,253):
            if r["exception"]!={251:"TimeoutError",252:"InterruptedError",253:"OverflowError"}[code]:
                raise ValueError()
            early = (code==252 and r["stage"] in ("setup","request","command","before","image_check")
                     and r["before"] in (None,1) and r["image_check"] in (None,0)
                     and r["requested"]=="cancelled" and r["order"]=="unresolved"
                     and not r["breach"] and r["delivery"]=="invalid")
            launch = (direct and code==252 and release and status==-15 and not r["helpers"]
                      and not r["cid_sha256"] and r["image_check"]==0 and not r["breach"]
                      and r["requested"]=="cancelled" and r["order"]=="request-first"
                      and r["stage"]=="stream" and r["delivery"]=="withheld")
            if early or launch:
                if not (r["origin"]==r["terminal"]=="unknown" and r["worker_status"] is None
                        and not r["stdout_bytes"] and not r["stderr_bytes"]):
                    raise ValueError()
            else:
                stopped = (ended and r["active"] and r["kill"]==0 and status==137
                           and r["terminal"]=="stopped" and r["worker_status"] is None
                           and r["delivery"]=="withheld" and
                           (code==253 if r["breach"] else r["requested"]==r["reason"]))
                overflow = (code==253 and natural and r["breach"] and r["delivery"]=="invalid")
                if not (r["stage"]=="stream" and (stopped or overflow)):
                    raise ValueError()
    except (ValueError, TypeError, KeyError, RecursionError):
        r = dict(_record(attempt),stage="channel",reason="invalid")
        release = prestart = False
    if r["stage"]=="before":
        r["status"] = r["before"]
    r.pop("before")
    r.update(attempt=attempt, image=image, role_sha256=hashlib.sha256(role.encode("utf-8","surrogatepass")).hexdigest(),
             watcher=code, release="verified" if release else "not_started" if prestart else "unknown")
    return r


def _begin(job, attempt):
    with open(job["engine"], "rb") as binary:
        provider = hashlib.file_digest(binary, "sha256").hexdigest()
    launch = {k:job[k] for k in ("argv","mounts","cwd","image","role")}
    return dict(version=3, attempt=attempt, name=job["prefix"]+"-"+attempt, image=job["image"],
                role_sha256=hashlib.sha256(job["role"].encode("utf-8","surrogatepass")).hexdigest(),
                provider_sha256=provider, profile_sha256=hashlib.sha256(_wire(job["profile"])).hexdigest(),
                launch_sha256=hashlib.sha256(_wire(launch)).hexdigest())


def _run(issuer,/,engine,xdg,prefix,profile,image, role, argv, mounts, *, data=b"", stop=None, stall=300, limit=128*MIB, cwd="/tmp", progress=None):
    """Blocking bounded operation. Optional explicit progress() and cancellation Event."""
    if (type(data) is not bytes or len(data) > 16*MIB or type(limit) is not int
            or not 0 < limit <= 230*MIB or type(stall) not in (int, float)
            or not math.isfinite(stall) or stall <= 0
            or (progress is not None and (not profile.meter or not callable(progress)))):
        raise ValueError("invalid resource bounds")
    env = _host(engine, xdg)

    job = dict(engine=engine,prefix=prefix,profile=asdict(profile),image=image, role=role, argv=argv, mounts={t:str(p) for t,p in mounts.items()},
               cwd=cwd, stall=stall, limit=limit)
    _command(engine,profile,job, "preflight", "/")
    if stop is not None and stop.is_set():
        raise InterruptedError("already cancelled")
    if __package__:
        from . import supervision as transport
    else:
        import runpy
        from types import SimpleNamespace
        transport = SimpleNamespace(**runpy.run_path(str(Path(__file__).with_name("supervision.py"))))

    # Only the watcher reports counts on this channel. It forwards no worker text.
    def tick():
        try:
            count = os.eventfd_read(meter)
        except BlockingIOError:
            return
        if count:
            progress()

    with ExitStack() as scope:
        source, proof = transport._stage((json.dumps(job).encode()+b"\n", data), stop)
        scope.enter_context(source)
        attempt = secrets.token_hex(16)
        begin = _begin(job, attempt)
        reader, writer = os.pipe2(os.O_NONBLOCK | os.O_CLOEXEC)
        scope.callback(os.close, reader)
        def close_writer():
            nonlocal writer
            if writer >= 0:
                fd, writer = writer, -1
                os.close(fd)
        scope.callback(close_writer)
        meter = -1
        if progress is not None:
            meter = os.eventfd(0, os.EFD_NONBLOCK | os.EFD_CLOEXEC)
            scope.callback(os.close, meter)
        args = [sys.executable, "-I", "-B", "-S", str(Path(__file__).resolve()),
                str(os.getpid()), str(meter), str(writer), attempt, *proof]
        transport._before(stop)
        try:
            os.write(2,b"RW_BEGIN "+_wire(begin)+b"\n")
        except OSError:
            pass
        transport._before(stop)
        proc = subprocess.Popen(args, start_new_session=True, cwd="/", env=env,
                                pass_fds=(writer,meter) if meter >= 0 else (writer,), stdin=source,
                                stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        try:
            # Allow the bounded metadata, stop, drain, removal and custody checks.
            out, log, requested = transport._collect(proc, source, stop, 240, CustodyError,
                                                      tick if meter >= 0 else None, close_writer)
        finally:
            try:
                raw = os.read(reader,2049)
            except BlockingIOError:
                raw = b""
            record = _report(raw, proc.returncode, attempt, image, role)
            record.update(begin)
            try:
                os.write(2,b"RW_MOUNT "+_wire(record)+b"\n")
            except OSError:
                pass
            if record["stage"] == "channel" and sys.exception() is not None:
                raise CustodyError("watcher release unresolved") from sys.exception()
    if record["stage"]=="channel":
        raise CustodyError("Watcher diagnostic missing or inconsistent")
    if proc.returncode == 0:
        if (len(out),len(log)) != (record["stdout_bytes"],record["stderr_bytes"]) or len(out)>limit:
            raise CustodyError("watcher result incomplete")
        return out, log
    if proc.returncode == 250:
        raise Unavailable("isolated worker not started")
    if proc.returncode == 251:
        raise TimeoutError("Podman worker stalled")
    if proc.returncode == 252:
        if not requested:
            raise CustodyError("unexpected watcher interruption")
        raise InterruptedError("Podman worker cancelled")
    if proc.returncode == 253:
        raise ValueError("Podman worker exceeded stream bounds")
    if proc.returncode == 1 and re.fullmatch(rb"-?[0-9]{1,3}", out) and int(out)==record["status"]:
        failure = WorkerFailed(int(out))
        failure._issuer = issuer
        raise failure
    raise CustodyError("Podman operation unresolved at "+record["stage"]+"; release "+record["release"])


@dataclass(frozen=True)
class Mounted:
    """Explicit selection of trusted, local, preinstalled engine and role contracts."""
    engine: str
    profiles: tuple[tuple[str,MountProfile],...]
    xdg: str = ""
    prefix: str = "workspace"

    def __post_init__(self):
        if not (Path(self.engine).is_absolute() and re.fullmatch("[a-zA-Z0-9_-]+",self.prefix)
                and type(self.profiles) is tuple and len(self.profiles)==len(dict(self.profiles))
                and all(type(p) is MountProfile and type(k) is str and k for k,p in self.profiles)):
            raise ValueError("invalid mounted configuration")

    def profile(self,role):
        try:
            return dict(self.profiles)[role]
        except KeyError:
            raise ValueError("unauthorized profile") from None

    def resolve(self,image):
        return _resolve(self.engine,self.xdg,image)

    def mount(self,role,target,source):
        return _mount(self.profile(role),target,source)

    def command(self,job,name,hooks):
        return _command(self.engine,self.profile(job["role"]),job,name,hooks)

    def run(self,image,role,argv,mounts,**opts):
        # Do not promote a manual or replayed callback exception into a
        # worker result. Only this invocation's validated report can do so.
        issuer = object()
        try:
            return _run(issuer,self.engine,self.xdg,self.prefix,self.profile(role),image,role,argv,mounts,**opts)
        except WorkerFailed as exc:
            if getattr(exc,"_issuer",None) is not issuer:
                raise CustodyError("worker result lacks matching handoff") from exc
            raise


if __name__ == "__main__":
    row = _record(sys.argv[4])
    try:
        code = _watch(int(sys.argv[1]), int(sys.argv[2]), row)
    except Exception as exc:
        name = type(exc.__cause__ or exc).__name__
        row["exception"] = name if name in _EXCEPTIONS else "Other"
        code = 254
        if isinstance(exc,Unavailable) and row["terminal"]=="prestart":
            code,row["reason"] = 250,"unavailable"
        elif isinstance(exc,TimeoutError) and row["stage"]=="stream":
            code,row["reason"] = 251,"stall"
        elif isinstance(exc,_Cancelled):
            row["exception"] = "InterruptedError"
            code,row["reason"] = 252,"cancelled"
        elif isinstance(exc,OverflowError) and row["stage"]=="stream":
            code,row["reason"] = 253,"bounds"
    os.write(int(sys.argv[3]), _wire(row))
    sys.exit(code)

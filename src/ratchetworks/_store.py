"""Private local checkpoint storage.

This module records facts; it does not select chart edges or grant execution
authority. Its byte-oriented interface deliberately does not implement an
application-value codec. The coordinator will supply versioned representations.

Supported envelope: owner-controlled local Linux directory, one machine, no
same-user adversarial filesystem mutation. No remote FS or power-loss claim.
"""
from __future__ import annotations

from contextlib import contextmanager
from dataclasses import dataclass
import ctypes
import errno
import hashlib
import os
from pathlib import Path
import sqlite3
import stat
import sys
import threading
import uuid
import weakref

from ._admission import Admitted, STREAMS
from ._physical import build_frame, parse_frame, verify_successor, descriptor, verify_metadata_successor

if sys.platform == "linux":
    import fcntl

_SCHEMA = 3
_APP_ID = 0x52574B53  # RWKS
_LEASES = weakref.WeakSet()
# Serialize connection attachment/disposal with Python's fork hooks. This is
# not a multi-threaded workflow driver or a connection pool.
_KEEPER_LOCK = threading.RLock()
# Only live/uncertain connections are indexed, not historical runs. In a
# child the inherited entries remain permanently forbidden, even when the
# parent later closes. The key is SQLite's Unix inode identity, not run id.
_DATABASE_OWNERS = {}
_MIN_SQLITE = (3, 51, 3)
# A child must not even finalize an inherited SQLite handle. A Python list
# cannot protect it at interpreter shutdown. Pin one deliberately unbalanced
# CPython reference in the child only; the OS reclaims it on exit/exec.
_PIN_CHILD = None
if sys.implementation.name == "cpython":
    _PIN_CHILD = ctypes.pythonapi.Py_IncRef
    _PIN_CHILD.argtypes = [ctypes.py_object]
    _PIN_CHILD.restype = None


class StoreError(RuntimeError):
    """A local persistence contract could not be satisfied."""


class StoreBusy(StoreError):
    """Another owner holds the run's lock."""


class StaleCheckpoint(StoreError):
    """The requested predecessor is no longer current."""


class MutationNotApplied(StoreError):
    """Readback confirmed the predecessor; caller must recheck before retry."""


class StorageUncertain(StoreError):
    """No exact local outcome can be proved; the handle is sealed."""


class _DisposalUncertain(StoreError):
    """The process cannot establish safe SQLite connection disposal."""


@dataclass(frozen=True, slots=True)
class _Checkpoint:
    run_id: str
    revision: int
    mutation_id: str
    mutation_digest: str
    payload: bytes
    lock_dev: int
    lock_ino: int


@dataclass(frozen=True, slots=True)
class _Record:
    kind: str
    identity: str
    payload: bytes


def _identity(info):
    return info.st_dev, info.st_ino


def _require_sqlite():
    if _PIN_CHILD is None or sys.platform != "linux":
        raise StoreError("durable local storage requires CPython on Linux")
    if sqlite3.sqlite_version_info < _MIN_SQLITE or sqlite3.threadsafety == 0:
        raise StoreError("durable local storage requires linked SQLite 3.51.3 or newer with thread safety (WAL-reset correction); see dependency requirements")


class _DatabaseOwnership:
    def __init__(self):
        self.pid = os.getpid()
        self.connections = set()
        self.uncertain = False


def _guard_database(key):
    entry = _DATABASE_OWNERS.get(key)
    if entry is not None:
        if entry.pid != os.getpid():
            raise StoreError("SQLite database state inherited across fork; use spawn, forkserver or exec")
        if entry.uncertain:
            raise StoreError("SQLite disposal uncertain; terminate owner process before reacquisition or inspection")


class _OwnedConnection:
    """Strong ownership before attachment, until verified close or OS exit.

    All registry changes and connect/close boundaries are under _KEEPER_LOCK.
    No SQL work is routed through the registry. In particular no history walk.
    """
    def __init__(self, key):
        self.key = key
        self.entry = None
        self.connection = None

    def open(self, *args, **kwargs):
        with _KEEPER_LOCK:
            _guard_database(self.key)
            entry = _DATABASE_OWNERS.get(self.key)
            if entry is None:
                entry = _DatabaseOwnership()
                _DATABASE_OWNERS[self.key] = entry
            self.entry = entry
            entry.connections.add(self)
            # Capture the object before C initialization, not after connect
            # returns to the caller: interruption at the return boundary must
            # not lose the only reference to an already attached handle.
            conn = sqlite3.connect(*args, factory=self._factory, **kwargs)
            if conn is not self.connection:
                raise StoreError("SQLite connection factory did not return owned handle")
            return conn

    def _factory(self, *args, **kwargs):
        self.connection = sqlite3.Connection.__new__(sqlite3.Connection)
        try:
            sqlite3.Connection.__init__(self.connection, *args, **kwargs)
        except sqlite3.Error as exc:
            # CPython's native open-error path closes the SQLite handle before
            # returning the error (connection.c, pysqlite_connection_init_impl).
            # With legacy transaction control there is no post-init BEGIN.
            # A Python audit hook can raise even after native attachment: keep
            # ownership for errors originating in another Python frame, and
            # for interruptions or errors without a native SQLite result code.
            if (getattr(exc, "sqlite_errorcode", None) is not None
                    and exc.__traceback__.tb_next is None
                    and kwargs.get("autocommit", sqlite3.LEGACY_TRANSACTION_CONTROL)
                    == sqlite3.LEGACY_TRANSACTION_CONTROL):
                self.connection = None
            raise
        return self.connection

    def _retire(self):
        entry = self.entry
        if entry is not None:
            entry.connections.discard(self)
            if not entry.connections and not entry.uncertain and entry.pid == os.getpid():
                _DATABASE_OWNERS.pop(self.key, None)
            self.entry = None

    def _pin(self):
        # Strong refs in module containers alone do not survive Py_Finalize.
        if self.connection is not None:
            _PIN_CHILD(self.connection)
            self.connection = None

    def abandon(self):
        # Used if the caller is interrupted at the disposal-call boundary.
        # The record already owns the connection; never fall back to a retry.
        with _KEEPER_LOCK:
            entry = self.entry
            if entry is not None:
                if entry.pid == os.getpid():
                    entry.uncertain = True
                    _DATABASE_OWNERS[self.key] = entry
                    self._pin()
                    self._retire()
                else:
                    self._pin()

    def close(self, verify):
        with _KEEPER_LOCK:
            if self.entry is None:
                return
            if self.entry.pid != os.getpid():
                self._pin()
                # Never retire the inherited inode restriction.
                return
            entry = self.entry
            try:
                if entry.uncertain:
                    raise StoreError("database already quarantined")
                if self.connection is not None:
                    verify()
                    self.connection.close()
                self.connection = None
                self._retire()
            except BaseException as exc:
                # The verified disposal boundary includes interruptions. Never
                # retry via refcount/GC. Keep the original identity quarantined.
                entry.uncertain = True
                _DATABASE_OWNERS[self.key] = entry
                self._pin()
                self._retire()
                if not isinstance(exc, Exception):
                    exc.add_note("SQLite disposal uncertain; terminate owner process before clean handoff")
                    raise
                raise _DisposalUncertain("SQLite disposal uncertain; terminate owner process before clean handoff") from exc

    def close_preserving(self, verify, primary):
        try:
            self.close(verify)
        except BaseException as cleanup:
            self.abandon()
            primary.add_note(f"SQLite cleanup failed: {cleanup!r}")


def _protected(path, *, directory=False):
    try:
        info = path.lstat()
    except OSError:
        raise StoreError("protected storage object unavailable") from None
    kind = stat.S_ISDIR if directory else stat.S_ISREG
    mode = 0o700 if directory else 0o600
    if (not kind(info.st_mode) or info.st_uid != os.geteuid()
            or stat.S_IMODE(info.st_mode) != mode
            or (not directory and info.st_nlink != 1)):
        raise StoreError("unsafe storage object type, owner, permissions or link count")
    return info


def _verify_and_lock(path, fd, *, shared=False):
    info = _protected(path)
    if _identity(info) != _identity(os.fstat(fd)):
        raise StoreError("lock identity changed")
    try:
        fcntl.flock(fd, (fcntl.LOCK_SH if shared else fcntl.LOCK_EX) | fcntl.LOCK_NB)
    except OSError as exc:
        if exc.errno in (errno.EAGAIN, errno.EACCES):
            raise StoreBusy("local writer already owns lock") from None
        raise
    if _identity(_protected(path)) != _identity(info):
        raise StoreError("lock identity changed")


def _locked_file(path):
    fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
    try:
        _verify_and_lock(path, fd)
        return fd
    except BaseException:
        os.close(fd)
        raise


_INIT_FDS = set()


@contextmanager
def _protected_fd(path, *, directory=False):
    flags = os.O_CLOEXEC | os.O_NOFOLLOW | os.O_RDONLY | os.O_NONBLOCK
    fd = os.open(path, flags | (os.O_DIRECTORY if directory else 0))
    try:
        def verify():
            if _identity(_protected(path, directory=directory)) != _identity(os.fstat(fd)):
                raise StoreError("staging identity changed")
        verify()
        yield fd
        verify()
    finally:
        os.close(fd)


@contextmanager
def _init_lease(path, create):
    pid = os.getpid()
    flags = os.O_CLOEXEC | os.O_NOFOLLOW | os.O_NONBLOCK
    if create:
        flags |= os.O_RDWR | os.O_CREAT
    with _KEEPER_LOCK:
        fd = os.open(path, flags, 0o600)
        _INIT_FDS.add(fd)
    try:
        _verify_and_lock(path, fd, shared=not create)
        def check():
            if (pid != os.getpid() or fd not in _INIT_FDS
                    or _identity(os.fstat(fd)) != _identity(_protected(path))):
                raise StoreError("initializer lease changed")
        check()
        if create:
            os.fsync(fd)
        yield check
        check()
    finally:
        if pid == os.getpid():
            with _KEEPER_LOCK:
                _INIT_FDS.remove(fd)
                os.close(fd)


def _publication(stagefd, check):
    """Require the process libc and destination filesystem to enforce NOREPLACE."""
    try:
        move = ctypes.CDLL(None, use_errno=True).renameat2
    except (AttributeError, OSError) as exc:
        raise StoreError("atomic first publication unsupported: renameat2 unavailable") from exc
    move.argtypes = (ctypes.c_int, ctypes.c_char_p, ctypes.c_int, ctypes.c_char_p, ctypes.c_uint)
    move.restype = ctypes.c_int

    def publish(src, name, dst, final, *, collision=False):
        check()
        if move(src, name, dst, final, 1) == 0:
            if collision:
                raise StoreError("unsafe first publication: collision replaced")
            return
        error = ctypes.get_errno()
        if error == errno.EEXIST and collision:
            return
        reason = "collision" if error == errno.EEXIST else "unsupported or failed"
        raise StoreError(f"atomic first publication {reason} (errno {error})")

    # The exclusive private directory is empty; leave probe remnants on error.
    for name in (b"a", b"b"):
        os.mkdir(name, 0o700, dir_fd=stagefd)
    publish(stagefd, b"a", stagefd, b"b", collision=True)
    publish(stagefd, b"a", stagefd, b"c")
    for name in (b"b", b"c"):
        os.rmdir(name, dir_fd=stagefd)
    return publish


def _identifier(value):
    if type(value) is not str or not value or len(value) > 256 or "\x00" in value:
        raise ValueError("invalid durable identity")
    value.encode("utf-8", errors="strict")
    return value


def _bytes(value):
    if type(value) is not bytes:
        raise TypeError("storage requires pre-encoded bytes")
    return value


def _before_fork():
    _KEEPER_LOCK.acquire()


def _after_fork_parent():
    _KEEPER_LOCK.release()


def _after_fork():
    global _KEEPER_LOCK
    # Only the calling thread survives. Never enter SQLite or LOCK_UN the
    # parent's shared open file description. Child copies cannot gain authority.
    _KEEPER_LOCK = threading.RLock()
    while _INIT_FDS:
        os.close(_INIT_FDS.pop())
    # Pin every inherited registered handle, not just those still attached to
    # a lease. Retain the foreign-owner entries across repeated forks.
    for entry in _DATABASE_OWNERS.values():
        # A process number can be recycled. In a forked child every entry
        # is inherited, permanently, irrespective of future numeric PID.
        entry.pid = None
        for owner in entry.connections:
            owner._pin()
    for lease in tuple(_LEASES):
        lease.close()


if sys.platform == "linux":
    os.register_at_fork(before=_before_fork, after_in_parent=_after_fork_parent,
                        after_in_child=_after_fork)


class _SQLiteStore:
    """Private bytes/checkpoint port. Existing opens perform no schema writes."""

    def __init__(self, path, *, create=True, busy_seconds=5.0, inspection=None):
        # Python's sqlite3 converts seconds to signed int milliseconds.
        if (type(busy_seconds) not in (float, int)
                or not 0 <= busy_seconds <= (2**31 - 1) / 1000
                or 0 < busy_seconds < .001):
            raise ValueError("busy_seconds must be zero or a representable SQLite wait")
        self.busy_seconds = float(busy_seconds)
        if inspection is None:
            from ._inspection import InspectionLimits
            inspection = InspectionLimits()
        self.inspection = inspection
        if type(create) is not bool:
            raise ValueError("create must be Boolean")
        _require_sqlite()
        path = Path(path).absolute()
        if path != path.resolve():
            raise StoreError("storage path must be canonical, not an alias")
        self.path = path
        self.directory = path.parent
        self.lockdir = path.with_name(path.name + ".locks")
        try:
            self._machine = Path("/etc/machine-id").read_text(encoding="ascii").strip()
            self._boot = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
        except (OSError, UnicodeError) as exc:
            raise StoreError("machine or boot identity unavailable") from exc
        if not self._machine or not self._boot:
            raise StoreError("machine or boot identity unavailable")
        try:
            self._attach(create)
        except (sqlite3.Error, OSError) as exc:
            raise StoreError(f"protected store verification failed: {exc}") from exc

    def _attach(self, create):
        if not os.path.lexists(self.directory) and create:
            self.directory.mkdir(mode=0o700, exist_ok=True)
            parent = os.open(self.directory.parent, os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW)
            try:
                os.fsync(parent)
            finally:
                os.close(parent)
        lock = self.lockdir / "initialize.lock"
        with _protected_fd(self.directory, directory=True) as dest:
            creating = create and not os.path.lexists(self.path)
            if creating:
                self.lockdir.mkdir(mode=0o700, exist_ok=True)
                os.fsync(dest)
            elif not os.path.lexists(lock):
                raise StoreError("original store lock missing" if os.path.lexists(self.path)
                                 else "store does not exist")
            with _protected_fd(self.lockdir, directory=True) as locks:
                def namespace():
                    if (self.path.resolve() != self.path
                            or _identity(_protected(self.lockdir, directory=True)) != _identity(os.fstat(locks))
                            or _identity(_protected(self.directory, directory=True)) != _identity(os.fstat(dest))
                            or os.fstat(dest).st_dev != os.fstat(locks).st_dev):
                        raise StoreError("unsafe or changed store namespace")
                namespace()
                with _init_lease(lock, creating) as check:
                    namespace()
                    if creating:
                        os.fsync(locks)
                    if not os.path.lexists(self.path):
                        if not creating:
                            raise StoreError("store does not exist")
                        self._initialize(dest, locks, check, namespace)
                    self._identity_tuple = self._physical_identity()
                    self._db_key = self._identity_tuple[4:6]
                    with self._connection(readonly=True) as conn:
                        self._check_schema(conn)
                        self._check_layout(conn)
                    namespace()

    @staticmethod
    def _check_layout(conn):
        if conn.execute("PRAGMA encoding").fetchone()[0].upper() != "UTF-8":
            raise StoreError("unsupported store encoding")
        tables = {r[0] for r in conn.execute("SELECT name FROM sqlite_master WHERE type='table' AND name NOT LIKE 'sqlite_%'")}
        if tables != {"store_meta", "runs", "records"}:
            raise StoreError("unexpected store tables")
        rows = conn.execute("PRAGMA table_info(records)").fetchall()
        if [(r[1], r[2], r[3], r[5]) for r in rows] != [
                ("run_id","TEXT",1,1), ("kind","TEXT",1,2), ("ordinal","INTEGER",1,3),
                ("identity","TEXT",1,0), ("birth_revision","INTEGER",1,0), ("payload","BLOB",1,0)]:
            raise StoreError("unexpected record layout")
        indexes = {}
        for _, name, unique, _, partial in conn.execute("PRAGMA index_list(records)"):
            if partial:
                raise StoreError("unexpected partial index")
            # Names originate in the schema, quote instead of interpolating
            # untrusted identifier syntax.
            columns = tuple(r[2] for r in conn.execute("SELECT * FROM pragma_index_info(?)", (name,)))
            indexes[columns] = unique
        if indexes != {("run_id","kind","ordinal"):1, ("run_id","kind","identity"):1,
                        ("run_id","birth_revision"):0}:
            raise StoreError("unexpected record indexes")
        fk = conn.execute("PRAGMA foreign_key_list(records)").fetchall()
        if len(fk) != 1 or tuple(fk[0][2:5]) != ("runs","run_id","run_id"):
            raise StoreError("missing record owner binding")

    def _physical_identity(self, database=None):
        objects = (_identity(_protected(self.directory, directory=True)),
                   _identity(_protected(database or self.path)),
                   _identity(_protected(self.lockdir, directory=True)),
                   _identity(_protected(self.lockdir / "initialize.lock")))
        if len({dev for dev, _ in objects}) != 1:
            raise StoreError("database and locks must share one local filesystem")
        return (self._machine, str(self.path), *(part for pair in objects for part in pair))

    def _verify_paths(self):
        if self.path != self.path.resolve() or self._physical_identity() != self._identity_tuple:
            raise StoreError("store or lock namespace identity changed")
        self._verify_sidecars()

    def _verify_sidecars(self, database=None, *, absent=False):
        database = database or self.path
        for suffix in ("-wal", "-shm", "-journal"):
            path = database.with_name(database.name + suffix)
            if os.path.lexists(path):
                if absent:
                    raise StoreError("unexpected SQLite sidecar")
                if _protected(path).st_dev != _protected(database).st_dev:
                    raise StoreError("SQLite sidecar is on another filesystem")

    def _initialize(self, dest, locks, check, namespace):
        self._verify_sidecars(absent=True)
        for item in self.lockdir.iterdir():
            if item.name == "initialize.lock":
                continue
            if (not item.name.startswith(".stage-") or len(item.name) != 39
                    or any(c not in "0123456789abcdef" for c in item.name[7:])
                    or _protected(item, directory=True).st_dev != os.fstat(locks).st_dev):
                raise StoreError("unexplained state in lock directory")
        stage = self.lockdir / (".stage-" + uuid.uuid4().hex)
        stage.mkdir(mode=0o700)
        database = stage / "database"
        with _protected_fd(stage, directory=True) as stagefd:
            stage_id = _identity(os.fstat(stagefd))
            if stage_id[0] != os.fstat(dest).st_dev:
                raise StoreError("foreign stage filesystem")
            publish = _publication(stagefd, check)
            dbfd = os.open(database, os.O_RDWR | os.O_CREAT | os.O_EXCL
                           | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
            os.close(dbfd)
            physical = self._physical_identity(database)
            self._identity_tuple = physical
            key = physical[4:6]
            def verify():
                check()
                namespace()
                if (_identity(_protected(stage, directory=True)) != stage_id
                        or self._physical_identity(database) != physical):
                    raise StoreError("store identity changed during initialization")
                self._verify_sidecars(database)
            verify()
            with _KEEPER_LOCK:
                self._stage_schema(database, physical, verify)
                check()
                if key in _DATABASE_OWNERS:
                    raise StoreError("stage disposal unconfirmed")
            verify()
            self._verify_sidecars(database, absent=True)
            with _protected_fd(database) as closed:
                os.fsync(closed)
            os.fsync(stagefd)
            os.fsync(locks)
            self._verify_sidecars(absent=True)
            verify()
            publish(stagefd, b"database", dest, os.fsencode(self.path.name))
            os.fsync(dest)
            os.fsync(stagefd)
            check()
            if self._physical_identity() != physical:
                raise StoreError("published database identity changed")
        if _identity(_protected(stage, directory=True)) != stage_id:
            raise StoreError("stage directory changed")
        stage.rmdir()
        os.fsync(locks)

    def _stage_schema(self, database, physical, verify):
        owner = _OwnedConnection(physical[4:6])
        try:
            conn = owner.open(database, isolation_level=None, timeout=self.busy_seconds)
            if conn.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise StoreError("WAL unavailable")
            self._writer_settings(conn)
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("CREATE TABLE store_meta (id INTEGER PRIMARY KEY CHECK(id=1), "
                         "store_id TEXT NOT NULL, machine TEXT NOT NULL, canonical_path TEXT NOT NULL, boot_id TEXT NOT NULL, directory_dev INTEGER NOT NULL, "
                         "directory_ino INTEGER NOT NULL, db_dev INTEGER NOT NULL, db_ino INTEGER NOT NULL, "
                         "lockdir_dev INTEGER NOT NULL, lockdir_ino INTEGER NOT NULL, "
                         "init_dev INTEGER NOT NULL, init_ino INTEGER NOT NULL)")
            conn.execute("INSERT INTO store_meta VALUES (1,?,?,?,?,?,?,?,?,?,?,?,?)",
                         (uuid.uuid4().hex, *physical[:2], self._boot, *physical[2:]))
            conn.execute("CREATE TABLE runs (run_id TEXT PRIMARY KEY, revision INTEGER NOT NULL "
                         "CHECK(revision>=0), mutation_id TEXT NOT NULL, mutation_digest TEXT NOT NULL, "
                         "payload BLOB NOT NULL, lock_dev INTEGER NOT NULL, lock_ino INTEGER NOT NULL)")
            conn.execute("CREATE TABLE records (run_id TEXT NOT NULL REFERENCES runs(run_id), "
                         "kind TEXT NOT NULL, ordinal INTEGER NOT NULL CHECK(ordinal>=0), "
                         "identity TEXT NOT NULL, birth_revision INTEGER NOT NULL CHECK(birth_revision>=0), "
                         "payload BLOB NOT NULL, PRIMARY KEY(run_id,kind,ordinal), UNIQUE(run_id,kind,identity))")
            conn.execute("CREATE INDEX records_birth ON records(run_id,birth_revision)")
            conn.execute(f"PRAGMA application_id={_APP_ID}")
            conn.execute(f"PRAGMA user_version={_SCHEMA}")
            conn.commit()
            self._check_schema(conn)
            self._check_layout(conn)
            if (conn.execute("SELECT 1 FROM runs LIMIT 1").fetchone()
                    or conn.execute("SELECT 1 FROM records LIMIT 1").fetchone()):
                raise StoreError("new database is not empty")
            if conn.execute("PRAGMA wal_checkpoint(TRUNCATE)").fetchone() != (0, 0, 0):
                raise StoreError("stage checkpoint incomplete")
            verify()
        except BaseException as exc:
            owner.close_preserving(verify, exc)
            raise
        else:
            try:
                owner.close(verify)
            except BaseException:
                owner.abandon()
                raise

    @staticmethod
    def _writer_settings(conn):
        conn.execute("PRAGMA synchronous=FULL")
        conn.execute("PRAGMA foreign_keys=ON")
        if (conn.execute("PRAGMA synchronous").fetchone()[0] != 2
                or conn.execute("PRAGMA foreign_keys").fetchone()[0] != 1
                or conn.execute("PRAGMA journal_mode").fetchone()[0] != "wal"):
            raise StoreError("required SQLite writer settings unavailable")

    def _check_schema(self, conn):
        if (conn.execute("PRAGMA application_id").fetchone()[0] != _APP_ID
                or conn.execute("PRAGMA user_version").fetchone()[0] != _SCHEMA):
            raise StoreError("unrelated or unsupported storage format")
        meta = conn.execute("SELECT store_id,machine,canonical_path,boot_id,directory_dev,directory_ino,db_dev,db_ino,"
                            "lockdir_dev,lockdir_ino,init_dev,init_ino FROM store_meta WHERE id=1").fetchone()
        # A changed boot does not prove volume identity.
        # No independent volume attestation provider is adopted.
        # Keep device identity strict across boots, and refuse renumbering.
        if not meta or (*meta[1:3], *meta[4:]) != self._identity_tuple:
            raise StoreError("store identity mismatch; device renumbering requires independently verified volume identity (unsupported)")
        previous = getattr(self, "_store_id", None)
        if previous is not None and previous != meta[0]:
            raise StoreError("store identity changed")
        self._store_id = meta[0]

    @contextmanager
    def _connection(self, *, readonly=False):
        self._verify_paths()
        uri = self.path.as_uri() + ("?mode=ro" if readonly else "?mode=rw")
        owner = _OwnedConnection(self._db_key)
        try:
            conn = owner.open(uri, uri=True, isolation_level=None, timeout=self.busy_seconds)
            if readonly:
                conn.execute("PRAGMA query_only=ON")
            else:
                self._writer_settings(conn)
            self._verify_paths()
            self._check_schema(conn)
            yield conn
        except BaseException as exc:
            owner.close_preserving(self._verify_paths, exc)
            raise
        else:
            try:
                owner.close(self._verify_paths)
            except BaseException:
                owner.abandon()
                raise

    @staticmethod
    def _revision_frame(conn, run_id, revision):
        rows = conn.execute("SELECT kind,identity,birth_revision,payload FROM records "
                            "WHERE run_id=? AND kind IN ('checkpoint','mutation') AND ordinal=?",
                            (run_id, revision)).fetchall()
        by_kind = {row[0]: row[1:] for row in rows}
        if set(by_kind) != {"checkpoint", "mutation"} or len(rows) != 2:
            raise StoreError("missing revision commitment")
        identity, birth, raw = by_kind["mutation"]
        root_id, root_birth, root = by_kind["checkpoint"]
        try:
            frame = parse_frame(raw)
            if (frame["run_id"] != run_id or frame["revision"] != revision
                    or frame["mutation_id"] != identity or root_id != identity
                    or birth != revision or root_birth != revision
                    or hashlib.sha256(root).hexdigest() != frame["root_sha256"]):
                raise ValueError("revision binding mismatch")
        except (ValueError, TypeError, UnicodeError, KeyError) as exc:
            raise StoreError("revision integrity mismatch") from exc
        return root, raw, frame

    @classmethod
    def _envelope(cls, conn, run_id):
        row = conn.execute("SELECT run_id,revision,mutation_id,mutation_digest,payload,lock_dev,lock_ino "
                           "FROM runs WHERE run_id=?", (run_id,)).fetchone()
        if row is None:
            return None, None
        cp = _Checkpoint(*row)
        root, _, frame = cls._revision_frame(conn, run_id, cp.revision)
        if (root != cp.payload or frame["mutation_id"] != cp.mutation_id
                or frame["mutation_digest"] != cp.mutation_digest):
            raise StoreError("checkpoint integrity mismatch")
        return cp, frame

    @classmethod
    def _checkpoint(cls, conn, run_id):
        return cls._envelope(conn, run_id)[0]

    def read(self, run_id):
        _identifier(run_id)
        with self._connection(readonly=True) as conn:
            conn.execute("BEGIN")
            return self._checkpoint(conn, run_id)

    @staticmethod
    def _suffix(conn, run_id, revision):
        return tuple(Admitted(*row) for row in conn.execute(
            "SELECT kind,identity,ordinal,birth_revision,payload FROM records "
            "WHERE run_id=? AND birth_revision=? AND kind NOT IN ('checkpoint','mutation')",
            (run_id, revision)))

    @classmethod
    def _ordered_suffix(cls, conn, run_id, revision, frame):
        records = cls._suffix(conn, run_id, revision)
        by_key = {(r.kind, r.ordinal): r for r in records}
        try:
            ordered = tuple(by_key.pop((d["kind"], d["ordinal"])) for d in frame["records"])
        except KeyError as exc:
            raise StoreError("missing mutation record") from exc
        if by_key:
            raise StoreError("extra mutation record")
        return ordered

    @classmethod
    def _audit(cls, conn, run_id, *, through=None, _fold=None):
        """One consistent physical audit. Optional private fold consumes each
        verified suffix, without retaining an eager list of historical roots.

        The fold is a disposable verifier, not an application callback. No
        results escape the caller until the final head and membership checks
        have succeeded. Historical prefix reads retain their old behavior.
        """
        if _fold is not None and through is not None:
            raise ValueError("streamed audit requires the full history")
        cp, head = cls._envelope(conn, run_id)
        if cp is None:
            if conn.execute("SELECT 1 FROM records WHERE run_id=? LIMIT 1", (run_id,)).fetchone():
                raise StoreError("orphaned records")
            return None, (), ()
        prior = None
        history, records = [], []
        record_count = 0
        for revision in range(cp.revision + 1):
            root, raw, frame = cls._revision_frame(conn, run_id, revision)
            try:
                if through is None or revision <= through:
                    suffix = cls._ordered_suffix(conn, run_id, revision, frame)
                    prior = verify_successor(raw, root, suffix, previous=prior)
                    if _fold is None:
                        records.extend(suffix)
                        history.append((root, prior))
                else:
                    # Verify exact metadata membership without selecting payload
                    # or length(payload): unrelated later body bytes are outside
                    # the requested historical prefix.
                    actual = set(conn.execute(
                        "SELECT kind,identity,ordinal,birth_revision FROM records "
                        "WHERE run_id=? AND birth_revision=? AND kind NOT IN ('checkpoint','mutation')",
                        (run_id, revision)))
                    expected = {(d['kind'], d['identity'], d['ordinal'], d['birth_revision'])
                                for d in frame['records']}
                    if actual != expected:
                        raise ValueError('unexpected mutation membership')
                    prior = verify_metadata_successor(frame, previous=prior)
                record_count += len(frame['records'])
            except (ValueError, TypeError, UnicodeError, KeyError) as exc:
                raise StoreError("mutation chain integrity mismatch") from exc
            if _fold is not None:
                _fold.add_revision(revision, root, suffix)
        if prior != head:
            raise StoreError("history head mismatch")
        count = conn.execute("SELECT COUNT(*) FROM records WHERE run_id=?", (run_id,)).fetchone()[0]
        if count != record_count + 2 * (cp.revision + 1):
            raise StoreError("unexpected physical history membership")
        return cp, tuple(history), tuple(records)

    def audit(self, run_id, *, through=None):
        _identifier(run_id)
        with self._connection(readonly=True) as conn:
            conn.execute("BEGIN")
            return self._audit(conn, run_id, through=through)

    def audit_fold(self, run_id, fold):
        """Internal full snapshot audit with an isolated logical projection.

        On any failure the caller must discard the fold in its entirety.
        This does not provide an early-exit iterator or authorize payload reads.
        """
        _identifier(run_id)
        with self._connection(readonly=True) as conn:
            conn.execute("BEGIN")
            checkpoint, _, _ = self._audit(conn, run_id, _fold=fold)
            if checkpoint is None:
                return None, None
            data = fold.finish(checkpoint)
        return checkpoint, data

    @classmethod
    def _selected(cls, conn, run_id, head, row):
        record = Admitted(*row)
        if not 0 <= record.birth_revision <= head["revision"]:
            raise StoreError("record beyond visible revision")
        if record.kind == "definition":
            if record.ordinal != 0 or record.birth_revision != 0:
                raise StoreError("invalid definition record")
        elif record.kind not in STREAMS or not 1 <= record.ordinal <= head["streams"][record.kind]["count"]:
            raise StoreError("record outside visible stream")
        _, _, frame = cls._revision_frame(conn, run_id, record.birth_revision)
        if descriptor(run_id, record) not in frame["records"]:
            raise StoreError("selected record integrity mismatch")
        return record

    def records(self, run_id, kind):
        _identifier(run_id)
        _identifier(kind)
        with self._connection(readonly=True) as conn:
            conn.execute("BEGIN")
            cp, _, records = self._audit(conn, run_id)
            if cp is None:
                return ()
            if kind in ("checkpoint", "mutation"):
                return tuple(_Record(*row) for row in conn.execute(
                    "SELECT kind,identity,payload FROM records WHERE run_id=? AND kind=? ORDER BY ordinal",
                    (run_id, kind)))
            return tuple(_Record(r.kind, r.identity, r.payload) for r in records if r.kind == kind)

    def page(self, run_id, kind, *, after=0, limit=None, validate_root=None):
        limit = self.inspection.page_size if limit is None else self.inspection.limit(limit)
        _identifier(run_id)
        if kind not in STREAMS or type(after) is not int or after < 0 or type(limit) is not int or limit < 1:
            raise ValueError("invalid record page")
        with self._connection(readonly=True) as conn:
            conn.execute("BEGIN")
            cp, head = self._envelope(conn, run_id)
            if validate_root is not None:
                validate_root(cp)
            if cp is None:
                return ()
            return self._page_rows(conn, run_id, kind, head, after, limit)

    def _page_rows(self, conn, run_id, kind, head, after, limit):
        if after >= head["streams"][kind]["count"]:
            return ()
        end = min(after + limit, head["streams"][kind]["count"])
        rows = conn.execute("SELECT kind,identity,ordinal,birth_revision,payload FROM records "
                            "WHERE run_id=? AND kind=? AND ordinal>? AND ordinal<=? ORDER BY ordinal",
                            (run_id, kind, after, end)).fetchall()
        if len(rows) != max(0, end - after):
            raise StoreError("incomplete selected page")
        out = []
        for ordinal, row in enumerate(rows, after + 1):
            if row[2] != ordinal:
                raise StoreError("noncontiguous selected page")
            out.append(self._selected(conn, run_id, head, row))
        return tuple(out)

    def _open_keeper(self, owner):
        # The lease owns the registry record before SQLite attachment. The
        # same verified disposal path handles setup failures and handoff.
        self._verify_paths()
        conn = owner.open(self.path.as_uri() + "?mode=rw", uri=True,
                          isolation_level=None, timeout=self.busy_seconds, check_same_thread=False)
        self._writer_settings(conn)
        conn.execute("PRAGMA query_only=ON")
        self._verify_paths()
        self._check_schema(conn)
        if conn.in_transaction or conn.execute("PRAGMA query_only").fetchone()[0] != 1:
            raise StoreError("keeper is not idle and query-only")

    def acquire(self, run_id, *, new=False, _family=None):
        with _KEEPER_LOCK:
            _guard_database(self._db_key)
            return self._acquire(run_id, new=new, _family=_family)

    def _acquire(self, run_id, *, new=False, _family=None):
        _identifier(run_id)
        self._verify_paths()
        path = self.lockdir / (hashlib.sha256(run_id.encode("utf-8")).hexdigest() + ".lock")
        # Existing runs must already have their persistent lock file.
        if not new and not os.path.lexists(path):
            raise StoreError("run lock missing")
        # Construct without a descriptor. After attachment starts, only the
        # lease may close the run lock, including on any acquisition failure.
        lease = _RunLease(self, run_id, path)
        try:
            lease._attach_lock()
            checkpoint = self.read(run_id)
            if _family is None:
                if run_id.startswith("rw16:") or (checkpoint is not None and
                        checkpoint.payload.startswith(b'{"format":8,"role":')):
                    raise StoreError("linked streams require the current root authority")
            else:
                from ._family_store import Family
                if type(_family) is not Family or _family.port is not self:
                    raise StoreError("invalid family capability")
                _family.bind(lease, new=new)
                lease._family = _family
            identity = lease._identity
            if identity[0] != _identity(_protected(self.path))[0]:
                raise StoreError("run lock is on another filesystem")
            if new and checkpoint is not None:
                raise StoreError("run already exists")
            if not new and checkpoint is None:
                raise StoreError("run not found")
            if checkpoint and (checkpoint.lock_dev, checkpoint.lock_ino) != identity:
                raise StoreError("run lock identity changed")
            # No keeper is opened before format/lock checks.
            self._open_keeper(lease._keeper_owner)
            lease._check()
            return lease
        except BaseException as exc:
            lease._close_preserving(exc)
            raise


class _RunLease:
    def __init__(self, store, run_id, path):
        self.store = store
        self.run_id = run_id
        self._path = path
        self._fd = None
        self._identity = None
        self._pid = os.getpid()
        self._keeper_owner = _OwnedConnection(store._db_key)
        self._family = None
        _LEASES.add(self)

    def _attach_lock(self):
        # The caller's exception boundary already owns this lease. Never
        # return a raw descriptor for a second cleanup owner to adopt.
        self._fd = os.open(self._path, os.O_RDWR | os.O_CREAT | os.O_CLOEXEC | os.O_NOFOLLOW, 0o600)
        _verify_and_lock(self._path, self._fd)
        self._identity = _identity(os.fstat(self._fd))

    @property
    def _keeper(self):
        owner = self._keeper_owner
        return None if owner is None else owner.connection

    def _check(self):
        if self._fd is None or os.getpid() != self._pid:
            raise StoreError("closed or inherited writer handle")
        try:
            with _KEEPER_LOCK:
                _guard_database(self.store._db_key)
            self.store._verify_paths()
            if (_identity(_protected(self._path)) != self._identity
                    or _identity(os.fstat(self._fd)) != self._identity):
                raise StoreError("run lock identity changed")
        except (StoreError, OSError) as exc:
            self._close_preserving(exc)
            raise

    def close(self):
        with _KEEPER_LOCK:
            owner = self._keeper_owner
            fd = self._fd
            primary = None
            try:
                # Detach from the lease only inside the protected boundary.
                # The registry continues to own the actual handle until close.
                self._keeper_owner = self._fd = None
                if owner is not None:
                    owner.close(self.store._verify_paths)
            except BaseException as exc:
                primary = exc
                if owner is not None:
                    owner.abandon()
                raise
            finally:
                self._keeper_owner = self._fd = None
                try:
                    if fd is not None:
                        try:
                            os.close(fd)
                        except BaseException as cleanup:
                            if primary is None:
                                raise
                            primary.add_note(f"run lock cleanup failed: {cleanup!r}")
                finally:
                    _LEASES.discard(self)

    def _close_preserving(self, primary):
        try:
            self.close()
        except BaseException as cleanup:
            primary.add_note(f"lease cleanup failed: {cleanup!r}")

    def __enter__(self):
        self._check()
        return self

    def __exit__(self, exc_type, exc, tb):
        if exc is None:
            self.close()
        else:
            self._close_preserving(exc)

    def __del__(self):
        # Do not suppress an actual disposal failure; Python's unraisable hook
        # reports it. A partially initialized lease may lack its fields.
        if getattr(self, '_keeper_owner', None) is not None or getattr(self, '_fd', None) is not None:
            self.close()

    def verify_delivery_records(self, expected_revision, records, *, max_bytes=None):
        """Verify selected acknowledged records under a single read snapshot.

        All metadata and authenticated byte lengths are checked before any
        selected payload retrieval. Caller has already enforced recipient
        permission and aggregate application-envelope length limits.
        """
        if max_bytes is not None and (type(max_bytes) is not int or max_bytes < 0):
            raise ValueError('invalid delivery byte ceiling')
        self._check()
        with self.store._connection(readonly=True) as conn:
            conn.execute("BEGIN")
            head, frame = self.store._envelope(conn, self.run_id)
            if head is None or head.revision != expected_revision or (head.lock_dev, head.lock_ino) != self._identity:
                raise StaleCheckpoint('delivery head changed')
            total_bytes = 0
            for record in records:
                if type(record) is not Admitted or record.kind not in ('occurrence', 'body'):
                    raise StoreError('invalid delivery descriptor')
                row = conn.execute("SELECT ordinal,birth_revision,length(payload) FROM records "
                    "WHERE run_id=? AND kind=? AND identity=?",
                    (self.run_id, record.kind, record.identity)).fetchone()
                if row is None:
                    raise StoreError('delivery metadata mismatch')
                total_bytes += row[2]
                if max_bytes is not None and (row[2] > max_bytes or total_bytes > max_bytes):
                    raise StoreError('delivery metadata length exceeds ceiling')
                if row != (record.ordinal, record.birth_revision, len(record.payload)):
                    raise StoreError('delivery metadata mismatch')
                if (record.birth_revision > head.revision or not 1 <= record.ordinal <= frame['streams'][record.kind]['count']):
                    raise StoreError('delivery outside committed stream')
                _, _, birth = self.store._revision_frame(conn, self.run_id, record.birth_revision)
                if descriptor(self.run_id, record) not in birth['records']:
                    raise StoreError('delivery descriptor not authenticated')
            for record in records:
                payload = conn.execute("SELECT payload FROM records WHERE run_id=? AND kind=? AND identity=?",
                    (self.run_id, record.kind, record.identity)).fetchone()
                if payload is None or payload[0] != record.payload:
                    raise StoreError('delivery payload differs from verified descriptor')
            self._check()

    def commit(self, *, expected_revision, mutation_id, payload, records=()):
        """Commit a complete immutable suffix and its root, without retries."""
        self._check()
        _identifier(mutation_id)
        _bytes(payload)
        if expected_revision is not None and (type(expected_revision) is not int or expected_revision < 0):
            raise ValueError("invalid predecessor revision")
        records = tuple(records)
        self.last_readback = False
        if any(type(r) is not Admitted for r in records):
            raise TypeError("schema 3 requires admitted immutable records")
        # One transaction-owned writer. Its verified predecessor is read
        # *after* acquiring SQLite's write reservation. No stale read-only
        # snapshot or second predecessor lookup; the independent readback
        # below remains separate for ambiguous acknowledgement.
        successor = None
        try:
            with self.store._connection() as conn:
                conn.execute("BEGIN IMMEDIATE")
                prior, previous = self.store._envelope(conn, self.run_id)
                if ((prior.revision if prior else None) != expected_revision
                        or (prior and (prior.lock_dev, prior.lock_ino) != self._identity)):
                    raise StaleCheckpoint("unexpected predecessor")
                revision = 0 if prior is None else prior.revision + 1
                # The membership fence and this run's predecessor are read in
                # the same reserved transaction. No await or application hook.
                if self._family is not None:
                    self._family.guard_tx(conn, self, payload, revision, prior)
                elif (self.run_id.startswith("rw16:") or
                      payload.startswith(b'{"format":8,"role":') or
                      prior and prior.payload.startswith(b'{"format":8,"role":')):
                    raise StoreError("missing linked mutation authority")
                raw = build_frame(self.run_id, revision, mutation_id, payload, records, previous=previous)
                frame = parse_frame(raw)
                successor = _Checkpoint(self.run_id, revision, mutation_id, frame["mutation_digest"], payload, *self._identity)
                suffix = (*records, Admitted("checkpoint", mutation_id, revision, revision, payload),
                          Admitted("mutation", mutation_id, revision, revision, raw))
                # Refuse attempted identity reuse before any writes; SQLite also
                # enforces uniqueness against all history.
                for r in suffix:
                    if conn.execute("SELECT 1 FROM records WHERE run_id=? AND kind=? AND identity=?",
                                    (self.run_id, r.kind, r.identity)).fetchone():
                        if r.kind in ("checkpoint", "mutation"):
                            # Preflight, before any write: preserve the accepted
                            # opaque-port refusal for reused mutation identity.
                            raise MutationNotApplied("mutation identity already used")
                        raise ValueError("duplicate historical identity")
                if prior is None:
                    conn.execute("INSERT INTO runs VALUES (?,?,?,?,?,?,?)",
                                 (self.run_id, revision, mutation_id, successor.mutation_digest, payload, *self._identity))
                else:
                    result = conn.execute("UPDATE runs SET revision=?,mutation_id=?,mutation_digest=?,payload=? "
                                          "WHERE run_id=? AND revision=? AND mutation_id=?",
                                          (revision, mutation_id, successor.mutation_digest, payload, self.run_id, prior.revision, prior.mutation_id))
                    if result.rowcount != 1:
                        raise StaleCheckpoint("checkpoint compare-and-swap refused")
                for r in suffix:
                    conn.execute("INSERT INTO records VALUES (?,?,?,?,?,?)",
                                 (self.run_id, r.kind, r.ordinal, r.identity, r.birth_revision, r.payload))
                self._check()
                conn.commit()
        except _DisposalUncertain as exc:
            # Cannot run an authoritative fresh readback through a quarantined
            # process. Preserve the cause and seal, not a false acknowledgement.
            self._close_preserving(exc)
            raise StorageUncertain("local mutation outcome unresolved; handle sealed") from exc
        except sqlite3.Error:
            if successor is None:
                # No complete successor was prepared and no writes were
                # attempted. Do not pretend to have verified a predecessor
                # or classify this as a successful/ambiguous publication.
                # A quarantined close still seals through _check.
                self._check()
                raise
            try:
                self._check()
                with self.store._connection(readonly=True) as conn:
                    conn.execute("BEGIN")
                    actual, actual_frame = self.store._envelope(conn, self.run_id)
                    if actual == successor:
                        persisted = self.store._ordered_suffix(conn, self.run_id, revision, actual_frame)
                        count = conn.execute("SELECT COUNT(*) FROM records WHERE run_id=? AND birth_revision=?",
                                             (self.run_id, revision)).fetchone()[0]
                        if persisted != records or actual_frame != frame or count != len(suffix):
                            raise StoreError("successor suffix mismatch")
                        self.last_readback = True
                        return successor
                    if actual == prior:
                        if conn.execute("SELECT 1 FROM records WHERE run_id=? AND birth_revision=? LIMIT 1",
                                        (self.run_id, revision)).fetchone():
                            raise StoreError("attempted revision partly published")
                        for r in suffix:
                            if conn.execute("SELECT 1 FROM records WHERE run_id=? AND kind=? AND identity=?",
                                            (self.run_id, r.kind, r.identity)).fetchone():
                                raise StoreError("attempted identity present")
                        raise MutationNotApplied("local mutation not applied; recheck before retry") from None
            except MutationNotApplied:
                raise
            except (StoreError, OSError, sqlite3.Error):
                pass
            error = StorageUncertain("local mutation outcome unresolved; handle sealed")
            self._close_preserving(error)
            raise error from None
        return successor

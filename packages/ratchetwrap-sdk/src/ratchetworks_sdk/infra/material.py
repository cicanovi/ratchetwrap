"""Bounded local observations, structural staging and occurrence fences.

For a protected, singly-written local deployment. Inventory consumes a caller's
writer-closure observation. It cannot establish absence of other writers. Neither
the deployment fence nor the evidence projections are a grant or a scheduler.
"""
from contextlib import contextmanager
from dataclasses import dataclass
from hashlib import sha256
import json
import os
from pathlib import Path
import re
import secrets
import stat

from .checks import Source, State, acquire, decode
from .frames import FrameSet, put, relative


def plain(value):
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode()


def digest(data):
    return sha256(data).hexdigest()


def _need(ok, reason):
    if not ok:
        raise ValueError(reason)


def checked(path):
    p = Path(path).absolute()
    _need(p.resolve() == p, "linked or ambiguous workspace")
    return p


def destination(path, *protected):
    """Check separation only. Actual creators must use exclusive publication."""
    target = checked(path)
    for source in protected:
        base = checked(source)
        _need(not target.is_relative_to(base) and not base.is_relative_to(target), "overlapping destination")
    return target


def read(path, limit=10_000_000):
    path = Path(path)
    if not path.is_absolute():
        raise ValueError("absolute observation path required")
    try:
        row, = acquire(path.parent, Source("material", "1", str(path), "local"), (path.name,), limit=limit)
    except NotADirectoryError as error:
        raise ValueError("indirect observation path") from error
    if row.state is State.ABSENT:
        raise FileNotFoundError(path)
    _need(row.state is State.VERIFIED and row.data, f"Invalid {path.name}: {row.reason or 'empty'}")
    return row.data


def sync(directory):
    fd = os.open(directory, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def write(path, raw):
    """Exclusive evidence publication. An interrupted file is never overwritten."""
    if not path.is_absolute() or path.resolve() != path:
        raise ValueError("unsafe evidence destination")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with path.open("xb") as fp:
        fp.write(raw)
        fp.flush()
        os.fchmod(fp.fileno(), 0o400)
        os.fsync(fp.fileno())
    sync(path.parent)


def _mount(fd):
    info = Path(f"/proc/self/fdinfo/{fd}").read_text()
    mount, = [line for line in info.splitlines() if line.startswith("mnt_id:")]
    return mount


def _stamp(st):
    return st.st_dev, st.st_ino, st.st_size, st.st_ctime_ns, st.st_mtime_ns, st.st_nlink, st.st_mode


@dataclass(frozen=True)
class Inventory:
    """Closed recursive tree. Explicit empty directories count, extra entries fail."""
    layout: tuple[str, ...]
    empty: tuple[str, ...] = ()
    optional_empty: tuple[str, ...] = ()
    member: int = 16 << 20
    total: int = 256 << 20
    entries: int = 1024
    depth: int = 16
    minimum: int = 1
    text: bool = False

    def __post_init__(self):
        _need(type(self.text) is bool,"expected explicit text policy")
        for n, ceiling in [(self.member, 1<<30), (self.total, 1<<30), (self.entries, 65536), (self.depth, 64)]:
            _need(type(n) is int and 0 < n <= ceiling, "invalid tree limit")
        _need(type(self.minimum) is int and 0 <= self.minimum <= self.member, "invalid lower bound")
        names = set()
        for group in (self.layout, self.empty, self.optional_empty):
            _need(type(group) is tuple, "immutable inventory required")
            for name in group:
                path = relative(name)
                _need(len(path.parts) <= self.depth and path not in names, "aliased or deep path")
                names.add(path)
        parents = {p for name in names for p in name.parents if p.parts}
        _need(not names & parents and len(names | parents) <= self.entries, "ambiguous or excessive layout")

    def hashes(self, files):
        """Exact layout and aggregate bounds also apply before staging."""
        _need(type(files) is dict and set(files)==set(self.layout), "different material set")
        left = self.total
        for data in files.values():
            _need(type(data) is bytes and self.minimum <= len(data) <= min(left,self.member), "wrong member")
            if self.text:
                _need(b"\0" not in data, "binary material")
                data.decode("utf-8")
            left -= len(data)
        return {k:digest(v) for k,v in files.items()}

    def digest(self, files):
        return digest(plain(self.hashes(files)))

    def project(self, root):
        """Read a pinned subset of a trusted library, never attest its complete tree."""
        _need(not self.empty and not self.optional_empty and self.minimum>0,
              "project only nonempty named files")
        root = checked(root)
        left = self.total
        files = {}
        for name in self.layout:
            files[name] = read(root/name, min(self.member,left))
            left -= len(files[name])
        self.hashes(files)
        return files

    @classmethod
    def tools(cls, destination, sources, *, expected):
        """Pin explicit trusted paths under caller-selected local names, never a glob."""
        policy=cls(tuple(sources))
        files={}
        remaining=policy.total
        for name,path in sources.items():
            data=files[name]=read(path,min(remaining,policy.member))
            remaining-=len(data)
        return policy.stage(destination,files,expected=expected)

    def _mixed(self, fixed):
        _need(not set(self.layout)&fixed.keys(),"fixed and editable material overlap")
        return Inventory((*self.layout,*fixed),empty=self.empty,optional_empty=self.optional_empty,
                         member=max(self.member,16<<20),total=self.total,entries=self.entries,depth=self.depth)

    def stage_overlay(self, folder, files, fixed, *, expected):
        """Combine a subject-bound editable set and fixed independently trusted data."""
        policy=self._mixed(fixed)
        _need(self.digest(files)==expected,"stale proposal")
        values={**files,**fixed}
        return policy.stage(folder,values,expected=policy.hashes(values))

    def verify_overlay(self, folder, fixed, *, closed, expected):
        observed=self._mixed(fixed).capture(folder,closed=closed)
        _need(fixed.items()<=observed.items() and
              self.digest({k:observed[k] for k in self.layout})==expected,"changed workspace")

    def publish(self, files, destination):
        key = self.digest(files)
        self.stage(destination, files, expected=self.hashes(files))
        return key

    def copy(self, src, dest, *, closed, expected=None):
        destination(dest,src)
        files = self.capture(src, closed=closed)
        key = self.digest(files)
        _need(expected is None or expected==key, "unexpected source")
        self.publish(files,dest)
        self.capture(src,closed=closed,expected=self.hashes(files))
        return key

    @contextmanager
    def pinned(self, destination, files, *, expected):
        """Pin explicit files within an existing private staging area across use.

        Unlike stage(), extra entries are not inventoried. Appropriate for trusted
        workers sharing that area with logs, temporary files and other outputs.
        """
        path = checked(destination)
        _need(not self.empty and not self.optional_empty and self.minimum>0,
              "pin only nonempty named files")
        _need(path.is_dir() and self.hashes(files)==expected, "unexpected staging inputs")
        for key in self.layout:
            put(path,key,files[key])
        def check():
            _need(self.hashes(self.project(path))==expected,"changed pinned inputs")
        check()
        try:
            yield path
        finally:
            check()

    def capture(self, root, *, closed, expected=None):
        """Read through pinned descriptors. Require an independently supplied quiescent cut."""
        _need(closed is True, "unknown writer closure")
        path = checked(root)
        required = set(self.layout + self.empty)
        allowed = required | set(self.optional_empty)
        directories = {str(p) for name in required for p in relative(name).parents}
        directories.update(self.empty + self.optional_empty)
        missing = required.copy()
        files = {}
        remaining = self.total
        seen = 0
        stamps = {}
        flags = os.O_DIRECTORY | os.O_NOFOLLOW | os.O_RDONLY

        def inspect(fd, prefix, mount, again):
            nonlocal remaining, seen
            def pin(key, descriptor):
                _need(_mount(descriptor) == mount, "mount boundary")
                st = os.fstat(descriptor)
                if again:
                    _need(stamps.get(key) == _stamp(st), "changed member")
                else:
                    stamps[key] = _stamp(st)
                return st

            before = pin(prefix, fd)
            with os.scandir(fd) as entries:
                for item in entries:
                    key = prefix + item.name
                    seen += 1
                    _need(seen <= self.entries and (key in allowed or key in directories), "unexpected member")
                    missing.discard(key)
                    if key in directories:
                        child = os.open(item.name, flags, dir_fd=fd)
                        try:
                            inspect(child, key+"/", mount, again)
                        finally:
                            os.close(child)
                        continue
                    ref = os.open(item.name, os.O_PATH | os.O_NOFOLLOW, dir_fd=fd)
                    try:
                        st = pin(key, ref)
                        _need(stat.S_ISREG(st.st_mode) and st.st_nlink == 1, "not a single-link file")
                        if not again:
                            _need(self.minimum <= st.st_size <= min(remaining,self.member), "member byte limit")
                            with open(f"/proc/self/fd/{ref}", "rb") as source:
                                data = source.read(st.st_size + 1)
                            _need(len(data) == st.st_size and _stamp(os.fstat(ref)) == _stamp(st), "unstable read")
                            files[key] = data
                            remaining -= len(data)
                    finally:
                        os.close(ref)
            _need(_stamp(os.fstat(fd)) == _stamp(before), "directory changed")

        try:
            rootfd = os.open(path, flags)
            try:
                mount = _mount(rootfd)
                for again in (False, True):
                    seen = 0
                    missing = required.copy()
                    inspect(rootfd, "", mount, again)
                    _need(not missing and _stamp(path.lstat()) == stamps[""] and path.resolve() == path, "tree drift")
            finally:
                os.close(rootfd)
        except OSError as exc:
            raise ValueError("inaccessible or unstable tree") from exc
        hashes = self.hashes(files)
        if expected is not None:
            _need(expected == hashes, "material digest mismatch")
        return {name: files[name] for name in self.layout}

    def stage(self, root, files, *, expected):
        """Write to a new exclusive private workspace, then re-read its exact bytes."""
        root = checked(root)
        _need(self.hashes(files)==expected, "wrong staged material")
        root.mkdir(mode=0o700, parents=True)
        for key in self.empty:
            (root/key).mkdir(mode=0o700, parents=True)
        for key in self.layout:
            put(root, key, files[key])
        self.capture(root, closed=True, expected=expected)
        return root




@dataclass(frozen=True)
class Artifacts:
    """Link a worker return to a larger, independently recomputable evidence set.

    Inventory enforces the closed tree at each boundary. A report may include
    arbitrary application observations. This verifies bytes, not the observation.
    """
    links: tuple[tuple[str,str], ...]
    preview: str | None = None
    optional_empty: tuple[str, ...] = ()

    def __post_init__(self):
        _need(type(self.links) is tuple and all(type(x) is tuple and len(x)==2 and
              type(x[0]) is str and x[0] for x in self.links) and
              len(dict(self.links))==len(self.links),"invalid artifact references")
        Inventory(tuple(name for _,name in self.links),optional_empty=self.optional_empty)
        if self.preview is not None:
            relative(self.preview)

    def verify(self, folder, report):
        try:
            files = report["files"]
            if self.preview:
                _need(report["preview"]==self.preview and report["preview_sha256"]==files[self.preview],
                      "unbound disclosure")
            self._check(folder,files)
        except (KeyError,TypeError,OSError) as exc:
            raise ValueError("invalid evidence set") from exc

    def _check(self, folder, files):
        _need(type(files) is dict, "missing output map")
        Inventory(tuple(files),optional_empty=self.optional_empty).capture(folder,closed=True,expected=files)

    def receipt(self, outputs, **facts):
        """Project named artifact links. The receiver independently checks all bytes."""
        aliases={key:outputs[name] for key,name in self.links}
        _need(not aliases.keys() & facts.keys() and "outputs" not in facts,"conflicting receipt")
        return dict(aliases,outputs=outputs,**facts)

    def inspect(self, folder, receipt, *, prior=None):
        """Call before domain inspection. Reject extra, replaced or stale artifacts."""
        files = receipt["outputs"]
        if prior is None:
            self._check(folder,files)
        else:
            self.verify(folder,prior)
            _need(files.items() <= prior["files"].items(),"receipt diverged from evidence")
        _need(all(receipt[k]==files[name] for k,name in self.links), "changed result link")
        return dict(files)

    def complete(self, folder, originals, additions, report, *, prior=None):
        """Publish once, or check a recomputation in read-only mode with prior."""
        _need(not (originals.keys() & additions.keys()), "overlapping evidence")
        files = dict(originals, **Inventory(tuple(additions)).hashes(additions))
        Inventory(tuple(files),optional_empty=self.optional_empty)
        if prior is None:
            for name,raw in additions.items():
                put(folder,name,raw)
        result = dict(report,files=files)
        if self.preview:
            result.update(preview=self.preview,preview_sha256=files[self.preview])
        self.verify(folder,result)
        _need(prior is None or plain(prior)==plain(result), "changed independent observation")
        return result


@dataclass(frozen=True)
class Evidence:
    """Negative evidence with checked projected fields. Never grants eligibility."""
    identity: tuple[str, ...]
    detail_limit: int = 12

    def archive(self, path, original, *, fields, diagnostics, provenance, snapshot,
                phase, transform, current, retained):
        """Publish an adverse, possibly incomplete return under the caller's fence.

        Issuing an archive makes no statement about an operation's release. A None
        transform means no produced return was expected at this boundary.
        """
        folder=checked(path).parent
        folder.mkdir(parents=True,mode=0o700)
        outputs=(provenance or {}).get("outputs") or snapshot(original)
        views=transform(original,folder,outputs) if transform is not None else []
        key,absent=phase
        state=absent if transform is None else ("RETURNED" if provenance else "PARTIAL" if outputs else "MISSING")
        if current and current not in retained:
            current=retained[-1] if retained else None
        return self.record(path,dict(fields,**{key:state},incumbent=current,eligible=False,
                                   views=views,outputs=outputs,provenance=provenance,diagnostics=diagnostics))

    def reopen(self, path, original, row, *, phase, derivatives, **basis):
        record=self.verify(path,row,**basis)
        self.require(original,record["outputs"])
        key,absent=phase
        if record[key]==absent:
            _need(record["views"]==[],"unearned derivatives")
        else:
            derivatives.verify(path.parent,record["views"],record["outputs"])
        return record

    def project(self, record):
        output = record["outputs"]
        details = record["diagnostics"]
        _need(record["eligible"] is False and type(details) is list and details, "expected adverse facts")
        return dict({key:record[key] for key in self.identity}, eligible=False,
                    evidence=digest(plain(record)), diagnostic=details[0]["code"],
                    diagnostics=details[:self.detail_limit], diagnostic_count=len(details),
                    outputs=digest(plain(output)) if output else None)

    def record(self, path, facts):
        row = self.project(facts)
        write(path, plain(facts))
        return row

    def verify(self, path, row, **basis):
        raw = read(path, 4 << 20)
        meta = decode(raw, limit=4 << 20)
        _need(digest(raw) == row["evidence"] and plain(self.project(meta)) == plain(row)
              and all(plain(meta[k]) == plain(v) for k,v in basis.items()), "wrong evidence link")
        return meta

    @staticmethod
    def observe(folder, names, *, limit=16<<20):
        """Best available partial facts. Missing keys never imply absent work."""
        result = {}
        for name in names:
            key = relative(name)
            try:
                result[name] = digest(read(folder/key,limit))
            except (ValueError,OSError,RuntimeError):
                continue
        return result

    @staticmethod
    def require(folder, expected, *, limit=16<<20):
        _need(Evidence.observe(folder, expected, limit=limit) == expected, "changed artifact")



@dataclass(frozen=True)
class Derivatives:
    """Explicit detached representations of untrusted outputs for inspection.

    The caller supplies a trusted sanitizer and fixed target names. Neither
    successful decoding nor these annotations confer eligibility.
    """
    dimension: str
    entries: tuple[tuple[str|int,str,str], ...]
    limit: int

    def __post_init__(self):
        _need(type(self.dimension) is str and self.dimension and self.dimension not in
              ("state","file","preview_sha256","original_sha256"), "ambiguous dimension")
        _need(type(self.entries) is tuple and 0<len(self.entries)<=1024 and
              all(type(x) is tuple and len(x)==3 and type(x[0]) in (int,str) for x in self.entries)
              and len({x[0] for x in self.entries})==len(self.entries), "invalid derivative roster")
        for i in (1,2):
            Inventory(tuple(x[i] for x in self.entries),member=self.limit)

    def create(self, folder, output, transform, *, expected=None, invalid=()):
        views=[]
        for name,key,target in self.entries:
            row={self.dimension:name,"state":"UNAVAILABLE"}
            try:
                raw=read(folder/key,self.limit)
                row["original_sha256"]=digest(raw)
                if expected is not None and row["original_sha256"]!=expected.get(key):
                    row["state"]="IDENTITY_MISMATCH"
                    continue
                clean=transform(raw)
                _need(type(clean) is bytes and 0<len(clean)<=self.limit, "invalid derivative")
                write(output/target,clean)
                row.update(state="DECODED_ONLY",file=target,preview_sha256=digest(clean))
            except FileNotFoundError:
                row["state"]="MISSING"
            except (ValueError,OSError,OverflowError,RuntimeError,*invalid):
                row["state"]="UNSAFE_OR_INVALID"
            finally:
                views.append(row)
        return views

    def verify(self, folder, views, expected):
        for row,(name,key,target) in zip(views,self.entries,strict=True):
            _need(plain(row[self.dimension])==plain(name), "changed derivative roster")
            if row["state"]=="DECODED_ONLY":
                _need(row["file"]==target and row["original_sha256"]==expected.get(key)
                      and digest(read(folder/target,self.limit))==row["preview_sha256"],"changed derivative")
            else:
                _need(row["state"] in ("MISSING","IDENTITY_MISMATCH","UNSAFE_OR_INVALID")
                      and "file" not in row and "preview_sha256" not in row, "unverified derivative")


def _hex(value):
    return type(value) is str and re.fullmatch(r"[a-f0-9]{64}", value)


@dataclass(frozen=True)
class Workspace:
    """Per-deployment local admission fence. Caller supplies a protected private root.

    An input projection is read-only. Invoke admit only in the native admitted leaf.
    Claims are stable across tickets within this namespace. Ambiguous completion
    deliberately strands the claim. A diagnosis never clears it or enables retry.
    """
    root: Path
    declaration: str
    placement: tuple[str,...]
    claim: str

    def __post_init__(self):
        _need(self.root.is_absolute() and _hex(self.declaration) and self.placement
              and type(self.placement) is tuple and all(type(v) is str and v.strip()
              for v in (self.claim,*self.placement)), "incomplete declaration")

    @staticmethod
    def initialize(root):
        path = checked(root)
        path.mkdir(parents=True, mode=0o700, exist_ok=True)
        _need(os.getuid() == path.stat().st_uid and not path.stat().st_mode & 0o077, "protected root required")
        write(path/"namespace", secrets.token_hex(32).encode())
        return Workspace.namespace(path)

    @staticmethod
    def namespace(root):
        ns = read(checked(root)/"namespace",64).decode("ascii")
        _need(_hex(ns), "invalid namespace")
        return ns

    def prepare(self, value, visit, subject):
        _need(type(value) is dict and "_ticket" not in value and type(visit) is int and visit >= 0
              and type(subject) is str and subject.strip(), "invalid occurrence")
        base = dict(namespace=self.namespace(self.root), declaration=self.declaration,
                    placement=list(self.placement), claim=self.claim, visit=visit, subject=subject)
        # Payload changes cannot mint a second launch for the same occurrence.
        return dict(value, _ticket=dict(base, basis=digest(plain(value)), key=digest(plain(base))))

    def validate(self, prepared):
        ticket = prepared["_ticket"]
        value = {k:v for k,v in prepared.items() if k != "_ticket"}
        actual = self.prepare(value,ticket["visit"],ticket["subject"])
        _need(plain(actual) == plain(prepared), "different occurrence")
        return ticket

    @contextmanager
    def admit(self, value):
        ticket = self.validate(value)
        value.pop("_ticket")
        base = self.root/"operations"
        base.mkdir(mode=0o700, exist_ok=True)
        sync(self.root)
        holder = base/("busy-"+digest(self.claim.encode()))
        path = base/ticket["key"]
        _need(not path.exists(), "attempt already claimed")
        write(holder, plain(ticket))
        path.mkdir(mode=0o700)
        sync(base)
        write(path/"entry", plain(ticket))
        attempt = _Visit(path, ticket)
        yield attempt
        _need(attempt.completed, "work returned without receipt")
        _need(read(holder) == plain(ticket), "resource fence changed")
        holder.unlink()
        sync(base)


class _Visit:
    def __init__(self,path,ticket):
        self.path = path
        self.ticket = ticket
        self.completed = False

    def receipt(self, result):
        """Called after the admitted worker returns. Records identity only, no release grant."""
        write(self.path/"return", plain(dict(key=self.ticket["key"], result=digest(plain(result)))))
        self.completed = True


@dataclass(frozen=True)
class Attempts:
    """Read-only material history. A receipt does not imply a successful settlement."""
    workspace: Workspace

    @staticmethod
    def ordered(rows):
        attempts = sorted(rows, key=lambda r:r["revision"])
        for number, row in enumerate(attempts):
            _need(type(row["revision"]) is int and row["revision"] == number
                  and type(row["eligible"]) is bool, "duplicate or absent revision")
        return attempts

    @staticmethod
    def inventory(verified, rejected, *, default_source):
        """Join two caller-attested streams. Does not verify a candidate or confer acceptance."""
        rows = []
        for row in verified:
            _need(row.get("eligible", True) is True, "ineligible candidate")
            rows.append(dict(revision=row["revision"], identity=row["identity"],
                             source=row.get("source", default_source), disposition="ELIGIBLE", eligible=True))
        for row in rejected:
            _need(row["eligible"] is False and row["disposition"] != "ELIGIBLE", "invalid adverse record")
            rows.append(dict(revision=row["revision"], identity=row["evidence"],
                             source=row["source"], disposition=row["disposition"], eligible=False))
        return Attempts.ordered(rows)

    @staticmethod
    def reconcile(verified, rejected, *, scope, expected, check_issue, default_source):
        """Check complete correspondence, group membership and original adverse evidence."""
        # A producer may recycle its buffers. Own the JSON containers, but never
        # copy or compare opaque callback metadata through arbitrary user hooks.
        def capture(value):
            if isinstance(value, dict):
                return {key: capture(v) for key, v in value.items()}
            if isinstance(value, list):
                return [capture(v) for v in value]
            if isinstance(value, tuple):
                return tuple(capture(v) for v in value)
            return value

        def fields(item):
            if hasattr(item, "keys") and hasattr(item, "__getitem__"):
                return {key: item[key] for key in item.keys()}
            _need(hasattr(item, "items") and hasattr(item, "__getitem__"), "expected a mapping")
            return dict(item.items())

        def unchanged(value, saved):
            if value is saved:
                return True
            if isinstance(value, dict) and type(saved) is dict:
                return len(value) == len(saved) and all(
                    (k is key or type(k) is type(key) is str and k == key) and unchanged(v, old)
                    for (k, v), (key, old) in zip(value.items(), saved.items()))
            if ((isinstance(value, list) and type(saved) is list)
                    or (isinstance(value, tuple) and type(saved) is tuple)):
                return len(value) == len(saved) and all(
                    unchanged(v, old) for v, old in zip(value, saved))
            return False

        def observe(stream):
            while True:
                try:
                    item = next(stream)
                except StopIteration:
                    return
                yield item, capture(fields(item))

        _need(scope, "incomplete attempt history")
        basis = [(k, plain(v)) for k, v in scope.items()]
        summary, source = plain(expected), capture(default_source)
        first = iter(verified)
        _need(first is not rejected, "shared attempt iterator")
        second = iter(rejected)
        _need(first is not second, "shared attempt iterator")
        accepted = [row for _, row in observe(first)]
        issues = list(observe(second))
        rows = Attempts.inventory(accepted, (row for _, row in issues), default_source=source)
        _need(plain(rows) == summary, "incomplete attempt history")
        for item in (*accepted, *(row for _, row in issues)):
            _need(all(plain(item[k]) == v for k, v in basis), "wrong subject")
        # Do not lend the verifier mutable inventory fields, even for recycled rows.
        for original, saved in issues:
            issue = original if unchanged(fields(original), saved) else capture(saved)
            _need(check_issue(issue) is not False, "unverified issue")
        return rows

    @staticmethod
    def pending(payload, *, subject, locate, snapshot, check_issue, default_source,
                verified="reviews", rejected="issues"):
        """Detached observation of a parked or unsealed child. Never issue missing returns."""
        state=(payload.get("value") or {}).get("envelope",{}).get("payload")
        if type(state) is not dict or not {subject,"revision"}<=state.keys():
            return None
        node=payload["node"]
        revision,source=locate(node,state)
        _need(type(revision) is int and revision>=0,"invalid pending occurrence")
        issues=list(state.get(rejected,()))
        for issue in issues:
            _need(issue[subject]==state[subject] and check_issue(issue) is not False,"unverified issue")
        attempts=Attempts.inventory(state.get(verified,()),issues,default_source=default_source)
        if revision>=len(attempts):
            data=snapshot(state[subject],revision)
            status="AWAITING_DECISION" if payload["state"]=="waiting" else "UNSETTLED"
            attempts.append(dict(revision=revision,eligible=False,source=source,outputs=data,disposition=status))
        return {subject:state[subject],"attempts":attempts,"node":node,"state":payload["state"],
                rejected:issues,"run":payload["run_id"]}

    def inspect(self, store, run, prepared):
        import ratchetworks as rw
        _need(type(store) is rw.SQLiteStore, "original protected store required")
        ticket = self.workspace.validate(prepared)
        path = self.workspace.root/"operations"/ticket["key"]
        def heads():
            return {k:store.inspect(k)["revision"] for k in store.runs()}
        before = heads()
        _need(run in before, "missing run")
        hits = {}
        cuts = []
        output = None
        for rid,last in before.items():
            cursor = -1
            while cursor < last:
                page = store.history(rid,after=cursor,limit=8)
                _need(page, "missing native history")
                for revision,data in page:
                    _need(revision == cursor+1 and data["run_id"]==rid, "changed history")
                    cursor = revision
                    capture = data["capture"]
                    if not capture:
                        continue
                    actual = capture["invocation"]["envelope"]["payload"]
                    if type(actual) is not dict or (actual.get("_ticket") or {}).get("key") != ticket["key"]:
                        continue
                    _need(rid == run and plain(actual) == plain(prepared) and
                          capture["node"] == ticket["placement"][-1], "conflicting occurrence")
                    op = capture["operation_id"]
                    key = (rid, op, capture["id"])
                    _need(plain(hits.setdefault(key, capture)) == plain(capture), "changed capture")
                    cuts.append((revision,data["phase"]))
                    semantic = data["semantic"] or {}
                    if semantic.get("value") is not None and semantic.get("result_origin") != "recovered":
                        observed = digest(plain(semantic["value"]["envelope"]["payload"]))
                        _need(output is None or output==observed, "ambiguous native value")
                        output = observed
        _need(len(hits) == 1 and before == heads(), "no unique stable capture")
        physical = self.observe(prepared)
        _need(physical["entry"] is None or any(p=="intent" for _,p in cuts), "unadmitted attempt")
        _need(output is None or (physical["return"] or {}).get("result")==output, "changed observation")
        head = store.payload(run)
        _need(heads()==before and self.observe(prepared)==physical, "unstable cut")
        return dict(run=run, revision=before[run], capture=next(iter(hits.values())), phases=cuts,
                    facts=physical, manifest=head["manifest"], holds=head["holds"],
                    events=[e for e in head["events"] if e["operation_id"]==op],
                    settlements=[s for s in head["settlements"] if s["operation_id"]==op])

    def observe(self, prepared):
        ticket = self.workspace.validate(prepared)
        path = self.workspace.root/"operations"/ticket["key"]
        facts = {}
        for name in ("entry","return"):
            try:
                facts[name] = decode(read(path/name), limit=10_000_000)
            except FileNotFoundError:
                facts[name] = None
        _need(facts["entry"] is None or plain(facts["entry"])==plain(ticket), "changed entry")
        returned = facts["return"]
        if returned is not None:
            _need(facts["entry"] is not None and set(returned)=={"key","result"} and
                  returned["key"]==ticket["key"] and _hex(returned["result"]), "unmatched return")
        return facts

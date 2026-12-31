"""Canonical local JSON evidence, projected only against an independent basis."""
from dataclasses import dataclass
import os

from ..utilities.candidates import Basis
from .checks import decode
from .material import checked, digest, plain, read, sync


@dataclass(frozen=True, slots=True)
class Records:
    """Versioned occurrences in an application-owned, protected local directory.

    The authenticated digest comes from a separate trusted record. Publication
    is exclusive, with the owner retaining write access. Crashes may leave an
    orphan. A verified file alone cannot authorize an outcome.
    """
    producer: str
    owner: str
    subject: str
    revision: str
    limit: int = 16 << 20

    def __post_init__(self):
        keys = (self.owner, self.subject, self.revision)
        if (len(set(keys)) != 3 or any(type(k) is not str or not k for k in (*keys,self.producer))
                or type(self.limit) is not int or not 0 < self.limit <= 1 << 30):
            raise ValueError("distinct record keys, producer and bounded read required")

    def basis(self, owner, subject, revision, pin):
        if type(revision) is not int or revision < 0:
            raise ValueError("invalid revision")
        return Basis(owner, self.producer, subject, str(revision), pin)

    @staticmethod
    def require(path, pin, *, limit):
        raw = read(path, limit)
        if digest(raw) != pin:
            raise ValueError("changed disclosure or record")
        return raw

    def verify(self, path, owner, subject, revision, pin):
        expected = self.basis(owner,subject,revision,pin)
        row = decode(self.require(path, pin, limit=self.limit), limit=self.limit)
        expected.require(self.basis(row[self.owner],row[self.subject],row[self.revision],digest(plain(row))))
        return row

    def publish(self, path, row):
        raw = plain(row)
        key = self.basis(row[self.owner],row[self.subject],row[self.revision],digest(raw))
        if len(raw) > self.limit or plain(decode(raw, limit=self.limit)) != raw:
            raise ValueError("noncanonical or oversized record")
        with checked(path).open("xb") as stream:
            stream.write(raw)
            stream.flush()
            os.fchmod(stream.fileno(), 0o600)
            os.fsync(stream.fileno())
        sync(path.parent)
        return key.digest

    def plan(self, directory, *, artifacts, report, order=None, source=None,
             fallback=None, rejection=None, phase=None, snapshot=None, views=None,
             transform=None, preview_limit=8 << 20, layout=None):
        """Compose an occurrence layout with a cold read and optional adverse views.

        The caller supplies reviewed records, actual domain validation and the
        *independent* reference to check. This does not make files trustworthy.
        `source` names the version and proposal roots, a report pin and a reader.
        Records with no associated material still use publish/verify directly.
        """
        return _Plan(self, directory, artifacts, report, order, source, fallback,
                     rejection, phase, snapshot, views, transform, preview_limit, layout)


def _slot(value):
    from .frames import relative
    if len(relative(value).parts)!=1:
        raise ValueError("expected one material slot")
    return value


@dataclass(frozen=True, slots=True)
class _Plan:
    records: Records
    directory: str
    artifacts: object
    report: str
    order: str | None
    source: tuple | None
    fallback: str | None
    rejection: tuple | None
    phase: tuple | None
    snapshot: object
    views: object
    transform: object
    preview_limit: int
    layout: object

    def __post_init__(self):
        from .material import Artifacts,Inventory
        fields = (self.records.owner,self.records.subject,self.records.revision,
                  self.report,"parent","provenance","identity","source","order_sha256")
        if (not isinstance(self.artifacts, Artifacts) or len(set(fields))!=len(fields)
                or not all(type(k) is str and k for k in fields)
                or type(self.preview_limit) is not int or not 0<self.preview_limit<=1<<30):
            raise ValueError("ambiguous record schema")
        if self.layout is not None and not callable(self.layout):
            raise TypeError("expected a trusted inventory declaration")
        paths=[_slot(self.directory)]
        if self.order is not None:
            paths.append(_slot(self.order))
        if self.source is not None:
            if (type(self.source) is not tuple or len(self.source)!=4
                    or not (callable(self.source[3]) or isinstance(self.source[3],Inventory))
                    or type(self.source[2]) is not str or not self.source[2]):
                raise ValueError("explicit source slots, report key and reader required")
            paths.extend(_slot(key) for key in self.source[:2])
        if self.rejection is not None:
            if type(self.rejection) is not tuple or len(self.rejection)!=2:
                raise ValueError("adverse root and file required")
            paths.append(_slot(self.rejection[0]))
            _slot(self.rejection[1])
            reserved={"proposal","source_location","incumbent","disposition","plan_sha256",
                      "outputs","eligible","views","diagnostics","evidence","diagnostic","diagnostic_count"}
            if (reserved.intersection(fields) or self.records.revision!="revision" or type(self.phase) is not tuple or len(self.phase)!=2
                    or not all(type(k) is str and k for k in self.phase)
                    or self.phase[0] in {*fields,*reserved}
                    or not callable(self.snapshot) or not callable(self.views)
                    or not callable(self.transform)):
                raise ValueError("incomplete adverse contract")
        elif any(x is not None for x in (self.phase,self.snapshot,self.views,self.transform)):
            raise ValueError("unbound adverse handling")
        if len(set(paths))!=len(paths):
            raise ValueError("overlapping occurrence roots")

    def expected(self,*keys):
        """Select a reviewed input-independent inventory, never the emitter's listing."""
        from .material import Inventory
        from .frames import FrameSet
        if not callable(self.layout) or any(type(k) not in (str,int,bool) for k in keys):
            raise ValueError("missing or ambiguous layout")
        result=self.layout(*keys)
        if type(result) not in (Inventory,FrameSet):
            raise TypeError("select a closed inventory or ordered frames")
        return result

    def incomplete(self,path,facts):
        """Publish an exclusive adverse observation, without implying nonentry or release."""
        from .material import write
        if type(facts) is not dict or not facts or {"outputs","eligible","identity"} & facts.keys():
            raise ValueError("expected scoped partial observations")
        write(path,plain(facts))

    def _location(self, root, directory, subject, revision):
        if type(revision) is not int or revision<0:
            raise ValueError("invalid revision")
        return checked(checked(root)/directory/_slot(subject)/f"v{revision:02d}")

    def path(self, root, subject, revision):
        return self._location(root,self.directory,subject,revision)

    def _occurrence(self, state):
        return state[self.records.subject], state[self.records.revision]

    def destination(self, root, state):
        folder=self.path(root,*self._occurrence(state))
        if (checked(folder)!=folder or folder.exists() or folder.with_suffix(".json").exists()
                or folder.with_suffix(".json").is_symlink()):
            raise ValueError("unsafe or occupied candidate directory")
        return folder

    def _pin(self, root):
        return digest(read(root/self.order)) if self.order is not None else None

    def _scope(self, root, subject, revision):
        return {self.records.owner:root.name,self.records.subject:subject,self.records.revision:revision}

    def commit(self, root, state, report, provenance, **extra):
        subject,rev=self._occurrence(state)
        folder=self.path(root,subject,rev)
        row=self._scope(root,subject,rev)
        row.update(parent=state.get("identity"),provenance=provenance)
        row[self.report]=report
        if self.order is not None:
            row["order_sha256"]=self._pin(root)
        if row.keys() & extra.keys() or "identity" in extra:
            raise ValueError("cannot overwrite occurrence evidence")
        row.update(extra)
        self._verify_source(root,subject,rev,row,row)
        self.artifacts.verify(folder,report)
        return self.records.publish(folder.with_suffix(".json"),row)

    def _materials(self):
        from .material import Inventory
        if self.source is None or not isinstance(self.source[3],Inventory):
            raise ValueError("a material inventory is required")
        return self.source[3]

    def _source_pin(self,path):
        profile=self.source[3]
        if callable(profile):
            return profile(path)
        return profile.digest(profile.capture(path,closed=True))

    def seed(self,root,state):
        """Read the authorized parent material at the stated occurrence."""
        profile=self._materials()
        path=self._location(root,self.source[0],*self._occurrence(state))
        files=profile.capture(path,closed=True)
        if profile.digest(files)!=state["source"]:
            raise ValueError("stale parent")
        return files

    def contribute(self,root,packet,files,*,editable):
        """Publish exactly the authorized proposal set. No successful capture implied."""
        if type(editable) is not bool:
            raise ValueError("explicit edit permission required")
        seed=self.seed(root,packet)
        if not editable:
            if seed!=files:
                raise ValueError("read-only proposal changed")
            return None
        target=root/self.source[1]/_slot(packet["ticket"])
        return self._materials().publish(files,target)

    def capture(self,root,state,revision):
        """After validation in a separate admission, copy only the exact proposal."""
        profile=self._materials()
        from .material import _hex
        subject,current=self._occurrence(state)
        if (not _hex(state.get("proposed")) or type(current) is not int or type(state["attempt"]) is not int
                or not 0<=current<=state["attempt"] or revision!=state["attempt"]+1
                or state["proposal"]!=state["incoming"] or state["proposal"]!=state["prepared"]
                or state.get("quota") or state.get("defect")):
            raise ValueError("not the current accepted proposal")
        src=checked(root)/self.source[1]/_slot(state["proposal"])
        dest=self._location(root,self.source[0],subject,revision)
        return profile.copy(src,dest,closed=True,expected=state["proposed"])

    def _verify_source(self,root,subject,revision,record,row):
        if "source" not in record:
            if "source" in row:
                raise ValueError("unearned source")
            return
        if self.source is None:
            raise ValueError("source contract not declared")
        versions,_,key,_=self.source
        value=self._source_pin(self._location(root,versions,subject,revision))
        if not value==record["source"]==record[self.report][key]==row.get("source",value):
            raise ValueError("changed source")

    def check(self, root, row, *, read=False, record_only=False):
        """Recheck all material for this exact occurrence. Never release unverified previews."""
        subject,rev=self._occurrence(row)
        folder=self.path(root,subject,rev)
        meta=self.records.verify(folder.with_suffix(".json"),root.name,subject,rev,row["identity"])
        if self.order is not None and meta["order_sha256"]!=self._pin(root):
            raise ValueError("changed order")
        self._verify_source(root,subject,rev,meta,row)
        report=meta[self.report]
        self.artifacts.verify(folder,report)
        if record_only or self.artifacts.preview is None:
            return meta
        sheet=folder/self.artifacts.preview
        return self.records.require(sheet,report["preview_sha256"],limit=self.preview_limit) if read else sheet

    def _archive(self,root,subject,rev):
        from .material import Evidence
        if self.rejection is None:
            raise ValueError("undeclared rejection policy")
        folder,name=self.rejection
        key=self._location(root,folder,subject,rev)/name
        evidence=Evidence((self.records.subject,"revision","source","source_location",
                           "proposal","incumbent",self.phase[0],"disposition"))
        return evidence,key

    def freeze(self,root,state,category,details,*,provenance=None,proposal=False,reported=None):
        """Keep a rejected attempt at its own ordinal, including failed proposals."""
        subject,rev=self._occurrence(state)
        if proposal:
            n=state["attempt"]
            if type(n) is not int or n<rev:
                raise ValueError("invalid high-water mark")
            rev=n+1
        evidence,dest=self._archive(root,subject,rev)
        ticket=state.get("incoming" if proposal else "proposal")
        pin=reported if proposal else state.get("source",self.fallback)
        where="unavailable" if proposal else "original"
        if self.source is not None:
            versions,incoming,_,_=self.source
            if proposal and pin and ticket and self._source_pin(root/incoming/_slot(ticket))==pin:
                where=incoming
            if not proposal and "source" in state:
                if self._source_pin(self._location(root,versions,subject,rev))!=pin:
                    raise ValueError("rejected source differs from captured version")
                where=versions
        elif proposal or "source" in state:
            raise ValueError("undeclared source")
        fields=self._scope(root,subject,rev)
        fields.update(source=pin,source_location=where,proposal=ticket,
                      disposition=category,plan_sha256=self._pin(root))
        return evidence.archive(dest,self.path(root,subject,rev),fields=fields,
            diagnostics=details,provenance=provenance,phase=self.phase,
            current=state.get("identity"),retained=[r["identity"] for r in state.get("reviews",())],
            snapshot=lambda src:self.snapshot(src,subject),
            transform=None if proposal else lambda src,target,pins:self.transform(src,subject,target,pins))

    def rejected(self,root,row):
        subject,rev=self._occurrence(row)
        evidence,dest=self._archive(root,subject,rev)
        meta=evidence.reopen(dest,self.path(root,subject,rev),row,phase=self.phase,
            derivatives=self.views(subject),plan_sha256=self._pin(root),**self._scope(root,subject,rev))
        where=meta["source_location"]
        if where not in ("original","unavailable"):
            if self.source is None or where not in self.source[:2]:
                raise ValueError("unknown source location")
            versions,incoming,_,_=self.source
            path=(self._location(root,versions,subject,rev) if where==versions else
                  root/incoming/_slot(meta["proposal"]))
            if self._source_pin(path)!=meta["source"]:
                raise ValueError("changed rejected source")
        return meta

    def inventory(self,verified,rejected):
        from .material import Attempts
        return Attempts.inventory(verified,rejected,default_source=self.fallback)

    def verify_item(self,root,item):
        from .material import Attempts
        key=self.records.subject
        return Attempts.reconcile(item["options"],item["issues"],scope={key:item[key]},
             expected=item["attempts"],check_issue=lambda r:self.rejected(root,r),default_source=self.fallback)

    def pending(self,root,payload,*,locate):
        from .material import Attempts
        if self.rejection is None:
            raise ValueError("pending evidence requires an adverse profile")
        return Attempts.pending(payload,subject=self.records.subject,locate=locate,
            default_source=self.fallback,check_issue=lambda r:self.rejected(root,r),
            snapshot=lambda s,r:self.snapshot(self.path(root,s,r),s))


RecordPlan = _Plan                                       # public name; the class and its pickled path are unchanged

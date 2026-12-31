"""Pure snapshot predicates. Explicit local observation is a separate caller duty.

Trusted callbacks must be deterministic, side-effect free and revisioned by
the author. No inventory, hash or Finding grants authority. File observations
are point reads under a trusted stable directory, not an atomic tree snapshot.
"""
from __future__ import annotations

from dataclasses import dataclass, replace
from enum import StrEnum
from hashlib import sha256
import json
import math
import os
from pathlib import Path
import stat
from typing import Callable


def _labels(*values):
    if not all(type(s) is str and s.strip() for s in values):
        raise ValueError("nonempty labels required")


def _immutable(value):
    if type(value) is tuple:
        for part in value:
            _immutable(part)
    elif type(value) is float:
        if not math.isfinite(value):
            raise ValueError("finite value required")
    elif type(value) not in (bytes, str, int, bool, type(None)):
        raise TypeError("use immutable scalars or tuples, project other values explicitly")


@dataclass(frozen=True)
class Source:
    subject: str
    revision: str
    occurrence: str
    producer: str

    def __post_init__(self):
        _labels(self.subject,self.revision,self.occurrence,self.producer)


@dataclass(frozen=True)
class Snapshot:
    source: Source
    value: object

    def __post_init__(self):
        if type(self.source) is not Source:
            raise TypeError("explicit source required")
        _immutable(self.value)


class State(StrEnum):
    VERIFIED="verified"
    INVALID="invalid"
    UNKNOWN="unknown"
    ABSENT="absent"
    CONFLICT="conflict"


@dataclass(frozen=True)
class Finding:
    path: tuple[str,...]
    source: Source
    state: State
    reason: str
    version: str


def verified(findings):
    rows=tuple(findings)
    return bool(rows) and all(type(r) is Finding and r.state is State.VERIFIED for r in rows)


@dataclass(frozen=True)
class Check:
    """Named leaf, same-value product or explicit projection.

    Leaf returns a strict boolean. Projectors return a Snapshot and must
    match the independently specified child basis. Paths are structural.
    """
    name: str
    accepts: type
    version: str
    predicate: Callable | None = None
    parts: tuple[Check,...] = ()
    project: Callable | None = None
    basis: Callable | None = None

    def __post_init__(self):
        _labels(self.name,self.version)
        if self.accepts not in (int,str,bool,float,bytes,tuple,type(None)) or type(self.parts) is not tuple:
            raise TypeError("unsupported check input")
        if not all(type(p) is Check for p in self.parts) or len({p.name for p in self.parts})!=len(self.parts):
            raise ValueError("duplicate or invalid child")
        if self.project is not None:
            if not (callable(self.project) and callable(self.basis) and len(self.parts)==1 and self.predicate is None):
                raise ValueError("projection requires one child and basis")
        elif self.basis is not None or (self.parts and self.predicate is not None):
            raise ValueError("ambiguous declaration")
        elif self.parts:
            if any(p.accepts is not self.accepts for p in self.parts):
                raise TypeError("product requires compatible inputs")
        elif not callable(self.predicate):
            raise ValueError("empty product or missing predicate")

    @classmethod
    def all(cls, name, *checks, version="1"):
        """A non-empty product of named checks over exactly the same type."""
        if not checks or type(checks[0]) is not cls:
            raise ValueError("empty or invalid check product")
        return cls(name, checks[0].accepts, version, parts=checks)

    __structure_family__ = "check"

    def __parts__(self):
        return tuple((child.name, child) for child in self.parts)

    def __boundary__(self):
        return self.name, self.accepts, self.project, self.basis, bool(self.parts)

    def __structure_implementation__(self):
        return self.version, self.predicate

    def __replace_part__(self, name, new):
        return replace(self, parts=tuple(new if p.name == name else p for p in self.parts))

    def at(self, path=()):
        if type(path) is not tuple:
            raise TypeError("use a tuple of roles")
        node = self
        for key in path:
            children = {child.name: child for child in node.parts}
            node = children[key]
        return node

    def walk(self, path=()):
        yield path, self
        for child in self.parts:
            yield from child.walk((*path, child.name))

    def describe(self):
        return (self.name,self.accepts.__name__,self.version,
                "project" if self.project is not None else "product" if self.parts else "leaf",
                tuple(p.describe() for p in self.parts))

    def replace(self, path, other):
        if type(path) is not tuple or type(other) is not Check:
            raise TypeError("explicit path tuple and check required")
        if not path:
            if (self.name,self.accepts)!=(other.name,other.accepts) or self.version==other.version:
                raise ValueError("retain port and name, declare a new revision")
            return other
        if path[0] not in {p.name for p in self.parts}:
            raise KeyError(path[0])
        return replace(self,parts=tuple(p.replace(path[1:],other) if p.name==path[0] else p for p in self.parts))

    def __call__(self, snapshot: Snapshot, *, expected: Source):
        if type(snapshot) is not Snapshot or type(expected) is not Source:
            raise TypeError("expected immutable snapshot and independent source")
        return self._evaluate(snapshot,expected,())

    def _evaluate(self,s,expected,path):
        path=path+(self.name,)
        def result(state,why):
            return (Finding(path,s.source,state,why,self.version),)
        if s.source!=expected:
            return result(State.CONFLICT,"wrong basis")
        if type(s.value) is not self.accepts:
            return result(State.INVALID,"input type")
        try:
            if self.project is not None:
                child=self.project(s)
                target=self.basis(expected)
                if type(child) is not Snapshot or type(target) is not Source:
                    return result(State.INVALID,"projection contract")
                return self.parts[0]._evaluate(child,target,path)
            if self.parts:
                return tuple(r for p in self.parts for r in p._evaluate(s,expected,path))
            value=self.predicate(s.value)
            if type(value) is not bool:
                return result(State.INVALID,"predicate contract")
            return result(State.VERIFIED if value else State.INVALID,"accepted" if value else "rejected")
        except Exception as exc:
            return result(State.UNKNOWN,type(exc).__name__)


def decode(data: bytes, *,limit=1048576):
    """Strict UTF-8 JSON with bounded input, unique keys, Unicode and finite numbers."""
    if type(data) is not bytes or type(limit) is not int or limit<=0 or len(data)>limit:
        raise ValueError("receipt byte bound")
    def unique(pairs):
        result={}
        for k,v in pairs:
            if k in result:
                raise ValueError("duplicate key")
            result[k]=v
        return result
    def validate(x,depth):
        if depth>64:
            raise ValueError("nesting limit")
        if isinstance(x,dict):
            for k,v in x.items():
                k.encode()
                validate(v,depth+1)
        if isinstance(x,list):
            for v in x:
                validate(v,depth+1)
        if isinstance(x,str):
            x.encode()
        if type(x) is float and not math.isfinite(x):
            raise ValueError("non-finite")
    try:
        value=json.loads(data.decode("utf-8"),object_pairs_hook=unique)
        validate(value,0)
    except RecursionError as e:
        raise ValueError("receipt too deeply nested") from e
    return value


def _key(name):
    _labels(name)
    if name in (".","..") or "/" in name or "\x00" in name or len(name.encode())>255:
        raise ValueError("one local basename required")
    return name


def _entry(name,size,digest):
    _key(name)
    if type(size) is not int or size<0 or type(digest) is not str or len(digest)!=64 or set(digest)-set("0123456789abcdef"):
        raise ValueError("invalid size or SHA-256")


@dataclass(frozen=True)
class Manifest:
    source: Source
    entries: tuple[tuple[str,int,str],...]
    allow_empty: bool=False

    def __post_init__(self):
        if type(self.source) is not Source or type(self.allow_empty) is not bool or type(self.entries) is not tuple:
            raise TypeError("manifest contract")
        if (not self.entries and not self.allow_empty) or len(self.entries)>1024:
            raise ValueError("expected coverage")
        names=set()
        for row in self.entries:
            if type(row) is not tuple or len(row)!=3 or row[0] in names:
                raise ValueError("invalid or duplicate entry")
            _entry(*row)
            names.add(row[0])

    @classmethod
    def parse(cls, data, *,allow_empty=False,limit=1048576):
        obj=decode(data,limit=limit)
        if (type(obj) is not dict or set(obj)!={"v","source","entries"} or
            type(obj["v"]) is not int or obj["v"]!=1 or type(obj["source"]) is not list or
            len(obj["source"])!=4 or type(obj["entries"]) is not list or
            any(type(row) is not list for row in obj["entries"])):
            raise ValueError("closed v1 manifest")
        return cls(Source(*obj["source"]),tuple(tuple(r) for r in obj["entries"]),allow_empty)


@dataclass(frozen=True)
class Observation:
    source: Source
    name: str
    state: State
    data: bytes | None=None
    reason: str=""

    def __post_init__(self):
        _key(self.name)
        if (type(self.source) is not Source or type(self.reason) is not str or
            type(self.state) is not State or
            (type(self.data) is not bytes if self.state is State.VERIFIED else self.data is not None)):
            raise TypeError("observation contract")


def compare(manifest: Manifest, observations):
    """VERIFIED on an observation means bytes observed. Only compare checks the commitment.

    Coverage is explicit per key. No observation is UNKNOWN. An ABSENT
    observation requires a trusted point lookup, never a listing omission.
    """
    if type(manifest) is not Manifest:
        raise TypeError("manifest required")
    expected={n:(size,d) for n,size,d in manifest.entries}
    results=[]
    seen=set()
    for obs in observations:
        if type(obs) is not Observation:
            raise TypeError("observation required")
        n=obs.name
        def record(state,reason):
            results.append(Finding((n,),obs.source,state,reason,"material-v1"))
        if n in seen:
            record(State.CONFLICT,"duplicate observation")
        seen.add(n)
        if n not in expected:
            record(State.INVALID,"unexpected member")
        if obs.source!=manifest.source:
            record(State.CONFLICT,"provenance")
        if obs.state is not State.VERIFIED:
            record(obs.state,obs.reason)
        elif n in expected:
            match=(len(obs.data),sha256(obs.data).hexdigest())==expected[n]
            record(State.VERIFIED if match else State.INVALID,"content" if match else "size or digest")
    for n in sorted(expected.keys()-seen):
        results.append(Finding((n,),manifest.source,State.UNKNOWN,"unobserved","material-v1"))
    if not expected and not results and manifest.allow_empty:
        results.append(Finding((),manifest.source,State.VERIFIED,"explicit empty scope","material-v1"))
    return tuple(results)


def acquire(directory: Path, source: Source, names: tuple[str,...], *,limit=1048576):
    """Bounded flat regular-file point reads. Caller authorizes location and total bytes.

    Stable trusted local tree, no devices, links or untrusted concurrent writers.
    Read-only. No directory enumeration. Return bytes to avoid later path reuse.
    """
    directory=Path(directory)
    if (type(source) is not Source or not directory.is_absolute() or ".." in directory.parts or
        type(names) is not tuple or len(names)>1024 or type(limit) is not int or not 0<limit<2**31):
        raise ValueError("invalid observation bounds")
    for n in names:
        _key(n)
    remaining=limit
    flags=os.O_DIRECTORY|os.O_NOFOLLOW|os.O_RDONLY
    fd=os.open("/",flags)
    results=[]
    try:
        for part in directory.parts[1:]:
            child=os.open(part,flags,dir_fd=fd)
            os.close(fd)
            fd=child
        for name in names:
            def observation(state,reason="",data=None):
                results.append(Observation(source,name,state,data,reason))
            try:
                initial=os.stat(name,dir_fd=fd,follow_symlinks=False)
            except FileNotFoundError:
                observation(State.ABSENT,"point lookup")
                continue
            except OSError as exc:
                observation(State.UNKNOWN,type(exc).__name__)
                continue
            if not stat.S_ISREG(initial.st_mode) or initial.st_nlink!=1:
                observation(State.INVALID,"unsupported object")
                continue
            if initial.st_size>remaining:
                observation(State.UNKNOWN,"byte allowance")
                continue
            try:
                handle=os.open(name,os.O_RDONLY|os.O_NOFOLLOW|os.O_NONBLOCK,dir_fd=fd)
                try:
                    def stamp(st):
                        return st.st_dev,st.st_ino,st.st_size,st.st_mtime_ns,st.st_ctime_ns,st.st_nlink,st.st_mode
                    if stamp(initial)!=stamp(os.fstat(handle)):
                        observation(State.CONFLICT,"changed before observation")
                        continue
                    with os.fdopen(handle,"rb",closefd=False,buffering=0) as stream:
                        data=stream.read(initial.st_size)
                    remaining-=len(data)
                    after=os.stat(name,dir_fd=fd,follow_symlinks=False)
                    if not (len(data)==initial.st_size and stamp(initial)==stamp(after)==stamp(os.fstat(handle))):
                        observation(State.CONFLICT,"unstable observation")
                    else:
                        observation(State.VERIFIED,data=data)
                finally:
                    os.close(handle)
            except OSError as exc:
                observation(State.UNKNOWN,type(exc).__name__)
    finally:
        os.close(fd)
    return tuple(results)


def consume(manifest, directory, source, *,limit=1048576):
    """Fresh point reads, return only the same immutable checked bytes plus findings."""
    if type(manifest) is not Manifest or type(source) is not Source:
        raise TypeError("manifest and independently established source required")
    if source!=manifest.source:
        return None,(Finding((),source,State.CONFLICT,"wrong acquisition basis","material-v1"),)
    observed=acquire(directory,source,tuple(row[0] for row in manifest.entries),limit=limit)
    results=compare(manifest,observed)
    return (tuple((o.name,o.data) for o in observed) if verified(results) else None),results

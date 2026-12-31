"""Typed projections on native dict carriers. No independent cursor or decision store.

Pure trial projections consume evidence. Methods using an issuer, source transfer
or evidence reader belong inside the already admitted role declared by the author.
"""
from __future__ import annotations

from dataclasses import dataclass,is_dataclass,replace
import json
from typing import Callable

from pydantic import BaseModel, TypeAdapter

from ..kernel import Lens, fingerprint, pin
from ..utilities.candidates import AttemptRecord, Candidate, choose
from .systems import Eligible


def _json(value):
    """Lossless ordinary JSON only. Do not coerce a tuple, enum, key or model."""
    if type(value) is dict:
        for k,v in value.items():
            if type(k) is not str:
                raise ValueError("wire keys must be strings")
            _json(v)
    elif type(value) is list:
        for v in value:
            _json(v)
    elif type(value) not in (str,int,float,bool,type(None)):
        raise ValueError("nonliteral wire value")


def _wire(value):
    if type(value) is not dict:
        raise ValueError("exact dict wire required")
    _json(value)
    return json.dumps(value,allow_nan=False,separators=(",",":"))


def _copy(value):
    return json.loads(_wire(value))


def _shape(node):
    if isinstance(node, dict):
        if any(k in node for k in ("prefixItems","uniqueItems","oneOf","anyOf","allOf","format")):
            raise ValueError("use a simple JSON object schema with unambiguous field types")
        for child in node.values():
            _shape(child)
    elif isinstance(node,list):
        for child in node:
            _shape(child)


@dataclass(frozen=True,slots=True)
class Projection:
    """A strict JSON object contract plus read and write ownership.

    Only the native dict travels. Host adapters operate on private copies of
    exact JSON data. Guards and pure maps cannot acquire work authority here.
    For a bare dict, reads are required and the remaining unowned keys opaque.
    """
    host: type
    revision: str
    reads: tuple[str,...]
    writes: tuple[str,...]
    reserved: tuple[str,...] = ()

    def __post_init__(self):
        if type(self.revision) is not str or not self.revision.strip():
            raise ValueError("a versioned projection is required")
        for group in (self.reads,self.writes,self.reserved):
            if (type(group) is not tuple or any(type(k) is not str or not k.strip() for k in group)
                    or len(set(group))!=len(group)):
                raise ValueError("declare distinct fields")
        if set(self.reserved).intersection(self.writes):
            raise ValueError("reserved field")
        if self.host is dict:
            return
        if (not isinstance(self.host,type) or
                not (is_dataclass(self.host) or issubclass(self.host,BaseModel))):
            raise TypeError("use dict, a simple dataclass or a model as host")
        schema=TypeAdapter(self.host).json_schema()
        if schema.get("type")!="object" or set(self.reads+self.writes)-schema.get("properties",{}).keys():
            raise ValueError("undeclared host field")
        _shape(schema)

    @property
    def identity(self):
        return fingerprint((self,"dict","strict-json-1"))

    def decode(self,value):
        text=_wire(value)
        if set(self.reads)-value.keys():
            raise ValueError("missing required fields")
        if self.host is dict:
            return json.loads(text)
        adapter=TypeAdapter(self.host)
        typed=adapter.validate_json(text,strict=True)
        if type(typed) is not self.host or _wire(adapter.dump_python(typed,mode="python"))!=text:
            raise ValueError("lossy, reordered or extra host fields")
        return typed

    def encode(self,host):
        if type(host) is not self.host:
            raise ValueError("wrong host type")
        value=host if self.host is dict else TypeAdapter(self.host).dump_python(host,mode="python")
        self.decode(value)
        return _copy(value)

    def merge(self,value,patch):
        self.decode(value)
        if type(patch) is not dict or set(patch)-set(self.writes):
            raise ValueError("unowned contribution")
        result=_copy({**value,**patch})
        self.decode(result)
        return result

    def check(self,prior,result):
        """For an existing trusted full mapper, compare every unowned field."""
        self.decode(prior)
        self.decode(result)
        def keep(fields):
            return _wire({k:v for k,v in fields.items() if k not in self.writes})
        if keep(prior)!=keep(result):
            raise ValueError("unowned field changed")
        return _copy(result)

    def combine(self,other):
        if (not isinstance(other,Projection) or other.host is not self.host
                or other.revision!=self.revision or set(self.writes).intersection(other.writes)):
            raise ValueError("incompatible projection or overlapping writers")
        return replace(self,reads=tuple(dict.fromkeys(self.reads+other.reads)),
                       writes=self.writes+other.writes,
                       reserved=tuple(dict.fromkeys(self.reserved+other.reserved)))

    def lens(self,contribute,*,settings):
        """Bind a native output_map. The callback receives a detached read view."""
        def integrate(prior,reply):
            self.decode(prior)
            fields=_copy({k:prior[k] for k in self.reads})
            result=self.merge(prior,contribute(fields,reply))
            if set(self.writes)-result.keys():
                raise ValueError("missing promised output field")
            return result
        config={"projection":self.identity,"contribution":fingerprint(contribute),"settings":settings}
        return Lens(pin(integrate,revision=self.revision,config=config),self.reads,self.writes,self.identity)


def _ordinal(value):
    if type(value) is not int or value<0:
        raise ValueError("invalid ordinal")
    return value


@dataclass(frozen=True,slots=True)
class Trial:
    """Optional lift for revisioned records and a separate high-water ordinal.

    'reviews' contains assessed rows. 'issues' preserves raw rejected or
    unavailable work, including losses for which no Candidate can exist.
    No count or selection below conveys an admission, settlement or grant.
    """
    eligible: Eligible
    records: object
    owner: str
    rank: Callable
    criterion: str
    exchange: object | None = None
    digest_field: str | None = None

    def __post_init__(self):
        if (not isinstance(self.eligible,Eligible) or not callable(self.rank)
                or (self.digest_field is not None and (type(self.digest_field) is not str or not self.digest_field))
                or self.records.subject!=self.eligible.group or self.records.revision!="revision"
                or not callable(self.records.basis)
                or any(type(s) is not str or not s.strip() for s in (self.owner,self.criterion))):
            raise ValueError("declare record owner, revisioned group, eligibility, rank and criterion")

    def _choose(self,value):
        """Revalidate all eligible material, then choose, with stable ties."""
        rows=self.eligible.ordered(value["reviews"])
        group,key=self.eligible.group,self.eligible.key
        pin=self.digest_field or key
        attempts=[]
        indices={}
        for row in rows:
            if row[group]!=value[group]:
                raise ValueError("foreign subject")
            basis=self.records.basis(self.owner,row[group],row["revision"],row[pin])
            candidate=Candidate(row[key],basis)
            attempts.append(AttemptRecord(candidate,"eligible",self.criterion,basis,(basis,)))
            indices[candidate.key]=self.rank(row)
        def prefer(a,b):
            x,y=indices[a.candidate.key],indices[b.candidate.key]
            return "better" if x<y else "worse" if x>y else "equal"
        selection=choose(attempts,criterion=self.criterion,prefer=prefer,tie="first")
        ordered=sorted(rows,key=lambda row:indices[row[key]])
        if ordered:
            top=ordered[0]
            preferred=self.records.basis(self.owner,top[group],top["revision"],top[pin])
            if selection.require_preferred(preferred).candidate.key!=top[key]:
                raise ValueError("inconsistent preference")
        return selection,ordered

    def selection(self,value):
        """Assessed attempts only. The projection never fabricates absent material."""
        return self._choose(value)[0]

    def select(self,value):
        return self._choose(value)[1]

    def rebase(self,value):
        """After a rejected revision, move only the working basis back."""
        item=value["issues"][-1]
        high=_ordinal(value["attempt"])
        if ("defect" not in value or item.get("eligible") is not False
                or _ordinal(item["revision"])!=high or _ordinal(value["revision"])!=high
                or item[self.eligible.group]!=value[self.eligible.group]
                or item["source"]!=value["source"]
                or any(_ordinal(row["revision"])>=high for row in value["reviews"])):
            raise ValueError("no attributable current rejection")
        best=self.select(value)[0]
        event=dict(stage="rejected",revision=high,code=item["diagnostic"],source=item["source"])
        result=dict(value,repair=item,history=[*value["history"],event],
                    revision=best["revision"],source=best["source"])
        result[self.eligible.key]=best[self.eligible.key]
        del result["defect"]
        return result

    @staticmethod
    def incumbent(ctx):
        return bool(ctx.value["reviews"])

    @staticmethod
    def issue(ctx):
        return "defect" in ctx.value

    @staticmethod
    def loss(value):
        """Return (unrecorded, proposal) without guessing a successful edit."""
        current=_ordinal(value["revision"])
        high=_ordinal(value.get("attempt",current))
        reviewed={_ordinal(r["revision"]) for r in value["reviews"]}
        issues={_ordinal(r["revision"]) for r in value.get("issues",())}
        if high<current or reviewed.intersection(issues):
            raise ValueError("contradictory observations")
        proposal=value.get("stage")=="edit" and current in reviewed
        return (high+1 not in issues if proposal else current not in reviewed|issues),proposal

    @staticmethod
    def seed(value,source):
        if _ordinal(value["revision"])!=0 or set(value).intersection(
                ("source","attempt","history","turns","refresh","lineage","issues")):
            raise ValueError("expected a fresh seed")
        return dict(value,source=source,attempt=0,history=[],refresh=0,turns=[],lineage=[source],issues=[])

    def prepare(self,value):
        """Fresh change: forget only transient proposal fields before issuing."""
        prior={k:v for k,v in value.items() if k not in ("incoming","proposal","proposed")}
        return self.exchange.issue(dict(prior,stage="edit",refresh=0))

    def refresh(self,value):
        prior=dict(value)
        if prior.pop("quota",None) is not True:
            raise ValueError("no current quota interruption")
        return self.exchange.issue(dict(prior,refresh=_ordinal(value["refresh"])+1))

    def capture(self,value,transfer):
        """Run inside a distinct admitted capture after the charged proposal."""
        if "defect" in value or value.get("quota") or not value["history"]:
            raise ValueError("no successful proposal")
        before=dict(value,history=value["history"][:-1])
        revision=self.exchange.capture(value,before,role="edit")
        if revision!=_ordinal(value["attempt"])+1 or len(value["lineage"])!=revision:
            raise ValueError("nonmonotone capture")
        source=transfer(value,revision)
        if source!=value["proposed"]:
            raise ValueError("wrong captured source")
        result=dict(value,revision=revision,source=source,attempt=revision,lineage=[*value["lineage"],source])
        result.pop("repair",None)
        return result

    def _ownership(self,project):
        if (not isinstance(project,Projection) or project.host is not dict or set(project.writes).intersection({
            self.eligible.group,self.eligible.key,"revision","attempt","stage","prepared","incoming",
            "quota","lineage","turns","source","issues","accepted","rejected","repair","refresh"})):
            raise ValueError("invalid contribution ownership")

    def mapper(self,project,contribution,*,revision):
        """Validate trusted write ownership before constructing an exchange site."""
        self._ownership(project)
        if self.exchange is None or not callable(contribution):
            raise ValueError("a bound exchange and response handler are required")
        settings=dict(projection=project.identity, contribution=fingerprint(contribution),
                      group=self.eligible.group,key=self.eligible.key,criterion=self.criterion)
        def apply(value,reply):
            return self.integrate(value,reply,contribution=contribution,project=project)
        return pin(apply,revision=revision,config=settings)

    def integrate(self,value,reply,*,contribution,project):
        """Pure output map for a correlated typed response with explicit field ownership."""
        self._ownership(project)
        info=self.exchange.match(value,reply)
        if info is None:
            return dict(value,defect="stale response")
        turn=dict(stage=value["stage"],ticket=reply.ticket,status=reply.status,
                  revision=value["revision"],quota=reply.quota)
        current=dict(value,incoming=reply.ticket,turns=[*value["turns"],turn])
        if reply.status=="quota":
            return dict(current,quota=True)
        fields=_copy({k:current[k] for k in project.reads})
        patch=contribution(fields,reply,info)
        if type(patch) is not dict:
            raise ValueError("an exact dict contribution is required")
        if reply.status!="ok" and ("defect" not in patch or {"proposal","proposed","reviews"}.intersection(patch)):
            raise ValueError("failed exchange cannot supply a candidate")
        for name in ("history","reviews"):
            if name in patch and (type(patch[name]) is not list or len(patch[name])!=len(current[name])+1
                   or _wire(dict(rows=patch[name][:-1]))!=_wire(dict(rows=current[name]))):
                raise ValueError("only a new observation may be appended")
        if "reviews" in patch:
            last=patch["reviews"][-1]
            subject=(self.eligible.group,self.eligible.key,"source","revision")
            if (type(last) is not dict or current["stage"]=="edit" or "defect" in patch
                    or last.get("ticket")!=reply.ticket
                    or any(type(last.get(k)) is not type(current[k]) or last[k]!=current[k] for k in subject)):
                raise ValueError("assessment for a different occurrence")
        if {"proposal","proposed"}.intersection(patch):
            if (current["stage"]!="edit" or patch.get("proposal")!=reply.ticket
                    or "proposed" not in patch or "defect" in patch):
                raise ValueError("unattributed proposal")
        return project.merge(current,patch)

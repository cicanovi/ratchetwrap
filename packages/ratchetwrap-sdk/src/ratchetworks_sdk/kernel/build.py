"""Binding-time checks and reproducible public materialization."""
from __future__ import annotations
from dataclasses import dataclass, fields, field
from hashlib import sha256
from collections import defaultdict
from types import MappingProxyType
import json
from typing import Any
import ratchetworks as rw

from .graph import Port, Fragment, Graph, Native, _literal
from .identity import dump, schema, encode, fingerprint, OMITTED


def _never(context):
    raise AssertionError("representation preflight must not call a predicate")


def _availability(f, available):
    universe=set(available)
    incoming=defaultdict(list)
    for n in f.nodes:
        universe.update(n.provides)
    nodes={n.name:n for n in f.nodes}
    for edge in f.links:
        if edge.target in nodes:
            incoming[edge.target].append(edge)
    before=dict.fromkeys(nodes, frozenset(universe))
    while True:
        old=before.copy()
        for name in nodes:
            values=[frozenset(available)] if name==f.entry else []
            for e in incoming[name]:
                n=nodes[e.source]
                v=before[e.source]
                if e.on=="succeeded" and isinstance(n.action,(rw.Function,rw.Agent)):
                    v=(v & n.preserves)|n.provides
                values.append(v)
            before[name]=frozenset.intersection(*values) if values else frozenset()
        if before==old:
            break
    for key,n in nodes.items():
        if n.needs-before[key]:
            raise ValueError(f"{key} not definitely assigned {sorted(map(str,n.needs-before[key]))}")
    return before


def _ports(values):
    return sorted((dict(name=v.name,schema=schema(v.value_type)) if isinstance(v,Port) else v
                   for v in values),key=dump)


def _managed_callbacks(action, enc):
    """Bind public callbacks that native configuration identifies only by symbol."""
    from dataclasses import asdict
    from ..components.organization import ParameterChain, RosterChoice, Ranked

    def strategy(value):
        if type(value) in (ParameterChain, RosterChoice, Ranked):
            return [type(value).__name__, enc(asdict(value))]
        if type(value) is rw.GraphSpec:
            return ["GraphSpec", enc(value.payload)]
        return enc(value)

    if type(action) is rw.ParallelGroup:
        return {"reducer": strategy(action.reducer),
                "members": [[m.key, strategy(m.input_map), _managed_callbacks(m.child, enc)]
                            for m in action.members]}
    callbacks = {"builder": strategy(action.builder)}
    if type(action) is rw.Region:
        callbacks["trigger"] = strategy(action.trigger)
    return callbacks


def _describe(n,durable):
    a=n.action
    meta=n.metadata
    # Only this exact, immutable text during this node visit. Re-read the
    # live field on each use and never share parsed settings between visits.
    source=n.settings
    parsed=json.loads(source) if type(source) is str and source else None
    def settings():
        text=n.settings
        if type(text) is str and text is source:
            return parsed
        return json.loads(text) if text else None
    def enc(v):
        return encode(v,durable=durable,declared=bool(n.settings and settings()[-1]))
    if isinstance(a,(rw.Subworkflow,rw.Region,rw.ParallelGroup)):
        # Native public configuration includes the frozen target digest. The
        # opaque target itself is deliberately never traversed.
        record={"managed":enc(a.configuration),"timeout":a.timeout,
                "callbacks":_managed_callbacks(a,enc)}
    else:
        record={f.name:enc(getattr(a,f.name)) for f in fields(a) if not f.name.startswith("_")}
        if hasattr(a,"configuration"):
            record["configuration"]=enc(a.configuration)
    ports={"ingress":getattr(a,"input_type",None),"raw":getattr(a,"output_type",None),
           "commit":meta.get("mapped_type",getattr(a,"output_type",None))}
    if durable:
        for v in n.needs|n.provides|n.preserves:
            if isinstance(v,Port):
                rw.Condition(_never,"sdk-field-1",parameter_type=v.value_type)
        for t in ports.values():
            if t is not None:
                rw.Condition(_never,"sdk-ports-1",parameter_type=t)
    child=n.child
    if child is not None and child.durable!=durable:
        raise ValueError("child and parent must target the same deployment mode")
    return dict(path=list(n.path),name=n.name,kind=type(a).__name__,
                action_name=meta.get("action_name",n.name),bound=record,
                timeout_origin=n.omitted,charges=list(meta.get("charges",())),
                effects=list(meta.get("effects",())),metadata=enc(meta),
                needs=_ports(n.needs),provides=_ports(n.provides),preserves=_ports(n.preserves),lenses=enc(n.lenses),
                revision=n.revision,settings=settings(),
                ports={k:schema(v) for k,v in ports.items()},
                child=child.describe() if child is not None else None,
                consent=("native prior typed slot" if a.subject is None else "explicit projection")
                            if isinstance(a,rw.Gate) else None)


@dataclass(frozen=True,slots=True,init=False)
class Blueprint:
    name: str
    fragment: Fragment
    options: Any
    revision: str
    available: tuple
    raw: Any
    declaration: str

    def __init__(self,name,fragment,*,input_type=None,output_type=None,revision="1",
                 available=(),**workflow_kwargs):
        _literal(name)
        if not isinstance(fragment,Fragment):
            raise TypeError("expected Fragment; use Blueprint.expert for raw builders")
        if fragment.exits:
            if len(fragment.exits)!=1:
                raise ValueError("explicitly wire every open exit")
            src,on=next(iter(fragment.exits.values()))
            if on not in ("succeeded","approved","complete"):
                raise ValueError("name an explicit outcome for a non-success exit")
            fragment=Graph().add(fragment).terminal("done").link(src,"done",on=on).fragment()
        _literal(revision)
        for k,v in dict(name=name,fragment=fragment,revision=revision,available=tuple(available),
                options=MappingProxyType(dict(input_type=input_type,output_type=output_type,
                                               **workflow_kwargs)),raw=None,declaration="").items():
            object.__setattr__(self,k,v)

    @classmethod
    def expert(cls,name,materializer,*,revision,config):
        """Public root escape. Supply a *fresh* Workflow or Resolved each time."""
        obj=object.__new__(cls)
        for k,v in dict(name=_literal(name),revision=_literal(revision),fragment=None,
                options=MappingProxyType({}),raw=materializer,available=(),
                declaration=dump(encode(config,durable=True))).items():
            object.__setattr__(obj,k,v)
        return obj

    def _manifest(self,durable):
        m=dict(schema="rw-sdk-manifest/1",lowering="1.0",name=self.name,revision=self.revision,
               durable=durable,options=encode(self.options),available=_ports(self.available),
               nodes=[],links=[],terminals=[],reverse={},opaque=self.raw is not None,
               pending=["native values","admission and budget","runtime representation",
                        "trusted implementation and deployment","actual history"])
        if self.raw is not None:
            m.update(materializer=encode(self.raw,durable=durable,declared=True),
                     declared=json.loads(self.declaration))
            return m
        if durable:
            for k in ("input_type","output_type","state_type"):
                if self.options.get(k) is not None:
                    rw.Condition(_never,"sdk-root-1",parameter_type=self.options[k])
        f=self.fragment
        sites=[n.name for n in f.nodes if type(n.action) is rw.Schedule]
        if len(sites)>1:
            raise ValueError(f"multiple Schedule sites {sites}; declare Child boundaries or combine plans")
        before=_availability(f,self.available)
        nodes=[dict(_describe(n,durable),available=_ports(before[n.name])) for n in f.nodes]
        links=[dict(ordinal=i,source=e.source,target=e.target,event=e.on,
                    guard=encode(e.when,durable=durable),recovery=e.callback_recovery)
               for i,e in enumerate(f.links)]
        m.update(nodes=nodes,links=links,entry=f.entry,reverse={n.name:list(n.path) for n in f.nodes},
                 terminals=[(k,o.value) for k,o in f.terminals])
        # Native identity carries constructor details (notably raw timeout omission)
        # that a raw action does not expose as a public Python field. This inert
        # projection is discarded and never introduces a runtime invocation.
        if durable or any(n.omitted=="native-unknown" and isinstance(n.action,
                                 (rw.Function,rw.Agent,rw.Gate)) for n in f.nodes):
            projection=f.attach(rw.Workflow(self.name,revision="projection-1",**self.options),initial=True)
            try:
                m["native_projection"]=rw.Subworkflow(projection).configuration["definition"]
            except (rw.CodecError,TypeError,ValueError):
                if durable: raise
                m["native_projection"]=None
        return m

    def _simple(self):
        return self.raw is None and all(type(n.action) is rw.Function and
                    not any(k in n.metadata for k in ("effect_contract","resource","requirements","effects"))
                    for n in self.fragment.nodes)

    def build(self,*,durable=False):
        if type(durable) is not bool:
            raise TypeError("choose live or durable")
        manifest=self._manifest(durable)
        identity=fingerprint(manifest)
        simple=self._simple()
        encoded=dump(manifest)
        built=Built(self,identity,encoded,durable,simple)
        # Bind the exact sorted display map without changing v1 workflow revisions.
        object.__setattr__(built,"_review",sha256((identity+encoded).encode()).hexdigest())
        flow=built.native()
        flow.freeze()
        if self.raw is not None and built.native() is flow:
            raise ValueError("expert materializer reused mutable native builder")
        return built


@dataclass(frozen=True,slots=True)
class Built:
    source: Blueprint
    identity: str
    encoded: str
    durable: bool
    simple: bool
    _review: str | None = field(default=None,init=False,repr=False,compare=False)

    def bind(self, review):
        """Bind an independently declared, closed local selection."""
        from ..components.local_review import LocalReview
        if type(review) is not LocalReview:
            raise TypeError("use LocalReview or explicit Factory.bind with reviewed identity")
        return review.bind(self)

    def family(self, store, root, *, deployment_revision, products=()):
        """Explain one stable durable family using its reviewed product maps.

        Pass a native Run or its root ID. Supply other reviewed Built products
        for non-embedded targets such as groups or registered components.
        """
        from .family import inspect_family
        return inspect_family(self, store, root, deployment_revision, products)

    @staticmethod
    def archived_family(manifest, store, root, *, sha256_digest, deployment_revision,
                        products=()):
        """Inspect without source or builders. Pin canonical describe() bytes independently."""
        from .family import inspect_family
        return inspect_family((manifest, sha256_digest), store, root, deployment_revision, products)

    @property
    def name(self):
        return self.source.name

    def native(self):
        projection=self.source._manifest(self.durable)
        if (dump(projection)!=self.encoded or self.identity!=fingerprint(projection)
                or self.simple is not self.source._simple()):
            raise ValueError("mutable declaration changed; review a new build")
        if self.source.raw is not None:
            flow=self.source.raw()
            if not isinstance(flow,(rw.Workflow,rw.Resolved)):
                raise TypeError("native root must be Workflow or Resolved")
            return flow
        flow=rw.Workflow(self.name,revision=self.identity,**self.source.options)
        return self.source.fragment.attach(flow,initial=True)

    def describe(self):
        return {"identity":self.identity,**json.loads(self.encoded)}

    def diff(self,other):
        a,b=self.describe(),other.describe()
        def walk(path,x,y):
            if x==y and type(x)==type(y):
                return
            if isinstance(x,dict) and isinstance(y,dict):
                for k in sorted(x.keys()|y.keys()):
                    yield from walk([*path,k],x.get(k,OMITTED),y.get(k,OMITTED))
            elif isinstance(x,list) and isinstance(y,list) and len(x)==len(y):
                for i,(u,v) in enumerate(zip(x,y)):
                    yield from walk([*path,i],u,v)
            else:
                yield dict(path=path,before="(absent)" if x is OMITTED else x,
                           after="(absent)" if y is OMITTED else y)
        return list(walk([],a,b))

    def explain(self,events,*,identity=None):
        """Read only event metadata. Supply the verified historical product binding."""
        return _explain(self.describe(),events,identity)


def _explain(m,events,identity):
    idx=defaultdict(list)
    for edge in m["links"]:
        idx[edge["source"],edge["event"],edge["target"]].append(edge["ordinal"])
    rows=[]
    stream=[item if isinstance(item,dict) else item.model_dump(mode="python") for item in events]
    revisions=defaultdict(set)
    prepared=defaultdict(set)
    for e in stream:
        d=e.get("data",{})
        run=e.get("run_id")
        if e.get("kind")=="run.started":
            revisions[run].add(d.get("workflow_revision"))
        if e.get("kind")=="operation.prepared":
            prepared[run,e.get("operation_id")].add(d.get("node"))
    for e in stream:
        d=e.get("data",{})
        run=e.get("run_id")
        s=d.get("source") if e.get("kind")=="chart.event_processed" else d.get("node")
        sites=prepared.get((run,e.get("operation_id")),())
        if not s and len(sites)==1:
            s=next(iter(sites))
        target=d.get("configuration") or []
        facts={k:d[k] for k in ("source","node","event","edge_ordinal","value_id","request_id",
                "order_id","session_id","producer_operation_id","revision","status","task_id",
                "operation_id","invocation_id","child_run_id","receipt_id","owner","charges")
                if k in d and isinstance(d[k],(int,str,type(None),bool))}
        if isinstance(d.get("charges"),list) and all(isinstance(x,str) for x in d["charges"]):
            facts["charges"]=list(d["charges"])
        bound=(identity==m["identity"] and run is not None and revisions.get(run)=={m["identity"]})
        row=dict(sequence=e.get("sequence"),run=e.get("run_id"),operation=e.get("operation_id"),
                 kind=e.get("kind"),observed=facts,path=m["reverse"].get(s) if bound else None,
                 attribution="unknown")
        if bound and s in m["reverse"]:
            row["attribution"]="derived"
            if e.get("kind")=="chart.event_processed":
                candidates=idx[s,d.get("event"),target[0]] if len(target)==1 else []
                ordinal=d.get("edge_ordinal")
                row.update(candidates=candidates,target=target)
                if ordinal is not None:
                    row["attribution"]="observed" if ordinal in candidates else "unknown"
                elif len(candidates)!=1:
                    row["attribution"]="ambiguous" if candidates else "unknown"
        rows.append(row)
    return rows


def Child(name,workflow,*,options=None,**kwargs):
    if isinstance(workflow,Blueprint):
        workflow=workflow.build()
    binding=workflow if isinstance(workflow,Built) else None
    action=rw.Subworkflow(binding.native() if binding else workflow,**(options or {}))
    return Native(name,action,child_binding=binding,**kwargs)

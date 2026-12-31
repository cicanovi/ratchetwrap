"""Lower open fragments to public Workflow calls, with no execution machinery."""
from __future__ import annotations

from collections.abc import Mapping, Callable
from dataclasses import dataclass, replace
from types import MappingProxyType
from typing import Protocol, Any
import re

import ratchetworks as rw
from .identity import OMITTED, fingerprint, encode, dump

def _name(path):
    if not all(type(s) is str and s.strip() for s in path):
        raise ValueError("empty placement")
    if len(path)==1 and len(path[0])<=128 and not path[0].startswith("rw__"):
        return path[0]
    return "rw__"+fingerprint(("placement",path))[:56]


def _literal(name):
    if type(name) is not str or not name.strip() or name.startswith("rw__"):
        raise ValueError("use a nonempty name outside reserved rw__")
    return name


def _freeze(m):
    return MappingProxyType(dict(m))


@dataclass(frozen=True,slots=True)
class Port:
    """Exact field schema identity. A bare field name is a separate untyped contract."""
    name: str
    value_type: Any

    def __post_init__(self):
        _literal(self.name)
        if self.value_type is None:
            raise ValueError("use a bare name for an untyped field")


@dataclass(frozen=True,slots=True)
class Lens:
    """An explicit mapping, with input field dependencies and claimed writes."""
    fn: Callable
    reads: tuple[str,...] = ()
    writes: tuple[str,...] = ()
    revision: str = "1"

    def __post_init__(self):
        object.__setattr__(self,"reads",tuple(self.reads))
        object.__setattr__(self,"writes",tuple(self.writes))


@dataclass(frozen=True,slots=True)
class Node:
    path: tuple[str,...]
    action: Any
    metadata: Mapping
    revision: str
    settings: str|None
    needs: frozenset[str]
    provides: frozenset[str]
    preserves: frozenset
    omitted: str
    lenses: tuple
    child: Any = None

    @property
    def name(self):
        return _name(self.path)


@dataclass(frozen=True,slots=True)
class Link:
    source: str
    target: str
    on: str
    when: Callable|None = None
    callback_recovery: str|None = None


@dataclass(frozen=True,slots=True)
class Fragment:
    entry: str
    nodes: tuple[Node,...]
    links: tuple[Link,...]
    terminals: tuple
    exits: Mapping

    def __post_init__(self):
        for key in ("nodes","links","terminals"):
            object.__setattr__(self,key,tuple(getattr(self,key)))
        object.__setattr__(self,"exits",_freeze({k:tuple(v) for k,v in self.exits.items()}))
        names={n.name for n in self.nodes}
        if self.entry not in names or len(names)!=len(self.nodes):
            raise ValueError("missing entry or duplicate placement")
        for alias,(src,event) in self.exits.items():
            if src not in names or not alias or not event:
                raise ValueError("unknown or empty exit")

    def place(self, prefix):
        """A new occurrence. Literal claims, shared charges and child identities stay literal."""
        _literal(prefix)
        return self._place(prefix)

    def _place(self, prefix, *, parent=None):
        from ._placement import physical
        if any(isinstance(n.action, rw.Schedule) for n in self.nodes):
            raise ValueError("Schedule routes bind local names; rebuild with named routes or use Child")
        def locate(n):
            path = (prefix, *n.path)
            plan = physical(n)
            if plan is None:
                return replace(n, path=path)
            if parent is None:
                raise ValueError(f"{n.path} workspace already bound, use structure(definition).place")
            return plan.relocate(n, path, parent)
        nodes=tuple(map(locate, self.nodes))
        mapping={old.name:new.name for old,new in zip(self.nodes,nodes)}
        mapping.update({name:_name((prefix,name)) for name,_ in self.terminals})
        return Fragment(mapping[self.entry],nodes,
            tuple(replace(e,source=mapping[e.source],target=mapping[e.target]) for e in self.links),
            tuple((mapping[name],outcome) for name,outcome in self.terminals),
            {k:(mapping[src],event) for k,(src,event) in self.exits.items()})

    def attach(self, workflow, *, initial=False):
        """Trusted expert hook on an existing native builder. Caller wires open exits."""
        from ._placement import origin, validate_scope
        validate_scope(self.nodes)
        for n in self.nodes:
            owner = origin(n)
            if owner is not None:
                owner.validate_lowering(n, [e for e in self.links if e.source == n.name],
                                        dict(self.terminals))
            workflow.add(n.name,n.action,initial=initial and n.name==self.entry,**n.metadata)
        for name,outcome in self.terminals:
            workflow.add_terminal(name,outcome=outcome)
        for edge in self.links:
            workflow.connect(edge.source,edge.target,on=edge.on,when=edge.when,
                             callback_recovery=edge.callback_recovery)
        return workflow


class Extension(Protocol):
    def compose(self) -> Fragment: ...


def Native(name,action,*,revision="1",config=OMITTED,exits=None,needs=(),provides=(),preserves=(),
           timeout_origin="native-unknown",child_binding=None,**metadata):
    if isinstance(action,rw.Workflow):
        raise TypeError("opaque Workflow cannot be flattened; use Child or raw root")
    _literal(name)
    if type(revision) is not str or not revision.strip():
        raise ValueError("missing revision")
    if exits is None:
        if isinstance(action,rw.Gate):
            exits={"approved":"approved","rejected":"rejected"}
        elif isinstance(action,rw.Schedule):
            exits={"next":"complete"}
        else:
            exits={"next":"succeeded"}
    if any(isinstance(v,str) for v in (needs,provides,preserves)):
        raise TypeError("declare field collections")
    needs,provides,preserves=map(tuple,(needs,provides,preserves))
    lenses=[]
    for key in ("effects","charges","requirements"):
        if key in metadata:
            if isinstance(metadata[key],str): raise TypeError("use a collection")
            metadata[key]=tuple(metadata[key]) if key=="requirements" else tuple(sorted(metadata[key]))
    for key in ("input_map","order_input_map","output_map"):
        lens=metadata.get(key)
        if isinstance(lens,Lens):
            metadata[key]=lens.fn
            needs=(*needs,*lens.reads)
            if key=="output_map":
                provides=(*provides,*lens.writes)
            lenses.append((key,lens.revision,lens.reads,lens.writes))
    for group in (needs,provides,preserves):
        if isinstance(group,str) or any(not isinstance(v,Port) and
                (type(v) is not str or not v.strip()) for v in group):
            raise TypeError("use field names or typed Port instances")
    for group in (needs,(*provides,*preserves)):
        kinds={}
        for v in group:
            key=v.name if isinstance(v,Port) else v
            if key in kinds and kinds[key]!=v:
                raise ValueError("ambiguous field declaration "+key)
            kinds[key]=v
    node=Node((name,),action,_freeze(metadata),revision,
              None if config is OMITTED else dump(encode(config,durable=True)),
              frozenset(needs),frozenset(provides),frozenset(preserves),timeout_origin,tuple(lenses),child_binding)
    return Fragment(node.name,(node,),(),(),{k:(node.name,v) for k,v in exits.items()})


def Step(name,fn,input_type=None,output_type=None,*,timeout=OMITTED,configuration=OMITTED,**kwargs):
    opts=dict(input_type=input_type,output_type=output_type)
    if timeout is not OMITTED:
        opts["timeout"]=timeout
    a=(rw.Function(fn,**opts) if configuration is OMITTED else
       rw.Function.configured(fn,configuration=configuration,**opts))
    return Native(name,a,timeout_origin="omitted" if timeout is OMITTED else "explicit",**kwargs)


class Graph:
    """Disposable editor. The resulting Fragment has no link to its containers."""
    def __init__(self):
        self.nodes={}
        self.links=[]
        self.terminals={}
        self.required=set()
        self.entry=None
        self.initial=False

    def add(self,fragment,initial=False):
        if not isinstance(fragment,Fragment):
            raise TypeError("expected a Fragment")
        if initial and self.initial:
            raise ValueError("two initial states")
        if initial or self.entry is None:
            self.entry=fragment.entry
            self.initial=bool(initial)
        for n in fragment.nodes:
            if n.name in self.nodes or n.name in self.terminals:
                raise ValueError(f"duplicate or colliding placement {n.path}")
            self.nodes[n.name]=n
        for name,outcome in fragment.terminals:
            self.terminal(name,outcome)
        self.links.extend(fragment.links)
        self.required.update(fragment.exits.values())
        return self

    def terminal(self,name,outcome=rw.Outcome.COMPLETED):
        if name in self.nodes or name in self.terminals:
            raise ValueError("duplicate terminal")
        self.terminals[name]=outcome
        return self

    def link(self,source,target,*,on="succeeded",when=None,callback_recovery=None):
        self.links.append(Link(source,target,on,when,callback_recovery))
        return self

    def fragment(self,exits=None):
        exits=exits or {}
        missing=self.required-set(exits.values())-{(e.source,e.on) for e in self.links}
        if missing:
            raise ValueError(f"unwired required exits {sorted(missing)}")
        for e in self.links:
            if e.source not in self.nodes or e.target not in self.nodes|self.terminals:
                raise ValueError(f"unknown attachment {e.source} -> {e.target}")
        return Fragment(self.entry,tuple(self.nodes.values()),tuple(self.links),
                        tuple(self.terminals.items()),exits)

    def blueprint(self,name,**kwargs):
        from .build import Blueprint
        return Blueprint(name,self.fragment(),**kwargs)


def Pipeline(*fragments):
    if not fragments:
        raise ValueError("empty pipeline has no entry")
    g=Graph()
    exits={}
    previous=None
    for f in fragments:
        if callable(f) and not isinstance(f, Fragment):
            from ..components.local_review import lift
            f = lift(f)
        g.add(f)
        if previous is not None:
            if "next" not in exits and len(previous.exits)!=1:
                raise ValueError("explicit continuation needed")
            alias="next" if "next" in previous.exits else next(iter(previous.exits))
            src,event=exits.pop(alias)
            g.link(src,f.entry,on=event)
        if exits.keys() & f.exits.keys():
            raise ValueError("ambiguous exit alias")
        exits.update(f.exits)
        previous=f
    return g.fragment(exits)


def Switch(predecessor, branches, *, default, via="next"):
    """Ordered (guard, fragment) pairs then fallback. Alias exits by branch entry."""
    g=Graph().add(predecessor)
    exits=dict(predecessor.exits)
    src,event=exits.pop(via)
    for guard,part in [*branches,(None,default)]:
        g.add(part).link(src,part.entry,on=event,when=guard)
        for alias,port in part.exits.items():
            key=part.entry+"."+alias
            if key in exits: raise ValueError("branch alias collision")
            exits[key]=port
    return g.fragment(exits)


def RepeatUntil(part,stop,*,via="next"):
    """Route to the explicit entry while stop is false. Supply a native bound."""
    # Prefer explicit polarity, without wrapping/replaying guards.
    return Loop(part,stop,via)


@dataclass(frozen=True)
class Loop:
    fragment: Fragment
    stop: Callable
    via: str
    def connect(self,graph,target,*,pretest=None):
        """Optional (source,event) must be an actual predecessor already in graph."""
        part=self.fragment
        if pretest is not None:
            before,event=pretest
            graph.link(before,target,on=event,when=self.stop).link(before,part.entry,on=event)
        src,on=part.exits[self.via]
        return graph.add(part).link(src,target,on=on,when=self.stop).link(src,part.entry,on=on)


def Attempt(part,*,bucket,on="failed"):
    if len(part.nodes)!=1 or part.links or not bucket:
        raise ValueError("one explicitly charged operation required")
    n=part.nodes[0]
    c=n.metadata.get("effect_contract")
    if (type(n.action) is not rw.Function or c is None or c.mode!="result_only"
            or bucket not in n.metadata.get("charges",()) or on not in ("failed","interrupted")
            or not (c.failure_safe if on=="failed" else c.interruption_safe)):
        raise ValueError("retry requires named debit and explicit native safety")
    return Graph().add(part).link(n.name,n.name,on=on).fragment(
        {k:v for k,v in part.exits.items() if v!=(n.name,on)})


def Fallback(part,alternate,*,on="not_entered"):
    if on not in ("not_entered","failed","exhausted"):
        raise ValueError("uncertain/ambiguous outcome cannot auto-fallback")
    n=next(n for n in part.nodes if n.name==part.entry)
    c=n.metadata.get("effect_contract")
    if on=="failed" and not (c and c.mode=="result_only" and c.failure_safe):
        raise ValueError("failed fallback requires failure-safe result")
    g=Graph().add(part).add(alternate).link(part.entry,alternate.entry,on=on)
    exits={k:v for k,v in part.exits.items() if v!=(part.entry,on)}
    exits.update({"alternate."+k:v for k,v in alternate.exits.items()})
    return g.fragment(exits)

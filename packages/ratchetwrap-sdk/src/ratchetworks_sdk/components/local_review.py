"""Closed in-process declarations for explicitly trusted unary Python functions.

The caller trusts these implementations and their dependencies. This module
checks a finite graph grammar and grants no external capabilities. It neither
proves purity nor confines Python. Use an explicit Step for other signatures.
"""
from dataclasses import dataclass
from types import FunctionType, GenericAlias
from typing import Annotated
import inspect

from pydantic import Strict
import ratchetworks as rw
from ..kernel import Blueprint, Built, Fragment, Graph, Link, Node, Step
from .lifecycle import Factory, _ReviewedLocal


def _port(t):
    if any(t is p for p in (bool, int, str, bytes)):
        return Annotated[t, Strict()]
    if type(t) is GenericAlias and t.__origin__ is list and len(t.__args__)==1:
        return Annotated[list[_port(t.__args__[0])], Strict()]
    raise ValueError("use actual concrete local types or explicit typed Step")


@dataclass(frozen=True, slots=True)
class _Signature:
    function: FunctionType
    code: object
    name: str
    qualified: str
    module: str
    parameter: str
    source: object
    target: object

    @classmethod
    def of(cls, fn):
        if (type(fn) is not FunctionType or fn.__closure__ or fn.__defaults__ or fn.__kwdefaults__
                or fn.__dict__ or fn.__name__=="<lambda>" or not fn.__name__.isidentifier()
                or fn.__code__.co_argcount != 1 or fn.__code__.co_kwonlyargcount
                or fn.__code__.co_flags & (inspect.CO_VARARGS | inspect.CO_VARKEYWORDS |
                   inspect.CO_ASYNC_GENERATOR | inspect.CO_GENERATOR | inspect.CO_COROUTINE)):
            raise ValueError("expected named unary local function without captures or options")
        key = fn.__code__.co_varnames[0]
        ports = fn.__annotations__
        if set(ports) != {key,'return'}:
            raise ValueError("require one typed input and a typed return")
        return cls(fn,fn.__code__,fn.__name__,fn.__qualname__,fn.__module__,key,
                   _port(ports[key]), _port(ports['return']))

    def step(self):
        return Step(self.name, self.function, self.source, self.target)


def lift(fn):
    """Kernel callable adapter. Never evaluate annotations supplied as strings."""
    return _Signature.of(fn).step()


@dataclass(frozen=True, slots=True)
class _ValueGuard:
    function: FunctionType

    def __call__(self, context):
        return self.function(context.value)


@dataclass(frozen=True, slots=True)
class LocalReview:
    """Ordered independent selection. An authorization applies only in process."""
    stages: tuple
    predicate: _Signature | None = None

    def __post_init__(self):
        if type(self.stages) is not tuple or not self.stages:
            raise ValueError("select a finite, ordered set of stages")
        if any(type(s) is not _Signature for s in self.stages):
            raise TypeError("use LocalReview.sequence or LocalReview.branch")
        if len({s.name for s in self.stages}) != len(self.stages):
            raise ValueError("uniquely named stages required")
        if self.predicate is None:
            if any(a.target!=b.source for a,b in zip(self.stages,self.stages[1:])):
                raise ValueError("local pipeline port mismatch")
        else:
            head, yes, no = self.stages
            if (type(self.predicate) is not _Signature or self.predicate.target != _port(bool)
                    or not head.target == self.predicate.source == yes.source == no.source
                    or yes.target != no.target):
                raise ValueError("branch must consume current value and agree on result type")

    @classmethod
    def sequence(cls, *functions):
        return cls(tuple(_Signature.of(fn) for fn in functions))

    @classmethod
    def branch(cls, head, guard, yes, no):
        return cls(tuple(_Signature.of(fn) for fn in (head,yes,no)), _Signature.of(guard))

    def _links(self):
        names = [s.name for s in self.stages]
        if self.predicate is None:
            return tuple(Link(a,b,"succeeded") for a,b in zip(names, names[1:]+['done']))
        test, yes, no = names
        return (Link(test,yes,'succeeded',_ValueGuard(self.predicate.function)),
                Link(test,no,'succeeded'),Link(yes,'done','succeeded'),Link(no,'done','succeeded'))

    def fragment(self):
        """Expose the exact closed fragment for direct review and expert use."""
        graph = Graph()
        for stage in self.stages:
            graph.add(stage.step())
        graph.terminal("done")
        for edge in self._links():
            graph.link(edge.source,edge.target,when=edge.when)
        return graph.fragment()

    def verify(self, product):
        if (type(product) is not Built or product.durable or not product.simple
                or type(product.source) is not Blueprint):
            raise ValueError("local review requires an ordinary transient build")
        b = product.source
        f = b.fragment
        if (b.raw is not None or b.available or b.declaration or b.revision!="1"
                or dict(b.options)!=dict(input_type=None,output_type=None)
                or type(f) is not Fragment or f.entry!=self.stages[0].name or f.exits
                or f.terminals!=(("done",rw.Outcome.COMPLETED),)
                or f.terminals[0][1] is not rw.Outcome.COMPLETED
                or len(f.nodes)!=len(self.stages) or f.links!=self._links()
                or any(type(e) is not Link or (e.when is not None and type(e.when) is not _ValueGuard)
                       for e in f.links)):
            raise ValueError("unreviewed grammar, edge, root option or terminal")
        for selected in self.stages + ((self.predicate,) if self.predicate else ()):
            if (_Signature.of(selected.function)!=selected or selected.function.__code__ is not selected.code):
                raise ValueError("changed local callable requires fresh review")
        for n,s in zip(f.nodes,self.stages,strict=True):
            if (type(n) is not Node or type(n.action) is not rw.Function or n.action.fn is not s.function
                    or n.path!=(s.name,) or n.revision!='1' or n.omitted!='omitted' or n.metadata
                    or n.settings is not None or n.needs or n.provides or n.preserves or n.lenses
                    or n.child is not None or n.action != rw.Function(s.function, s.source, s.target)):
                raise ValueError("local callable, port, timeout or metadata outside review")
        product.native().freeze()

    def bind(self, product):
        self.verify(product)
        n = len(self.stages) if self.predicate is None else 2
        runtime=rw.Runtime(policy=rw.Policy(permits={'node:'+s.name for s in self.stages}),
                           budget=rw.Budget(n,n,deadline_seconds=None))
        return Factory(product, runtime, reviewed=_ReviewedLocal(self,runtime,product))

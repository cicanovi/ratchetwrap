"""A deliberately explicit static declaration to registered-graph projection."""
from dataclasses import dataclass
from typing import Any
import ratchetworks as rw

from .build import Built
from .identity import fingerprint


@dataclass(frozen=True,slots=True)
class Registered:
    product: str
    registry: rw.Registry
    spec: rw.GraphSpec
    symbols: tuple[tuple[str,str],...]
    guards: tuple[tuple[int,str],...]

    def native(self,**arrival):
        return self.registry.resolve(self.spec,**arrival)


def register(product: Built, *, deployment: str, carrier: type, exports, replaceable,
             bindings=(), limits=None, symbols=None) -> Registered:
    """Emit actual Components and a typed vocabulary from a reviewed finite product.

    This conversion changes identity and requires separate deployment review. A
    requested protection or attachment which cannot survive is an error.
    """
    if not isinstance(product,Built) or product.source.fragment is None or not product.durable:
        raise TypeError("a statically declared, durably checked product is required")
    product.native()
    bp=product.source
    opts=bp.options
    if carrier in (None,Any) or opts["input_type"]!=carrier or opts["output_type"]!=carrier:
        raise ValueError("choose an exact typed registered carrier at both boundaries")
    if set(opts)-{"input_type","output_type"}:
        raise ValueError("workflow options require explicit native registered authoring")
    fragment=bp.fragment
    names={n.name for n in fragment.nodes}
    exports=frozenset(exports)
    replaceable=frozenset(replaceable)
    if not (exports|replaceable)<=names:raise ValueError("unknown handoff authority")
    table={n.name:n.name for n in fragment.nodes} if symbols is None else dict(symbols)
    if set(table)!=names or len(set(table.values()))!=len(table):
        raise ValueError("an exact, injective site to symbol mapping is required")
    settings={} if limits is None else dict(limits=limits)
    vocabulary={}
    conditions={}
    guards=[]
    g=rw.GraphBuilder(product.name,fragment.entry,"carrier",**settings)
    for n in fragment.nodes:
        symbol=table[n.name]
        vocabulary[symbol]=rw.Component(n.action,fingerprint((product.identity,n.name,n.revision)),
                export=n.name in exports,replaceable=n.name in replaceable,**n.metadata)
        g.node(n.name,symbol)
    for name,outcome in fragment.terminals:g.terminal(name,outcome.value)
    for i,edge in enumerate(fragment.links):
        if edge.callback_recovery is not None:
            raise ValueError("edge-specific recovery cannot be expressed on GraphSpec")
        guard=None
        if edge.when is not None:
            guard=f"test{i}"
            conditions[guard]=rw.Condition(edge.when,fingerprint((product.identity,"guard",i)))
            guards.append((i,guard))
        g.edge(edge.source,edge.target,edge.on,guard=guard)
    reg=rw.Registry(deployment,components=vocabulary,guards=conditions,
                    schemas={"carrier":carrier},bindings=tuple(bindings),**settings)
    target=Registered(product.identity,reg,g.freeze(),tuple(table.items()),tuple(guards))
    target.native()
    return target

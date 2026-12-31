"""Compositions of public fragment operations. Every operation is supplied by the author."""
from __future__ import annotations

from collections.abc import Callable, Mapping
from dataclasses import dataclass
from typing import Any, Literal

from pydantic import TypeAdapter
import ratchetworks as rw

from ..kernel import Blueprint, Fragment, Graph, Native, Pipeline, fingerprint

__all__ = ["Consider", "Refine", "Gather", "Deliberate", "SelectOrEscalate",
           "ReviewQueue", "BlueprintTemplate"]


def _entry(part: Fragment):
    if not isinstance(part, Fragment):
        raise TypeError("stage must be an open Fragment")
    return next(node for node in part.nodes if node.name == part.entry)


def _exit(part: Fragment):
    if "next" not in part.exits:
        raise ValueError("stage must expose its continuation under 'next'")
    return part.exits["next"]


def _extra(exits, part, prefix):
    for alias, edge in part.exits.items():
        if alias != "next":
            name = prefix + alias
            if name in exits:
                raise ValueError(f"duplicate route {name!r}")
            exits[name] = edge


def _route(graph, source, target, when=None):
    name, event = _exit(source)
    graph.link(name, target.entry, on=event, when=when)


def _pipeline(parts):
    if not parts:
        raise ValueError("an actual computation or predecessor is required")
    for part in parts:
        _entry(part)
        _exit(part)
    return Pipeline(*parts) if len(parts) > 1 else parts[0]


def Consider(evaluate: Fragment, *, retain: Fragment | None = None,
             eligible: Callable[[rw.Context], bool] | None = None,
             on_ineligible: Fragment | None = None) -> Fragment:
    """Evaluate and optionally retain a candidate.

    An explicit eligibility guard sends a nonqualifier to a separately authored stage.
    The two open exits are next and ineligible. A caller can supply a single choice
    stage using utilities.candidates.choose where no separate outcome route is needed.
    """
    _entry(evaluate)
    _exit(evaluate)
    if eligible is None and on_ineligible is None:
        return evaluate if retain is None else _pipeline((evaluate, retain))
    if not callable(eligible) or retain is None or on_ineligible is None:
        raise ValueError("a conditional selection needs a predicate and both branches")
    g = Graph().add(evaluate, initial=True).add(retain).add(on_ineligible)
    _route(g, evaluate, retain, eligible)
    _route(g, evaluate, on_ineligible)
    exits = {"next": _exit(retain), "ineligible": _exit(on_ineligible)}
    for label, part in (("evaluate",evaluate), ("retain",retain), ("other",on_ineligible)):
        _extra(exits, part, label + "_")
    return g.fragment(exits)


def Refine(propose: Fragment, check: Fragment, *, assess: Fragment | None = None,
           consider: Fragment | None = None, repair: Fragment | None = None,
           again: Callable[[rw.Context], bool] | None = None,
           charge: str | None = None, resume: Literal["propose", "check"] = "propose",
           on_exhausted: Fragment | None = None, on_failed: Fragment | None = None) -> Fragment:
    """Compose a domain revision loop. The runtime's named budget is its only counter.

    The continuation of the final decision stage is guarded before its default exit.
    Repair re-enters proposal or validation. Exhaustion and a failed repair entry
    remain distinct exits. A subsequent report never retries the failed operation.
    Extra exits of the repair body are retained under a repair_ prefix.
    """
    if resume not in ("propose","check"):
        raise ValueError("unknown repair target")
    stages = [propose, check]
    stages.extend(s for s in (assess, consider) if s is not None)
    body = _pipeline(stages)
    if repair is None:
        if any(x is not None for x in (again, charge, on_exhausted, on_failed)):
            raise ValueError("a single pass has no revision edge or charge point")
        return body
    first = _entry(repair)
    if (not callable(again) or not isinstance(charge,str) or not charge.strip()
            or charge not in first.metadata.get("charges",())):
        raise ValueError("repair requires a predicate and a named charge on its entry")
    if any(k != "next" and v[0] == first.name and v[1] in {"failed","exhausted"}
           for k,v in repair.exits.items()):
        raise ValueError("repair entry is already routed; name its exits on Refine")
    if first.name in {n.name for n in body.nodes}:
        raise ValueError("repair and proposal need distinct occurrences")
    g = Graph().add(body, initial=True).add(repair)
    _route(g, body, repair, again)
    _route(g, repair, check if resume == "check" else propose)
    exits = dict(body.exits)
    _extra(exits, repair, "repair_")
    for event, handler in (("exhausted", on_exhausted), ("failed", on_failed)):
        if event in exits:
            raise ValueError(f"duplicate revision route {event}")
        if handler is None:
            # Unknown failure remains native; exhaustion must always be explicit.
            if event == "exhausted":
                exits[event] = (first.name, event)
        else:
            g.add(handler)
            g.link(first.name, handler.entry, on=event)
            exits[event] = _exit(handler)
            _extra(exits, handler, event + "_")
    return g.fragment(exits)


def Gather(contributors, *, mode: Literal["serial","group"],
           combine: Fragment | None = None, name: str | None = None, **options) -> Fragment:
    """Use keyed independent serial stages or an actual native group of ranked members.

    Author projections control disclosure. A synthesizer is an explicit stage,
    possibly an Agent or Child. A native reducer belongs in the group options.
    """
    if mode == "serial":
        if name is not None or options or not isinstance(contributors, Mapping) or not contributors:
            raise ValueError("serial gather requires a nonempty mapping and no group options")
        if any(_entry(v).name != k for k,v in contributors.items()):
            raise ValueError("serial keys must identify their actual entry occurrences")
        product = _pipeline(tuple(contributors.values()))
    elif mode == "group":
        from .organization import FanOut
        if not name or "capacity" not in options:
            raise ValueError("a native group requires a name and explicit capacity")
        product = FanOut(name, contributors, **options)
    else:
        raise ValueError("choose serial or group explicitly")
    return product if combine is None else _pipeline((product, combine))


def Deliberate(contributors, *, mode: Literal["serial","group"], assess: Fragment,
               next_round: Fragment, again: Callable[[rw.Context], bool], charge: str,
               group: Mapping[str, Any] | None = None, combine: Fragment | None = None,
               on_exhausted: Fragment | None = None) -> Fragment:
    """A bounded discussion. Disagreement, absence and consensus are domain outcomes."""
    proposal = Gather(contributors, mode=mode, combine=combine, **dict(group or {}))
    return Refine(proposal, assess, repair=next_round, again=again, charge=charge,
                  on_exhausted=on_exhausted)


def ReviewQueue(subjects: Mapping[str, Callable | None], *,
                granularity: Literal["item","batch"], **gate_options) -> Fragment:
    """Create explicit procedural gates. No request is answered by this recipe.

    Only approval advances the serial queue. Each refusal and expiry has its own
    named exit. Parallel ownership uses an explicitly chosen managed roster.
    """
    if (not isinstance(subjects,Mapping) or not subjects or granularity not in {"item","batch"}
            or (granularity == "batch" and len(subjects) != 1)):
        raise ValueError("supply one batch subject or a nonempty item roster")
    g = Graph()
    previous = None
    exits = {}
    for name, subject in subjects.items():
        if type(name) is not str or not name.strip():
            raise ValueError("a gate needs a name")
        gate = Native(name, rw.Gate(subject, **gate_options),
                      exits={v:v for v in ("approved","rejected","expired")})
        g.add(gate,initial=previous is None)
        if previous is not None:
            g.link(previous,name,on="approved")
        previous = name
        for event in ("rejected","expired"):
            exits[f"{event}_{name}"] = (name,event)
    return g.fragment(dict(exits, approved=(previous,"approved")))


def SelectOrEscalate(select: Fragment, review: Fragment, *,
                     when: Callable[[rw.Context], bool]) -> Fragment:
    """The default next exit remains technical. Only a real gate can approve."""
    if not callable(when) or "approved" not in review.exits:
        raise ValueError("explicit escalation guard and native approval exit required")
    source,event = review.exits["approved"]
    if event != "approved" or not any(n.name == source and isinstance(n.action,rw.Gate) for n in review.nodes):
        raise ValueError("approval must come from a native Gate")
    if set(review.exits) & set(select.exits):
        raise ValueError("selection and decision exits must remain distinct")
    graph=Graph().add(select,initial=True).add(review)
    _route(graph,select,review,when)
    return graph.fragment({**select.exits,**review.exits})


@dataclass(frozen=True, slots=True)
class BlueprintTemplate:
    """A trusted Python builder with validated inert parameters and pinned revision.

    This is an authoring tool, never a runtime evaluator of user code. Use a
    native registry for a runtime proposal. The preview carries no deployment.
    """
    name: str
    schema: Any
    builder: Callable[[Any], Fragment]
    revision: str
    max_nodes: int

    def __post_init__(self):
        if any(type(x) is not str or not x.strip() for x in (self.name,self.revision)):
            raise ValueError("name and implementation revision required")
        if not callable(self.builder) or type(self.max_nodes) is not int or self.max_nodes<1:
            raise ValueError("a trusted builder and positive expansion bound are required")
        if self.schema is None or self.schema is Any:
            raise ValueError("declare an inert parameter schema")

    def instantiate(self, parameters: Any, **contracts) -> Blueprint:
        """Validate strict portable input, detach before handing it to trusted code."""
        import json
        if "revision" in contracts:
            raise ValueError("the template owns its revision")
        active=set()
        def check(v):
            if type(v) in (bool,int,float,str,type(None)):
                return
            if id(v) in active:
                raise ValueError("recursive parameters are not inert JSON")
            active.add(id(v))
            if type(v) is list:
                for child in v:
                    check(child)
            elif type(v) is dict and all(type(k) is str for k in v):
                for child in v.values():
                    check(child)
            else:
                raise TypeError("template parameters must be inert JSON data")
            active.remove(id(v))
        check(parameters)
        raw=json.dumps(parameters, allow_nan=False, ensure_ascii=False, separators=(",",":"))
        request=TypeAdapter(self.schema).validate_python(json.loads(raw),strict=True)
        revision=fingerprint(("template-v1", self.revision, self.schema, self.builder,
                              self.max_nodes, json.loads(raw)))
        product=self.builder(request)
        if not isinstance(product,Fragment) or len(product.nodes)>self.max_nodes:
            raise ValueError("builder did not return a bounded fragment")
        return Blueprint(self.name,product,revision=revision,**contracts)

"""Static obligations for a split revision. Native execution remains authoritative."""
from __future__ import annotations

from collections import defaultdict

import ratchetworks as rw

from ..kernel import Fragment, Graph

__all__ = ["prove_revision", "SplitRefine"]


def prove_revision(fragment: Fragment, *, entries: tuple[str, ...], edit: str,
                   capture: str, charge: str, accept: tuple[str, str]):
    """Check every possible authored path to the accepted-new-revision event.

    Returns reachable (node, stage) pairs, 0 empty, 1 edited, 2 captured.
    This is structural evidence only. Use an earning edit and a validating
    capture that rejects stale/non-earning output. Check actual settlement,
    content, debit and lineage independently. Guards are never executed here.
    """
    if not isinstance(fragment, Fragment):
        raise TypeError("pass the actual authored Fragment")
    nodes = {n.name: n for n in fragment.nodes}
    if (type(entries) is not tuple or not entries or any(x not in nodes for x in entries)
            or edit == capture or edit not in nodes or capture not in nodes
            or type(accept) is not tuple or len(accept) != 2 or accept[0] not in nodes
            or accept[1] != "succeeded"):
        raise ValueError("name real entries, distinct edit/capture and a success event")
    if (type(charge) is not str or not charge.strip()
            or tuple(nodes[edit].metadata.get("charges", ())).count(charge) != 1):
        raise ValueError(f"require one named {charge!r} charge on {edit}")
    if type(nodes[edit].action) not in (rw.Function, rw.Agent) or type(nodes[capture].action) is not rw.Function:
        raise ValueError("use an inspectable edit site and a trusted Function capture")
    edges = defaultdict(list)
    terminals = {name for name, _ in fragment.terminals}
    for link in fragment.links:
        if link.source not in nodes or (link.target not in nodes and link.target not in terminals):
            raise ValueError("unknown lap attachment")
        edges[link.source].append((link.on, link.target))
    for source, event in fragment.exits.values():
        edges[source].append((event, None))

    # Explore the product graph, including every guarded path and every join.
    # Re-entering a repair entry starts without credits from an earlier lap.
    todo = [(name, 0) for name in {*entries, fragment.entry}]
    seen = set()
    reached = False
    while todo:
        name, stage = todo.pop()
        if (name, stage) in seen:
            continue
        seen.add((name, stage))
        node = nodes[name]
        if type(node.action) not in (rw.Function, rw.Agent, rw.Gate, rw.RetireSession):
            raise ValueError(f"opaque lap boundary at {name}, review with explicit Graph")
        if name != edit and charge in node.metadata.get("charges", ()):
            raise ValueError(f"duplicate {charge!r} charge at {name}")
        for event, target in edges[name]:
            credit = stage
            if name == edit:
                credit = 1 if event == "succeeded" else 0
            elif name == capture:
                if event == "succeeded" and stage != 1:
                    raise ValueError(f"{capture} can succeed without current {edit} success")
                credit = 2 if event == "succeeded" else 0
            elif event not in ("succeeded", "approved"):
                credit = 0
            if (name, event) == accept:
                if credit != 2:
                    raise ValueError(f"{name}.{event} lacks ordered edit and capture success")
                reached = True
                credit = 0
            if target in nodes:
                todo.append((target, 0 if target in entries else credit))
    if not reached:
        raise ValueError("no structural path to the accepted revision")
    return tuple(sorted(seen))


def SplitRefine(evaluate: Fragment, repair: Fragment, *, again, edit: str,
                capture: str, charge: str, reenter: str | None = None) -> Fragment:
    """Evaluate, optionally prepare/edit/capture, return to one existing site.

    "next" on evaluate is the guarded decision and open fall-through. The
    repair's "next" is the sole accepted revision. Other repair exits retain
    their exact event with a repair_ prefix, including explicit exhaustion.
    """
    if not callable(again):
        raise TypeError("supply a decision guard")
    if "next" not in evaluate.exits or "next" not in repair.exits:
        raise ValueError("both fragments need an explicit next exit")
    decision, on = evaluate.exits["next"]
    site = evaluate.entry if reenter is None else reenter
    if on != "succeeded" or site not in {n.name for n in evaluate.nodes}:
        raise ValueError("expected an evaluation success and existing reentry site")
    # Require an actual local path from the selected return site to the decision.
    reachable, pending = set(), [site]
    while pending:
        name = pending.pop()
        if name not in reachable:
            reachable.add(name)
            pending.extend(e.target for e in evaluate.links if e.source == name)
    if decision not in reachable:
        raise ValueError("reentry cannot reach the next decision")
    for part in (evaluate, repair):
        port = part.exits["next"]
        if (list(part.exits.values()).count(port) != 1
                or any((e.source, e.on) == port and e.when is None for e in part.links)):
            raise ValueError(f"ambiguous or closed next exit at {port[0]}")
    accept = repair.exits["next"]
    prove_revision(repair, entries=(repair.entry,), edit=edit, capture=capture,
                   charge=charge, accept=accept)
    if any(charge in n.metadata.get("charges", ()) for n in evaluate.nodes):
        raise ValueError("the edit budget must be charged only by the named edit")
    exits = dict(evaluate.exits)
    for key, port in repair.exits.items():
        if key != "next":
            alias = "repair_" + key
            if alias in exits or port == accept:
                raise ValueError(f"ambiguous repair exit {alias}")
            exits[alias] = port
    if (edit, "exhausted") not in repair.exits.values():
        raise ValueError("expose edit exhaustion for explicit incumbent handling")
    if any(e.source == edit and e.on == "exhausted" for e in repair.links):
        raise ValueError("route exhaustion outside the repair lap")
    return (Graph().add(evaluate, initial=True).add(repair)
            .link(decision, repair.entry, on=on, when=again)
            .link(accept[0], site, on=accept[1]).fragment(exits))

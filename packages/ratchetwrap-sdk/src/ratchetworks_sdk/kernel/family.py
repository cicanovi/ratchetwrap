"""Read-only join of trusted declaration maps and public, audited Core history.

One row per native event, including unassigned rows. A display path is never
a capability, a unique event key, an admission receipt or a runtime identity.
"""
from __future__ import annotations

from collections import defaultdict
from copy import deepcopy
from hashlib import sha256
import json

import ratchetworks as rw
from .build import Built, _explain
from .identity import dump


def _require(ok, reason):
    if not ok:
        raise ValueError(reason)


class FamilyExplanation:
    """Detached many-to-many event index. Compare claims against a fresh cold read."""
    def __init__(self, root, deployment, members, rows):
        self._snapshot = dict(root=root, deployment=deployment, members=members, rows=rows)
        self._paths, self._operations = defaultdict(list), defaultdict(list)
        for row in rows:
            if row["path"] is not None:
                self._paths[tuple(row["path"])].append(row)
            self._operations[row["run"], row["operation"]].append(row)

    @property
    def rows(self):
        return tuple(deepcopy(self._snapshot["rows"]))

    def at(self, *segments):
        return tuple(deepcopy(self._paths.get(segments, ())))

    def for_order(self, run, order):
        """Only this run’s local visits and order-only facts. Ancestry stays in lineage."""
        return tuple(deepcopy(r) for r in self._snapshot["rows"]
                     if order is not None and r["run"] == run and r["order"] == order)

    def native(self, run, operation, *, sequence=None):
        rows = self._operations.get((run, operation), ())
        return tuple(deepcopy(r) for r in rows if sequence is None or sequence == r["sequence"])

    def describe(self):
        return deepcopy(self._snapshot)

    def verify(self, claim):
        _require(dump(claim) == dump(self._snapshot), "family explanation differs from audited history")
        return True


def _reviewed(product):
    # The v1 SDK revision includes ordered and typed pre-JSON settings.
    # It is not a checksum of an exported (sorted) describe() object.
    if type(product) is Built:
        _require(product._review == sha256((product.identity + product.encoded).encode()).hexdigest(),
                 "changed or unbound review")
        return product.describe()
    _require(type(product) is tuple and len(product) == 2, "reviewed product or pinned archive required")
    record, pin = product
    raw = dump(record).encode()
    _require(sha256(raw).hexdigest() == pin, "wrong archived product")
    return json.loads(raw)


def _catalog(root, products):
    maps = {}
    def register(m):
        _require(m["schema"] == "rw-sdk-manifest/1" and m["durable"] is True
                 and m["identity"] and m["lowering"] == "1.0", "missing durable declaration")
        key = m["identity"]
        if key in maps:
            _require(maps[key] == m, "conflicting definition maps")
            return
        _require({n["name"]: n["path"] for n in m["nodes"]} == m["reverse"]
                 and len(m["nodes"]) == len(m["reverse"]) ==
                 len({tuple(path) for path in m["reverse"].values()}), "noninvertible source map")
        maps[key] = m
        for node in m["nodes"]:
            if node["child"] is not None:
                register(node["child"])
    register(root)
    for other in products:
        register(_reviewed(other))
    return maps


def _pages(store, key, *, history=False):
    count = 0
    cursor = snapshot = None
    while True:
        page = (store.family_page(key, kind="history", cursor=cursor) if history else
                store.page("events", key, cursor=cursor))
        snapshot = snapshot or page["snapshot"]
        _require(page["snapshot"] == snapshot, "moving family")
        for item in page["items"]:
            count += 1
            _require(history or item["sequence"] == count, "non-contiguous public events")
            yield item
        cursor = page["next_cursor"]
        if cursor is None:
            _require(count == page["total"], "incomplete public stream")
            break


def _unique(index, key, value):
    _require(key not in index, "duplicate family relationship")
    index[key] = value


def _relations(store, root, members):
    links, graphs, adoptions, packets, pulls, seals = {}, {}, {}, {}, {}, {}
    for note in _pages(store, root, history=True):
        rid, kind, data = note["run_id"], note["kind"], note["data"]
        if kind == "intent":
            _require(data["parent"] == rid, "wrong intent owner")
            _unique(links, data["cid"], data)
        elif kind == "graph":
            _unique(graphs, (rid, data["invocation"], data["rank"]), data)
        elif kind == "handoff":
            _unique(packets, (rid, data["request"]), data)
        elif kind == "adopt":
            _unique(adoptions, data["adoption"], (rid, data))
        elif kind == "pull":
            _unique(pulls, rid, data)
        elif kind == "seal":
            _unique(seals, rid, data)
    _require(set(links) == members.keys() - {root}, "incomplete family hierarchy")
    result = {}
    for rid, link in links.items():
        m, d = members[rid], link["descriptor"]
        keys = ("parent", "invocation", "rank")
        _require(all(link[k] == m[k] for k in keys) and link["parent"] in members
                 and all(m[k] == d[k] for k in ("definition", "adoption", "rank")),
                 "contradictory family membership")
        extra = dict(receipt=None, predecessor=None, handoff=None)
        if rid in pulls:
            _require(all(pulls[rid][k] == link[k] for k in keys), "wrong receipt")
            extra["receipt"] = pulls[rid]["receipt"]
        if rid in seals:
            extra["seal"] = {k: seals[rid][k] for k in ("outcome", "segment", "value_id", "cleanup")}
        if d["segment"]:
            _require(d["adoption"] in adoptions, "unproven successor")
            old, change = adoptions[d["adoption"]]
            packet = packets.get((old, change["request"]))
            _require(packet and old in pulls and packet["port"] == d["port"] == change["port"]
                     and all(links[old][k] == link[k] for k in keys)
                     and links[old]["descriptor"]["segment"] + 1 == d["segment"]
                     and all(change[k] == d[k] for k in ("manifest", "definition", "capture")),
                     "unbound successor")
            extra.update(predecessor=old, handoff=packet)
        elif d["manifest"]:
            graph = graphs.get(tuple(link[k] for k in keys))
            _require(graph and all(graph[k] == d[k] for k in ("definition", "manifest", "capture")),
                     "wrong graph binding")
        result[rid] = dict(extra, **{k: d[k] for k in ("site", "member", "rank", "segment", "adoption")},
                           graph=d["manifest"], native_manifest=d["native_manifest"])
    return result


def _graph_map(definition, graph):
    # The public native definition of a registered graph already has authored
    # graph node keys. Never interpret arbitrary raw workflows this way.
    return dict(identity=graph, reverse={n["node"]: [n["node"]] for n in definition["nodes"]},
                links=[dict(source=e[0], target=e[1], event=e[2], ordinal=i)
                       for i, e in enumerate(definition["edges"])])


def _order_ids(store, rid, events, declaration):
    """Index positive links within one audited run. A null operation is never a join key."""
    orders = {}
    def record(operation, order):
        if operation is not None and order is not None:
            _require(orders.setdefault(operation, order) == order, "conflicting operation order")
    for e in events:
        record(e["operation_id"], e["data"].get("order_id"))
    if any(n["kind"] == "Schedule" for n in declaration["nodes"]):
        plan = store.inspect_plan(rid)
        if plan and plan.get("active_order"):
            record(store.inspect(rid).get("activation_id"), plan["active_order"])
        for task in plan["tasks"] if plan else ():
            proof = task.get("evidence")
            if proof:
                record(proof.get("settlement_id"), proof.get("order_id"))
    return orders


def inspect_family(product, store, root, deployment, products):
    """Public reads only. Require a stable prefix, never a sequence of live guesses."""
    _require(isinstance(store, rw.SQLiteStore) and type(deployment) is str and deployment.strip(),
             "explicit durable store and deployment required")
    root = root.run_id if isinstance(root, rw.Run) else root
    reviewed = _reviewed(product)
    maps = _catalog(reviewed, products)
    initial = store.inspect(root)
    family = initial.get("family")
    _require(not family or family["root"] == root, "supply the actual root")
    audit = store.audit_family(root) if family else None
    members = {}
    for m in audit["members"] if audit else [dict(run_id=root, parent=None, born=True, invocation=None)]:
        _unique(members, m["run_id"], m)
    _require(root in members and members[root]["parent"] is None, "missing root")
    links = _relations(store, root, members) if family else {}
    resolved, rows, visiting = {}, [], set()

    def visit(rid):
        if rid in resolved:
            return resolved[rid]
        _require(rid not in visiting, "cyclic parent relationship")
        visiting.add(rid)
        m = members[rid]
        parent, invocation = m["parent"], m["invocation"]
        lineage, prefix = [], []
        link = links.get(rid, {})
        if parent is not None:
            ancestor, ops, kinds = visit(parent)
            site = link["site"]
            _require(invocation in ops and ops[invocation][0] == site, "unproven invocation site")
            _, prefix, invoking_order = ops[invocation]
            if prefix is not None and kinds[site] == "ParallelGroup":
                prefix = [*prefix, link["member"]]
            lineage = [*ancestor["lineage"], dict(run=parent, operation=invocation, order=invoking_order,
                        site=site, member=link["member"], rank=link["rank"], segment=link["segment"],
                        adoption=link["adoption"], definition=ancestor["definition"])]
        context = dict(run=rid, parent=parent, invocation=invocation, lineage=lineage,
                       deployment=deployment, definition=None, site=None, rank=None, member=None,
                       graph=None, adoption=None, segment=None)
        context.update(link)
        ops, kinds = {}, {}
        if m["born"]:
            payload = store.payload(rid)
            declaration = payload["definition"]
            revision = declaration["workflow_revision"]
            _require(declaration["deployment"] == deployment, "wrong deployment")
            if parent is None:
                _require(revision == reviewed["identity"] and not reviewed["opaque"], "wrong root product")
            else:
                _require(payload["manifest"] == link["native_manifest"], "changed native manifest")
            events = list(_pages(store, rid))
            _require([e["data"]["workflow_revision"] for e in events if e["kind"] == "run.started"]
                     == [revision] and all(e["run_id"] == rid for e in events), "unbound event stream")
            context["definition"] = revision
            kinds = {n["node"]: n["kind"] for n in declaration["nodes"]}
            local = maps.get(revision)
            if context["graph"]:
                _require(context["graph"] == revision == m["definition"], "changed graph revision")
                local = _graph_map(declaration, revision)
            if local and not local.get("opaque"):
                _require(local["reverse"].keys() == kinds.keys(), "source map does not cover native nodes")
            else:
                local = dict(identity=None, links=[], reverse={})
            orders = _order_ids(store, rid, events, declaration)
            admitted = {}
            for event in events:
                if event["kind"] == "turn.admitted" and event["operation_id"]:
                    site = event["data"]["node"]
                    _require(admitted.setdefault(event["operation_id"], site) == site,
                             "ambiguous turn")
            for row, e in zip(_explain(local, events, revision), events, strict=True):
                op = row["operation"]
                if row["path"] is None and op in admitted:
                    row["path"] = local["reverse"].get(admitted[op])
                    if row["path"] is not None:
                        row["attribution"] = "derived"
                # A recorded null is conclusive for this row. For an absent
                # field only a non-null operation in this run can supply a link.
                # The invoking order belongs solely to the parent hop.
                local_order = e["data"].get("order_id", orders.get(op))
                row.update(context, order=local_order, local=row["path"])
                if row["path"] is not None and prefix is not None:
                    row["path"] = [*prefix, *row["path"]]
                else:
                    row.update(path=None, attribution="unknown")
                for key in ("allowed", "approved", "disposition", "effect_status", "requires_reconciliation",
                            "dispatches", "policy_revision", "producer_kind"):
                    if key in e["data"] and type(e["data"][key]) in (int, str, bool, type(None)):
                        row["observed"][key] = e["data"][key]
                if e["kind"] == "operation.prepared":
                    _unique(ops, op, (e["data"]["node"], row["path"], row["order"]))
                rows.append(row)
        visiting.remove(rid)
        resolved[rid] = (context, ops, kinds)
        return resolved[rid]

    for key in members:
        visit(key)
    _require((not audit or store.audit_family(root) == audit) and store.inspect(root) == initial,
             "history advanced during inspection")
    return FamilyExplanation(root, deployment, [resolved[r][0] for r in members], rows)

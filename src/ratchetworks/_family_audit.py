"""Independent, passive reconstruction of linked format 8, physical schema 3.

A family checkpoint names one exactly acknowledged member prefix. Conversely
every member revision names the exact preceding family prefix. Merge these
two partial orders, never wall clocks. The writer's in-memory objects,
runtime definitions and user callbacks are not involved.
"""

from __future__ import annotations

from collections import defaultdict
import math
from dataclasses import replace
from hashlib import sha256

from ._codec import ordered_bytes, read_bytes
from ._durable import DurableRunError
from ._inspection import _position
from ._progression import check_edge
from ._representation import AuditFold
from ._store import _identifier
from .contracts import digest as contract_digest


def _expect(condition, reason):
    if not condition:
        raise DurableRunError("invalid family evidence: " + reason)


def _hash(value):
    return sha256(ordered_bytes(value)).hexdigest()


def _time(value):
    return type(value) in (int, float) and value >= 0


def _counts(book):
    _expect(
        type(book) is dict
        and set(book) == {"turns", "dispatches", "named"}
        and type(book["named"]) is dict,
        "missing grant dimensions",
    )
    counts = {
        "turns": book["turns"],
        "dispatches": book["dispatches"],
        **{"named:" + k: v for k, v in book["named"].items()},
    }
    _expect(all(type(n) is int and n >= 0 for n in counts.values()), "negative or inexact count")
    return counts


def _sum(books):
    values = defaultdict(int)
    for b in books:
        for k, n in _counts(b).items():
            values[k] += n
    return dict(values)


def _covers(grant, books):
    limits = _counts(grant)
    _expect(all(n <= limits.get(k, -1) for k, n in _sum(books).items()), "allowance exceeded")


def _budget(definition):
    turns, dispatches, named, _ = definition["budget"]
    return dict(turns=turns, dispatches=dispatches, named=named)


def _same_chain(data, expected):
    return ordered_bytes(data) == ordered_bytes(expected)


def _predecessors(members, inherited=()):
    """Transitive alias closure without using the runtime's claim planner."""
    aliases = defaultdict(set)
    for pairs in [inherited] + [m["claims"]["aliases"] for m in members]:
        for left, right in pairs:
            aliases[left].add(right)
            aliases[right].add(left)

    def closure(roots):
        seen = set()
        pending = list(roots)
        while pending:
            key = pending.pop()
            if key not in seen:
                pending.extend(aliases[key])
                seen.add(key)
        return seen

    reads = [closure(m["claims"]["reads"]) for m in members]
    writes = [closure(m["claims"]["writes"]) for m in members]
    return [
        [j for j in range(i) if writes[i] & (reads[j] | writes[j]) or reads[i] & writes[j]]
        for i in range(len(members))
    ]


def _read_native(port, conn, rid, frames, by_fence):
    head, history, rows = port._audit(conn, rid)
    if head is None:
        return None, None
    fold = AuditFold(read_bytes, ordered_bytes, rid)
    suffixes = defaultdict(list)
    for row in rows:
        suffixes[row.birth_revision].append(row)
    last = -1
    for raw, frame in history:
        envelope = read_bytes(raw)
        _expect(
            tuple(envelope)
            == ("format", "role", "run_id", "root", "epoch", "fence", "intent", "enable", "native")
            and envelope["format"] == 8
            and type(envelope["format"]) is int
            and envelope["role"] == "linked"
            and envelope["run_id"] == rid,
            "linked format or subject",
        )
        revision = frame["revision"]
        index, digest = envelope["fence"]
        _expect(
            type(index) is int
            and last <= index
            and 0 <= index < len(frames)
            and frames[index] == digest,
            "stale control reference",
        )
        last = index
        native = ordered_bytes(envelope["native"])
        fold.add_revision(revision, native, tuple(suffixes[revision]))
        events = [read_bytes(row.payload) for row in suffixes[revision] if row.kind == "event"]
        # Keep the exact observed payload reference, not arbitrary application code or
        # values copied into every replay step. The native fold has verified its role.
        step = fold._last
        production = step["semantic"]
        typed = (
            None
            if not production or production.get("value") is None
            else _hash(production["value"]["envelope"])
        )
        by_fence[index].append((rid, [revision, frame["mutation_digest"]], envelope, events, typed))
    logical = fold.finish(replace(head, payload=native))
    return head, logical


def _member(cid, parent, invocation, rank, descriptor, index):
    return dict(
        run_id=cid,
        parent=parent,
        invocation=invocation,
        rank=rank,
        descriptor=descriptor,
        born=False,
        enabled=parent is None,
        seal=None,
        pulled=False,
        stopped=None,
        intent_revision=index,
        enabled_revision=0 if parent is None else None,
    )


class _Model:
    def __init__(self, root, logical, bodies):
        self.root = root
        self.logical = logical
        self.raw_bodies = bodies
        self.epoch = 0
        self.links = {root: _member(root, None, None, 0, {}, 0)}
        self.positions = {}
        self.native = {}
        self.blobs = {}
        self.entries = set()
        self.rosters = {}
        self.slots = {}
        self.joins = set()
        self.releases = {}
        self.adoptions = {}
        self.refused = {}
        self.retiring = {}
        self.clock_holds = set()
        self.requests = {}
        self.arms = {}
        self.handoffs = {}
        self.arrivals = {}
        self.graphs = {}
        self.landings = set()
        self.routes = set()
        self.selections = {}
        self.reducing = set()
        self.reduced = {}
        self.paused = {}
        self.consent = {}
        self.closed = set()
        self.plans = {}
        self.identity = None
        self.rights = set()
        self.reserved_rights = {}
        self.site_heads = {}
        self.retained = set()
        self.decisions = {}
        self.observations = defaultdict(list)
        self.reservations = 0
        self.v2 = False
        self.windows = {}
        self.samples = {}
        self.interrupted = set()
        self.callbacks = {}
        self.subjects = {}
        self.triggers = {}
        self.triggered = set()
        self.proposal_refusals = {}
        self.additional_holds = []
        self.caps = {}

    def stopped(self, rid):
        while rid is not None:
            if self.links[rid]["stopped"] is not None:
                return True
            rid = self.links[rid]["parent"]
        return False

    def live(self, rid):
        link = self.links[rid]
        _expect(
            link["born"]
            and link["enabled"]
            and link["seal"] is None
            and not self.stopped(rid)
            and rid not in self.handoffs,
            "admission beyond enable or stop frontier",
        )

    def parent_active(self, rid):
        """Every ancestor must still be in the invocation that owns this member."""
        for child in self._ancestry(rid):
            link = self.links[child]
            owner = link["parent"]
            if owner is None:
                break
            state = self.native[owner]
            _expect(
                state["phase"] == "intent"
                and state["activation_id"] == link["invocation"]
                and (owner, link["invocation"]) not in self.clock_holds
                and (owner, link["invocation"]) not in self.interrupted
                and self.links[owner]["seal"] is None,
                "inactive or disputed owning invocation",
            )

    def graph(self, digest):
        _expect(digest in self.blobs, "unavailable graph body")
        if digest not in self.graphs:
            from .topology import audit_graph

            self.graphs[digest] = audit_graph(self.raw_bodies[digest], digest)
        return self.graphs[digest]

    def config(self, rid, site):
        return next(
            n["configuration"]
            for n in self.logical[rid]["definition"]["nodes"]
            if n["node"] == site
        )

    def balance(self, rid):
        limits = _counts(_budget(self.logical[rid]["definition"]))
        committed = [self.native[rid]["ledger"]]
        reserved = []
        for (parent, op), roster in self.rosters.items():
            if parent != rid:
                continue
            for rank, desc in enumerate(roster):
                release = self.releases.get((rid, op, rank))
                if release is None:
                    reserved.append(desc["grant"])
                else:
                    committed.append(release["spent"])
        used = _sum(committed + reserved)
        _expect(all(n <= limits.get(k, -1) for k, n in used.items()), "oversubscribed family grant")
        return {k: n - used.get(k, 0) for k, n in limits.items()}, _sum(committed)

    def _ancestry(self, rid):
        while rid is not None:
            yield rid
            rid = self.links[rid]["parent"]

    def _authority(self, rid, data, index):
        """Compute actual use by summing native ledgers, never nested grants."""
        layer = data["layer"]
        chain = tuple(self._ancestry(rid))
        accounts = data["accounts"]
        _expect(
            layer in chain
            and accounts["root"] == self.root
            and accounts["owner"] == layer
            and accounts["subject"] == rid
            and type(data["allowed"]) is bool
            and data["view"] in ("family", "local", "snapshot")
            and accounts["frontier"] == index,
            "foreign or ambiguous policy layer",
        )
        definition = self.logical[layer]["definition"]
        _expect(data["revision"] == definition["policy"]["revision"], "policy revision")
        if self.v2:
            policy = definition["policy"]
            caps = [policy["timeout"]]
            if data["decision_seconds"] is not None:
                caps.append(data["decision_seconds"])
            if data["allowed"]:
                offset = sum(len(policy[k]) for k in ("permits", "prohibits", "approvals"))
                for rule in data["rules"]:
                    _expect(type(rule) is str and rule.isdecimal(), "bad policy rule")
                    relative = int(rule) - offset
                    if relative >= 0 and (value := policy["rules"][relative][3]) is not None:
                        caps.append(value)
            _expect(
                all(_time(v) and v > 0 and math.isfinite(v) for v in caps)
                and _time(data["cap"])
                and data["cap"] == min(caps),
                "invalid declaring layer approval cap",
            )
            self.caps[rid, data["operation"], layer] = data["cap"]
        limits = _counts(_budget(definition))
        local = _counts(self.native[layer]["ledger"])
        available, committed = self.balance(layer)
        final = {k: n - local[k] for k, n in committed.items()}
        reserved = {k: n - available[k] - committed[k] for k, n in limits.items()}
        family = _sum(
            state["ledger"]
            for subject, state in self.native.items()
            if layer in self._ancestry(subject)
        )
        expected = dict(
            local=local,
            family=family,
            available=available,
            limit=limits,
            reserved=reserved,
            finalized=final,
        )
        _expect(
            all(_counts(accounts[key]) == value for key, value in expected.items()),
            "false policy budget or spend",
        )
        if data["view"] == "snapshot":
            if layer == rid == self.root:
                observed = local
            else:
                anchor = rid if layer == rid else chain[chain.index(layer) - 1]
                observed = _counts(self.links[anchor]["descriptor"]["snapshot"])
        else:
            observed = expected[data["view"]]
        _expect(_counts(data["observed"]) == observed, "policy read another view")
        self.decisions[rid, data["operation"], layer] = data["allowed"]
        self.observations[rid, data["operation"]].append(
            {k: data[k] for k in ("layer", "allowed", "rules", "requirement")}
        )

    def native_step(self, rid, point, envelope, events, typed):
        link = self.links[rid]
        state = envelope["native"]
        _expect(
            envelope["root"] == self.root
            and type(envelope["epoch"]) is int
            and envelope["epoch"] == self.epoch
            and type(envelope["intent"]) is int
            and envelope["intent"] == link["intent_revision"]
            and type(envelope["enable"]) is type(link["enabled_revision"])
            and envelope["enable"] == link["enabled_revision"]
            and link["seal"] is None,
            "member authorization reference",
        )
        if not point[0]:
            _expect(
                not link["born"]
                and (link["parent"], link["invocation"], link["rank"]) not in self.releases
                and (link["parent"], link["invocation"]) not in self.interrupted
                and not self.stopped(rid)
                and state["phase"] == "ready"
                and not state["entered"]
                and not any(_counts(state["ledger"]).values()),
                "birth is not inert",
            )
            link["born"] = True
            if rid == self.root:
                _expect(state["manifest"] == self.identity["manifest"], "owner manifest mismatch")
            else:
                d = link["descriptor"]
                run = self.logical[rid]
                _expect(
                    state["manifest"] == d["native_manifest"],
                    "member deployment differs from intent",
                )
                policies = [
                    self.logical[p]["definition"]["policy"]
                    for p in self._ancestry(link["parent"])
                    if self.logical[p]["definition"]["policy"] is not None
                ]
                declarations = run["definition"].get("inherited_policies", [])
                _expect(
                    len(declarations) == len(policies)
                    and all(
                        all(declared[k] == v for k, v in original.items())
                        for declared, original in zip(declarations, policies, strict=True)
                    ),
                    "wrong inherited authority declaration",
                )
                _expect(_hash(run["original"]["envelope"]) == d["capture"], "wrong captured input")
                _expect(
                    _counts(_budget(run["definition"])) == _counts(d["grant"])
                    and run["definition"]["budget"][3] == d["seconds"]
                    and run["definition"]["deployment"]
                    == self.logical[self.root]["definition"]["deployment"],
                    "child budget or deployment differs from grant",
                )
                if d.get("manifest") is not None:
                    from .topology import verify_projection

                    graph = self.graph(d["manifest"])
                    verify_projection(graph, run["definition"])
                    _expect(
                        d["manifest"] == d["definition"] == run["definition"]["workflow_revision"]
                        and graph["compiled"]
                        == [
                            [src, event, i, dst]
                            for i, (src, dst, event, *_) in enumerate(run["definition"]["edges"])
                        ],
                        "runtime graph differs from approved topology",
                    )
        else:
            old = self.native[rid]
            if (
                old["phase"] == state["phase"] == "intent"
                and state["activation_id"] == old["activation_id"]
            ):
                # An otherwise unbounded native run can still own a timed
                # invocation. A new local origin cannot renew its authority.
                a, b = old["clock"], state["clock"]
                crossed = a["domain"] != b["domain"]
                proof = a["domain"][0] == b["domain"][0] and a["utc_bound"] is not None
                if (
                    a["unknown"]
                    or b["unknown"]
                    or (not a["history_unknown"] and b["history_unknown"])
                    or (crossed and not proof)
                ):
                    self.clock_holds.add((rid, state["activation_id"]))
            _expect(
                link["born"] and link["enabled"] and point[0] == self.positions[rid][0] + 1,
                "mutation before enable or duplicate birth",
            )
            if any(state["ledger"][k] > old["ledger"][k] for k in ("turns", "dispatches")):
                self.live(rid)
                _expect(rid not in self.retiring, "new admission on a retired branch")
            if state["ledger"]["dispatches"] > old["ledger"]["dispatches"]:
                _expect(
                    state["phase"] == "intent"
                    and state["entered"] is True
                    and state["ledger"]["dispatches"] == old["ledger"]["dispatches"] + 1,
                    "missing exact charged intent",
                )
            if state["phase"] in ("observed", "validated", "settled", "mapping"):
                _expect(
                    (rid, state["activation_id"]) in self.entries,
                    "operation crossed missing entry fence",
                )
            if state["phase"] in ("observed", "validated", "settled", "mapping"):
                action = next(
                    (
                        node
                        for node in self.logical[rid]["definition"]["nodes"]
                        if node["node"] == state["node"]
                    ),
                    None,
                )
                if action and action["kind"] in ("ParallelGroup", "Region", "Subworkflow"):
                    invocation = rid, state["activation_id"]
                    if state["phase"] == "observed" or typed is not None:
                        _expect(
                            invocation in self.reduced
                            and (typed is None or self.reduced[invocation]["body"] == typed),
                            "native parent output is not the authorized joined body",
                        )
        if self.v2 and state["approval_timeout"] is not None:
            for layer in self._ancestry(rid):
                if self.logical[layer]["definition"]["policy"] is not None:
                    _expect(
                        state["approval_timeout"] <= self.caps[rid, state["activation_id"], layer],
                        "overlong linked approval",
                    )
        self.positions[rid] = point
        self.native[rid] = state
        self.balance(rid)
        # A single native commit may include more than one evaluation.
        # Match from the latest acknowledged control observation backwards
        # so an interrupted pre-commit evaluation cannot confer permission.
        for event in reversed(events):
            if event["kind"] == "policy.evaluated" and self.logical[rid]["definition"].get(
                "inherited_policies"
            ):
                key = rid, event["operation_id"]
                layers = event["data"].get("layers", [])
                expected = [
                    p
                    for p in self._ancestry(rid)
                    if self.logical[p]["definition"]["policy"] is not None
                ]
                _expect(
                    [row["layer"] for row in layers] == expected
                    and self.observations[key][-len(expected) :] == layers,
                    "native policy differs from linked authority",
                )
                del self.observations[key][-len(expected) :]
        for event in events:
            if event["kind"] == "acp.intent":
                subject = event["data"]["subject"]
                placement = {
                    k: link["descriptor"].get(k)
                    for k in (
                        "definition",
                        "adoption",
                        "segment",
                        "member",
                        "rank",
                        "site",
                        "max_bytes",
                    )
                }
                _expect(
                    self.v2
                    and subject["root"] == self.root
                    and subject["branch"] == rid
                    and subject["parent"] == link["parent"]
                    and subject["placement"] == placement,
                    "foreign ACP placement",
                )
            if event["kind"] == "chart.event_processed":
                e = event["data"]
                (target,) = e["configuration"]
                check_edge(
                    self.logical[rid]["definition"]["edges"],
                    e["edge_ordinal"],
                    e["source"],
                    e["event"],
                    target,
                )
                _expect(
                    target == state["node"] and e["value_id"] == state["value_id"],
                    "native choice contradicts selected value or destination",
                )
                action = next(
                    n for n in self.logical[rid]["definition"]["nodes"] if n["node"] == e["source"]
                )
                if action["kind"] == "Route":
                    port = link["descriptor"].get("port")
                    _expect(
                        rid not in self.routes
                        and (port is None or port == action["continuation_port"])
                        and e["event"] == ("fresh" if port is None else "resume")
                        and state["ledger"]["turns"] == 1
                        and not state["ledger"]["dispatches"],
                        "initial route does not match the admitted ingress",
                    )
                    self.routes.add(rid)
                if (
                    action["kind"] in ("ParallelGroup", "Region", "Subworkflow")
                    and e["event"] == "succeeded"
                ):
                    op = event["operation_id"]
                    projection = self.logical[rid]
                    _expect(
                        (rid, op) in self.reduced
                        and any(
                            v["value_id"] == e["value_id"] and v["producer_operation_id"] == op
                            for v in projection["values"]
                        )
                        and any(
                            s["operation_id"] == op and s["status"] == "succeeded"
                            for s in projection["settlements"]
                        ),
                        "native success without fresh joined invocation",
                    )
                if link["descriptor"].get("manifest") is not None:
                    graph = self.graph(link["descriptor"]["manifest"])
                    handoff = next(
                        (a for a in graph["arrivals"] if a["handoff_ordinal"] == e["edge_ordinal"]),
                        None,
                    )
                    if handoff is not None:
                        # Crash between native acknowledgment and the next family
                        # note: authority must already exist at this prefix.
                        prev = self.selections[rid]
                        candidates = [
                            key
                            for key, arm in self.arms.items()
                            if key[0] == rid
                            and key not in self.closed
                            and arm["ordinal"] == prev["ordinal"] == handoff["ordinal"]
                            and arm["port"] == handoff["port"]
                            and arm["value_id"] == prev["value_id"] == e["value_id"]
                            and (
                                arm["authority"] == "automatic"
                                or self.consent.get(key, {}).get("approved")
                            )
                        ]
                        self.live(rid)
                        _expect(
                            len(candidates) == 1
                            and rid not in self.retiring
                            and event["operation_id"] is None,
                            "native retirement lacks a single armed predecessor",
                        )
                        self.retiring[rid] = candidates[0]
                self.selections[rid] = dict(
                    source=e["source"],
                    event=e["event"],
                    ordinal=e["edge_ordinal"],
                    target=target,
                    value_id=e["value_id"],
                    operation=event["operation_id"],
                )
            elif event["kind"] == "turn.admitted":
                self.selections.pop(rid, None)

    def _roster(self, rid, data):
        self.live(rid)
        op = data["invocation"]
        key = rid, op
        members = data["members"]
        config = self.config(rid, data["site"])
        limits = self.identity["limits"]
        parallel = config["kind"] == "ParallelGroup"
        expected = (
            config["members"]
            if parallel
            else [
                dict(
                    key=data["site"],
                    child=config,
                    grant=config["grant"],
                    claims=self.links[rid]["descriptor"].get("claims"),
                )
            ]
        )
        _expect(
            key in self.entries
            and key not in self.rosters
            and type(members) is list
            and self.native[rid]["activation_id"] == op
            and self.native[rid]["phase"] == "intent"
            and self.native[rid]["node"] == data["site"]
            and data["prior"] == self.native[rid]["value_id"]
            and members
            and len({row["member"] for row in members}) == len(members)
            and len(expected) == len(members) <= limits["max_members"]
            and type(data["capacity"]) is int
            and data["capacity"] == min(config.get("capacity", 1), limits["capacity"]),
            "unbound or duplicate roster",
        )
        if self.v2:
            _expect(
                key not in self.interrupted and data["expires"] == self.windows[key]["expires"],
                "restarted or interrupted invocation",
            )
        available, committed = self.balance(rid)
        _expect(available == _counts(data["available"]), "stale available balance")
        inherited = [
            pair
            for ancestor in self._ancestry(rid)
            for pair in (self.links[ancestor]["descriptor"].get("claims") or {}).get("aliases", ())
        ]
        waits = _predecessors(expected, inherited) if parallel else [[]]
        self.reservations += len(members)
        _expect(self.reservations <= limits["max_invocations"], "roster exceeds expansion limit")
        for i, (row, spec) in enumerate(zip(members, expected, strict=True)):
            call = spec["child"]
            _expect(
                row["site"] == data["site"]
                and row["rank"] == i
                and row["member"] == spec["key"]
                and row["claims"] == spec["claims"]
                and row["waits"] == waits[i]
                and row["segment"] == 0
                and row["port"] is None
                and row["expires"] <= data["expires"]
                and row["capture"] in self.blobs
                and self.blobs[row["capture"]] <= row["max_bytes"]
                and row["max_bytes"]
                <= min(
                    config["max_bytes"],
                    call["max_bytes"],
                    limits["max_bytes"],
                    self.links[rid]["descriptor"].get("max_bytes", limits["max_bytes"]),
                )
                and _counts(row["snapshot"]) == committed,
                "incorrect roster identity, claim or captured budget",
            )
            if self.v2:
                window = self.windows[key]
                bound = window["expires"]
                for ttl in (spec.get("seconds"), row["seconds"]):
                    if ttl is not None:
                        bound = min(bound, window["lower"] + ttl)
                _expect(row["expires"] <= bound, "member lifetime reset")
                if parallel and spec["input_map"] is not None:
                    self._captured(rid, op, "mapper", i, None, row["capture"])
                if call["definition"] is None and type(call["builder"]) is list:
                    self._captured(rid, op, "builder", i, None, row["manifest"])
                    _expect(
                        self.callbacks[rid, op, "builder", i, None]["attempt"]["input_id"]
                        == row["capture"],
                        "builder used another input",
                    )
            fixed = call["definition"]
            if not parallel and config["kind"] == "Region":
                # A site can be invoked repeatedly in one native loop. Its
                # adopted head persists, its operation and right do not.
                site = rid, row["site"], i
                head = row["definition"], row["manifest"], row["adoption"]
                if site in self.site_heads:
                    _expect(head == self.site_heads[site], "stale regional head")
                    self.retained.add((rid, op, i, 0))
                    fixed = self.site_heads[site][0]
                else:
                    self.site_heads[site] = head
            if fixed is not None and not (parallel and call["kind"] == "Region"):
                _expect(fixed == row["definition"], "fixed child definition changed")
            if row["manifest"] is not None:
                _expect(
                    row["manifest"] == row["definition"]
                    and (row["manifest"], row["capture"]) == self.plans[rid, op, i],
                    "different declared and adopted graph",
                )
            grant = spec["grant"] or call["grant"]
            if grant is not None:
                _expect(
                    dict(row["grant"], deadline_seconds=row["seconds"]) == grant,
                    "declared grant changed",
                )
        _covers(data["available"], [m["grant"] for m in members])
        self.rosters[key] = members

    def _intent(self, rid, data, revision):
        self.live(rid)
        parent, op, rank = data["parent"], data["invocation"], data["rank"]
        d = data["descriptor"]
        cid = (
            "rw16:child:"
            + sha256(self.root.encode()).hexdigest()
            + ":"
            + _hash(["rw16/child/1", self.root, parent, op, rank, d])
        )
        segment = d["segment"]
        key = parent, op, rank, segment
        _expect(
            rid == parent
            and type(rank) is int
            and rank >= 0
            and cid == data["cid"]
            and cid not in self.links
            and key not in self.slots
            and (rid, op) in self.entries
            and self.native[rid]["activation_id"] == op
            and self.native[rid]["phase"] == "intent"
            and type(segment) is int
            and segment >= 0
            and d["capture"] in self.blobs,
            "child intent, subject or capture",
        )
        _counts(d["grant"])
        roster = self.rosters[rid, op]
        _expect(
            (parent, op) not in self.interrupted
            and rank < len(roster)
            and (parent, op, rank) not in self.releases
            and ((d["adoption"] in self.rights) == (key in self.retained))
            and self.reserved_rights.get(d["adoption"], key) == key
            and all((parent, op, j) in self.releases for j in d["waits"]),
            "undeclared, repeated or conflicting member",
        )
        self.rights.add(_identifier(d["adoption"]))
        if segment == roster[rank]["segment"]:
            _expect(
                ordered_bytes(d) == ordered_bytes(roster[rank]), "member changed after admission"
            )
        else:
            _expect(self.reserved_rights.pop(d["adoption"]) == key, "wrong successor slot")
            previous = self.slots[parent, op, rank, segment - 1]
            old = self.links[previous]
            admission = self.adoptions[previous]
            preserved = set(old["descriptor"]) - {
                "segment",
                "predecessor",
                "grant",
                "adoption",
                "definition",
                "manifest",
                "native_manifest",
                "capture",
                "port",
            }
            _expect(
                old["pulled"]
                and old["seal"]["segment"]
                and d["predecessor"] == previous
                and set(d) == set(old["descriptor"]) | {"predecessor"}
                and all(_same_chain(old["descriptor"][k], d[k]) for k in preserved)
                and all(
                    d[k] == admission[k]
                    for k in ("adoption", "definition", "manifest", "capture", "port")
                ),
                "successor outside continuation",
            )
            _expect(
                _counts(old["descriptor"]["grant"]) == _sum([old["seal"]["spent"], d["grant"]]),
                "continuation erased or enlarged remaining grant",
            )
        self.slots[key] = cid
        self.links[cid] = _member(cid, parent, op, rank, d, revision)

    def _seal(self, rid, data):
        link, run = self.links[rid], self.logical[rid]
        state = self.native[rid]
        terminal = run["terminal"]
        _expect(
            link["enabled"]
            and link["seal"] is None
            and state["phase"] == "ended"
            and state["state"] == "ended"
            and not state["_unresolved"]
            and not state["reconcile"]
            and terminal["published_outcome"] == data["outcome"]
            and state["cleanup"] != "unconfirmed"
            and terminal["published_reason"] == data["reason"]
            and data["effect"] == state["effect"]
            and data["cleanup"] == state["cleanup"]
            and data["value_id"] == state["value_id"]
            and data["local"] == state["ledger"]
            and type(data["segment"]) is bool,
            "unverified or contradictory publication",
        )
        _expect(
            data["segment"] == (rid in self.handoffs)
            and (rid not in self.retiring or data["segment"])
            and (
                not data["segment"]
                or data["body"] == self.arms[rid, self.handoffs[rid]["request"]]["capture"]
            )
            and (data["body"] is not None) == (data["segment"] or data["outcome"] == "completed"),
            "wrong terminal export role",
        )
        _covers(link["descriptor"]["grant"], [data["spent"]])
        if self.v2:
            _expect(
                all(
                    (rid, op, i) in self.releases
                    for (p, op), rows in self.rosters.items()
                    if p == rid
                    for i in range(len(rows))
                ),
                "sealed with outstanding allocation",
            )
        charges = [r["spent"] for (p, _, _), r in self.releases.items() if p == rid]
        _expect(_sum([data["local"], *charges]) == _counts(data["spent"]), "subtree spend mismatch")
        if data.get("body") is not None:
            key = data["body"]
            _expect(key in self.blobs, "missing terminal body")
            source = run["value"] if data["segment"] else terminal["output"]
            _expect(
                source is not None and _hash(source["envelope"]) == key,
                "result is not the sealed production",
            )
        link["seal"] = data

    def _release(self, rid, data):
        rank, op, cid = data["rank"], data["invocation"], data["cid"]
        link = self.links[cid]
        key = rid, op, rank
        _expect(
            link["parent"] == rid
            and type(rank) is int
            and link["rank"] == rank
            and link["invocation"] == op
            and link["pulled"]
            and not link["seal"]["segment"]
            and key not in self.releases
            and data["grant"] == self.rosters[rid, op][rank]["grant"],
            "wrong or repeated grant release",
        )
        charges = [
            self.links[c]["seal"]["spent"] for slot, c in self.slots.items() if slot[:3] == key
        ]
        _expect(_sum(charges) == _counts(data["spent"]), "inexact release debit")
        _covers(data["grant"], [data["spent"]])
        self.releases[key] = data

    def managed_holds(self):
        for subject, row in self.subjects.items():
            rid, op, phase, rank, _ = row["key"]
            if (
                row["recovery"] == "hold"
                and row["epoch"] < self.epoch
                and not self.stopped(rid)
                and (rid, row["attempt"]["request"]) not in self.closed
                and not row.get("done")
                and not row.get("released")
            ):
                yield dict(
                    subject=subject,
                    run_id=rid,
                    reason="callback_recovery",
                    invocation=op,
                    phase=phase,
                    rank=rank,
                    generation=row["attempt"]["generation"],
                )
        for rid, run in self.native.items():
            for reason in sorted(run["holds"]):
                yield dict(
                    run_id=rid,
                    reason=reason,
                    subject=contract_digest([self.root, rid, run["activation_id"], reason]),
                )
            if (rid, run["activation_id"]) in self.clock_holds:
                yield dict(
                    run_id=rid, reason="invocation_clock_uncertain", subject=run["activation_id"]
                )
        for rid, data in self.refused.items():
            yield dict(run_id=rid, reason=data["reason"], subject=data["request"])
        yield from self.additional_holds
        for (rid, request), data in self.proposal_refusals.items():
            if data["mandatory"]:
                yield dict(run_id=rid, reason=data["reason"], subject=request)

    def _sample(self, parent, sample):
        clock = self.native[parent]["clock"]
        _expect(
            set(sample) == {"domain", "lower", "upper", "unknown"}
            and clock["domain"] == sample["domain"]
            and type(sample["unknown"]) is bool
            and _time(sample["lower"])
            and _time(sample["upper"])
            and sample["lower"] >= clock["lower"]
            and sample["upper"] >= max(clock["upper"], sample["lower"])
            and sample["unknown"]
            == (
                clock["unknown"]
                or (parent, self.native[parent]["activation_id"]) in self.clock_holds
            )
            and abs((sample["upper"] - sample["lower"]) - (clock["upper"] - clock["lower"]))
            <= 4 * math.ulp(sample["upper"]),
            "unbound structural clock sample",
        )

    def _structural_window(self, rid, data):
        trail = data["trail"]
        _expect(
            [v["run_id"] for v in trail] == list(self._ancestry(rid)), "structural clock ancestry"
        )
        member = None
        for row in trail:
            owner = row["run_id"]
            state = self.native[owner]
            sample = row["sample"]
            self._sample(owner, sample)
            _expect(not sample["unknown"], "uncertain structural grant")
            resources = self.logical[owner]["resources"]
            expected = {
                i: resources[i]["identity"]["lease"]["expires"]
                for i in state["_unresolved"]
                if "lease" in resources[i]["identity"]
            }
            _expect(
                row["leases"].keys() == expected.keys()
                and all(
                    _time(bound) and bound <= expected[i] for i, bound in row["leases"].items()
                ),
                "lost structural lease",
            )
            for bound in (member, state["deadline"], *row["leases"].values()):
                if bound is not None:
                    _expect(
                        data["expires"] <= data["sample"]["lower"] + (bound - sample["upper"]),
                        "structural authorization exceeds live ancestor",
                    )
            member = self.links[owner]["descriptor"].get("expires")

    def _captured(self, rid, op, phase, rank, request, output):
        record = self.callbacks[rid, op, phase, rank, request]
        _expect(
            record.get("done") and record["error"] is None and record["output"] == output,
            (
                "managed callback differs from authorized joined body"
                if phase == "reducer"
                else "uncaptured or altered managed callback"
            ),
        )

    def _callback(self, kind, rid, data):
        self.live(rid)
        self.parent_active(rid)
        subject = data["subject"]
        if kind != "callback_pending":
            record = self.subjects[subject]
            key = record["key"]
            _expect(
                key[0] == rid
                and self.callbacks[key] is record
                and not record.get("done")
                and not record.get("released"),
                "wrong or retired callback subject",
            )
            if kind == "callback_release":
                _expect(
                    set(data) == {"subject"}
                    and record["epoch"] < self.epoch
                    and (rid, record["attempt"]["request"]) not in self.closed
                    and record["recovery"] == "hold",
                    "invalid callback release",
                )
                record["released"] = True
                return
            output, error = data["output"], data["error"]
            _expect(
                record["epoch"] == self.epoch
                and set(data) == {"subject", "output", "error"}
                and (
                    (
                        error is None
                        and (type(output) is bool if key[2] == "trigger" else output in self.blobs)
                    )
                    or (type(error) is str and output is None)
                ),
                "invalid callback capture",
            )
            record.update(done=True, error=error, output=output)
            return
        link, state = self.links[rid], self.native[rid]
        op, phase, rank = data["invocation"], data["phase"], data["rank"]
        request, value = data["request"], data["input_id"]
        generation = data["generation"]
        adaptive = phase in ("trigger", "adaptation_builder")
        owner = link["parent"] if adaptive else rid
        site = data["site"]
        definition = self.logical[owner]["definition"]
        node = next(n for n in definition["nodes"] if n["node"] == site)
        cfg = node["configuration"]
        key = (rid, op, phase, rank, request)
        attempt = {k: v for k, v in data.items() if k != "subject"}
        _expect(
            set(attempt)
            == {
                "invocation",
                "phase",
                "rank",
                "request",
                "input_id",
                "site",
                "recovery",
                "generation",
                "value_id",
            }
            and subject == contract_digest([self.root, rid, attempt])
            and subject not in self.subjects
            and (owner, op) in self.windows
            and (owner, op) not in self.interrupted
            and self.native[owner]["node"] == site
            and self.native[owner]["activation_id"] == op
            and self.native[owner]["phase"] == "intent"
            and data["recovery"] == (node["recovery"] or definition["recovery"])
            and data["value_id"] == state["value_id"]
            and type(generation) is int
            and (phase == "adaptation_builder" or request is None)
            and (phase == "reducer" or type(rank) is int and rank >= 0),
            "unbound managed callback",
        )
        if adaptive:
            _expect(
                cfg["kind"] == "Region"
                and rank == link["rank"]
                and value == self.arrivals[rid]["operation"]
                and self.arrivals[rid]["value_id"] == data["value_id"]
                and (
                    (phase == "trigger" and cfg["trigger"] is not None)
                    or (
                        phase == "adaptation_builder"
                        and (rid, request) in self.paused
                        and (rid, request) not in self.closed
                    )
                ),
                "unbound adaptive callback",
            )
            if phase == "trigger":
                key = (rid, op, phase, rank, value)
        elif phase == "reducer":
            ids = [self.releases[rid, op, i]["cid"] for i in range(len(self.rosters[rid, op]))]
            _expect(
                rank is None and (rid, op) in self.reducing and value == contract_digest(ids),
                "reducer input changed",
            )
        else:
            grouped = cfg["kind"] == "ParallelGroup"
            spec = cfg["members"][rank] if grouped else {"child": cfg}
            _expect(
                (rid, op) not in self.rosters
                and (grouped or rank == 0)
                and (
                    (
                        phase == "mapper"
                        and spec.get("input_map") is not None
                        and value == state["value_id"]
                    )
                    or (
                        phase == "builder"
                        and value in self.blobs
                        and spec["child"]["definition"] is None
                        and type(spec["child"]["builder"]) is list
                    )
                ),
                "unbound roster callback",
            )
            if phase == "builder" and spec.get("input_map") is not None:
                self._captured(rid, op, "mapper", rank, None, value)
        prior = self.callbacks.get(key)
        if prior:
            before = prior["attempt"]
            _expect(
                prior["epoch"] < self.epoch
                and not prior.get("done")
                and (prior["recovery"] == "repeat" or prior.get("released"))
                and attempt == dict(before, generation=before["generation"] + 1),
                "unauthorized callback retry",
            )
        else:
            _expect(generation == 1, "missing callback generation")
        self.subjects[subject] = self.callbacks[key] = dict(
            key=key, rid=rid, epoch=self.epoch, attempt=attempt, recovery=data["recovery"]
        )

    def _note(self, kind, rid, data, index):
        link = self.links[rid]
        desc = link["descriptor"]
        state = self.native[rid]
        key = rid, data.get("request")
        if self.v2 and kind in ("callback_pending", "callback_done", "callback_release"):
            self._callback(kind, rid, data)
        elif self.v2 and kind == "interrupted":
            identity = rid, data["invocation"]
            _expect(
                identity in self.windows
                and identity not in self.interrupted
                and (
                    identity[1] == state["activation_id"]
                    or self.stopped(rid)
                    or state["phase"] == "closing"
                ),
                "unbound interruption",
            )
            self.interrupted.add(identity)
        elif self.v2 and kind == "closed_unused":
            key = rid, data["invocation"], data["rank"]
            _expect(
                type(key[2]) is int and 0 <= key[2] < len(self.rosters[key[:2]]),
                "invalid closed-unused rank",
            )
            cid = self.slots.get((*key, 0))
            grant = self.rosters[key[:2]][key[2]]["grant"]
            _expect(
                key[:2] in self.interrupted
                and key not in self.releases
                and data["cid"] == cid
                and (cid is None or not self.links[cid]["enabled"])
                and data["grant"] == grant
                and set(_counts(data["spent"])) == set(_counts(grant))
                and not any(_counts(data["spent"]).values()),
                "unproven or duplicate closed-unused disposition",
            )
            self.releases[key] = data
        elif kind == "roster":
            self._roster(rid, data)
        elif kind == "release":
            self._release(rid, data)
        elif kind == "join":
            key = rid, data["invocation"]
            members = self.rosters[key]
            _expect(
                key not in self.joins
                and key not in self.interrupted
                and data["children"]
                == [self.releases[(*key, i)]["cid"] for i in range(len(members))],
                "incomplete or unranked join",
            )
            self.joins.add(key)
        elif kind == "land":
            key = rid, data["invocation"]
            selected = self.selections[rid]
            _expect(
                key in self.reduced
                and key not in self.landings
                and all(data[k] == selected[k] for k in ("value_id", "ordinal", "target"))
                and selected["operation"] == key[1]
                and selected["event"] == "succeeded"
                and any(
                    v["value_id"] == data["value_id"] and v["producer_operation_id"] == key[1]
                    for v in self.logical[rid]["values"]
                ),
                "landing without authorized producer",
            )
            self.landings.add(key)
        elif kind in ("reducing", "reduced"):
            key = rid, data["invocation"]
            _expect(
                key in self.joins and key not in self.reduced and state["activation_id"] == key[1],
                "unbound or repeated reduction",
            )
            config = self.config(rid, state["node"])
            parallel = config["kind"] == "ParallelGroup"
            seals = [
                self.links[self.releases[(*key, rank)]["cid"]]["seal"]
                for rank in range(len(self.rosters[key]))
            ]
            _expect(
                all(s["outcome"] == "completed" and not s["segment"] for s in seals),
                "unusable member entered reduction",
            )
            _expect(
                all(
                    self.blobs[s["body"]] <= d["max_bytes"]
                    for d, s in zip(self.rosters[key], seals, strict=True)
                ),
                "member result exceeds recipient limit",
            )
            if kind == "reducing":
                _expect(parallel and key not in self.reducing, "repeated reducer")
                self.reducing.add(key)
            else:
                _expect(
                    data["body"] in self.blobs
                    and self.blobs[data["body"]]
                    <= min(
                        self.identity["limits"]["max_bytes"],
                        config["max_bytes"],
                        desc.get("max_bytes", self.identity["limits"]["max_bytes"]),
                    )
                    and parallel == (key in self.reducing)
                    and (parallel or data["body"] == seals[0]["body"]),
                    "unauthorized reduction output",
                )
                if self.v2 and parallel:
                    self._captured(rid, key[1], "reducer", None, None, data["body"])
                self.reduced[key] = data
        elif kind == "invocation_error":
            if self.v2 and data["reason"] == "terminal_body_over_limit":
                record = self.links[data["cid"]]
                _expect(
                    record["parent"] == rid
                    and record["invocation"] == data["invocation"]
                    and data["size"] > data["limit"] == self.identity["limits"]["max_bytes"],
                    "unsubstantiated body hold",
                )
                self.additional_holds.append(
                    dict(run_id=data["cid"], reason=data["reason"], subject=data["invocation"])
                )
            if self.v2 and data["reason"] == "ancestor_definition_reentry":
                chain = list(reversed(tuple(self._ancestry(rid))))
                depth = data["depth"]
                _expect(type(depth) is int and 0 <= depth < len(chain), "invalid ancestor depth")
                ancestor = chain[depth]
                _expect(
                    data["definition"]
                    == self.windows[ancestor, self.native[ancestor]["activation_id"]]["definition"],
                    "false ancestor reentry refusal",
                )
            _expect(
                (rid, data["invocation"]) in self.entries and type(data["reason"]) is str,
                "error outside invocation",
            )
        elif kind == "authority":
            self._authority(rid, data, index)
        elif kind == "graph":
            self.live(rid)
            key = rid, data["invocation"], data["rank"]
            _expect(
                key[:2] in self.entries
                and key[:2] not in self.rosters
                and key not in self.plans
                and data["capture"] in self.blobs
                and data["manifest"] == data["definition"],
                "unbound graph deployment",
            )
            self.graph(data["manifest"])
            self.plans[key] = data["manifest"], data["capture"]
        elif kind == "arrival":
            _expect(
                self.selections[rid] == data and state["value_id"] == data["value_id"],
                "arrival disagrees with native choice",
            )
            self.arrivals[rid] = data
        elif kind == "trigger":
            _expect(
                type(data["trigger"]) is bool
                and self.arrivals[rid]["operation"] == data["operation"],
                "trigger on wrong arrival",
            )
            if self.v2:
                self._captured(
                    rid,
                    link["invocation"],
                    "trigger",
                    link["rank"],
                    data["operation"],
                    data["trigger"],
                )
                _expect(
                    key not in self.triggers and (rid, data["operation"]) not in self.triggered,
                    "repeated managed trigger",
                )
                self.triggered.add((rid, data["operation"]))
                self.triggers[key] = data
        elif self.v2 and kind == "proposal_refused":
            _expect(
                self.triggers[key]["trigger"] is True
                and key not in self.requests
                and data["operation"] == self.triggers[key]["operation"]
                and key not in self.proposal_refusals
                and len(self.requests) == self.identity["limits"]["max_proposals"]
                and data["mandatory"] is self.config(link["parent"], desc["site"])["mandatory"]
                and data["reason"] == "proposal_allowance_exhausted",
                "unsubstantiated proposal allowance refusal",
            )
            self.proposal_refusals[key] = data
        elif kind == "request":
            self.live(rid)
            _expect(
                key not in self.requests
                and rid not in self.retiring
                and not any(
                    child == rid and (child, request) not in self.closed
                    for child, request in self.requests
                )
                and all(data[k] == desc[k] for k in ("site", "member", "adoption"))
                and data["frontier"] == state["value_id"]
                and data["active"] == state["activation_id"]
                and len(self.requests) < self.identity["limits"]["max_proposals"],
                "duplicate or stale adaptation request",
            )
            self.requests[key] = data
        elif kind in ("withdraw", "unmet", "refusal"):
            _expect(
                key in self.requests
                and key not in self.closed
                and rid not in self.handoffs
                and rid not in self.retiring,
                "request already resolved",
            )
            if self.v2 and kind in ("unmet", "refusal"):
                _expect(
                    data.get("mandatory", False)
                    is self.config(link["parent"], desc["site"])["mandatory"],
                    "altered mandatory adaptation",
                )
                if data.get("mandatory"):
                    self.additional_holds.append(
                        dict(
                            run_id=rid,
                            reason="mandatory_adaptation_unavailable",
                            subject=data["request"],
                        )
                    )
            self.closed.add(key)
        elif kind == "pause":
            self.live(rid)
            selected = self.selections[rid]
            graph = self.graph(desc["manifest"])
            eligible = (
                graph["timing"] == "terminal"
                and state["state"] == "ended"
                and state["_inspection"]["terminal"]["published_outcome"] == "completed"
                and data["ordinal"] in graph["terminal_exports"]
                and graph["port"] == data["port"]
            ) or any(
                row["ordinal"] == data["ordinal"] and row["port"] == data["port"]
                for row in graph["arrivals"]
            )
            _expect(
                key in self.requests
                and key not in self.closed
                and key not in self.paused
                and self.requests[key]["port"] in (None, data["port"])
                and eligible
                and data["value_id"] == state["value_id"] == selected["value_id"]
                and data["ordinal"] == selected["ordinal"]
                and state["activation_id"] is None,
                "unbound reversible pause",
            )
            self.paused[key] = data
        elif kind == "arm":
            self.live(rid)
            config = self.config(link["parent"], desc["site"])
            policies = [self.logical[p]["definition"]["policy"] for p in self._ancestry(rid)]
            ttl = min([300.0] + [p["timeout"] for p in policies if p is not None])
            if self.v2:
                self._captured(
                    rid,
                    link["invocation"],
                    "adaptation_builder",
                    link["rank"],
                    key[1],
                    data["manifest"],
                )
                limits = self.identity["limits"]
                ttl = min(
                    [limits["adoption_seconds"]]
                    + ([limits["adoption_cap"]] if limits["adoption_cap"] is not None else [])
                    + [p["timeout"] for p in policies if p is not None]
                )
                for ancestor in self._ancestry(rid):
                    activation = self.native[ancestor]["activation_id"]
                    for key2, cap in self.caps.items():
                        if activation and key2[:2] == (ancestor, activation):
                            ttl = min(ttl, cap)
                sample = data["sample"]
                self._sample(link["parent"], sample)
                self._structural_window(rid, data)
                _expect(
                    not sample["unknown"]
                    and sample["upper"] == data["at"]
                    and (
                        data["authority"] != "approval" or data["expires"] <= sample["lower"] + ttl
                    ),
                    "excess structural consent",
                )
            remaining, _ = self.balance(rid)
            _expect(
                key in self.paused
                and remaining["turns"] >= 2
                and remaining["dispatches"] >= 1
                and self.reservations < self.identity["limits"]["max_invocations"]
                and _time(data["at"])
                and _time(data["expires"])
                and self.native[link["parent"]]["clock"]["upper"] <= data["at"] < data["expires"]
                and (link["parent"], link["invocation"]) not in self.clock_holds
                and (data["authority"] != "approval" or data["expires"] <= data["at"] + ttl)
                and data["capture"]
                == _hash(self.logical[rid]["occurrences"][state["value_id"]]["envelope"])
                and key not in self.closed
                and key not in self.arms
                and all(data[k] == self.paused[key][k] for k in ("port", "ordinal", "value_id"))
                and data["predecessor"] == desc["adoption"]
                and data["value_id"] == state["value_id"]
                and data["capture"] in self.blobs
                and self.blobs[data["capture"]] <= desc["max_bytes"]
                and data["authority"] == config["adoption"] in ("automatic", "approval")
                and desc["segment"] + 1 < config["max_revisions"]
                and data["expires"] <= desc["expires"]
                and data["definition"] == data["manifest"],
                "unbound structural authorization",
            )
            from .topology import verify_replacement

            verify_replacement(
                self.graph(config["definition"]),
                self.graph(data["manifest"]),
                config["edits"],
                data["port"],
            )
            self.arms[key] = data
        elif kind == "consent":
            self.live(rid)
            arm = self.arms[key]
            if self.v2:
                self._sample(link["parent"], data["sample"])
                _expect(
                    not data["sample"]["unknown"] and data["sample"]["upper"] == data["at"],
                    "wrong or repeated consent",
                )
            subject = dict(
                root=self.root, child=rid, site=desc["site"], member=desc["member"], **arm
            )
            _expect(
                key not in self.closed
                and key not in self.consent
                and arm["authority"] == "approval"
                and type(data["approved"]) is bool
                and data["source"] in ("unspecified", "manual", "automatic")
                and _time(data["at"])
                and arm["at"] <= data["at"] < arm["expires"]
                and self.native[link["parent"]]["clock"]["upper"] <= data["at"]
                and (link["parent"], link["invocation"]) not in self.clock_holds
                and data["digest"] == contract_digest(subject),
                "wrong or repeated consent",
            )
            self.consent[key] = data
        elif kind == "handoff":
            self.live(rid)
            arm = self.arms[key]
            graph = self.graph(desc["manifest"])
            expected = (
                arm["ordinal"]
                if graph["timing"] == "terminal"
                else next(
                    row["handoff_ordinal"]
                    for row in graph["arrivals"]
                    if row["ordinal"] == arm["ordinal"]
                )
            )
            _expect(
                key not in self.closed
                and data["port"] == arm["port"]
                and rid not in self.handoffs
                and data["ordinal"] == expected == self.selections[rid]["ordinal"]
                and data["value_id"] == arm["value_id"] == state["value_id"]
                and (graph["timing"] == "terminal" or self.retiring[rid] == key)
                and (arm["authority"] == "automatic" or self.consent[key]["approved"]),
                "unarmed or repeated handoff",
            )
            self.handoffs[rid] = data
        elif self.v2 and kind == "continuation_sample":
            _expect(
                key in self.arms
                and rid in self.handoffs
                and link["pulled"]
                and link["seal"]["segment"]
                and rid not in self.refused
                and rid not in self.adoptions,
                "sample outside sealed continuation",
            )
            self._sample(link["parent"], data["sample"])
            self.samples[key] = data["sample"]
        elif kind in ("adopt", "continuation_refused"):
            arm = self.arms[key]
            slot = link["parent"], link["invocation"], link["rank"]
            spent = [self.links[c]["seal"]["spent"] for s, c in self.slots.items() if s[:3] == slot]
            _expect(
                rid not in self.adoptions
                and rid not in self.refused
                and link["pulled"]
                and link["seal"]["segment"]
                and slot not in self.releases
                and data["capture"] == link["seal"]["body"] == arm["capture"]
                and data["port"] == arm["port"]
                and self.handoffs[rid]["request"] == data["request"]
                and _counts(data["spent"]) == _sum(spent)
                and _time(data["at"])
                and data["at"] >= self.native[link["parent"]]["clock"]["upper"]
                and data["at"]
                >= (arm["at"] if arm["authority"] == "automatic" else self.consent[key]["at"]),
                "unbound, spent or duplicate continuation",
            )
            if kind == "continuation_refused":
                invocation_expiry = (
                    desc["expires"] if arm["authority"] == "approval" else arm["expires"]
                )
                reason = data["reason"]
                uncertain = data["uncertain"]
                _expect(
                    type(uncertain) is bool
                    and (
                        (
                            reason == "invocation_expired"
                            and not uncertain
                            and data["at"] >= invocation_expiry
                        )
                        or (
                            reason == "consent_expired"
                            and arm["authority"] == "approval"
                            and not uncertain
                            and data["at"] >= arm["expires"]
                        )
                        or (reason == "invocation_uncertain" and uncertain)
                        or (
                            reason == "consent_uncertain"
                            and arm["authority"] == "approval"
                            and uncertain
                        )
                        or (
                            reason == "allowance_exhausted"
                            and self.reservations >= self.identity["limits"]["max_invocations"]
                        )
                        or (reason == "owner_stopped" and self.stopped(rid))
                    ),
                    "contradictory continuation hold",
                )
                if self.v2:
                    _expect(key in self.samples, "contradictory continuation hold")
                    sample = self.samples[key]
                    bound = invocation_expiry if reason.startswith("invocation") else arm["expires"]
                    doubtful = sample["lower"] < bound and (
                        sample["unknown"] or sample["upper"] >= bound
                    )
                    _expect(
                        sample["upper"] == data["at"]
                        and (
                            reason in ("owner_stopped", "allowance_exhausted")
                            or uncertain == doubtful
                            and (uncertain or sample["lower"] >= bound)
                        ),
                        "contradictory continuation hold",
                    )
                self.refused[rid] = data
                return
            self.live(link["parent"])
            self.parent_active(rid)
            if self.v2:
                self._sample(link["parent"], data["sample"])
            _expect(
                data["adoption"] not in self.rights
                and data["adoption"] not in self.reserved_rights
                and not self.stopped(rid)
                and slot[:2] not in self.clock_holds
                and (
                    not self.v2
                    or (
                        key not in self.samples
                        and data["sample"]["upper"] == data["at"]
                        and not data["sample"]["unknown"]
                    )
                )
                and data["at"] < arm["expires"] <= desc["expires"]
                and all(data[k] == arm[k] for k in ("definition", "manifest")),
                "unauthorized or duplicate successor",
            )
            self.reserved_rights[_identifier(data["adoption"])] = (*slot, desc["segment"] + 1)
            self.adoptions[rid] = data
            self.reservations += 1
            _expect(
                self.reservations <= self.identity["limits"]["max_invocations"],
                "adoption exceeds expansion limit",
            )
            site = link["parent"], desc["site"], link["rank"]
            _expect(
                site in self.site_heads and self.site_heads[site][2] == desc["adoption"],
                "wrong regional predecessor",
            )
            self.site_heads[site] = data["definition"], data["manifest"], data["adoption"]
        else:
            _expect(False, "unknown family fact")

    def accept(self, note, target):
        kind, rid, data, index = note["kind"], note["run_id"], note["data"], note["revision"]
        _expect(
            rid in self.links and _same_chain(target, self.positions.get(rid)),
            "target prefix disagreement",
        )
        link = self.links[rid]
        if kind == "signup":
            _expect(not index and rid == self.root, "duplicate owner")
            self.v2 = type(data.get("contract")) is int and data["contract"] == 2
            actual = dict(data["limits"])
            if self.v2:
                for value in [actual.pop("adoption_seconds")] + (
                    [actual["adoption_cap"]] if actual["adoption_cap"] is not None else []
                ):
                    _expect(
                        _time(value) and math.isfinite(value) and value > 0, "structural duration"
                    )
                del actual["adoption_cap"]
                residents = actual.pop("resident_capacity")
                _expect(type(residents) is int and residents > 0, "resident capacity")
            _expect(
                set(data)
                == {"limits", "manifest", "definition", "view", "policy"}
                | ({"contract", "binding_preferences"} if self.v2 else set())
                and set(actual)
                == {
                    "capacity",
                    "max_depth",
                    "max_members",
                    "max_proposals",
                    "max_bytes",
                    "max_invocations",
                }
                and all(type(n) is int and n > 0 for n in actual.values()),
                "missing or invalid family limits",
            )
            self.identity = data
            self.epoch = 1
        elif kind == "takeover":
            _expect(rid == self.root and data == dict(previous=self.epoch), "stale owner epoch")
            self.epoch += 1
        elif kind == "blob":
            digest = data["id"]
            body = self.raw_bodies[digest]
            _expect(
                rid == self.root
                and digest not in self.blobs
                and data["size"] == len(body)
                and sha256(body).hexdigest() == digest,
                "body address",
            )
            self.blobs[digest] = len(body)
        elif kind == "intent":
            self._intent(rid, data, index)
        elif kind == "enable":
            self.parent_active(rid)
            _expect(
                link["born"]
                and not link["enabled"]
                and not self.stopped(rid)
                and (link["parent"], link["invocation"], link["rank"]) not in self.releases
                and (link["parent"], link["invocation"]) not in self.interrupted
                and target[0] == 0
                and data == dict(intent=link["intent_revision"]),
                "missing genesis or duplicate enable",
            )
            link.update(enabled=True, enabled_revision=index)
        elif kind == "entry":
            self.live(rid)
            self.parent_active(rid)
            op = data["operation"]
            state = self.native[rid]
            _expect(
                (rid, op) not in self.entries
                and state["activation_id"] == op
                and state["phase"] == "intent"
                and state["entered"] is True,
                "ungoverned or replayed protected entry",
            )
            _expect(
                all(
                    self.decisions.get((rid, op, layer))
                    for layer in self._ancestry(rid)
                    if self.logical[layer]["definition"]["policy"] is not None
                ),
                "missing applicable ancestor authorization",
            )
            if self.v2:
                definition = self.logical[rid]["definition"]
                node = next(n for n in definition["nodes"] if n["node"] == state["node"])
                if node["kind"] in ("ParallelGroup", "Region", "Subworkflow"):
                    clock, window = state["clock"], data["window"]
                    ttl = (
                        definition["scope"]["resolved"][state["node"]]["operation_seconds"][
                            "seconds"
                        ]
                        if "scope" in definition
                        else node["timeout"]
                    )
                    bound = clock["lower"] + ttl
                    if state["deadline"] is not None:
                        bound = min(bound, state["deadline"])
                    if state.get("attempt") is not None:
                        bound = min(bound, state["attempt"]["expires"])
                    descriptor = link["descriptor"]
                    anchor = (
                        self.identity["definition"]
                        if rid == self.root
                        else descriptor["definition"]
                    )
                    _expect(
                        (descriptor.get("manifest") or window["definition"] == anchor)
                        and not clock["unknown"]
                        and window["lower"] == clock["lower"]
                        and window["upper"] == clock["upper"] < window["expires"] <= bound,
                        "invalid invocation window",
                    )
                    self.windows[rid, op] = window
                else:
                    _expect(set(data) == {"operation"}, "unexpected native invocation")
            else:
                _expect(set(data) == {"operation"}, "unexpected legacy permission")
            self.entries.add((rid, op))
        elif kind == "stop":
            _expect(link["stopped"] is None, "duplicate stop")
            link["stopped"] = _identifier(data["reason"])
        elif kind == "seal":
            self._seal(rid, data)
        elif kind == "pull":
            _expect(
                link["seal"] is not None
                and not link["pulled"]
                and data
                == dict(
                    parent=link["parent"],
                    invocation=link["invocation"],
                    rank=link["rank"],
                    receipt=_hash(link["seal"]),
                ),
                "missing, repeated or conflicting import",
            )
            link["pulled"] = True
        else:
            self._note(kind, rid, data, index)
        _expect(type(note["epoch"]) is int and note["epoch"] == self.epoch, "wrong authority epoch")


def _snapshot(store, root_id):
    root = _identifier(root_id)
    owner = "rw16:owner:" + sha256(root.encode()).hexdigest()
    port = store._store
    with port._connection(readonly=True) as conn:
        conn.execute("BEGIN")
        head, history, records = port._audit(conn, owner)
        _expect(head is not None, "unknown root")
        notes, targets, frames = [], [], []
        subjects = {root}
        bodies = {}
        raw_records = iter(records)
        for index, (raw, frame) in enumerate(history):
            row = read_bytes(raw)
            note = row["note"]
            _expect(
                tuple(row) == ("format", "role", "run_id", "root", "target", "note")
                and type(row["format"]) is int
                and row["format"] == 8
                and row["role"] == "family"
                and row["root"] == root
                and row["run_id"] == owner
                and tuple(note) == ("kind", "run_id", "data", "epoch", "revision")
                and type(note["data"]) is dict
                and type(note["revision"]) is int
                and note["revision"] == index
                and (index or note["kind"] == "signup"),
                "control format",
            )
            if note["kind"] == "intent":
                subjects.add(note["data"]["cid"])
            if note["kind"] == "blob":
                record = next(raw_records)
                _expect(
                    record.kind == "body"
                    and record.identity == note["data"]["id"]
                    and record.birth_revision == index,
                    "blob declaration",
                )
                bodies[record.identity] = record.payload
            frames.append(frame["mutation_digest"])
            notes.append(note)
            targets.append(row["target"])
        _expect(next(raw_records, None) is None, "undeclared body")
        # Inspect both sides of the link. An internally consistent control
        # prefix must not silently lose a previously born child. This range
        # uses the Runs primary key and never reads an unrelated Run body.
        prefix = "rw16:child:" + sha256(root.encode()).hexdigest()
        linked = {
            r[0]
            for r in conn.execute(
                "SELECT run_id FROM runs WHERE run_id>=? AND run_id<?", (prefix + ":", prefix + ";")
            )
        }
        _expect(linked <= subjects, "orphaned linked Run")
        timeline = defaultdict(list)
        members = {rid: _read_native(port, conn, rid, frames, timeline) for rid in sorted(subjects)}
        heads = {rid: h for rid, (h, _) in members.items() if h is not None}
        logical = {rid: m for rid, (_, m) in members.items() if m is not None}
    model = _Model(root, logical, bodies)
    for index, note in enumerate(notes):
        model.accept(note, targets[index])
        for rid, point, data, events, typed in timeline[index]:
            model.native_step(rid, point, data, events, typed)
    _expect(
        subjects == model.links.keys() and heads.keys() == model.positions.keys(), "link coverage"
    )
    return dict(
        root=root,
        epoch=model.epoch,
        identity=notes[0]["data"],
        head=head,
        links=model.links,
        entries=model.entries,
        refused=model.refused,
        clock_holds=model.clock_holds,
        managed_holds=list(model.managed_holds()),
        bodies=model.blobs,
        notes=notes,
        heads=heads,
        logical=logical,
    )


def snapshot(store, root_id):
    try:
        return _snapshot(store, root_id)
    except (
        ValueError,
        TypeError,
        IndexError,
        KeyError,
        StopIteration,
        AttributeError,
        OverflowError,
    ) as exc:
        raise DurableRunError("invalid linked family representation") from exc


def _summaries(image):
    for rid, link in image["links"].items():
        run = image["logical"].get(rid)
        holds = list(run["holds"]) if run else []
        if rid in image["refused"]:
            holds.append(image["refused"][rid]["reason"])
        if run and (rid, run["activation_id"]) in image["clock_holds"]:
            holds.append("invocation_clock_uncertain")
        yield dict(
            run_id=rid,
            parent=link["parent"],
            invocation=link["invocation"],
            rank=link["rank"],
            born=link["born"],
            enabled=link["enabled"],
            pulled=link["pulled"],
            sealed=link["seal"] is not None,
            stopped=link["stopped"],
            definition=link["descriptor"].get("definition"),
            adoption=link["descriptor"].get("adoption"),
            state=run["state"] if run else None,
            phase=run["phase"] if run else None,
            node=run["node"] if run else None,
            holds=holds,
            revision=image["heads"][rid].revision if run else None,
        )


def audit_family(store, root_id):
    """Cold verification of a consistent linked snapshot. Runs no workflow code."""
    image = snapshot(store, root_id)
    members = list(_summaries(image))
    return store.inspection.checked(
        dict(
            format=8,
            root=root_id,
            epoch=image["epoch"],
            revision=image["head"].revision,
            members=members,
            **(
                {"managed_holds": image["managed_holds"]}
                if image["identity"].get("contract") == 2
                else {}
            ),
            entries=len(image["entries"]),
            notes=len(image["notes"]),
            body_count=len(image["bodies"]),
            body_bytes=sum(image["bodies"].values()),
            linked_runs=len(image["heads"]),
            seals=sum(m["sealed"] for m in members),
            pulls=sum(m["pulled"] for m in members),
        )
    )


def family_page(store, root_id, *, kind="members", limit=None, cursor=None):
    """Bounded private inspection. Verify all participating streams on a single snapshot."""
    limit = store.inspection.page_size if limit is None else store.inspection.limit(limit)
    image = snapshot(store, root_id)
    if kind == "members":
        data = list(_summaries(image))
    elif kind == "history":
        data = image["notes"]
    else:
        raise ValueError("unknown family inspection kind")
    heads = [[k, v.mutation_digest] for k, v in image["heads"].items()]
    token = _hash([store._store._store_id, root_id, kind, image["head"].mutation_digest, heads])
    start = _position(cursor, token, len(data))
    end = min(start + limit, len(data))
    return dict(
        snapshot=token,
        total=len(data),
        items=store.inspection.checked(data[start:end]),
        next_cursor=f"{token}.{end}" if end < len(data) else None,
    )


def read_body(store, root_id, key, *, max_bytes=None, metrics=None):
    """Read one content-addressed body after checking size and birth agreement.

    No unrelated member history is read. This verifies the selected physical
    record, not the entire family or the caller's authority to use a value.
    """
    owner = "rw16:owner:" + sha256(_identifier(root_id).encode()).hexdigest()
    _expect(type(key) is str and len(key) == 64, "invalid body key")
    caps = [n for n in (max_bytes, store.inspection.payload_bytes) if n is not None]
    _expect(all(type(n) is int and n >= 0 for n in caps), "invalid byte allowance")
    port = store._store
    with port._connection(readonly=True) as conn:
        conn.execute("BEGIN")
        head, frame = port._envelope(conn, owner)
        _expect(head and read_bytes(head.payload)["root"] == root_id, "unknown root")
        meta = conn.execute(
            "SELECT length(payload),birth_revision FROM records WHERE run_id=? "
            "AND kind='body' AND identity=?",
            (owner, key),
        ).fetchone()
        _expect(meta and all(meta[0] <= n for n in caps), "missing or oversized body")
        birth, _, _ = port._revision_frame(conn, owner, meta[1])
        note = read_bytes(birth)["note"]
        _expect(
            note["kind"] == "blob" and note["data"] == dict(id=key, size=meta[0]),
            "body declaration mismatch",
        )
        row = conn.execute(
            "SELECT kind,identity,ordinal,birth_revision,payload FROM records "
            "WHERE run_id=? AND kind='body' AND identity=?",
            (owner, key),
        ).fetchone()
        body = port._selected(conn, owner, frame, row).payload
        _expect(sha256(body).hexdigest() == key, "wrong linked body")
    if metrics is not None:
        metrics["body_reads"] = metrics.get("body_reads", 0) + 1
        metrics["body_bytes_read"] = metrics.get("body_bytes_read", 0) + len(body)
    return body

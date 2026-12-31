"""Single-process authority for linked Runs in the local schema-3 store.

A separately leased control stream orders decisions and contains immutable
bodies. Member checkpoint *heads* point back to one exact authority prefix.
Only the immediate root prefix and the touched run are needed to publish a
new member revision. No transaction or connection crosses an application await.
"""

from __future__ import annotations

from copy import deepcopy
from dataclasses import replace
from hashlib import sha256
from uuid import uuid4

from ._admission import Admitted
from ._codec import ordered_bytes, read_bytes
from ._durable import DurableRunError
from ._store import _identifier

FORMAT = 8
_INTERNAL = frozenset(
    ("signup", "blob", "takeover", "intent", "enable", "entry", "stop", "seal", "pull")
)


def owner_id(root):
    return "rw16:owner:" + sha256(_identifier(root).encode()).hexdigest()


def child_id(root, parent, invocation, rank, descriptor):
    raw = ordered_bytes(["rw16/child/1", root, parent, invocation, rank, descriptor])
    # The root prefix permits a reverse membership check via the existing
    # primary key. The final component commits the entire invocation.
    return "rw16:child:" + sha256(root.encode()).hexdigest() + ":" + sha256(raw).hexdigest()


def _require(valid, message):
    if not valid:
        raise DurableRunError(message)


def _point(checkpoint):
    return None if checkpoint is None else [checkpoint.revision, checkpoint.mutation_digest]


def _link(cid, parent, invocation, rank, descriptor, revision):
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
        intent_revision=revision,
        enabled_revision=0 if parent is None else None,
    )


class Family:
    """Root capability. Internal methods are only called by the Run coordinator."""

    def __init__(self, store, root, identity):
        self.store = store
        self.port = store._store
        self.root_id = _identifier(root)
        self.owner_id = owner_id(root)
        self.identity = read_bytes(ordered_bytes(identity))
        self.links = {root: _link(root, None, None, 0, {}, 0)}
        self.epoch = 1
        self.notes = []
        self._head = self._owner = None
        self._heads = {}
        self._leases = {}
        self._entries = set()
        self.clock_holds = set()
        self._bodies = {}
        self._sealed = False
        self._publishing = None
        self._slots = {}
        self.metrics = dict(
            control_commits=0,
            member_commits=0,
            body_reads=0,
            body_bytes_read=0,
            body_writes=0,
            body_bytes_written=0,
            member_bytes_written=0,
        )

    @classmethod
    def create(cls, store, root_id, identity):
        obj = cls(store, root_id, identity)
        _require(
            not root_id.startswith("rw16:") and obj.port.read(root_id) is None,
            "reserved or duplicate root",
        )
        obj._owner = obj.port.acquire(obj.owner_id, new=True, _family=obj)
        try:
            obj._append("signup", root_id, obj.identity)
            return obj
        except BaseException:
            obj.close()
            raise

    @classmethod
    def resume(cls, store, root_id, identity, *, deployment=None):
        from ._family_audit import snapshot

        _require(
            not _identifier(root_id).startswith("rw16:"), "linked members cannot resume directly"
        )
        obj = cls(store, root_id, identity)
        obj._owner = obj.port.acquire(obj.owner_id, _family=obj)
        try:
            image = snapshot(store, root_id)
            _require(
                ordered_bytes(image["identity"]) == ordered_bytes(identity),
                "incompatible root family deployment",
            )
            _require(root_id in image["heads"], "no root birth")
            obj._head = image["head"]
            obj.notes = image["notes"]
            obj.links = image["links"]
            obj._heads = image["heads"]
            obj._entries = image["entries"]
            obj.clock_holds = image["clock_holds"]
            obj._bodies = image["bodies"]
            for rid, row in obj.links.items():
                if row["parent"] is not None:
                    obj._slots[obj._slot(row)] = rid
            obj.epoch = image["epoch"]
            if image["logical"][root_id]["state"] == "ended":
                # An ended family may retain a disputed envelope. Reconstruct
                # actual spend only from the just-verified, now immutable ledgers.
                from ._family import change

                obj.final_holds = image["managed_holds"]
                obj.final_spend = {rid: row["ledger"] for rid, row in image["logical"].items()}
                for rid, link in reversed(obj.links.items()):
                    parent = link["parent"]
                    if parent is not None and rid in obj.final_spend:
                        obj.final_spend[parent] = change(
                            obj.final_spend[parent], obj.final_spend[rid]
                        )
            else:
                if deployment is not None:
                    from ._managed import check_deployment

                    check_deployment(obj, *deployment)
                obj.epoch += 1
                obj._append("takeover", root_id, dict(previous=image["epoch"]))
            return obj
        except BaseException:
            obj.close()
            raise

    @staticmethod
    def _slot(row):
        return row["parent"], row["invocation"], row["rank"], row["descriptor"].get("segment", 0)

    def check(self):
        _require(self._owner and not self._sealed, "family authority closed or uncertain")
        self._owner._check()

    def bind(self, lease, *, new):
        """Require the root lock first, including on cold takeover."""
        if lease.run_id == self.owner_id:
            _require(self._owner is None and not self._sealed, "duplicate root authority")
            return
        self.check()
        rid = lease.run_id
        row = self.links.get(rid)
        _require(
            row is not None and new is not row["born"] and row["seal"] is None,
            "wrong family run, birth, or retired member",
        )
        _require(not new or not self.stopped(rid), "stopped branch")
        _require(not new or not self.closed(*self._slot(row)[:3]), "extinguished allocation")
        _require(new or row["enabled"], "inert child must be enabled before resume")
        self._leases[rid] = lease

    def close(self):
        # Children are attached in ancestry order. Drop exclusion only after
        # closing every attached member. Retain all persisted denial facts.
        self._sealed = True
        failed = []
        for lease in reversed(tuple(self._leases.values())):
            try:
                lease.close()
            except BaseException as exc:
                failed.append(exc)
        if self._owner is not None:
            try:
                self._owner.close()
            except BaseException as exc:
                failed.append(exc)
        if failed:
            raise DurableRunError("family lease cleanup uncertain") from failed[0]

    def stopped(self, run_id):
        while run_id is not None:
            row = self.links[run_id]
            if row["stopped"] is not None:
                return True
            run_id = row["parent"]
        return False

    def _live(self, rid):
        self.check()
        link = self.links.get(rid)
        _require(
            link
            and link["enabled"]
            and link["born"]
            and link["seal"] is None
            and not self.stopped(rid),
            "inactive, stopped or retired family branch",
        )

    def _append(self, kind, run_id, data, *, body=None):
        self.check()
        _identifier(kind)
        _require(run_id in self.links and type(data) is dict, "invalid control subject")
        revision = len(self.notes)
        note = dict(kind=kind, run_id=run_id, data=data, epoch=self.epoch, revision=revision)
        target = _point(self._heads.get(run_id))
        payload = ordered_bytes(
            dict(
                format=FORMAT,
                role="family",
                run_id=self.owner_id,
                root=self.root_id,
                target=target,
                note=note,
            )
        )
        records = ()
        if body is not None:
            records = (Admitted("body", data["id"], len(self._bodies) + 1, revision, body),)
        try:
            self._publishing = (payload, run_id, target)
            self._head = self._owner.commit(
                expected_revision=revision - 1 if revision else None,
                mutation_id=uuid4().hex,
                payload=payload,
                records=records,
            )
            self.metrics["control_commits"] += 1
            self.notes.append(read_bytes(payload)["note"])
        except BaseException:
            self._sealed = True
            raise
        finally:
            self._publishing = None
        return revision

    def note(self, kind, run_id, data):
        _require(kind not in _INTERNAL, "reserved family fact")
        if kind in ("adopt", "continuation_refused"):
            child = self.links[run_id]
            _require(
                child["pulled"]
                and child["seal"]["segment"]
                and not any(
                    row["kind"] in ("adopt", "continuation_refused") and row["run_id"] == run_id
                    for row in self.notes
                ),
                "missing or consumed continuation right",
            )
            if kind == "adopt":
                self._live(child["parent"])
                _require(not self.stopped(run_id), "stopped predecessor")
        if kind in ("roster", "arm", "request", "handoff", "consent", "pause"):
            self._live(run_id)
        return self._append(kind, run_id, data)

    def put(self, payload):
        """Store the bytes once. Receivers still require exact occurrence authorization."""
        self.check()
        _require(type(payload) is bytes, "family body must be bytes")
        key = sha256(payload).hexdigest()
        if key not in self._bodies:
            self._append("blob", self.root_id, dict(id=key, size=len(payload)), body=payload)
            self._bodies[key] = len(payload)
            self.metrics["body_writes"] += 1
            self.metrics["body_bytes_written"] += len(payload)
        return key

    def size(self, key):
        self.check()
        _require(key in self._bodies, "unknown family body")
        return self._bodies[key]

    def get(self, key, *, max_bytes=None):
        self.check()
        size = self._bodies.get(key)
        _require(
            size is not None
            and (max_bytes is None or type(max_bytes) is int and size <= max_bytes),
            "unknown or oversized family body",
        )
        with self.port._connection(readonly=True) as conn:
            conn.execute("BEGIN")
            head, frame = self.port._envelope(conn, self.owner_id)
            _require(head == self._head, "stale body authority")
            row = conn.execute(
                "SELECT kind, identity, ordinal, birth_revision, payload FROM records "
                "WHERE run_id=? AND kind='body' AND identity=? AND length(payload)=?",
                (self.owner_id, key, size),
            ).fetchone()
            _require(row is not None, "missing linked body")
            body = self.port._selected(conn, self.owner_id, frame, row).payload
            _require(sha256(body).hexdigest() == key, "changed linked body")
        self.metrics["body_reads"] += 1
        self.metrics["body_bytes_read"] += size
        return body

    def intent(self, parent_run_id, invocation, rank, descriptor):
        self._live(parent_run_id)
        _identifier(invocation)
        _require(not self.closed(parent_run_id, invocation, rank), "extinguished allocation")
        _require(
            type(rank) is int and rank >= 0 and type(descriptor) is dict, "invalid member slot"
        )
        descriptor = read_bytes(ordered_bytes(descriptor))
        cid = child_id(self.root_id, parent_run_id, invocation, rank, descriptor)
        link = _link(cid, parent_run_id, invocation, rank, descriptor, len(self.notes))
        slot = self._slot(link)
        previous = self._slots.get(slot)
        if previous is not None:
            _require(previous == cid, "contradictory child descriptor")
            return cid
        _require(
            self.has_entry(parent_run_id, invocation), "parent invocation lacks entry authority"
        )
        data = dict(
            parent=parent_run_id, invocation=invocation, rank=rank, descriptor=descriptor, cid=cid
        )
        self._append("intent", parent_run_id, data)
        self._slots[slot] = cid
        self.links[cid] = link
        return cid

    def closed(self, parent, invocation, rank):
        return any(
            n["run_id"] == parent
            and (
                n["kind"] == "interrupted"
                or n["kind"] == "closed_unused"
                and n["data"]["rank"] == rank
            )
            and n["data"]["invocation"] == invocation
            for n in self.notes
        )

    def enable(self, cid):
        self.check()
        link = self.links[cid]
        _require(not self.closed(*self._slot(link)[:3]), "extinguished allocation")
        _require(link["born"] and link["seal"] is None, "missing, stopped or retired member")
        if not link["enabled"]:
            _require(not self.stopped(cid), "cannot authorize a stopped branch")
            head = self._heads[cid]
            _require(head.revision == 0, "non-inert birth")
            link["enabled_revision"] = self._append(
                "enable", cid, dict(intent=link["intent_revision"])
            )
            link["enabled"] = True

    def has_entry(self, run_id, operation_id):
        return (run_id, operation_id) in self._entries

    def enter(self, run_id, operation_id, **proof):
        """The serialized last permission, never a claim of executor success."""
        self._live(run_id)
        _identifier(operation_id)
        self._leases[run_id]._check()
        state = self.unwrap(self._heads[run_id])
        _require(
            state["phase"] == "intent"
            and state["activation_id"] == operation_id
            and state["entered"] is True,
            "no exact charged entry intent",
        )
        _require(not self.has_entry(run_id, operation_id), "duplicate protected entry")
        self._append("entry", run_id, dict(operation=operation_id, **proof))
        self._entries.add((run_id, operation_id))
        return True

    def stop(self, cid, reason):
        self.check()
        link = self.links[cid]
        if link["stopped"] is None:
            _identifier(reason)
            self._append("stop", cid, dict(reason=reason))
            link["stopped"] = reason

    def seal(self, cid, result):
        self.check()
        link = self.links[cid]
        if link["seal"] is not None:
            _require(
                ordered_bytes(link["seal"]) == ordered_bytes(result), "conflicting child terminal"
            )
            return
        _require(
            link["parent"] is not None and link["enabled"] and link["born"],
            "inert or unknown child",
        )
        state = self.unwrap(self._heads[cid])
        terminal = state["_inspection"]["terminal"]
        _require(
            state["state"] == "ended"
            and state["phase"] == "ended"
            and not state["_unresolved"]
            and state["cleanup"] != "unconfirmed"
            and not state["reconcile"]
            and terminal["published_outcome"] == result["outcome"]
            and terminal["published_reason"] == result["reason"]
            and result["effect"] == state["effect"]
            and result["cleanup"] == state["cleanup"]
            and result["value_id"] == state["value_id"]
            and result["local"] == state["ledger"],
            "unverified child completion or cleanup",
        )
        self._append("seal", cid, result)
        link["seal"] = deepcopy(result)

    def pull(self, cid):
        self.check()
        link = self.links[cid]
        _require(link["seal"] is not None, "no sealed child output")
        if not link["pulled"]:
            self._append(
                "pull",
                cid,
                dict(
                    parent=link["parent"],
                    invocation=link["invocation"],
                    rank=link["rank"],
                    receipt=sha256(ordered_bytes(link["seal"])).hexdigest(),
                ),
            )
            link["pulled"] = True
        return deepcopy(link["seal"])

    def wrap(self, run_id, payload):
        link = self.links[run_id]
        return ordered_bytes(
            dict(
                format=FORMAT,
                role="linked",
                run_id=run_id,
                root=self.root_id,
                epoch=self.epoch,
                fence=_point(self._head),
                intent=link["intent_revision"],
                enable=link["enabled_revision"],
                native=read_bytes(payload),
            )
        )

    def unwrap(self, checkpoint):
        data = read_bytes(checkpoint.payload)
        _require(
            data["format"] == FORMAT
            and data["role"] == "linked"
            and data["root"] == self.root_id
            and data["run_id"] == checkpoint.run_id == data["native"]["run_id"]
            and data["intent"] == self.links[checkpoint.run_id]["intent_revision"],
            "incorrect family membership",
        )
        return data["native"]

    def guard_tx(self, conn, lease, payload, revision, prior):
        """Runs only under BEGIN IMMEDIATE inside the member/control CAS."""
        self.check()
        if lease is self._owner:
            _require(
                self._publishing and self._publishing[0] == payload and prior == self._head,
                "unbound control mutation",
            )
            _, rid, target = self._publishing
            row = conn.execute(
                "SELECT revision,mutation_digest FROM runs WHERE run_id=?", (rid,)
            ).fetchone()
            _require((None if row is None else list(row)) == target, "stale control target")
            return
        rid = lease.run_id
        link = self.links[rid]
        current = self.port._checkpoint(conn, self.owner_id)
        data = read_bytes(payload)
        _require(
            self._leases.get(rid) is lease
            and prior == self._heads.get(rid)
            and self._head == current
            and current is not None
            and data["fence"] == _point(current)
            and data["epoch"] == self.epoch
            and data["intent"] == link["intent_revision"]
            and data["enable"] == link["enabled_revision"]
            and data["run_id"] == rid == data["native"]["run_id"]
            and data["root"] == self.root_id
            and link["seal"] is None,
            "stale or foreign family authorization",
        )
        state = data["native"]
        expected = (
            self.identity["manifest"]
            if rid == self.root_id
            else link["descriptor"]["native_manifest"]
        )
        _require(state["manifest"] == expected, "deployment differs from frozen authority")
        if not revision:
            _require(
                not link["born"]
                and not self.stopped(rid)
                and state["phase"] == "ready"
                and not state["entered"]
                and state["ledger"]["dispatches"] == 0,
                "non-inert genesis",
            )
        else:
            _require(link["born"] and link["enabled"], "inert child")
            old = self.unwrap(self._heads[rid])
            if (
                state["ledger"]["dispatches"] > old["ledger"]["dispatches"]
                or state["ledger"]["turns"] > old["ledger"]["turns"]
            ):
                _require(not self.stopped(rid), "entry cut forbids admission")

    def acknowledge(self, checkpoint, phase):
        link = self.links[checkpoint.run_id]
        if phase == "intent" and checkpoint.run_id in self._heads:
            before = self.unwrap(self._heads[checkpoint.run_id])
            after = self.unwrap(checkpoint)
            if before["phase"] == "intent" and before["activation_id"] == after["activation_id"]:
                old, new = before["clock"], after["clock"]
                if (
                    new["unknown"]
                    or old["unknown"]
                    or (new["history_unknown"] and not old["history_unknown"])
                    or (
                        new["domain"] != old["domain"]
                        and (new["domain"][0] != old["domain"][0] or new["utc_bound"] is None)
                    )
                ):
                    self.clock_holds.add((checkpoint.run_id, after["activation_id"]))
        link["born"] = True
        self._heads[checkpoint.run_id] = checkpoint
        self.metrics["member_commits"] += 1
        self.metrics["member_bytes_written"] += len(checkpoint.payload)

    def audit_run(self, rid, fold):
        self.check()
        with self.port._connection(readonly=True) as conn:
            conn.execute("BEGIN")
            checkpoint, history, rows = self.port._audit(conn, rid)
            _require(checkpoint == self._heads[rid], "member changed since takeover")
            suffixes = {}
            for row in rows:
                suffixes.setdefault(row.birth_revision, []).append(row)
            for raw, frame in history:
                revision = frame["revision"]
                state = self.unwrap(replace(checkpoint, payload=raw))
                fold.add_revision(revision, ordered_bytes(state), tuple(suffixes.get(revision, ())))
            native = replace(checkpoint, payload=ordered_bytes(self.unwrap(checkpoint)))
            return native, fold.finish(native)

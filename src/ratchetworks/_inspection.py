"""Bounded, code-free inspection on a single query-only SQLite snapshot."""
from dataclasses import dataclass
from hashlib import sha256
import sys

from ._codec import ordered_bytes, read_bytes
from ._representation import AuditFold, projections
from ._store import _identifier, StoreError


@dataclass(frozen=True, slots=True)
class InspectionLimits:
    """Local read limits. They never affect execution or authorize delivery.

    payload_bytes bounds compact UTF-8 JSON of a complete protected response,
    excluding the page envelope. It is an output cap, not a RAM or audit limit.
    """
    page_size: int | None = None
    page_ceiling: int = 1000
    payload_bytes: int | None = None

    def __post_init__(self):
        if type(self.page_ceiling) is not int or not 1 <= self.page_ceiling <= sys.maxsize:
            raise ValueError("invalid page ceiling")
        if self.page_size is None:
            object.__setattr__(self, "page_size", min(100, self.page_ceiling))
        self.limit(self.page_size)
        if self.payload_bytes is not None and (type(self.payload_bytes) is not int or self.payload_bytes < 0):
            raise ValueError("invalid inspection payload byte cap")

    def limit(self, value):
        if type(value) is not int or not 1 <= value <= self.page_ceiling:
            raise ValueError("invalid page size")
        return value

    def checked(self, result):
        if self.payload_bytes is not None:
            import json
            encoder = json.JSONEncoder(ensure_ascii=False, allow_nan=False, separators=(",", ":"))
            remaining = self.payload_bytes
            for chunk in encoder.iterencode(result):
                remaining -= len(chunk.encode("utf-8"))
                if remaining < 0:
                    raise ValueError("inspection payload exceeds byte cap")
        return result


def _position(cursor, snapshot, total):
    # A cursor is only a navigation aid. Every call authenticates the store.
    if cursor is None:
        return 0
    if type(cursor) is str and len(cursor) <= 84:
        prefix, _, text = cursor.partition(".")
        if prefix == snapshot and text.isascii() and text.isdecimal():
            index = int(text)
            if 0 < index < total and str(index) == text:
                return index
    raise ValueError("invalid cursor or snapshot changed")


class _PlanArchive(AuditFold):
    """Fold all revisions while keeping only the selected bodies for display."""
    def __init__(self, run_id, start, limit, payload):
        super().__init__(read_bytes, ordered_bytes, run_id)
        self.start, self.stop = start, start + limit
        self.payload = payload
        self.count = 0
        self.rows = []

    def add_revision(self, revision, raw, suffix):
        super().add_revision(revision, raw, suffix)
        for row in suffix:
            if row.kind != "body":
                continue
            body = read_bytes(row.payload)
            if body.get("role") != "plan.delta":
                continue
            if self.start <= self.count < self.stop:
                result = {"id": row.identity, "revision": revision}
                if self.payload:
                    result["body"] = body
                else:
                    result["kind"] = body["delta"]["kind"]
                self.rows.append(result)
            self.count += 1


def page(store, kind, run_id, limit, cursor, include_payload):
    """Independent page requests must agree on the entire relevant snapshot."""
    if type(kind) is not str or kind not in ("runs", "events", "history", "plan-history", "cases"):
        raise ValueError("unknown inspection page")
    if type(include_payload) is not bool or include_payload and kind not in ("history", "plan-history"):
        raise ValueError("payloads require explicit history access")
    if kind == "runs":
        if run_id is not None:
            raise ValueError("run listing has no run id")
    else:
        _identifier(run_id)
    limit = store.inspection.page_size if limit is None else store.inspection.limit(limit)
    port = store._store
    with port._connection(readonly=True) as conn:
        conn.execute("BEGIN")
        snapshot = sha256(ordered_bytes([port._store_id, kind, run_id, include_payload]))
        revision = None
        if kind == "runs":
            # Stream fixed-size digests. Any change to directory membership or
            # an existing head invalidates the entire run-directory snapshot.
            total = 0
            for row in conn.execute("SELECT run_id,revision,mutation_digest FROM runs "
                                    "WHERE run_id NOT GLOB 'rw16:owner:*' ORDER BY run_id"):
                snapshot.update(sha256(ordered_bytes(list(row))).digest())
                total += 1
            token = snapshot.hexdigest()
            start = _position(cursor, token, total)
            items = [row[0] for row in conn.execute(
                "SELECT run_id FROM runs WHERE run_id NOT GLOB 'rw16:owner:*' "
                "ORDER BY run_id LIMIT ? OFFSET ?", (limit, start))]
        else:
            cp, frame = port._envelope(conn, run_id)
            store._validate_event_root(cp)
            revision = cp.revision
            snapshot.update(ordered_bytes([revision, cp.mutation_digest]))
            token = snapshot.hexdigest()
            if kind == "events":
                total = frame["streams"]["event"]["count"]
                start = _position(cursor, token, total)
                rows = port._page_rows(conn, run_id, "event", frame, start, limit)
                items = list(store._event_values(rows, run_id))
            elif kind == "history":
                total = revision + 1
                start = _position(cursor, token, total)
                _, history, rows = port._audit(conn, run_id, through=start + limit - 1)
                history = store._native_history(cp,history)
                items = []
                for i, data in projections(history, rows, read_bytes, run_id,
                                           after=start - 1, limit=limit, encode=ordered_bytes):
                    if include_payload:
                        items.append([i, data])
                    else:
                        items.append(dict(revision=i, state=data["state"], phase=data["phase"]))
            else:
                start = _position(cursor, token, sys.maxsize)
                if kind == "cases":
                    audit = AuditFold(read_bytes, ordered_bytes, run_id)
                    cases = store._inspection_fold(conn,cp,audit).get("scope", {}).get("cases", ())
                    total = len(cases)
                    fields = ("id", "operation", "order", "task", "capture", "phase",
                              "opened", "status", "reasons")
                    items = [{k: case[k] for k in fields} for case in cases[start:start + limit]]
                else:
                    archive = _PlanArchive(run_id, start, limit, include_payload)
                    store._inspection_fold(conn,cp,archive)
                    total, items = archive.count, archive.rows
                _position(cursor, token, total)
    end = start + len(items)
    if end != min(total, start + limit):
        raise StoreError("incomplete inspection page")
    return dict(revision=revision, snapshot=token, total=total, items=store.inspection.checked(items),
                next_cursor=f"{token}.{end}" if end < total else None)

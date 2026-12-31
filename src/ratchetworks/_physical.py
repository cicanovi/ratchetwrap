"""Private schema-3 physical commitments. Payloads remain opaque bytes."""
import hashlib
import json
from ._admission import STREAMS, _identity


class PhysicalError(ValueError):
    pass


def _require(condition, message):
    if not condition:
        raise PhysicalError(message)


def _integer(value):
    _require(type(value) is int and value >= 0, "invalid integer")


def _digest(value):
    _require(type(value) is str and len(value) == 64 and
             all(c in "0123456789abcdef" for c in value), "invalid digest")


def _shape(value, keys):
    _require(type(value) is dict and tuple(value) == keys, "invalid field order or shape")


def _encode(value):
    return json.dumps(value, ensure_ascii=False, allow_nan=False,
                      separators=(",", ":")).encode("utf-8")


def _sha(payload):
    _require(type(payload) is bytes, "expected opaque bytes")
    return hashlib.sha256(payload).hexdigest()


def _hash(domain, *parts):
    h = hashlib.sha256()
    for part in (domain.encode("ascii"), *parts):
        h.update(len(part).to_bytes(8, "big"))
        h.update(part)
    return h.hexdigest()


def seed(run_id, kind):
    return _hash("rw14b/schema3/stream-seed", run_id.encode("utf-8"), kind.encode("utf-8"))


def descriptor(run_id, record):
    return {"run_id": run_id, "kind": record.kind, "ordinal": record.ordinal,
            "identity": record.identity, "birth_revision": record.birth_revision,
            "payload_len": len(record.payload), "payload_sha256": _sha(record.payload)}


def _validate_descriptor(d, run_id, revision):
    _shape(d, ("run_id", "kind", "ordinal", "identity", "birth_revision",
               "payload_len", "payload_sha256"))
    _require(d["run_id"] == run_id, "wrong run")
    _identity(d["identity"])
    for key in ("ordinal", "birth_revision", "payload_len"):
        _integer(d[key])
    _digest(d["payload_sha256"])
    _require(d["birth_revision"] == revision, "wrong birth revision")
    _require(type(d["kind"]) is str, "invalid kind")
    if d["kind"] == "definition":
        _require(revision == 0 and d["ordinal"] == 0 and d["identity"] == "0", "invalid definition")
    else:
        _require(d["kind"] in STREAMS and d["ordinal"] > 0, "invalid stream record")


def _predecessor(frame):
    return {k: frame[k] for k in ("revision", "mutation_id", "mutation_digest", "root_sha256")}


def _advance(run_id, revision, records, previous):
    streams = {k: {"count": 0, "head": seed(run_id, k)} for k in STREAMS}
    if previous is not None:
        streams = {k: dict(previous["streams"][k]) for k in STREAMS}
    seen = set()
    for d in records:
        _validate_descriptor(d, run_id, revision)
        key = (d["kind"], d["identity"])
        _require(key not in seen, "duplicate suffix identity")
        seen.add(key)
        if d["kind"] == "definition":
            continue
        entry = streams[d["kind"]]
        _require(d["ordinal"] == entry["count"] + 1, "noncontiguous ordinal")
        entry["count"] += 1
        entry["head"] = _hash("rw14b/schema3/stream-append", bytes.fromhex(entry["head"]), _encode(d))
    return streams


def build_frame(run_id, revision, mutation_id, root, records, *, previous=None):
    """Construct the exact frame bytes from a verified previous frame, if any.

    The store must separately enforce historical identity uniqueness and CAS.
    """
    _identity(run_id)
    _identity(mutation_id)
    _integer(revision)
    if previous is None:
        _require(revision == 0, "missing predecessor")
    else:
        _require(previous["run_id"] == run_id and previous["revision"] + 1 == revision
                 and previous["mutation_id"] != mutation_id, "wrong predecessor")
    descriptors = [descriptor(run_id, r) for r in records]
    frame = {"run_id": run_id, "revision": revision, "mutation_id": mutation_id,
             "predecessor": None if previous is None else _predecessor(previous),
             "root_sha256": _sha(root), "records": descriptors,
             "streams": _advance(run_id, revision, descriptors, previous)}
    frame["mutation_digest"] = _hash("rw14b/schema3/mutation", _encode(frame))
    return _encode(frame)


def parse_frame(raw):
    """Validate canonical shape and self-digest; does not prove ancestry."""
    _require(type(raw) is bytes, "expected frame bytes")
    try:
        frame = json.loads(raw)
        _require(_encode(frame) == raw, "noncanonical frame")
    except (ValueError, TypeError, UnicodeError, RecursionError) as exc:
        raise PhysicalError("invalid frame encoding") from exc
    _shape(frame, ("run_id", "revision", "mutation_id", "predecessor", "root_sha256",
                   "records", "streams", "mutation_digest"))
    run_id, revision = frame["run_id"], frame["revision"]
    _identity(run_id)
    _integer(revision)
    _identity(frame["mutation_id"])
    _digest(frame["root_sha256"])
    _digest(frame["mutation_digest"])
    p = frame["predecessor"]
    if revision == 0:
        _require(p is None, "genesis has predecessor")
    else:
        _shape(p, ("revision", "mutation_id", "mutation_digest", "root_sha256"))
        _integer(p["revision"])
        _identity(p["mutation_id"])
        _require(p["revision"] == revision - 1 and p["mutation_id"] != frame["mutation_id"], "invalid predecessor")
        _digest(p["mutation_digest"])
        _digest(p["root_sha256"])
    _require(type(frame["records"]) is list, "invalid descriptor array")
    _shape(frame["streams"], STREAMS)
    for kind, entry in frame["streams"].items():
        _shape(entry, ("count", "head"))
        _integer(entry["count"])
        _digest(entry["head"])
        if entry["count"] == 0:
            _require(entry["head"] == seed(run_id, kind), "wrong empty seed")
    seen = set()
    last = {}
    for d in frame["records"]:
        _validate_descriptor(d, run_id, revision)
        kind = d["kind"]
        key = (kind, d["identity"])
        _require(key not in seen, "duplicate suffix identity")
        seen.add(key)
        if kind != "definition":
            ordinal = d["ordinal"]
            _require(ordinal <= frame["streams"][kind]["count"], "ordinal outside stream")
            if kind in last:
                _require(ordinal == last[kind] + 1, "noncontiguous suffix")
            last[kind] = ordinal
    for kind, ordinal in last.items():
        _require(ordinal == frame["streams"][kind]["count"], "suffix does not end at head")
    _require(frame["mutation_digest"] == _hash("rw14b/schema3/mutation", _encode({k: v for k, v in frame.items() if k != "mutation_digest"})), "mutation digest mismatch")
    if revision == 0:
        _require(frame["streams"] == _advance(run_id, revision, frame["records"], None), "genesis streams mismatch")
    return frame


def verify_successor(raw, root, records, *, previous=None):
    """Check exact root and ordered suffix against the verified predecessor."""
    frame = parse_frame(raw)
    expected = build_frame(frame["run_id"], frame["revision"], frame["mutation_id"],
                           root, records, previous=previous)
    _require(raw == expected, "successor commitment mismatch")
    return frame


def verify_metadata_successor(frame, *, previous=None):
    """Verify a parsed frame against its predecessor without application bodies.

    The caller independently verifies root bytes and exact descriptor membership.
    """
    if previous is None:
        _require(frame['revision'] == 0, 'missing predecessor')
    else:
        _require(frame['run_id'] == previous['run_id'] and
                 frame['revision'] == previous['revision'] + 1 and
                 frame['predecessor'] == _predecessor(previous), 'wrong predecessor')
    _require(frame['streams'] == _advance(frame['run_id'], frame['revision'],
                                          frame['records'], previous), 'stream evolution mismatch')
    return frame

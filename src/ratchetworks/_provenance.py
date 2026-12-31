"""Logical evidence identifiers remain exact across physical addressing."""
from datetime import datetime
from hashlib import sha256

_PREFIX = "r4-id:"


def text(value, limit):
    if type(value) is not str or not value.strip() or len(value) > limit:
        raise ValueError("reconciliation requires bounded nonempty provenance")
    value.encode("utf-8", errors="strict")
    return value


def evidence_id(value, limit=256, *, scoped=True):
    text(value, limit)
    if "\0" in value:
        raise ValueError("invalid durable identity")
    if value.startswith("settlement:") or scoped and value.startswith(_PREFIX):
        raise ValueError("reserved original evidence reference")
    return value


def submission_key(value):
    # Only a lookup key. Readers and duplicate checks must also compare
    # the full literal ID in the protected body.
    if len(value) <= 256:
        return value
    return _PREFIX + sha256(value.encode("utf-8")).hexdigest()


def validate_metadata(identity, source, reference, timestamp, supersedes, scope):
    scoped = scope is not None
    identity_limit = scope["submission_limit"] if scoped else 256
    metadata_limit = scope["provenance_limit"] if scoped else 1024
    evidence_id(identity, identity_limit, scoped=scoped)
    for item in (source, reference):
        text(item, metadata_limit)
    when = datetime.fromisoformat(text(timestamp, 1024))
    if when.tzinfo is None or when.utcoffset() is None:
        raise ValueError("observation time requires UTC offset")
    for prior in supersedes:
        if scoped and not (type(prior) is str and prior.startswith("settlement:")):
            evidence_id(prior, identity_limit)
        else:
            text(prior, 1024)

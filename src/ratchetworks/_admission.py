"""Private admission primitives; no execution authority by themselves.

Only a coordinator with a verified store acknowledgement may promote a batch.
No application objects or content-addressed identity enter this index.
"""
from dataclasses import dataclass

STREAMS = ("event", "value", "settlement", "receipt", "occurrence", "submission",
           "capture", "request", "body", "resource_version", "tombstone")


def _identity(value):
    if type(value) is not str or not value or len(value) > 256 or "\x00" in value:
        raise ValueError("invalid record identity")
    value.encode("utf-8", errors="strict")
    return value


@dataclass(frozen=True, slots=True)
class Admitted:
    kind: str
    identity: str
    ordinal: int
    birth_revision: int
    payload: bytes


@dataclass(frozen=True, slots=True)
class Batch:
    revision: int
    mutation_id: str
    records: tuple[Admitted, ...]


class Admission:
    """Single-owner staged append index with separate acknowledged lookup.

    Cold reconstruction must first validate the physical and logical history;
    this class does not verify a store. Ordinary preparation and promotion
    visit only the pending suffix. A rejected acknowledgement seals the index.
    """

    def __init__(self):
        self._revision = -1
        self._committed = {}
        self._counts = dict.fromkeys(STREAMS, 0)
        self._pending = {}
        self._pending_counts = dict.fromkeys(STREAMS, 0)
        self._batch = None
        self._sealed = False

    @property
    def revision(self):
        return self._revision

    @property
    def sealed(self):
        return self._sealed

    def _check(self):
        if self._sealed:
            raise RuntimeError("admission sealed")

    def lookup(self, kind, identity, *, staged=False):
        self._check()
        key = (kind, identity)
        if staged and key in self._pending:
            return self._pending[key]
        return self._committed.get(key)

    def admit(self, kind, identity, payload):
        self._check()
        if self._batch is not None:
            raise RuntimeError("mutation already prepared")
        if type(kind) is not str or kind not in STREAMS:
            raise ValueError("unknown append stream")
        _identity(identity)
        if type(payload) is not bytes:
            raise TypeError("admission requires exact detached bytes")
        key = (kind, identity)
        if key in self._pending or key in self._committed:
            raise ValueError("duplicate record identity")
        ordinal = self._counts[kind] + self._pending_counts[kind] + 1
        record = Admitted(kind, identity, ordinal, self._revision + 1, payload)
        self._pending[key] = record
        self._pending_counts[kind] += 1
        return record

    def prepare(self, mutation_id):
        self._check()
        if self._batch is not None:
            raise RuntimeError("mutation already prepared")
        self._batch = Batch(self._revision + 1, _identity(mutation_id),
                            tuple(self._pending.values()))
        return self._batch

    def acknowledge(self, batch, *, revision, mutation_id):
        """Promote only after the caller verifies the exact physical successor.

        Revision and mutation identity checks are additional local safeguards,
        not a replacement for root/descriptor/digest verification by _store.
        """
        self._check()
        if (self._batch is None or batch is not self._batch
                or type(revision) is not int or revision != batch.revision
                or type(mutation_id) is not str or mutation_id != batch.mutation_id):
            self.seal()
            raise RuntimeError("unexpected mutation acknowledgement")
        self._committed.update(self._pending)
        for kind in STREAMS:
            self._counts[kind] += self._pending_counts[kind]
        self._revision = revision
        self._pending.clear()
        self._pending_counts = dict.fromkeys(STREAMS, 0)
        self._batch = None

    def seal(self):
        self._sealed = True

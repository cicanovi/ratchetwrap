"""Recipient-scoped delivery from verified lengths and exact ordered refs.

A Delivery is ephemeral, never retained as authority after the callback. Size
is measured in canonical packed-envelope bytes (including slot and schema).
Metadata checks do not invoke the application decoder or value loader.
"""
from .plan import PlanError, EvidenceRef


class Delivery:
    def __init__(self, refs, *, size, load, bytes_limit, count_limit=None, debit=None, on_close=None):
        self._sizes = {}
        self._load = load
        self._debit = debit
        self._on_close = on_close
        self._bytes = bytes_limit
        self._count = count_limit
        self._open = True
        refs = tuple(refs)
        if any(type(ref) is not EvidenceRef for ref in refs):
            raise PlanError('invalid exact delivery reference')
        unique = tuple(dict.fromkeys(refs))
        if count_limit is not None and len(unique) > count_limit:
            raise PlanError('reference delivery count exceeds ceiling')
        total = 0
        for ref in unique:
            if type(ref) is not EvidenceRef:
                raise PlanError('invalid exact delivery reference')
            length = size(ref)
            if length is not None and (type(length) is not int or length < 0):
                raise PlanError('invalid verified reference length')
            if length is None and bytes_limit is not None:
                raise PlanError('reference has no bounded representation')
            self._sizes[ref] = length
            total += length or 0
        if bytes_limit is not None and (total > bytes_limit or (unique and bytes_limit == 0)):
            raise PlanError('reference delivery bytes exceed ceiling')

    def close(self):
        if self._open:
            self._open = False
            if self._on_close is not None:
                self._on_close()

    def permits(self, ref):
        return self._open and type(ref) is EvidenceRef and ref in self._sizes

    def read(self, ref):
        if not self.permits(ref):
            raise PlanError('reference outside active order or scoped delivery')
        length = self._sizes[ref]
        if self._count is not None and self._count <= 0:
            raise PlanError('reference delivery count exhausted')
        if self._bytes is not None and (self._bytes == 0 or length > self._bytes):
            raise PlanError('reference delivery bytes exhausted')
        # Charge each attempted authorized read, including cache hits. A
        # failed decode is not an opportunity to bypass a recipient's cap.
        if self._count is not None:
            self._count -= 1
        if self._bytes is not None:
            self._bytes -= length
        if self._debit is not None:
            self._debit(ref, length)
        return self._load(ref)


class DeliveryAudit:
    """Reconstruct the exact bounded read attempts of each closed callback.

    The caller derives the permitted ordered references and ceilings from
    the verified plan/operation, never from the event's claimed authority.
    These facts describe framework-mediated attempts, not evidence that an
    arbitrary callback could not access data outside the framework.
    """
    def __init__(self):
        self._seen = set()
        self._open = {}
        self._prefix_roles = set()

    def open(self, scope, operation, role, recipient, refs, *, sizes,
             count_limit, bytes_limit):
        if (type(scope) is not str or not scope or scope in self._seen
                or not operation or (operation, role, recipient) in self._prefix_roles
                or len(refs) != len(set(refs)) or not refs
                or any(type(r) is not EvidenceRef for r in refs)):
            raise PlanError('invalid delivery scope identity or reference vector')
        if count_limit is not None and len(refs) > count_limit:
            raise PlanError('delivery scope exceeds count')
        lengths = {r: sizes(r) for r in refs}
        if any(type(n) is not int or n < 0 for n in lengths.values()):
            raise PlanError('invalid verified delivery length')
        if bytes_limit is not None and (bytes_limit == 0 or sum(lengths.values()) > bytes_limit):
            raise PlanError('delivery scope exceeds bytes')
        self._seen.add(scope)
        self._prefix_roles.add((operation, role, recipient))
        self._open[scope] = [operation, role, recipient, lengths, count_limit, bytes_limit]

    def debit(self, scope, operation, role, recipient, reference, packed_bytes):
        entry = self._open.get(scope)
        if (entry is None or entry[:3] != [operation, role, recipient]
                or type(reference) is not EvidenceRef or reference not in entry[3]
                or type(packed_bytes) is not int or packed_bytes != entry[3][reference]):
            raise PlanError('delivery debit differs from exact scope')
        if entry[4] is not None and entry[4] <= 0:
            raise PlanError('delivery debit exceeds count')
        if entry[5] is not None and (entry[5] == 0 or packed_bytes > entry[5]):
            raise PlanError('delivery debit exceeds bytes')
        if entry[4] is not None:
            entry[4] -= 1
        if entry[5] is not None:
            entry[5] -= packed_bytes

    def close(self, scope, operation, role, recipient):
        entry = self._open.get(scope)
        if entry is None or entry[:3] != [operation, role, recipient]:
            raise PlanError('delivery closure differs from exact scope')
        del self._open[scope]

    def finish_prefix(self):
        if self._open:
            raise PlanError('delivery scope crosses committed prefix')
        self._prefix_roles.clear()

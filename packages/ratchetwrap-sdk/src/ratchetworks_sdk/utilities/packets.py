"""Pure recipient/size planning and separate native artifact issue operations."""
from __future__ import annotations

import base64
from dataclasses import dataclass, field
from hashlib import sha256
import ratchetworks as rw

__all__ = ["Disclosure", "IssueArtifact", "plan_packet"]


@dataclass(frozen=True)
class Disclosure:
    """A lower bound, never permission or an assertion of peer capability."""
    packet: rw.Packet = field(repr=False)
    recipient: str
    minimum_decoded: int
    minimum_encoded: int
    pins: tuple[str, ...]
    contract: rw.Communication = field(repr=False)

    @property
    def pending(self):
        return ("store bytes", "exact link and wire accounting", "native policy",
                "transport and negotiated peer capability")

    def verify_references(self):
        """Privileged explicit reads. Core still checks issues at actual disclosure."""
        stores = {s.store_id: s for s in self.contract.stores}
        receipts = []
        for ref in self.packet.parts:
            if type(ref) is rw.ArtifactRef:
                raw = stores[ref.store].read(ref, recipient=self.recipient,
                                             role=ref.role, limit=self.contract.max_block_bytes)
                if len(raw) != ref.size or sha256(raw).hexdigest() != ref.sha256:
                    raise ValueError("changed issue")
                receipts.append(ref.identity)
        return tuple(receipts)


def plan_packet(recipient: str, contract: rw.Communication, *parts,
                recipient_limit: int | None = None) -> Disclosure:
    """Compose literal blocks and prior references. No workspace or peer access."""
    if type(recipient) is not str or not recipient.strip() or type(contract) is not rw.Communication:
        raise ValueError("explicit recipient and communication contract required")
    packet = rw.Packet(tuple(rw.Block.text(p) if type(p) is str else p for p in parts))
    if len(packet.parts) > contract.max_blocks:
        raise ValueError("block count exceeded")
    if recipient_limit is not None and (type(recipient_limit) is not int or recipient_limit < 0):
        raise ValueError("invalid recipient ceiling")
    decoded = encoded = chars = 0
    pins = []
    for part in packet.parts:
        if part.kind not in contract.inputs or (part.mime_type and part.mime_type not in contract.mime_types):
            raise ValueError("unlisted kind or MIME type")
        if type(part) is rw.ArtifactRef:
            if (part.recipient != recipient or part.role not in contract.roles
                    or part.producer not in contract.producers
                    or part.store not in {s.store_id for s in contract.stores}):
                raise ValueError("recipient, role, producer or store differs from declaration")
            pins.append(part.identity)
            size, binary = part.size, True
        else:
            binary = type(part.value) is bytes
            size = len(part.value if binary else part.value.encode("utf-8"))
            chars += 0 if binary else len(part.value)
        # For links the actual disclosure is a verified pointer. Do not
        # confuse the backing file's size with the envelope sent to the peer.
        if part.kind == "resource_link":
            continue
        if size > contract.max_block_bytes:
            raise ValueError("block size exceeded")
        decoded += size
        encoded += 4 * ((size + 2) // 3) if binary else size
    if (encoded > contract.max_encoded_bytes or encoded > contract.max_wire_bytes
            or decoded > contract.max_decoded_bytes or chars > contract.max_characters
            or recipient_limit is not None and decoded > recipient_limit):
        raise ValueError("disclosure exceeds declared ceiling")
    return Disclosure(packet, recipient, decoded, encoded, tuple(pins), contract)


def _issued(assessment):
    if assessment.status == "succeeded":
        if type(assessment.output) is dict:
            rw.ArtifactRef.restore(assessment.output)
        elif type(assessment.output) is not rw.ArtifactRef:
            return rw.EffectObservation(rw.EffectStatus.UNKNOWN)
        return rw.EffectObservation(rw.EffectStatus.CONFIRMED_PRESENT, True)
    return rw.EffectObservation(rw.EffectStatus.UNKNOWN)


@dataclass(frozen=True, kw_only=True)
class IssueArtifact:
    """Trusted explicit occurrence. Keep the private store outside peer workspaces."""
    store: rw.ArtifactStore = field(repr=False)
    producer: str
    occurrence: str
    recipient: str
    role: str = "input"
    kind: str = "resource"
    mime_type: str = "application/octet-stream"
    uri: str | None = None

    def _spec(self):
        return dict(producer=self.producer, occurrence=self.occurrence, recipient=self.recipient,
                    role=self.role, kind=self.kind, mime_type=self.mime_type, uri=self.uri)

    def intention(self, data: bytes) -> rw.ArtifactRef:
        """Predict the content address without issuing a receipt or writing bytes."""
        if type(data) is not bytes:
            raise TypeError("exact bytes required")
        digest = sha256(data).hexdigest()
        spec = self._spec()
        if spec["uri"] is None and self.kind in ("resource", "resource_link"):
            spec["uri"] = "urn:sha256:" + digest
        return rw.ArtifactRef(self.store.store_id, digest, len(data), **spec)

    def stage(self, name: str, *, effect: str, charges=(), representation="native",
              max_bytes: int | None = None, **options):
        """A material Function. Base64 means canonical text in, public declaration out.

        A byte limit is mandatory for the text representation, before decoding.
        Neither representation writes or reads a workspace when building.
        """
        from ..kernel import Step

        if representation not in ("native","base64"):
            raise ValueError("select native or base64 representation")
        as_text = representation=="base64"
        if (as_text or max_bytes is not None) and (type(max_bytes) is not int or max_bytes < 0):
            raise ValueError("explicit nonnegative byte bound required")
        store, spec = self.store, self._spec()

        def issue(value):
            data = value
            if as_text:
                if len(value) > 4 * ((max_bytes + 2) // 3):
                    raise ValueError("encoded content too large")
                data = base64.b64decode(value,validate=True)
                if base64.b64encode(data).decode("ascii") != value:
                    raise ValueError("noncanonical content")
            if type(data) is not bytes or max_bytes is not None and len(data)>max_bytes:
                raise ValueError("content violates byte contract")
            issued = store.put(data, **spec)
            return issued.declaration() if as_text else issued

        return Step(name, issue, str if as_text else bytes, dict if as_text else rw.ArtifactRef,
                    effects=(effect,), charges=charges,
                    effect_contract=rw.EffectContract("material", assess=_issued),
                    config={"store": store.declaration(), "issue": spec,
                            "representation":representation,"max_bytes":max_bytes}, **options)

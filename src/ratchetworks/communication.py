"""Trusted v1 content declarations and passive, ordered result selection.

The SDK adapter supplies only a validated active agent message to Selector.
Inputs are explicit literals or pinned local values. URI fields are inert.
"""

from __future__ import annotations

import base64
from collections import Counter
from dataclasses import dataclass, field, asdict
from hashlib import sha256
import os
from pathlib import Path
import re
from tempfile import NamedTemporaryFile
from urllib.parse import urlsplit

from ._codec import ordered_bytes, read_bytes
from .contracts import digest
from .integrations._acp_options import WireOptions

_TYPES = ("text", "image", "audio", "resource", "resource_link")
_FEATURES = {
    "image": "promptCapabilities.image",
    "audio": "promptCapabilities.audio",
    "resource": "promptCapabilities.embeddedContext",
}
_MIME = (
    "image/png",
    "image/jpeg",
    "image/webp",
    "audio/wav",
    "audio/mpeg",
    "text/plain",
    "text/csv",
    "application/json",
    "application/octet-stream",
)
_HASH = re.compile("[a-f0-9]{64}")
_LIMITS = (
    "max_blocks",
    "max_block_bytes",
    "max_decoded_bytes",
    "max_encoded_bytes",
    "max_wire_bytes",
    "max_ids",
    "max_id_bytes",
    "max_characters",
)
_PACKET = "rw165.packet/1"


class ContentError(ValueError):
    """A closed, non-payload-bearing rejection reason."""

    def __init__(self, code: str):
        self.code = code
        super().__init__(code)


def _check(condition, reason="invalid_content"):
    if not condition:
        raise ContentError(reason)


def _byte_count(text):
    _check(type(text) is str)
    try:
        return len(text.encode("utf-8"))
    except UnicodeError:
        raise ContentError("invalid_unicode") from None


def _label(name, limit=256):
    _check(
        type(name) is str
        and 0 < len(name) <= limit
        and name.strip()
        and name.isprintable()
        and _byte_count(name) <= limit,
        "invalid_label",
    )
    return name


def _uri(value):
    # Never follow, resolve or dereference an embedded or linked URI.
    _label(value, 2048)
    try:
        parsed = urlsplit(value)
    except ValueError:
        raise ContentError("invalid_uri") from None
    _check(
        parsed.scheme
        and not parsed.query
        and not parsed.fragment
        and parsed.username is None
        and not any(c.isspace() for c in value),
        "invalid_uri",
    )
    return value


def _mime(kind, value):
    _check(
        type(value) is str
        and len(value) <= 128
        and re.fullmatch(r"[a-z0-9!#$&^_.+-]+/[a-z0-9!#$&^_.+-]+", value)
        and (kind not in ("image", "audio") or value.startswith(kind + "/")),
        "invalid_media",
    )
    return value


def strict_json(raw):
    """Use the existing duplicate-key, Unicode scalar and finite-number checks."""
    _check(type(raw) is str, "invalid_json")
    try:
        return read_bytes(raw.encode("utf-8"))
    except (ValueError, TypeError, RecursionError):
        raise ContentError("invalid_json") from None


def _sha(data):
    return sha256(data).hexdigest()


def _hex(value):
    return type(value) is str and _HASH.fullmatch(value) is not None


def _b64_size(value):
    # Exact prospective length including standard canonical padding. This pass
    # deliberately performs no binary allocation or media interpretation.
    _check(
        type(value) is str
        and len(value) % 4 == 0
        and value.isascii()
        and re.fullmatch(r"[A-Za-z0-9+/]*={0,2}", value),
        "invalid_base64",
    )
    return len(value) // 4 * 3 - (2 if value.endswith("==") else int(value.endswith("=")))


def _decode(value, size):
    try:
        data = base64.b64decode(value, validate=True)
    except ValueError:
        raise ContentError("invalid_base64") from None
    _check(len(data) == size and base64.b64encode(data).decode("ascii") == value, "invalid_base64")
    return data


@dataclass(frozen=True, slots=True)
class Block:
    """A trusted literal. Opaque bytes are encoded only for content transport."""

    kind: str
    value: str | bytes = field(repr=False)
    mime_type: str | None = None
    uri: str | None = None
    name: str | None = None

    @classmethod
    def text(cls, value):
        return cls("text", value)

    @classmethod
    def image(cls, value, mime_type="image/png"):
        return cls("image", value, mime_type)

    @classmethod
    def audio(cls, value, mime_type="audio/wav"):
        return cls("audio", value, mime_type)

    @classmethod
    def resource(cls, uri, value, mime_type="text/plain"):
        return cls("resource", value, mime_type, uri)

    @classmethod
    def link(cls, uri, name, mime_type=None):
        return cls("resource_link", "", mime_type, uri, name)

    def __post_init__(self):
        _check(type(self.kind) is str and self.kind in _TYPES and type(self.value) in (bytes, str))
        if self.kind in ("image", "audio"):
            _check(type(self.value) is bytes and bool(self.value), "invalid_media")
        if self.kind == "text":
            _check(type(self.value) is str and self.mime_type is None)
        if self.kind in ("image", "audio", "resource") or self.mime_type is not None:
            _mime(self.kind, self.mime_type)
        if self.kind in ("resource", "resource_link"):
            _uri(self.uri)
        else:
            _check(self.uri is None)
        if self.kind == "resource_link":
            _label(self.name)
            _check(self.value == "")
        else:
            _check(self.name is None)

    def wire(self):
        if self.kind == "text":
            return dict(type=self.kind, text=self.value)
        if self.kind == "resource_link":
            link = dict(type=self.kind, uri=self.uri, name=self.name)
            if self.mime_type is not None:
                link["mimeType"] = self.mime_type
            return link
        binary = type(self.value) is bytes
        data = base64.b64encode(self.value).decode("ascii") if binary else self.value
        if self.kind == "resource":
            body = dict(uri=self.uri, mimeType=self.mime_type)
            body["blob" if binary else "text"] = data
            return dict(type="resource", resource=body)
        return dict(type=self.kind, mimeType=self.mime_type, data=data)


@dataclass(frozen=True, slots=True)
class ArtifactRef:
    """A versioned locator. Only an exact, independently issued pin is readable."""

    store: str
    sha256: str
    size: int
    kind: str
    mime_type: str
    producer: str
    occurrence: str
    recipient: str
    role: str
    uri: str | None = None

    def __post_init__(self):
        for name in (self.store, self.producer, self.occurrence, self.recipient, self.role):
            _label(name)
        _check(_hex(self.sha256) and type(self.size) is int and self.size >= 0, "bad_pin")
        _check(
            self.kind in ("image", "audio", "resource", "resource_link")
            and (self.kind in ("resource", "resource_link") or self.size > 0),
            "invalid_media",
        )
        _mime(self.kind, self.mime_type)
        if self.kind == "resource":
            _uri(self.uri)
        elif self.kind == "resource_link":
            # Pinned links name exactly the approved value. A supplied URI
            # never selects a filesystem target or a network transport.
            _check(self.uri == "urn:sha256:" + self.sha256, "unverified_link")
        else:
            _check(self.uri is None)

    @property
    def identity(self):
        return digest(self.declaration())

    def declaration(self):
        return asdict(self)

    @classmethod
    def restore(cls, value):
        _check(type(value) is dict and value.keys() == cls.__dataclass_fields__.keys(), "bad_pin")
        return cls(**value)


@dataclass(frozen=True, slots=True)
class Packet:
    parts: tuple[Block | ArtifactRef, ...]

    def __post_init__(self):
        _check(
            type(self.parts) is tuple
            and self.parts
            and all(type(v) in (Block, ArtifactRef) for v in self.parts),
            "invalid_packet",
        )


@dataclass(frozen=True, slots=True)
class ArtifactStore:
    """Private owner-selected workspace for binary values and immutable issue receipts.

    The workspace is deployment-trusted and must be separate from peer cwd.
    There is no resolver for paths, URIs, HTTP or peer-supplied references.
    A store is an explicit author capability, not a confinement mechanism.
    """

    root: str
    store_id: str

    def __post_init__(self):
        _label(self.store_id)
        _check(type(self.root) is str and Path(self.root).is_absolute(), "invalid_store")
        _check(Path(self.root).resolve() == Path(self.root), "invalid_store")

    def declaration(self):
        return dict(id=self.store_id, workspace_sha256=_sha(os.fsencode(self.root)))

    def _path(self, name):
        from ._store import _protected

        root = Path(self.root)
        try:
            _protected(root, directory=True)
        except Exception:
            raise ContentError("store_unavailable") from None
        _check(root.resolve() == root, "invalid_store")
        return root / name

    @staticmethod
    def _read_exact(path, size, *, metadata_only=False):
        from ._store import _protected

        try:
            meta = _protected(path)
            _check(meta.st_size == size, "stale_pin")
            if metadata_only:
                return
            with open(
                path, "rb", opener=lambda p, flags: os.open(p, flags | os.O_NOFOLLOW)
            ) as stream:
                _check(os.path.samestat(meta, os.fstat(stream.fileno())), "stale_pin")
                body = stream.read(size + 1)
            _check(len(body) == size, "stale_pin")
            return body
        except ContentError:
            raise
        except Exception:
            raise ContentError("missing_pin") from None

    def _publish(self, name, data):
        target = self._path(name)
        if not target.exists():
            with NamedTemporaryFile(dir=self.root) as tmp:
                tmp.write(data)
                tmp.flush()
                os.fsync(tmp.fileno())
                try:
                    os.link(tmp.name, target)
                except FileExistsError:
                    pass
            fd = os.open(self.root, os.O_RDONLY | os.O_DIRECTORY)
            try:
                os.fsync(fd)
            finally:
                os.close(fd)
        _check(self._read_exact(target, len(data)) == data, "stale_pin")

    def put(
        self,
        data,
        *,
        producer,
        occurrence,
        recipient,
        role="input",
        kind="resource",
        mime_type="application/octet-stream",
        uri=None,
    ):
        _check(type(data) is bytes, "invalid_content")
        key = _sha(data)
        if kind in ("resource", "resource_link") and uri is None:
            uri = "urn:sha256:" + key
        ref = ArtifactRef(
            self.store_id,
            key,
            len(data),
            kind,
            mime_type,
            producer,
            occurrence,
            recipient,
            role,
            uri,
        )
        self._publish("body-" + key, data)
        self._publish("pin-" + ref.identity, ordered_bytes(ref.declaration()))
        return ref

    def _verify(self, ref, *, recipient, role, limit):
        _check(
            type(ref) is ArtifactRef
            and ref.store == self.store_id
            and ref.recipient == recipient
            and ref.role == role,
            "wrong_recipient",
        )
        _check(type(limit) is int and ref.size <= limit, "decoded_limit")
        proof = ordered_bytes(ref.declaration())
        _check(
            self._read_exact(self._path("pin-" + ref.identity), len(proof)) == proof, "stale_pin"
        )
        path = self._path("body-" + ref.sha256)
        self._read_exact(path, ref.size, metadata_only=True)
        return path

    def read(self, ref, *, recipient, role, limit):
        path = self._verify(ref, recipient=recipient, role=role, limit=limit)
        data = self._read_exact(path, ref.size)
        _check(_sha(data) == ref.sha256, "stale_pin")
        return data


@dataclass(frozen=True, slots=True)
class Communication:
    """Prospective local v1 choices. No peer declaration can widen them."""

    wire: WireOptions = field(default_factory=WireOptions)
    result: str = "aggregate"
    blocks: bool = False
    strict_attribution: bool = False
    inputs: tuple[str, ...] = ("text",)
    outputs: tuple[str, ...] = ("text",)
    mime_types: tuple[str, ...] = _MIME
    stores: tuple[ArtifactStore, ...] = ()
    producers: tuple[str, ...] = ()
    roles: tuple[str, ...] = ("input",)
    max_blocks: int = 4096
    max_block_bytes: int = 1_000_000
    max_decoded_bytes: int = 4_000_000
    max_encoded_bytes: int = 6_000_000
    max_wire_bytes: int = 8_000_000
    max_ids: int = 1024
    max_id_bytes: int = 256
    max_characters: int = 1_000_000

    def __post_init__(self):
        _check(
            type(self.wire) is WireOptions
            and type(self.blocks) is bool
            and type(self.strict_attribution) is bool
            and self.result in ("aggregate", "single_message", "final_message"),
            "invalid_contract",
        )
        for k in _LIMITS:
            _check(type(getattr(self, k)) is int and getattr(self, k) > 0, "invalid_limit")
        for name in ("inputs", "outputs", "producers", "roles", "mime_types"):
            value = getattr(self, name)
            _check(
                type(value) is tuple
                and all(type(s) is str and _label(s) for s in value)
                and len(set(value)) == len(value),
                "invalid_contract",
            )
        _check(
            self.inputs
            and self.outputs
            and set(self.inputs + self.outputs).issubset(_TYPES)
            and (self.blocks or self.outputs == ("text",)),
            "invalid_contract",
        )
        for mime in self.mime_types:
            _mime("", mime)
        _check(
            type(self.stores) is tuple
            and all(type(s) is ArtifactStore for s in self.stores)
            and len({s.store_id for s in self.stores}) == len(self.stores)
            and (not self.stores or self.roles and self.producers),
            "invalid_store",
        )

    def __deepcopy__(self, memo):
        return self

    def declaration(self):
        return dict(
            version="rw165.communication/1",
            result=self.result,
            blocks=self.blocks,
            strict_attribution=self.strict_attribution,
            wire=self.wire.declaration(),
            inputs=list(self.inputs),
            outputs=list(self.outputs),
            mime_types=list(self.mime_types),
            producers=list(self.producers),
            roles=list(self.roles),
            stores=[s.declaration() for s in self.stores],
            **{k: getattr(self, k) for k in _LIMITS},
        )


def capture_prompt(prompt):
    """Detach a prospectively authored packet for runtime capture and approval."""
    if type(prompt) is str:
        return prompt
    _check(type(prompt) is Packet, "invalid_packet")
    return dict(
        version=_PACKET,
        parts=[v.wire() if type(v) is Block else {"pin": v.declaration()} for v in prompt.parts],
    )


def _parts(prompt):
    if type(prompt) is str:
        _check(prompt.strip(), "empty_prompt")
        return [dict(type="text", text=prompt)]
    if type(prompt) is Packet:
        prompt = capture_prompt(prompt)
    _check(
        type(prompt) is dict
        and set(prompt) == {"version", "parts"}
        and prompt["version"] == _PACKET
        and type(prompt["parts"]) is list
        and prompt["parts"],
        "invalid_packet",
    )
    return prompt["parts"]


def _link_record(ref):
    return dict(
        type="resource_link", uri=ref.uri, name=ref.sha256, mimeType=ref.mime_type, size=ref.size
    )


def _pin_record(ref):
    if ref.kind == "resource_link":
        # A verified pointer grants the label and URI. Its receipt commits
        # to the full backing value, but records only the bytes disclosed.
        row = _describe(_link_record(ref))[1]
        row.update(identity=ref.identity, pin=ref.declaration())
        return row
    # Compute the exact base64 size and the compact content envelope without
    # touching the file. Each occurrence costs the full amount, even on dedup.
    encoded = 4 * ((ref.size + 2) // 3)
    if ref.kind == "resource":
        shell = dict(type=ref.kind, resource=dict(uri=ref.uri, mimeType=ref.mime_type, blob=""))
    else:
        shell = dict(type=ref.kind, mimeType=ref.mime_type, data="")
    return dict(
        kind=ref.kind,
        mime=ref.mime_type,
        decoded=ref.size,
        encoded=encoded,
        wire=len(ordered_bytes(shell)) + encoded,
        characters=0,
        identity=ref.identity,
        pin=ref.declaration(),
    )


def _describe(block):
    """Validate the material union on raw fields, before model coercion.

    Metadata and annotations belong to separate opt-in observation channels,
    never to the delivered answer or its digest.
    """
    _check(type(block) is dict)
    kind = block.get("type")
    _check(type(kind) is str and kind in _TYPES, "unsupported_block")
    obj = {k: v for k, v in block.items() if k not in ("annotations", "_meta")}
    mime = None
    blob = None
    text = None
    if kind == "text":
        _check(obj.keys() == {"type", "text"})
        text = obj["text"]
        _check(type(text) is str)
    elif kind in ("image", "audio"):
        _check(
            obj.keys() == {"type", "data", "mimeType"}
            or kind == "image"
            and obj.keys() == {"type", "data", "mimeType", "uri"},
            "invalid_media",
        )
        if "uri" in obj:
            _uri(obj["uri"])
        mime = _mime(kind, obj["mimeType"])
        blob = obj["data"]
        _check(type(blob) is str and blob, "invalid_media")
    elif kind == "resource_link":
        _check(
            {"type", "uri", "name"}
            <= obj.keys()
            <= {"type", "uri", "name", "mimeType", "size", "description", "title"},
            "invalid_link",
        )
        _uri(obj["uri"])
        _label(obj["name"])
        for label in ("description", "title"):
            if label in obj:
                _label(obj[label])
        if "size" in obj:
            _check(type(obj["size"]) is int and 0 <= obj["size"] < 2**63, "invalid_link")
        if "mimeType" in obj:
            mime = _mime(kind, obj["mimeType"])
    else:
        _check(
            obj.keys() == {"type", "resource"} and type(obj["resource"]) is dict, "invalid_resource"
        )
        res = obj["resource"] = {k: v for k, v in obj["resource"].items() if k != "_meta"}
        _check(
            set(res) in ({"uri", "mimeType", "text"}, {"uri", "mimeType", "blob"}),
            "invalid_resource",
        )
        _uri(res["uri"])
        mime = _mime(kind, res["mimeType"])
        if "text" in res:
            text = res["text"]
            _check(type(text) is str, "invalid_resource")
        else:
            blob = res["blob"]
            _check(type(blob) is str, "invalid_resource")

    wire = ordered_bytes(obj)
    if blob is not None:
        decoded = _b64_size(blob)
        encoded = len(blob)
    elif text is not None:
        encoded = decoded = _byte_count(text)
    else:
        encoded = decoded = len(wire)
    return (
        obj,
        dict(
            kind=kind,
            mime=mime,
            decoded=decoded,
            encoded=encoded,
            wire=len(wire),
            characters=len(text or ""),
            identity=_sha(wire),
            pin=None,
        ),
        blob,
    )


def prompt_manifest(prompt):
    """Exact, ordered content declaration with no raw prompt or retrieved bytes."""
    rows = []
    for entry in _parts(prompt):
        if type(entry) is dict and set(entry) == {"pin"}:
            rows.append(_pin_record(ArtifactRef.restore(entry["pin"])))
        else:
            rows.append(_describe(entry)[1])
    return dict(
        version=_PACKET,
        parts=rows,
        ordered_sha256=digest(rows),
        decoded_bytes=sum(r["decoded"] for r in rows),
        encoded_bytes=sum(r["encoded"] for r in rows),
        wire_bytes=sum(r["wire"] for r in rows) + len(rows) + 1,
        characters=sum(r["characters"] for r in rows),
    )


def _totals(contract, count, encoded, decoded, wire, characters):
    for actual, name, reason in (
        (count, "max_blocks", "block_limit"),
        (decoded, "max_decoded_bytes", "decoded_limit"),
        (encoded, "max_encoded_bytes", "encoded_limit"),
        (wire, "max_wire_bytes", "wire_limit"),
        (characters, "max_characters", "character_limit"),
    ):
        _check(type(actual) is int and 0 <= actual <= contract[name], reason)


def _admit(row, config, direction):
    _check(row["kind"] in config[direction], "unlisted_block")
    if row["mime"] is not None:
        _check(row["mime"] in config["mime_types"], "media_denied")
    _check(row["decoded"] <= config["max_block_bytes"], "block_size")


def _audit_contract(config):
    """Reject fabricated shape changes and bool-as-count coercion in a detached contract."""
    fields = {
        "version",
        "result",
        "blocks",
        "strict_attribution",
        "wire",
        "inputs",
        "outputs",
        "mime_types",
        "producers",
        "roles",
        "stores",
        *_LIMITS,
    }
    _check(
        type(config) is dict
        and config.keys() == fields
        and config["version"] == "rw165.communication/1"
        and config["result"] in ("aggregate", "single_message", "final_message")
        and type(config["blocks"]) is bool
        and type(config["strict_attribution"]) is bool
        and type(config["wire"]) is dict
        and type(config["wire"].get("allowed")) is list
        and all(type(config[k]) is int and config[k] > 0 for k in _LIMITS),
        "invalid_contract",
    )
    for field in ("inputs", "outputs", "mime_types", "producers", "roles"):
        names = config[field]
        _check(
            type(names) is list
            and all(type(k) is str and _label(k) for k in names)
            and len(set(names)) == len(names),
            "invalid_contract",
        )
    for mime in config["mime_types"]:
        _mime("", mime)
    _check(
        config["inputs"]
        and config["outputs"]
        and set(config["inputs"] + config["outputs"]).issubset(_TYPES)
        and (config["blocks"] or config["outputs"] == ["text"]),
        "invalid_contract",
    )
    stores = config["stores"]
    _check(
        type(stores) is list
        and all(
            type(s) is dict
            and set(s) == {"id", "workspace_sha256"}
            and _label(s["id"])
            and _hex(s["workspace_sha256"])
            for s in stores
        )
        and len({s["id"] for s in stores}) == len(stores)
        and (not stores or config["producers"] and config["roles"]),
        "invalid_store",
    )


def audit_prompt(manifest, declaration, binding):
    """Replay exact budget, type, role and lineage checks without opening files."""
    _audit_contract(declaration)
    _check(
        type(manifest) is dict
        and set(manifest)
        == {
            "version",
            "parts",
            "ordered_sha256",
            "decoded_bytes",
            "encoded_bytes",
            "wire_bytes",
            "characters",
        }
        and manifest["version"] == _PACKET,
        "invalid_manifest",
    )
    parts = manifest["parts"]
    _check(type(parts) is list and 0 < len(parts) <= declaration["max_blocks"], "block_limit")
    _check(manifest["ordered_sha256"] == digest(parts), "changed_manifest")
    _totals(
        declaration,
        len(parts),
        manifest["encoded_bytes"],
        manifest["decoded_bytes"],
        manifest["wire_bytes"],
        manifest["characters"],
    )
    supplied = 0
    for row in parts:
        _check(
            type(row) is dict
            and set(row)
            == {"kind", "mime", "decoded", "encoded", "wire", "characters", "identity", "pin"}
            and row["kind"] in _TYPES
            and _hex(row["identity"]),
            "invalid_manifest",
        )
        _check(
            all(
                type(row[key]) is int and row[key] >= 0
                for key in ("encoded", "decoded", "wire", "characters")
            )
            and row["wire"] >= row["encoded"] >= row["decoded"] >= row["characters"],
            "invalid_manifest",
        )
        _admit(row, declaration, "inputs")
        kind = row["kind"]
        if kind in _FEATURES:
            _check(_FEATURES[kind] in declaration["wire"]["allowed"], "feature_not_allowed")
        if kind in ("image", "audio", "resource"):
            _mime(kind, row["mime"])
        if kind in ("image", "audio"):
            _check(
                row["decoded"]
                and row["encoded"] == 4 * ((row["decoded"] + 2) // 3)
                and row["characters"] == 0,
                "invalid_manifest",
            )
        if kind == "text":
            _check(
                row["mime"] is None
                and row["decoded"] == row["encoded"]
                and row["decoded"] <= 4 * row["characters"],
                "invalid_manifest",
            )
        if kind == "resource_link":
            _check(
                row["characters"] == 0 and row["wire"] == row["decoded"] == row["encoded"],
                "invalid_manifest",
            )
        if kind == "resource":
            _check(
                (row["decoded"] == row["encoded"] and row["decoded"] <= 4 * row["characters"])
                or (row["characters"] == 0 and row["encoded"] == 4 * ((row["decoded"] + 2) // 3)),
                "invalid_manifest",
            )
        if row["pin"] is not None:
            ref = ArtifactRef.restore(row["pin"])
            _check(ref.recipient == binding and ref.role in declaration["roles"], "wrong_recipient")
            _check(ref.producer in declaration["producers"], "producer_denied")
            _check(any(s["id"] == ref.store for s in declaration["stores"]), "store_denied")
            _check(row == _pin_record(ref), "bad_pin")
            _check(ref.size <= declaration["max_block_bytes"], "block_size")
            supplied += ref.size
    # Verification of link targets consumes a local read allowance even
    # though the peer receives only the pointer.
    _check(supplied <= declaration["max_decoded_bytes"], "decoded_limit")
    for aggregate, component in (
        ("encoded_bytes", "encoded"),
        ("decoded_bytes", "decoded"),
        ("wire_bytes", "wire"),
        ("characters", "characters"),
    ):
        overhead = len(parts) + 1 if component == "wire" else 0
        _check(
            manifest[aggregate] == sum(p[component] for p in parts) + overhead, "invalid_manifest"
        )
    return True


def _store(config, ref):
    return next(s for s in config.stores if s.store_id == ref.store)


def check_prompt(prompt, config, binding, *, recipient_limit=None):
    """Admit the whole vector before decoding any binary or reading any pin."""
    if config is None:
        _check(type(prompt) is str, "invalid_contract")
        return prompt_manifest(prompt)
    _check(type(config) is Communication, "invalid_contract")
    parts = _parts(prompt)
    _check(len(parts) <= config.max_blocks, "block_limit")
    manifest = prompt_manifest(prompt)
    audit_prompt(manifest, config.declaration(), binding)
    if recipient_limit is not None:
        _check(
            type(recipient_limit) is int and manifest["decoded_bytes"] <= recipient_limit,
            "recipient_limit",
        )
    _check(
        manifest["wire_bytes"] <= min(config.wire.frame_bytes, config.wire.turn_bytes), "wire_limit"
    )
    for item in manifest["parts"]:
        if item["pin"] is not None:
            ref = ArtifactRef.restore(item["pin"])
            _store(config, ref)._verify(
                ref, recipient=binding, role=ref.role, limit=config.max_block_bytes
            )
    return manifest


def required_features(prompt, config, binding):
    rows = check_prompt(prompt, config, binding)["parts"]
    return tuple(dict.fromkeys(_FEATURES[v["kind"]] for v in rows if v["kind"] in _FEATURES))


def prepare_prompt(prompt, config, binding):
    """Materialize only after negotiation. Never use a peer URI as a locator."""
    manifest = check_prompt(prompt, config, binding)
    delivered = []
    for entry, item in zip(_parts(prompt), manifest["parts"], strict=True):
        if item["pin"] is not None:
            ref = ArtifactRef.restore(item["pin"])
            body = _store(config, ref).read(
                ref, recipient=binding, role=ref.role, limit=config.max_block_bytes
            )
            obj = (
                _link_record(ref)
                if ref.kind == "resource_link"
                else Block(ref.kind, body, ref.mime_type, ref.uri).wire()
            )
        else:
            obj, rec, encoded = _describe(entry)
            _check(rec == item, "changed_manifest")
            if encoded is not None:
                _decode(encoded, rec["decoded"])
        delivered.append(obj)
    _check(len(ordered_bytes(delivered)) == manifest["wire_bytes"], "changed_manifest")
    return delivered


class Selector:
    """One ingress reduction, selected prospectively and sealed at the response."""

    def __init__(self, config, previous_ids=None, binding="", operation_id=""):
        self.config = config or Communication()
        self.contract = self.config.declaration()
        self.binding = binding
        self.operation_id = operation_id
        self.previous = frozenset(previous_ids or ())
        self.ids = set()
        self.parts = []
        self.current = None
        self.messages = self.count = self.characters = 0
        self.encoded = self.decoded = self.wire = 0
        self.kinds = Counter()
        self.material = sha256()
        self.error = None
        self.answer = None
        self.sealed = False

    def accept(self, block, message_id=None):
        if self.error:
            raise ContentError(self.error)
        try:
            _check(not self.sealed, "late_material")
            self._append(block, message_id)
        except ContentError as exc:
            self.error = exc.code
            self.parts.clear()
            raise
        except (ValueError, KeyError, TypeError, RecursionError):
            self.error = "invalid_content"
            self.parts.clear()
            raise ContentError(self.error) from None

    def _append(self, block, message_id):
        cfg = self.config
        _check(self.count < cfg.max_blocks, "block_limit")
        strict = cfg.result != "aggregate"
        _check(not strict or message_id is not None, "missing_message_id")
        if message_id is not None:
            _label(message_id, cfg.max_id_bytes)
            _check(message_id not in self.previous, "replayed_message_id")
        if not self.count or message_id != self.current:
            if strict:
                _check(message_id not in self.ids, "interleaved_message_id")
                _check(not self.messages or cfg.result == "final_message", "multiple_messages")
                self.parts.clear()
            self.messages += 1
            self.current = message_id
        if message_id is not None:
            self.ids.add(message_id)
            _check(len(self.previous) + len(self.ids) <= cfg.max_ids, "message_limit")
        obj, row, binary = _describe(block)
        _admit(row, self.contract, "outputs")
        n = self.count + 1
        encoded = self.encoded + row["encoded"]
        decoded = self.decoded + row["decoded"]
        wire = self.wire + row["wire"] + (2 if self.count == 0 else 1)
        characters = self.characters + row["characters"]
        _totals(self.contract, n, encoded, decoded, wire, characters)
        if binary is not None:
            _decode(binary, row["decoded"])
        self.count, self.encoded, self.decoded, self.wire, self.characters = (
            n,
            encoded,
            decoded,
            wire,
            characters,
        )
        self.kinds[row["kind"]] += 1
        self.material.update(ordered_bytes([n, message_id, row["identity"]]))
        self.parts.append(obj if cfg.blocks else obj["text"])

    def finish(self):
        _check(not self.error, self.error or "invalid_content")
        if not self.sealed:
            self.sealed = True
            if not self.parts:
                self.error = "missing_answer"
                raise ContentError(self.error)
            if self.config.blocks:
                if self.config.result != "aggregate" and not any(
                    p["type"] != "text" or p["text"].strip() for p in self.parts
                ):
                    self.error = "empty_message"
                    raise ContentError(self.error)
                self.answer = ordered_bytes({"blocks": self.parts}).decode()
            else:
                self.answer = "".join(self.parts)
                if self.config.result != "aggregate" and not self.answer.strip():
                    self.error = "empty_message"
                    raise ContentError(self.error)
        return self.answer

    def summary(self):
        good = self.sealed and self.error is None and self.answer is not None
        return dict(
            result=self.config.result,
            blocks=self.config.blocks,
            complete=good,
            reason=self.error,
            messages=self.messages,
            identities=len(self.ids),
            selected_id=(self.current if self.config.result != "aggregate" else None),
            seen_blocks=self.count,
            selected_blocks=len(self.parts) if good else 0,
            kinds=dict(self.kinds),
            characters=self.characters,
            encoded_bytes=self.encoded,
            decoded_bytes=self.decoded,
            wire_bytes=self.wire,
            material_sha256=self.material.hexdigest() if good else None,
            selected_sha256=_sha(self.answer.encode()) if good else None,
        )


def audit_selection(selected, declaration):
    """Validate the count, bounds and selection grammar of a successful receipt."""
    _audit_contract(declaration)
    _check(
        type(selected) is dict
        and selected.keys()
        == {
            "complete",
            "reason",
            "blocks",
            "result",
            "messages",
            "identities",
            "selected_id",
            "seen_blocks",
            "selected_blocks",
            "kinds",
            "characters",
            "encoded_bytes",
            "decoded_bytes",
            "wire_bytes",
            "material_sha256",
            "selected_sha256",
        },
        "invalid_selection",
    )
    _check(
        selected["complete"] is True
        and selected["reason"] is None
        and selected["blocks"] is declaration["blocks"]
        and selected["result"] == declaration["result"]
        and _hex(selected["material_sha256"])
        and _hex(selected["selected_sha256"]),
        "invalid_selection",
    )
    n = selected["seen_blocks"]
    _totals(
        declaration,
        n,
        selected["encoded_bytes"],
        selected["decoded_bytes"],
        selected["wire_bytes"],
        selected["characters"],
    )
    for label in ("messages", "identities", "selected_blocks"):
        _check(type(selected[label]) is int, "invalid_selection")
    kinds = selected["kinds"]
    _check(
        type(kinds) is dict
        and kinds.keys() <= set(declaration["outputs"])
        and all(type(x) is int and x > 0 for x in kinds.values())
        and sum(kinds.values()) == n
        and 0 < selected["messages"] <= n
        and 0 <= selected["identities"] <= min(selected["messages"], declaration["max_ids"])
        and 0 < selected["selected_blocks"] <= n
        and selected["wire_bytes"]
        >= selected["encoded_bytes"]
        >= selected["decoded_bytes"]
        >= selected["characters"]
        and selected["decoded_bytes"] <= n * declaration["max_block_bytes"],
        "invalid_selection",
    )
    if selected["result"] == "aggregate":
        _check(
            selected["selected_id"] is None and n == selected["selected_blocks"],
            "invalid_selection",
        )
    else:
        _label(selected["selected_id"], declaration["max_id_bytes"])
        _check(
            selected["identities"] == selected["messages"]
            and (selected["result"] == "final_message" or selected["messages"] == 1)
            and (
                n == selected["selected_blocks"]
                if selected["messages"] == 1
                else n - selected["selected_blocks"] >= selected["messages"] - 1
            ),
            "invalid_selection",
        )
    return True

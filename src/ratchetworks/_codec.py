"""Private ordered representation codec.

Only built-in JSON types and explicitly declared, recursively supported types
are accepted. Model restoration uses the supplied producer type and its public
model_construct API; no database-selected imports, arbitrary validators,
custom serializers, private attributes or application callbacks are run.
"""
from datetime import date, datetime, time, timezone
from decimal import Decimal
from enum import Enum
import hashlib
import json
import math
import re
import sys
import types
from typing import Any, Annotated, Literal, Union, get_args, get_origin

from pydantic import BaseModel
from .contracts import canonical


class CodecError(ValueError):
    """Value or type is outside the supported durable representation."""


def ordered_bytes(value):
    try:
        canonical(value)  # narrow domain check; never use sorted bytes as storage
        return json.dumps(value, ensure_ascii=False, allow_nan=False,
                          separators=(",", ":")).encode("utf-8")
    except (ValueError, TypeError, UnicodeError, RecursionError) as exc:
        raise CodecError("unsupported ordered JSON representation") from exc


_SURROGATE = re.compile(r"[\ud800-\udfff]")


def _decoded_domain(value):
    """Check the domain of *stdlib JSON decoder output*, without serializing it.

    This is not a validator for arbitrary Python values. The decoder produces
    exact builtins, unique string keys (via the pairs hook) and acyclic trees.
    Preserve legacy recursion behavior by sending deep or stack-constrained
    inputs through the original ordered encoder at the same caller boundary.
    """
    if sys.getrecursionlimit() <= 192:
        return False
    try:
        sys._getframe(sys.getrecursionlimit() - 160)
    except ValueError:
        pass
    else:
        return False
    # A bounded iterator stack avoids copying a wide container's children.
    stack = [iter((value,))]
    while stack:
        try:
            item = next(stack[-1])
        except StopIteration:
            stack.pop()
            continue
        if len(stack) > 33:
            return False
        kind = type(item)
        if kind is str:
            if not item.isascii() and _SURROGATE.search(item):
                raise CodecError("invalid Unicode scalar")
        elif kind is float:
            if not math.isfinite(item):
                raise CodecError("non-finite JSON number")
        elif kind is dict:
            for key in item:
                if not key.isascii() and _SURROGATE.search(key):
                    raise CodecError("invalid Unicode key")
            stack.append(iter(item.values()))
        elif kind is list:
            stack.append(iter(item))
        elif kind not in (int, bool, type(None)):
            # Do not extend the legacy domain even if the decoder changes.
            return False
    return True


def read_bytes(data):
    def pairs(items):
        out = {}
        for key, value in items:
            if key in out:
                raise CodecError("duplicate JSON key")
            out[key] = value
        return out
    try:
        value = json.loads(data, object_pairs_hook=pairs)
        if not _decoded_domain(value):
            ordered_bytes(value)
        return value
    except (ValueError, TypeError, UnicodeError, RecursionError) as exc:
        raise CodecError("invalid ordered JSON representation") from exc


def _name(schema):
    return f"{schema.__module__}.{schema.__qualname__}"


def _base(schema):
    if get_origin(schema) is Annotated:
        # Annotation constraints belong to live validation. The declared
        # implementation revision also pins these; never invoke a metadata hook
        # during decode. Unknown annotation metadata is outside this codec.
        args = get_args(schema)
        for item in args[1:]:
            if type(item).__module__ not in {"annotated_types", "pydantic.types"}:
                raise CodecError("unsupported annotation metadata")
        return _base(args[0])
    return schema


def _model(schema):
    if not isinstance(schema, type) or not issubclass(schema, BaseModel):
        return False
    decorators = schema.__pydantic_decorators__
    if (any(getattr(decorators, name, {}) for name in (
            "validators", "field_validators", "root_validators", "field_serializers",
            "model_serializers", "model_validators", "computed_fields"))
            or schema.__private_attributes__ or schema.model_config.get("extra") == "allow"
            or schema.__pydantic_root_model__
            or schema.model_post_init is not BaseModel.model_post_init
            or schema.model_construct.__func__ is not BaseModel.model_construct.__func__
            or schema.__new__ is not BaseModel.__new__
            or any(f.alias is not None or f.validation_alias is not None
                   or f.serialization_alias is not None for f in schema.model_fields.values())):
        raise CodecError("model has unsupported durable hooks or state")
    for cls in schema.__mro__:
        if cls is BaseModel:
            break
        if any(name in cls.__dict__ for name in ("__get_pydantic_core_schema__",
                                               "__get_pydantic_json_schema__",
                                               "__getattribute__", "__getattr__", "__setattr__")):
            raise CodecError("custom model representation hook")
    return True


def schema_shape(schema, active=None):
    if active is None:
        active = set()
    schema = _base(schema)
    if schema is None or schema is Any:
        return ["json"]
    if schema in (type(None), bool, int, float, str, Decimal, date, datetime, time):
        return [_name(schema)]
    origin, args = get_origin(schema), get_args(schema)
    if origin in (Union, types.UnionType):
        return ["union", *[schema_shape(a, active) for a in args]]
    if origin is Literal:
        return ["literal", read_bytes(ordered_bytes(list(args)))]
    if schema in (list, dict):
        return ["json", _name(schema)]
    if origin is list and len(args) == 1:
        return ["list", schema_shape(args[0], active)]
    if origin is dict and len(args) == 2 and args[0] is str:
        return ["dict", schema_shape(args[1], active)]
    if origin is tuple and args:
        if args[-1] is Ellipsis and len(args) == 2:
            return ["tuple-var", schema_shape(args[0], active)]
        return ["tuple", *[schema_shape(a, active) for a in args]]
    if isinstance(schema, type) and issubclass(schema, Enum):
        return ["enum", _name(schema), [[k, read_bytes(ordered_bytes(v.value))]
                                      for k, v in schema.__members__.items()]]
    if _model(schema):
        if schema in active:
            raise CodecError("recursive models are not in the durable subset")
        active.add(schema)
        try:
            return ["model", _name(schema), [[name, schema_shape(field.annotation, active),
                     field.is_required()] for name, field in schema.model_fields.items()]]
        finally:
            active.remove(schema)
    raise CodecError("unsupported durable type declaration")


def _exact_literal(a, b):
    return type(a) is type(b) and ordered_bytes(a) == ordered_bytes(b)


def _encode(schema, value, active):
    schema = _base(schema)
    origin, args = get_origin(schema), get_args(schema)
    if schema is None or schema is Any or schema in (list, dict):
        if schema in (list, dict) and type(value) is not schema:
            raise CodecError("plain container type differs")
        return read_bytes(ordered_bytes(value))
    if schema in (type(None), bool, int, float, str):
        if type(value) is not schema:
            raise CodecError("scalar type differs")
        return read_bytes(ordered_bytes(value))
    if origin is Literal:
        if not any(_exact_literal(value, a) for a in args):
            raise CodecError("literal differs")
        return read_bytes(ordered_bytes(value))
    if origin in (Union, types.UnionType):
        matches = []
        for index, sub in enumerate(args):
            try:
                matches.append([index, _encode(sub, value, active)])
            except CodecError:
                pass
        if len(matches) != 1:
            raise CodecError("ambiguous or unsupported union value")
        return matches[0]
    if schema is Decimal:
        if type(value) is not Decimal or not value.is_finite():
            raise CodecError("invalid decimal")
        return str(value)
    if schema in (date, datetime, time):
        if type(value) is not schema:
            raise CodecError("date/time type differs")
        if schema in (datetime, time):
            if value.tzinfo is not None and type(value.tzinfo) is not timezone:
                raise CodecError("only naive or fixed-offset date/time is supported")
            # Preserve fixed-offset zone names as well as offset/fold.
            return [value.isoformat(), value.fold,
                    None if value.tzinfo is None else value.tzname()]
        return value.isoformat()
    if isinstance(schema, type) and issubclass(schema, Enum):
        if type(value) is not schema or schema.__members__.get(value.name) is not value:
            raise CodecError("enum type differs")
        return value.name
    if id(value) in active:
        raise CodecError("cyclic typed value")
    active.add(id(value))
    try:
        if origin is list and type(value) is list:
            return [_encode(args[0], v, active) for v in value]
        if origin is dict and type(value) is dict and all(type(k) is str for k in value):
            return {k: _encode(args[1], v, active) for k, v in value.items()}
        if origin is tuple and type(value) is tuple:
            slots = [args[0]] * len(value) if args[-1] is Ellipsis else args
            if len(slots) != len(value):
                raise CodecError("tuple length differs")
            return [_encode(s, v, active) for s, v in zip(slots, value)]
        if _model(schema) and type(value) is schema:
            fields = schema.model_fields
            if set(value.__dict__) != set(fields) or value.__pydantic_extra__ or value.__pydantic_private__:
                raise CodecError("unsupported model instance state")
            if not value.model_fields_set <= fields.keys():
                raise CodecError("unsupported model field state")
            # Declaration order isn't always instance dictionary order.
            return {"fields": [[k, _encode(fields[k].annotation, v, active)]
                               for k, v in value.__dict__.items()],
                    "set": sorted(value.model_fields_set)}
        raise CodecError("value differs from declared durable type")
    finally:
        active.remove(id(value))


def _decode(schema, data):
    schema = _base(schema)
    origin, args = get_origin(schema), get_args(schema)
    if schema is None or schema is Any or schema in (list, dict, type(None), bool, int, float, str) or origin is Literal:
        return data
    if origin in (Union, types.UnionType):
        if type(data) is not list or len(data) != 2 or type(data[0]) is not int or not 0 <= data[0] < len(args):
            raise CodecError("invalid union discriminator")
        return _decode(args[data[0]], data[1])
    if schema is Decimal:
        return Decimal(data)
    if schema is date:
        return date.fromisoformat(data)
    if schema in (datetime, time):
        value = schema.fromisoformat(data[0])
        if value.tzinfo is not None:
            offset = value.utcoffset()
            value = value.replace(tzinfo=timezone(offset, data[2]))
        return value.replace(fold=data[1])
    if isinstance(schema, type) and issubclass(schema, Enum):
        return schema.__members__[data]
    if origin is list:
        return [_decode(args[0], v) for v in data]
    if origin is dict:
        return {k: _decode(args[1], v) for k, v in data.items()}
    if origin is tuple:
        slots = [args[0]] * len(data) if args[-1] is Ellipsis else args
        if len(slots) != len(data):
            raise CodecError("tuple length differs")
        return tuple(_decode(s, v) for s, v in zip(slots, data))
    if _model(schema):
        fields = schema.model_fields
        items = data["fields"]
        if len(items) != len(fields) or {k for k, _ in items} != set(fields):
            raise CodecError("stored model field set differs")
        decoded = {k: _decode(fields[k].annotation, v) for k, v in items}
        value = schema.model_construct(_fields_set=set(data["set"]), **decoded)
        # model_construct uses declaration order; require exact instance order.
        if list(value.__dict__) != list(decoded):
            raise CodecError("model instance order not restorable")
        return value
    raise CodecError("unsupported stored representation")


def pack(schema, value):
    """Return protected envelope and faithfully detached live value."""
    shape = schema_shape(schema)
    try:
        data = _encode(schema, value, set())
        payload = ordered_bytes(data)
        envelope = {"format": 1, "schema": shape, "payload": data,
                    "sha256": hashlib.sha256(payload).hexdigest()}
        return envelope, unpack(schema, envelope)
    except CodecError:
        raise
    except Exception as exc:
        raise CodecError("value is not durably encodable") from exc


def unpack(schema, envelope):
    try:
        if envelope["format"] != 1 or envelope["schema"] != schema_shape(schema):
            raise CodecError("stored type/codec mismatch")
        data = envelope["payload"]
        payload = ordered_bytes(data)
        if hashlib.sha256(payload).hexdigest() != envelope["sha256"]:
            raise CodecError("stored payload checksum mismatch")
        value = _decode(schema, read_bytes(payload))
        if ordered_bytes(_encode(schema, value, set())) != payload:
            raise CodecError("value cannot round-trip exactly")
        return value
    except CodecError:
        raise
    except Exception as exc:
        raise CodecError("invalid durable value") from exc

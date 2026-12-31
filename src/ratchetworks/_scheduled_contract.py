"""Trusted, versioned scheduled declaration shared by live and cold paths.

Physical schema and ordinary logical format do not change. Never apply current
approval or occurrence semantics to a retired format-4 scheduled manifest.
Even the default supervision mode cannot make the old semantics compatible.
"""
from dataclasses import asdict
from hashlib import sha256
from ._codec import ordered_bytes

from .plan import ReferenceLimits, PlanError

ORDINARY_FORMAT = 3
SCHEDULED_FORMAT = 5
SCHEDULED_SEMANTICS = 2


# Format 4 is permanently retired. Never reuse the number.
SCOPED_ORDINARY = 6
SCOPED_SCHEDULED = 7
SCOPED_FORMATS = (SCOPED_ORDINARY, SCOPED_SCHEDULED)
PLAN_FORMATS = (SCHEDULED_FORMAT, SCOPED_SCHEDULED)
FORMATS = (ORDINARY_FORMAT, SCHEDULED_FORMAT, *SCOPED_FORMATS)


def format_for(scheduled, scoped=False):
    if scoped:
        return SCOPED_SCHEDULED if scheduled else SCOPED_ORDINARY
    return SCHEDULED_FORMAT if scheduled else ORDINARY_FORMAT


def declaration_contract(schedule, *, scoped=False):
    return {
        'semantics': 3 if scoped else SCHEDULED_SEMANTICS,
        **({'ordered_subject_version': 3} if scoped else {}),
        'limits': asdict(schedule.limits),
        'grant_supervision': schedule.grant_supervision,
        'allow_exact_history': schedule.allow_exact_history,
    }


def state_options(declaration):
    # This is read from the verified frozen manifest, not application data.
    if (type(declaration) is not dict or type(declaration.get('semantics')) is not int
            or declaration['semantics'] not in (SCHEDULED_SEMANTICS, 3)
            or (declaration['semantics'] == 3) != ('ordered_subject_version' in declaration)
            or declaration.get('ordered_subject_version', 3) != 3):
        raise PlanError('unsupported scheduled semantics')
    raw = declaration.get('limits')
    if type(raw) is not dict or set(raw) != set(ReferenceLimits.__dataclass_fields__):
        raise PlanError('invalid deployment reference limits')
    mode = declaration.get('grant_supervision')
    exact = declaration.get('allow_exact_history')
    if 'grant_supervision' not in declaration or mode not in (None, 'advisory', 'strict') or type(exact) is not bool:
        raise PlanError('invalid scheduled supervision or history contract')
    return dict(limits=ReferenceLimits(**raw), grant_supervision=mode, allow_exact_history=exact)


def bind_ordered_subject(content):
    if type(content) is not dict or 'ordered_commitment' in content:
        raise PlanError('invalid ordered subject')
    return {**content, 'ordered_commitment': sha256(ordered_bytes(content)).hexdigest()}


def verify_ordered_subject(subject):
    if type(subject) is not dict or not subject or tuple(subject)[-1] != 'ordered_commitment':
        raise PlanError('missing ordered subject commitment')
    unsigned = {key: value for key, value in subject.items() if key != 'ordered_commitment'}
    if bind_ordered_subject(unsigned)['ordered_commitment'] != subject['ordered_commitment']:
        raise PlanError('ordered subject commitment mismatch')


_NOT_JSON = object()


def _capture_json(shape, payload):
    """Recover the JSON-visible value of an already verified typed envelope.

    The durable codec preserves types which cannot occur in an approval's
    JSON subject. Keep the existing plain JSON presentation for types that
    can, without reconstructing arbitrary models or calling application code.
    """
    kind = shape[0]
    if kind in ('json', 'literal', 'builtins.NoneType', 'builtins.bool',
                'builtins.int', 'builtins.float', 'builtins.str'):
        return payload
    if kind == 'union':
        if (type(payload) is not list or len(payload) != 2
                or type(payload[0]) is not int or not 0 <= payload[0] < len(shape) - 1):
            raise PlanError('invalid approval capture union')
        return _capture_json(shape[payload[0] + 1], payload[1])
    if kind == 'list':
        if type(payload) is not list:
            raise PlanError('invalid approval capture list')
        values = [_capture_json(shape[1], item) for item in payload]
        return _NOT_JSON if any(item is _NOT_JSON for item in values) else values
    if kind == 'dict':
        if type(payload) is not dict:
            raise PlanError('invalid approval capture mapping')
        values = {key: _capture_json(shape[1], item) for key, item in payload.items()}
        return _NOT_JSON if any(item is _NOT_JSON for item in values.values()) else values
    return _NOT_JSON


def captured_approval_value(packed):
    """Exact approval presentation of a verified capture, for live and replay."""
    envelope = packed['envelope']
    value = _capture_json(envelope['schema'], envelope['payload'])
    return packed if value is _NOT_JSON else value

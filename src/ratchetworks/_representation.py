"""Private schema-3 logical roots and revision-visible projections.

Only designated root/capture fields interpret references. Application JSON is
opaque. The store must verify the physical records before reconstruction.
"""
from copy import deepcopy
from hashlib import sha256
import json
import math
from uuid import uuid4
from ._admission import Admission, Admitted, STREAMS
from ._scheduled_contract import ORDINARY_FORMAT, SCHEDULED_FORMAT, state_options, verify_ordered_subject, captured_approval_value
from ._policy_audit import semantic_family
from ._provenance import submission_key, validate_metadata
from ._scheduled_contract import FORMATS, SCOPED_FORMATS, PLAN_FORMATS, format_for
from ._progression import advance_origin, check_edge, matches_origin

FIELDS = tuple('format manifest definition run_id state node activation_id entered entry_status phase start deadline clock ledger original value value_id occurrences capture requirement approval_timeout request decision wait_expiry failure effect reconcile cleanup observed semantic event refusal evidence holds resources tombstones submissions terminal effective recovery_requested continue_requested terminate_requested requested_disposition callback_pending callback_released validation_conflict cancel_requested events values settlements receipts'.split())
HISTORY = {'occurrences': 'occurrence', 'submissions': 'submission', 'resources': 'resource_version', 'tombstones': 'tombstone', 'events': 'event', 'values': 'value', 'settlements': 'settlement', 'receipts': 'receipt'}
BODY_FIELDS = frozenset(('decision','failure','observed','refusal','evidence'))
ROOT_FIELDS = tuple(k for k in FIELDS if k not in HISTORY)
PHYSICAL_FIELDS = (*ROOT_FIELDS, '_inspection', '_unresolved')
PLAN_ROOT_FIELDS = (*ROOT_FIELDS, 'plan')
PLAN_PHYSICAL_FIELDS = (*PLAN_ROOT_FIELDS, '_inspection', '_unresolved')
REQUEST_FIELDS = ('request_id','operation_id','node','purpose','required_by','subject_digest','expires_at')


SCOPED_FIELDS = ('scope', 'authority', 'attempt')


def root_fields(lane, *, physical=False):
    fields = PLAN_ROOT_FIELDS if lane in PLAN_FORMATS else ROOT_FIELDS
    if lane in SCOPED_FORMATS:
        fields += SCOPED_FIELDS
    if physical:
        fields += ('_inspection', '_unresolved')
    return fields


def inspection_summary(data):
    req, terminal = data['request'], data['terminal']
    return {'request': None if req is None else {k: req[k] for k in REQUEST_FIELDS},
            'terminal': None if terminal is None else {
                'intent_outcome': terminal['outcome'], 'intent_reason': terminal.get('reason'),
                'published_outcome': terminal.get('published_outcome'),
                'published_reason': terminal.get('published_reason')}}


def ref(record):
    return {'ref': {'kind': record.kind, 'id': record.identity, 'ordinal': record.ordinal}}


def address(wrapper, kind):
    if type(wrapper) is not dict or tuple(wrapper) != ('ref',):
        raise ValueError('invalid reference wrapper')
    r = wrapper['ref']
    if (type(r) is not dict or tuple(r) != ('kind','id','ordinal') or r['kind'] != kind
            or type(r['id']) is not str or type(r['ordinal']) is not int or r['ordinal'] < 0):
        raise ValueError('invalid reference address')
    return r


def preparation_slots(node, prior, *, typed, mapped, gate, subject_callback):
    """One selection rule for preparation and trusted cold validation."""
    invocation = ["input", node] if typed or mapped else prior
    subject = (["input", node] if mapped or subject_callback else prior) if gate else None
    return invocation, subject


class Representation:
    def __init__(self, encode, decode):
        self.encode, self.decode = encode, decode
        self.index = Admission()
        self.definition = None
        self.first = None
        self.active = {}
        self.latest_resources = {}
        self.unresolved = set()
        self.terminal_output = None
        self.submission_results = {}
        self.semantic_record = None
        self._packed_bytes = {}
        self._occurrence_bodies = {}
        self._bindings = {}
        self._result_bindings = {}
        self._pending_resources = {}
        self._pending_unresolved = {}
        self._dispatch = {}
        self._pending_dispatch = {}
        self._submissions = {}
        self._pending_submissions = {}
        self._submission_ids = []
        self._pending_submission_ids = []

    def acknowledge(self, batch, *, revision, mutation_id):
        self.index.acknowledge(batch, revision=revision, mutation_id=mutation_id)
        self.latest_resources.update(self._pending_resources)
        for incarnation, unresolved in self._pending_unresolved.items():
            if unresolved:
                self.unresolved.add(incarnation)
            else:
                self.unresolved.discard(incarnation)
        self._pending_resources.clear()
        self._pending_unresolved.clear()
        self._dispatch.update(self._pending_dispatch)
        self._pending_dispatch.clear()
        for operation, identities in self._pending_submissions.items():
            self._submissions.setdefault(operation, []).extend(identities)
        self._pending_submissions.clear()
        self._submission_ids.extend(self._pending_submission_ids)
        self._pending_submission_ids.clear()

    def unresolved_ids(self):
        # Only currently unresolved obligations are materialized. A pending
        # resource version may resolve or reinstate an obligation.
        if self.index.sealed:
            return set(self.unresolved)
        return (self.unresolved - self._pending_unresolved.keys()) | {
            k for k, unresolved in self._pending_unresolved.items() if unresolved}

    def has_unresolved(self):
        return bool(self.unresolved_ids())

    def has_dispatched(self, operation):
        return operation in self._dispatch or operation in self._pending_dispatch

    def submission_ids(self, operation=None, *, all_operations=False):
        if all_operations:
            return tuple(self._submission_ids) if self.index.sealed else (*self._submission_ids, *self._pending_submission_ids)
        return (*self._submissions.get(operation, ()), *self._pending_submissions.get(operation, ()))

    def submission_record(self, identity):
        row = self.index.lookup('submission', submission_key(identity), staged=True)
        if row is None:
            return None
        # A closed, bounded projection: only the submission and its one
        # designated immutable result body can participate in this read.
        p = Projection(self.decode)
        p.rows[(row.kind, row.identity)] = row
        value = self.decode(row.payload)
        if value["body"]["id"] != identity:
            raise ValueError("conflicting submission address")
        wrapper = value['body']['result']
        if wrapper != {'inline': None}:
            a = address(wrapper, 'body')
            body = self.index.lookup('body', a['id'], staged=True)
            if body is None:
                raise ValueError('missing submission result body')
            p.rows[('body', body.identity)] = body
        return p.expand_submission(row)

    def admit(self, kind, identity, value):
        row = self.index.admit(kind, identity, self.encode(value))
        if kind == 'event' and value.get('kind') == 'operation.dispatched':
            operation = value['operation_id']
            if self.has_dispatched(operation):
                raise ValueError('duplicate dispatch fact')
            self._pending_dispatch[operation] = row
        return row

    def occurrence(self, identity, value, *, source=None, operation_id=None, capture_id=None, semantic=False):
        # Only the coordinator-designated admitted result may be reused.
        physical = {'inline': value}
        packed_bytes = self.encode(value)
        if source is not None:
            candidate = self.submission_results.get(source)
            if candidate is None:
                raise ValueError('missing occurrence result source')
            body = self.decode(candidate.payload)
            if body['operation_id'] != operation_id or body['capture_id'] != capture_id:
                raise ValueError('occurrence result scope mismatch')
            shared = self._packed_bytes[('body', candidate.identity)]
            if packed_bytes != shared:
                raise ValueError('occurrence result bytes mismatch')
            packed_bytes = shared
            physical = ref(candidate)
        elif semantic and self.semantic_record is not None:
            body = self.decode(self.semantic_record.payload)
            if (body['operation_id'] != operation_id or body['capture_id'] != capture_id
                    or packed_bytes != self._packed_bytes[('body', self.semantic_record.identity)]):
                raise ValueError('semantic occurrence binding mismatch')
            packed_bytes = self._packed_bytes[('body', self.semantic_record.identity)]
            physical = ref(self.semantic_record)
        if semantic and 'ref' not in physical:
            raise ValueError('raw occurrence lacks designated semantic body')
        row = self.admit('occurrence', identity, physical)
        self._packed_bytes[('occurrence', identity)] = packed_bytes
        if 'ref' in physical:
            self._occurrence_bodies[identity] = physical['ref']['id']
        if self.first is None:
            self.first = row
        return row

    def submission(self, identity, value):
        physical = dict(value)
        body = dict(value['body'])
        result = body['result']
        if result is None:
            body['result'] = {'inline': None}
        else:
            record = self.admit('body', uuid4().hex, {
                'role': 'submission.result', 'submission_id': identity,
                'operation_id': body['operation_id'], 'capture_id': body['capture_id'],
                'value': result})
            self.submission_results[identity] = record
            self._packed_bytes[('body', record.identity)] = self.encode(result)
            body['result'] = ref(record)
        physical['body'] = body
        row = self.admit('submission', submission_key(identity), physical)
        self._pending_submissions.setdefault(body['operation_id'], []).append(identity)
        self._pending_submission_ids.append(identity)
        return row

    def _occurrence_bytes(self, row):
        # The exact canonical bytes were retained at admission or verified
        # cold acquisition. No re-encoding of a known historical occurrence.
        return self._packed_bytes[('occurrence', row.identity)]

    def occurrence_delivery(self, identity):
        # Only acknowledged records can be delivered. Looking up this
        # descriptor neither decodes the value nor reads its database BLOB.
        row = self.index.lookup('occurrence', identity)
        if row is None:
            raise ValueError('unknown committed occurrence')
        packed = self._occurrence_bytes(row)
        body_id = self._occurrence_bodies.get(identity)
        if body_id is None:
            return packed, (row,)
        body = self.index.lookup('body', body_id)
        if body is None:
            raise ValueError('missing committed occurrence body')
        return packed, (row, body)

    def resource(self, incarnation, facts):
        payload = self.encode({'incarnation': incarnation, 'facts': facts})
        old = self._pending_resources.get(incarnation, self.latest_resources.get(incarnation))
        if old is not None and old.payload == payload:
            return
        self._pending_resources[incarnation] = self.index.admit('resource_version', uuid4().hex, payload)
        self._pending_unresolved[incarnation] = not (facts['direct_child_exited'] and facts['connection_closed'])

    def encounter(self, incarnation, pair):
        old = self.index.lookup('tombstone', incarnation, staged=True)
        if old is not None:
            if old.payload != self.encode(pair):
                raise ValueError('conflicting keyed encounter')
        else:
            self.admit('tombstone', incarnation, pair)

    def _known(self, kind, identity, value):
        row = self.index.lookup(kind, identity, staged=True)
        if row is not None:
            return ref(row)
        if kind == 'capture':
            value = self._capture(value)
        elif kind == 'request':
            value = self._request(value)
        return ref(self.admit(kind, identity, value))

    def admit_capture(self, value, *, committed_prior_id):
        # The coordinator supplies the current occurrence identity at the
        # accepted preparation boundary, not an application-provided hint.
        # That prior is already authoritative; it does not need re-encoding.
        physical = self._capture(value, bound_prior=committed_prior_id)
        return self.admit('capture', value['id'], physical)

    def _capture(self, value, *, bound_prior=None):
        physical = dict(value)
        prior = self.index.lookup('occurrence', value.get('prior_id'), staged=True)
        prior_bytes = None if prior is None else self._occurrence_bytes(prior)
        if (prior is None or (bound_prior is not None and bound_prior != prior.identity)
                or (bound_prior is None and prior_bytes != self.encode(value['prior']))):
            raise ValueError('capture prior does not match admitted occurrence')
        physical['prior'] = ref(prior)
        for field in ('invocation', 'subject'):
            item = value[field]
            if item is None:
                physical[field] = {'inline': None}
                continue
            packed = self.encode(item)
            if packed == prior_bytes:
                physical[field] = ref(prior)
            else:
                body = {'role': 'capture.' + field, 'operation_id': value['operation_id'],
                        'capture_id': value['id'], 'value': item}
                row = self.admit('body', uuid4().hex, body)
                self._packed_bytes[('body', row.identity)] = packed
                physical[field] = ref(row)
        if 'prompt' in value:
            prompt = value['prompt']
            if prompt is None:
                physical['prompt'] = {'inline': None}
            else:
                row = self.admit('body', uuid4().hex, {'role': 'capture.prompt', 'operation_id': value['operation_id'],
                                                     'capture_id': value['id'], 'value': prompt})
                self._packed_bytes[('body', row.identity)] = self.encode(prompt)
                physical['prompt'] = ref(row)
        return physical

    def _request(self, value):
        physical = dict(value)
        subject = dict(value['subject'])
        capture_id = subject.get('capture_id')
        row = self.index.lookup('capture', capture_id, staged=True)
        if row is None:
            raise ValueError('request has no admitted capture')
        capture = self.decode(row.payload)
        if capture['operation_id'] != value['operation_id']:
            raise ValueError('request/capture scope mismatch')
        for field, source in (('input', 'invocation'), ('subject', 'subject'), ('prompt', 'prompt')):
            if field not in subject:
                continue
            item = subject[field]
            wrapper = capture.get(source)
            known = None
            if isinstance(wrapper, dict) and 'ref' in wrapper:
                a = wrapper['ref']
                target = self.index.lookup(a['kind'], a['id'], staged=True)
                if target is None or target.ordinal != a['ordinal']:
                    raise ValueError('invalid admitted capture address')
                known = self._packed_bytes[(target.kind, target.identity)]
            # Direct reuse only for the exact packed or prompt representation.
            # Plain JSON remains explicitly inline in this one immutable record.
            subject[field] = wrapper if known is not None and self.encode(item) == known else {'inline': item}
        physical['subject'] = subject
        return physical

    def _body(self, field, value, operation_id, capture_id, token=None):
        if value is None:
            self.active.pop(field, None)
            self._bindings.pop(field, None)
            return {'inline': None}
        binding = (operation_id, capture_id, token)
        row = self.active.get(field)
        if token is not None and row is not None and self._bindings.get(field) == binding:
            return ref(row)
        payload = self.encode({'role': field, 'operation_id': operation_id,
                               'capture_id': capture_id, 'value': value})
        if row is None or row.payload != payload:
            row = self.index.admit('body', uuid4().hex, payload)
            self.active[field] = row
        if token is not None:
            self._bindings[field] = binding
        return ref(row)

    def _terminal(self, value, current):
        if value is None:
            return {'inline': None}
        terminal = dict(value)
        if 'output' in terminal:
            output = terminal['output']
            if self.terminal_output is None:
                if output is None:
                    self.terminal_output = {'inline': None}
                elif self.encode(output) == self._occurrence_bytes(current):
                    self.terminal_output = ref(current)
                else:
                    row = self.admit('body', uuid4().hex,
                                     {'role': 'terminal.output', 'value': output})
                    self.terminal_output = ref(row)
            terminal['output'] = self.terminal_output
        return {'inline': terminal}

    def _result_wrapper(self, field, value, operation_id, capture_id, source=None, token=None):
        if value is None:
            self._result_bindings.pop(field, None)
            if field == 'semantic':
                self.semantic_record = None
            return {'inline': None}
        logical = dict(value)
        key = 'value' if field == 'semantic' else 'result'
        result = logical[key]
        if result is None:
            self._result_bindings.pop(field, None)
            logical[key] = {'inline': None}
            if field == 'semantic':
                self.semantic_record = None
        else:
            binding = (operation_id, capture_id, source, token)
            previous = self._result_bindings.get(field)
            if token is not None and previous is not None and previous[0] == binding:
                logical[key] = ref(previous[1])
                return {'inline': logical}
            candidate = self.submission_results.get(source) if source is not None else None
            if source is not None and candidate is None:
                raise ValueError('missing designated result source')
            if candidate is not None:
                body = self.decode(candidate.payload)
                if (body['operation_id'] != operation_id or body['capture_id'] != capture_id
                        or self._packed_bytes[('body', candidate.identity)] != self.encode(result)):
                    raise ValueError('result reference scope or bytes mismatch')
            elif field == 'semantic':
                payload = self.encode({'role': 'semantic.value', 'operation_id': operation_id,
                                       'capture_id': capture_id, 'value': result})
                candidate = self.semantic_record
                if candidate is None or candidate.payload != payload:
                    candidate = self.index.admit('body', uuid4().hex, payload)
                    self._packed_bytes[('body', candidate.identity)] = self.encode(result)
            else:
                raise ValueError('effective result lacks admitted source')
            if field == 'semantic':
                self.semantic_record = candidate
            logical[key] = ref(candidate)
            if token is not None:
                self._result_bindings[field] = (binding, candidate)
        return {'inline': logical}

    def root(self, data, *, semantic_source=None, tokens=None):
        if type(data.get('format')) is not int or data['format'] not in FORMATS or tuple(data) != root_fields(data['format']):
            raise ValueError('invalid root input shape')
        if self.definition is None:
            self.definition = Admitted('definition','0',0,0,self.encode(data['definition']))
        current = self.index.lookup('occurrence', data['value_id'], staged=True)
        if self.first is None or current is None:
            raise ValueError('missing occurrence')
        out = dict(data)
        out['definition'] = ref(self.definition)
        out['original'], out['value'] = ref(self.first), ref(current)
        for field, kind, identity_key in (('capture','capture','id'),('request','request','request_id')):
            value = data[field]
            out[field] = {'inline': None} if value is None else self._known(kind,value[identity_key],value)
        tokens = {} if tokens is None else tokens
        cap = data['capture']
        scope = data['activation_id'] if cap is None else cap['operation_id']
        capture_id = None if cap is None else cap['id']
        for field in ROOT_FIELDS:
            if field in BODY_FIELDS:
                out[field] = self._body(field, data[field], scope, capture_id, tokens.get(field))
        effective = data['effective']
        sources = () if effective is None else effective.get('result_refs', ())
        out['effective'] = self._result_wrapper('effective', effective, scope, capture_id,
                                                sources[0] if sources else None, tokens.get('effective'))
        out['semantic'] = self._result_wrapper('semantic', data['semantic'], scope, capture_id, semantic_source, tokens.get('semantic'))
        out['terminal'] = self._terminal(data['terminal'], current)
        out['_inspection'] = inspection_summary(data)
        settlement = self.index.lookup('settlement', data['activation_id'], staged=True)
        out['_inspection']['settlement'] = None if settlement is None else ref(settlement)
        out['_unresolved'] = sorted(self.unresolved_ids())
        return self.encode(out)

    def restore_index(self, records, revision, root):
        """Seed from a fully verified physical prefix before resuming."""
        for row in records:
            if row.kind == 'definition':
                self.definition = row
                continue
            key = (row.kind, row.identity)
            if key in self.index._committed or row.ordinal != self.index._counts[row.kind] + 1:
                raise ValueError('invalid verified index')
            self.index._committed[key] = row
            self.index._counts[row.kind] += 1
            if row.kind == 'occurrence':
                if self.first is None:
                    self.first = row
                wrapper = self.decode(row.payload)
                if tuple(wrapper) == ('inline',):
                    self._packed_bytes[('occurrence', row.identity)] = self.encode(wrapper['inline'])
                else:
                    a = address(wrapper, 'body')
                    self._packed_bytes[('occurrence', row.identity)] = self._packed_bytes[('body', a['id'])]
                    self._occurrence_bodies[row.identity] = a['id']
            if row.kind == 'event':
                value = self.decode(row.payload)
                if value.get('kind') == 'operation.dispatched':
                    self._dispatch[value['operation_id']] = row
            if row.kind == 'submission':
                value = self.decode(row.payload)
                self._submissions.setdefault(value['body']['operation_id'], []).append(value['body']['id'])
                self._submission_ids.append(value['body']['id'])
            if row.kind == 'body':
                value = self.decode(row.payload)
                if value.get('role') in ('submission.result', 'semantic.value', 'capture.prior', 'capture.invocation', 'capture.subject', 'capture.prompt'):
                    self._packed_bytes[('body', row.identity)] = self.encode(value['value'])
                if value.get('role') == 'submission.result':
                    self.submission_results[value['submission_id']] = row
            if row.kind == 'resource_version':
                value = self.decode(row.payload)
                k, facts = value['incarnation'], value['facts']
                self.latest_resources[k] = row
                if facts['direct_child_exited'] and facts['connection_closed']:
                    self.unresolved.discard(k)
                else:
                    self.unresolved.add(k)
        self.index._revision = revision
        if sorted(self.unresolved) != root['_unresolved']:
            raise ValueError('unresolved resource index mismatch')
        semantic = root['semantic']['inline']
        if semantic is not None and 'ref' in semantic['value']:
            a = address(semantic['value'], 'body')
            self.semantic_record = self.index.lookup('body', a['id'])
        terminal = root['terminal']['inline']
        if terminal is not None:
            self.terminal_output = terminal.get('output')
        for field in BODY_FIELDS:
            if 'ref' in root[field]:
                a = address(root[field], 'body')
                self.active[field] = self.index.lookup('body', a['id'])


    def bind_restored_tokens(self, root, tokens, semantic_source):
        cap = root['capture']
        if cap == {'inline': None}:
            operation, capture = root['activation_id'], None
        else:
            row = self.index.lookup('capture', address(cap, 'capture')['id'])
            data = self.decode(row.payload)
            operation, capture = data['operation_id'], data['id']
        for field in BODY_FIELDS:
            if field in self.active and tokens.get(field) is not None:
                self._bindings[field] = (operation, capture, tokens[field])
        for field, key in (('semantic', 'value'), ('effective', 'result')):
            data = root[field]['inline']
            if data is None or 'ref' not in data[key]:
                continue
            row = self.index.lookup('body', address(data[key], 'body')['id'])
            source = semantic_source if field == 'semantic' else data['result_refs'][0]
            self._result_bindings[field] = ((operation, capture, source, tokens[field]), row)


class Projection:
    """Incremental prefix fold for reconstruction and scheduled staged validation."""
    def __init__(self, decode, *, run_id=None, encode=None, capture_slots=None):
        self.decode = decode
        self.run_id = run_id
        self.encode = encode
        self.capture_slots = capture_slots
        self._semantic_selection = None
        self._semantic_scope = None
        self.rows = {}
        self._resolved = {}
        self._unresolved = set()
        self._value_ids = set()
        self._occurrence_ids = set()
        self._new_value_ids = set()
        self._new_occurrence_ids = set()
        self._new_capture_ids = set()
        self._operations = {}
        self._manifest = None
        self._last_scoped = None
        self._intent_consent = None
        self._nonentries = set()
        self._case_evidence = {}
        self._case_index = None
        self._last_authority_event = 0
        self._last_issue_policy = None
        self._manifest_digest = None
        self._nodes = {}
        self._resource_dirty = set()
        self._release_facts = {}
        self._new_resource = set()
        self._admitted_ops = set()
        self._dispatched_ops = set()
        self._settled_ops = set()
        self._charges = {}
        self._receipt_ops = set()
        self._communication = None
        self._key_pairs = {}
        self._terminal_events = 0
        self._plan = None
        self._plan_node = None
        self._plan_head = None
        self._plan_last_delta = None
        self._plan_new_delta = None
        self._announced_delta = False
        self._plan_worker_ops = set()
        self._plan_control_activations = set()
        self._plan_summary = None
        self._prior_clock = None
        self._plan_last_clock = None
        self._plan_previous_quiescent = False
        self._plan_chart_event = None
        self._plan_origin = None
        self._local_refusal = None
        self._local_refusal_event = False
        self._policy_facts = {}
        self._policy_operation = None
        self._policy_authority = None
        self._new_idle = None
        self._approval_audit = None
        self._delivery_audit = None
        self._delivery_lengths = {}
        self._plan_returns = frozenset()
        self._chart_node = None
        self._chart_previous = None
        self._new_admission = None
        self._chart_processed_ops = set()
        self._chart_new_choice = None
        self.collections = {k: {} if k in ('occurrences','submissions','resources','tombstones') else [] for k in HISTORY}
        self.first = None

    def add(self, row):
        key = (row.kind,row.identity)
        if key in self.rows:
            raise ValueError('duplicate logical identity')
        self.rows[key] = row
        if self.run_id is not None:
            self._validate_record(row)
        for field, kind in HISTORY.items():
            if kind != row.kind:
                continue
            val = self.decode(row.payload)
            if field == 'occurrences':
                val = self.expand_occurrence(row)
            elif field == 'submissions':
                val = self.expand_submission(row)
            coll = self.collections[field]
            if field == 'resources':
                coll[val['incarnation']] = val['facts']
                if val['facts']['direct_child_exited'] and val['facts']['connection_closed']:
                    self._unresolved.discard(val['incarnation'])
                else:
                    self._unresolved.add(val['incarnation'])
            elif field == 'submissions':
                coll[val['body']['id']] = val
                if self._manifest is not None and self._manifest.get('format') == 3:
                    self._case_evidence.setdefault(val['body']['operation_id'], []).append(val['body'])
            elif isinstance(coll,dict):
                coll[row.identity] = val
                if field == 'occurrences' and self.first is None:
                    self.first = row.identity
            else:
                coll.append(val)

    def _authority_for(self, operation):
        from ._policy_audit import COMPATIBILITY
        if self._manifest.get('policy') is None and not self._manifest.get('inherited_policies'):
            return COMPATIBILITY
        return self._policy_authority if self._policy_operation == operation else None

    def _require_policy(self, operation, *, control=False):
        from ._policy_audit import require_allowed
        return require_allowed(self._authority_for(operation),control=control)

    def _validate_record(self, row):
        value = self.decode(row.payload)
        kind = row.kind
        if kind == 'definition':
            if type(value) is not dict or type(value.get('format')) is not int or value['format'] not in (2, 3):
                raise ValueError('invalid manifest record')
            from ._scoped_audit import check_declaration
            check_declaration(value)
            for node in value['nodes']:
                semantic_family(node)
            if value["format"] == 3:
                from ._custody_audit import check_bindings
                check_bindings(value["bindings"])
            self._manifest = value
            self._manifest_digest = sha256(row.payload).hexdigest()
            self._nodes = {node['node']: node for node in value['nodes']}
            self._chart_node = value['initial']
            schedules = [node for node in value['nodes'] if node.get('kind') == 'Schedule']
            if schedules:
                if len(schedules) != 1:
                    raise ValueError('multiple scheduling points in manifest')
                from ._plan_state import PlanState, plan_from_data
                node = schedules[0]
                declaration = node['schedule']
                self._plan_node = node['node']
                self._plan_returns = frozenset(n['node'] for n in value['nodes'] if n.get('kind') == 'Return')
                self._plan = PlanState(plan_from_data(declaration['plan']), declaration['grant'],
                    routes=declaration['routes'], scope=declaration['scope'], **state_options(declaration))
                self._plan_summary = self._plan.summary()
                from ._isolation import cold_isolation
                self._plan.isolation = cold_isolation(value)
                from ._delivery import DeliveryAudit
                self._delivery_audit = DeliveryAudit()
                from ._approval_audit import ApprovalAudit
                self._approval_audit = ApprovalAudit()
            if self.run_id is not None and (any("communication" in p for p in value.get("bindings",{}).values())
                    or any(n.get("last_use") or n["kind"]=="RetireSession" for n in value["nodes"])):
                from ._acp_audit import CommunicationAudit
                self._communication=CommunicationAudit(self.run_id,value)
        elif kind == 'event':
            if (type(value.get('sequence')) is not int or value['sequence'] != row.ordinal
                    or row.identity != str(row.ordinal) or value['run_id'] != self.run_id):
                raise ValueError('event identity mismatch')
            operation = value['operation_id']
            if self._communication:
                self._communication.event(value, self._plan.active if self._plan is not None else None, self._dispatched_ops)
            elif value["kind"].startswith("acp."):
                raise ValueError("undeclared ACP event")
            if self._manifest["format"] == 3 and value["kind"] == "executor.release_facts":
                incarnation = value["data"]["incarnation_id"]
                if incarnation in self._release_facts:
                    raise ValueError("duplicate custody observation")
                self._release_facts[incarnation] = value
            # _commit stages the exact public announcement in the same
            # checkpoint as the delta. A later event cannot repair a gap.
            if self._plan is not None and value['kind'] in (
                    'plan.select', 'plan.settle', 'plan.return', 'plan.complete', 'plan.reopen', 'plan.amend'):
                body = self._plan_new_delta
                if body is None or self._announced_delta:
                    raise ValueError('duplicate or unpaired plan announcement')
                delta = body['delta']
                data = value['data']
                order = delta['order']['id'] if delta['kind'] == 'select' else delta.get('order_id')
                if (value['kind'] != 'plan.' + delta['kind'] or operation != body['activation_id']
                        or data.get('delta_id') != self._plan_head or 'order_id' not in data
                        or data['order_id'] != order or data.get('plan_revision') != self._plan.plan.revision):
                    raise ValueError('plan announcement differs from committed delta')
                self._announced_delta = True
            if self._approval_audit is not None and value['kind'] in (
                    'turn.admitted', 'chart.event_processed', 'operation.dispatched',
                    'approval.requested', 'approval.decided', 'approval.consumed', 'approval.invalidated'):
                self._approval_audit.event(value['kind'], operation, value['data'], self._authority_for(operation))
            if value['kind'] == 'turn.admitted':
                if (not operation or operation in self._admitted_ops
                        or value['data']['node'] != self._chart_node
                        or value['data']['node'] not in self._nodes):
                    raise ValueError('duplicate or invalid admitted operation')
                if self._plan is not None and (type(value['data'].get('turns')) is not int or value['data']['turns'] != 1):
                    raise ValueError('invalid admitted turn charge')
                if self._plan is not None:
                    previous = self._chart_previous
                    if (previous is None or previous[:4] != (self._chart_node, None, 'ready', None)
                            or self._chart_new_choice is not None or self._new_admission is not None):
                        raise ValueError('scheduled admission lacks quiescent chart predecessor')
                    if self._chart_node in self._plan_returns:
                        origin = self._plan_origin
                        if (origin is None or self._plan.active is None
                                or origin.landing != self._chart_node
                                or origin.order_id != self._plan.active.id
                                or origin.control_operation_id is not None):
                            raise ValueError('Return admission lacks exact pending origin')
                    elif self._plan_origin is not None:
                        raise ValueError('new admission before pending origin discharged')
                    self._new_admission = operation
                    self._policy_operation = operation
                    self._policy_authority = None
                self._admitted_ops.add(operation)
                self._operations[operation] = value['data']['node']
                if self._plan is not None and self._plan.active is not None and value['data']['node'] != self._plan_node and value['data']['node'] not in self._plan_returns:
                    self._plan_worker_ops.add(operation)
            elif value['kind'] == 'chart.event_processed' and self._plan is None:
                # Format 3 did not persist a winning ordinal. Verify the
                # exact operation, acknowledged predecessor event and declared
                # source/target relation without inventing or replaying guards.
                data = value['data']
                source, event, configuration = data['source'], data['event'], data['configuration']
                previous = self._chart_previous
                if "edge_ordinal" in data:
                    from ._progression import check_edge as verify_choice
                    verify_choice(self._manifest['edges'],data['edge_ordinal'],source,event,configuration[0])
                if (operation is None and type(event) is str and event.startswith('rw_handoff_')
                        and previous is not None and previous[:4]==(source,None,'ready',None)
                        and self._chart_node==source and data.get('value_id')==previous[4]
                        and len(configuration)==1 and configuration[0]==event and 'edge_ordinal' in data
                        and self._chart_new_choice is None):
                    self._chart_node=configuration[0]
                    self._chart_new_choice={'operation':None,'value_id':previous[4]}
                    return
                if (type(configuration) is not list or len(configuration) != 1
                        or self._chart_new_choice is not None or operation in self._chart_processed_ops
                        or self._operations.get(operation) != source or self._chart_node != source
                        or previous is None or previous[:4] != (source, operation, 'event', event)
                        or not any(edge[:3] == [source, configuration[0], event]
                                   for edge in self._manifest['edges'])):
                    raise ValueError('ordinary chart choice lacks exact pending admitted event')
                self._chart_node = configuration[0]
                self._chart_processed_ops.add(operation)
                self._chart_new_choice = {'operation': operation, 'value_id': previous[4]}
            elif value['kind'] == 'chart.event_processed' and self._plan is not None:
                data = value['data']
                source, event, configuration = data['source'], data['event'], data['configuration']
                ordinal = data['edge_ordinal']
                if (type(configuration) is not list or len(configuration) != 1
                        or self._chart_new_choice is not None or operation in self._chart_processed_ops
                        or self._operations.get(operation) != source or self._chart_node != source
                        or self._chart_previous != (source, operation, 'event', event, data['value_id'])):
                    raise ValueError('chart choice lacks exact pending admitted event')
                target = configuration[0]
                if source in self._plan_returns and event == 'succeeded':
                    self._require_policy(operation,control=True)
                check_edge(self._manifest['edges'], ordinal, source, event, target)
                order = self._plan.active
                order_id = None if order is None else order.id
                value_record = self.rows.get(('value', data['value_id']))
                if value_record is None or data['order_id'] != order_id:
                    raise ValueError('chart choice lacks exact active order/value')
                producer = self.decode(value_record.payload)['producer_operation_id']
                if event == 'yield_case' or self._plan_origin is not None and self._plan_origin.event == 'yield_case':
                    if data['carried_value_producer'] != producer:
                        raise ValueError('wrong producer of carried application value')
                elif 'carried_value_producer' in data:
                    raise ValueError('unearned carried identity')
                producer = producer if order is not None and producer in self._plan_worker_ops else None
                if data['producer_operation_id'] != producer:
                    raise ValueError('chart choice producer mismatch')
                if source == self._plan_node and event == 'selected':
                    if order is None or target != order.task.route:
                        raise ValueError('selected chart route differs from frozen order')
                if source == self._plan_node and event == 'complete' and not self._plan.completed:
                    raise ValueError('chart completion lacks plan completion')
                self._plan_origin = advance_origin(self._plan_origin, order_id=order_id,
                    operation_id=operation, source=source, event=event, ordinal=ordinal,
                    target=target, value_id=data['value_id'], producer=producer,
                    schedule=self._plan_node, returns=self._plan_returns)
                self._chart_node = target
                self._chart_processed_ops.add(operation)
                self._chart_new_choice = data
                self._plan_chart_event = (operation, source, event, configuration)
            elif value['kind'] in ('plan.delivery_opened', 'plan.reference_delivered', 'plan.delivery_closed'):
                self._verify_delivery(value['kind'], operation, value['data'])
            elif value['kind'] == 'policy.evaluated' and self._plan is not None:
                from ._policy_audit import layered_observation
                if (operation is None or operation != self._policy_operation or operation not in self._operations
                        or operation in self._dispatched_ops or operation in self._chart_processed_ops
                        or operation in self._plan_control_activations
                        or self._chart_previous is None or self._chart_previous[1]!=operation):
                    raise ValueError('policy observation outside exact admitted operation')
                self._policy_authority = layered_observation(self._manifest,
                    self._nodes[self._operations[operation]],value['data'],self.run_id)
                if self._operations[operation] == self._plan_node:
                    self._policy_facts[operation] = value['data']
            elif value['kind'] == 'plan.idle' and self._plan is not None:
                if (self._operations.get(operation) != self._plan_node or self._plan.active is not None
                        or self._plan_origin is not None or self._new_idle is not None or self._plan_new_delta is not None
                        or operation in self._plan_control_activations or self._chart_previous is None
                        or self._chart_previous[1]!=operation):
                    raise ValueError('idle event outside scheduling operation')
                self._require_policy(operation,control=True)
                self._new_idle = operation
                self._plan_control_activations.add(operation)
                self._policy_facts.pop(operation,None)
            elif value['kind'] == 'plan.refused' and self._plan is not None:
                pending = self._local_refusal
                if pending is None or self._local_refusal_event:
                    raise ValueError('refusal event without exact protected record')
                identity, body, record = pending
                data = value['data']
                if (operation != body['operation_id'] or value['sequence'] != record.ordinal
                        or any(data.get(k) != v for k, v in {'refusal_id': identity,
                            'task_id': record.task_id, 'head': record.head,
                            'proposal_digest': record.proposal_digest, 'reason': record.reason}.items())):
                    raise ValueError('refusal event differs from protected record')
                self._local_refusal_event = True
            elif value['kind'] == 'operation.dispatched':
                if self._plan is not None and (self._operations.get(operation) == self._plan_node or self._operations.get(operation) in self._plan_returns):
                    raise ValueError('scheduling point cannot dispatch an executor')
                if operation not in self._admitted_ops or operation in self._dispatched_ops:
                    raise ValueError('dispatch identity mismatch')
                self._dispatched_ops.add(operation)
                charges = value['data']['charges']
                if type(charges) is not list or any(type(c) is not str for c in charges) or len(set(charges)) != len(charges):
                    raise ValueError('invalid dispatch charges')
                if charges != self._nodes[self._operations[operation]]['charges']:
                    raise ValueError('dispatch charges differ from declared operation')
                for charge in charges:
                    self._charges[charge] = self._charges.get(charge, 0) + 1
            elif value['kind'] == 'run.ended':
                self._terminal_events += 1
                if self._terminal_events > 1:
                    raise ValueError('duplicate terminal publication')
        elif kind == 'value':
            if value['value_id'] != row.identity or row.identity in self._value_ids:
                raise ValueError('invalid value identity')
            if any(parent not in self._value_ids for parent in value['parents']):
                raise ValueError('invalid value provenance')
            operation = value['producer_operation_id']
            if operation is not None and (operation not in self._admitted_ops or operation in self._nonentries):
                raise ValueError('invalid producer operation')
            self._value_ids.add(row.identity)
            self._new_value_ids.add(row.identity)
        elif kind == 'occurrence':
            self._occurrence_ids.add(row.identity)
            self._new_occurrence_ids.add(row.identity)
        elif kind == 'settlement':
            if (value['operation_id'] != row.identity or row.identity not in self._dispatched_ops
                    or row.identity in self._settled_ops or row.identity in self._nonentries):
                raise ValueError('invalid settlement identity')
            if self._communication:
                self._communication.settlement(value)
            self._settled_ops.add(row.identity)
        elif kind == 'receipt':
            if (value['operation_id'] != row.identity or row.identity not in self._dispatched_ops
                    or row.identity in self._nonentries):
                raise ValueError('invalid receipt identity')
            if self._communication:
                self._communication.receipt(value)
            elif "evidence" in value:
                raise ValueError("undeclared ACP evidence")
            self._receipt_ops.add(row.identity)
        elif kind == 'capture':
            if value['id'] != row.identity or value['operation_id'] not in self._admitted_ops:
                raise ValueError('invalid capture identity')
            cap = self.expand_capture(value, row.birth_revision)
            self._new_capture_ids.add(row.identity)
            if cap['node'] != self._operations[value['operation_id']]:
                raise ValueError('capture node mismatch')
            prior = cap['prior']['slot']
            node = self._nodes[cap['node']]
            if self._communication:
                self._communication.capture(node,cap)
            gate = semantic_family(node) == 'Gate'
            mapped = node['maps'][0] is not None
            if self.capture_slots is not None:
                invocation, subject = self.capture_slots(cap['node'], prior)
                allowed = [invocation]
            else:
                # Manifest v2 intentionally cannot distinguish None from Any.
                # Allow both only at that ambiguous declaration boundary;
                # executable restore uses the actual trusted declaration.
                typed = not gate and node.get('input') != ['json']
                invocation, subject = preparation_slots(cap['node'], prior,
                    typed=typed, mapped=mapped, gate=gate,
                    subject_callback=gate and node['subject'] is not None)
                allowed = [invocation]
                if not gate and not typed and not mapped:
                    allowed.append(['input', cap['node']])
            self._packed(cap['invocation'])
            if cap['invocation']['slot'] not in allowed:
                raise ValueError('invalid prepared invocation slot')
            if subject is None:
                if cap['subject'] is not None:
                    raise ValueError('unexpected gate subject')
            else:
                self._packed(cap['subject'], subject)
        elif kind == 'request':
            if value['request_id'] != row.identity or value['run_id'] != self.run_id:
                raise ValueError('invalid request identity')
            request = self.expand_request(value, row.birth_revision)
            subject = request['subject']
            if self._communication and "communication_subject" in subject:
                self._communication.consent[request["operation_id"]]=(subject["communication_subject"],request["expires_at"])
            if self._plan is not None or self._manifest['format'] == 3:
                verify_ordered_subject(subject)
            if self._manifest['format'] == 3:
                if (subject.get('approval_version') != 3 or subject.get('ordered_subject_version') != 3):
                    raise ValueError('wrong scoped approval version')
            if (request['operation_id'] not in self._admitted_ops
                    or request['node'] != self._operations[request['operation_id']]
                    or sha256(self.encode(subject)).hexdigest() != request['ordered_digest']
                    or sha256(json.dumps(subject, ensure_ascii=False, allow_nan=False,
                                         sort_keys=True, separators=(',', ':')).encode()).hexdigest() != request['subject_digest']):
                raise ValueError('request binding mismatch')
            cap = self.rows[('capture', subject['capture_id'])]
            if sha256(self.encode(self.expand_capture(self.decode(cap.payload), cap.birth_revision))).hexdigest() != subject['capture_digest']:
                raise ValueError('request capture digest mismatch')
            if self._approval_audit is not None:
                from ._plan_state import order_data
                node = self._nodes[request['node']]
                order = None if self._plan.active is None else order_data(self._plan.active)
                if (any(subject.get(k) != request[k] for k in ('node', 'purpose', 'required_by'))
                        or self.encode(subject.get('work_order')) != self.encode(order)
                        or (semantic_family(node) == 'Gate' and request['required_by'] != node['label'])):
                    raise ValueError('request subject differs from admitted scope')
                # Bind every approval presentation to the exact prepared
                # capture, including typed values, without model hooks.
                prepared = self.expand_capture(self.decode(cap.payload), cap.birth_revision)
                field = 'subject' if request['purpose'] == 'procedural' else 'input'
                packed = prepared['subject' if field == 'subject' else 'invocation']
                if field not in subject or packed is None:
                    raise ValueError('request lacks exact captured subject')
                if self.encode(subject[field]) != self.encode(captured_approval_value(packed)):
                    raise ValueError('request subject differs from captured value')
                if field == 'input' and ('prompt' not in subject or subject['prompt'] != prepared['prompt']):
                    raise ValueError('request prompt differs from captured value')
                self._approval_audit.admit_request(request)
        elif kind == 'submission':
            logical = self.expand_submission(row)
            body, receipt = logical['body'], logical['receipt']
            if body['operation_id'] in self._nonentries and (body['effect'] or body['result']):
                raise ValueError('nonentry cannot accept external effects or results')
            if self._manifest['format'] == 3:
                validate_metadata(body['id'], body['source'], body['observation_ref'],
                                  body['observed_at'], body['supersedes'], self._manifest['scope'])
            elif body['id'] != row.identity:
                raise ValueError('legacy submission identity mismatch')
            if (body['run_id'] != self.run_id or type(body['expected_revision']) is not int
                    or body['expected_revision'] != row.birth_revision - 1
                    or type(receipt['revision']) is not int or receipt['revision'] != row.birth_revision
                    or type(receipt['eligible']) is not bool):
                raise ValueError('invalid submission scope or receipt')
            if sha256(self.encode(body)).hexdigest() != logical['digest']:
                raise ValueError('submission digest mismatch')
            if body['capture_id'] is not None:
                cap = self.rows.get(('capture', body['capture_id']))
                if cap is None or cap.birth_revision > row.birth_revision or self.decode(cap.payload)['operation_id'] != body['operation_id']:
                    raise ValueError('submission capture scope mismatch')
            if body['result'] is not None:
                if body['operation_id'] not in self._dispatched_ops or body['capture_id'] is None:
                    raise ValueError('result without entered capture')
                self._packed(body['result'], ['output', self._operations[body['operation_id']]])
        elif kind == 'resource_version':
            incarnation, facts = value['incarnation'], value['facts']
            if (type(incarnation) is not str or not incarnation or facts['identity']['incarnation_id'] != incarnation
                    or type(facts['direct_child_exited']) is not bool or type(facts['connection_closed']) is not bool):
                raise ValueError('invalid resource identity')
            old = self.collections['resources'].get(incarnation)
            if old is not None and any(old['identity'][k] != facts['identity'][k] for k in ('binding','session_key','incarnation_id')):
                raise ValueError('resource binding changed')
            if self._manifest["format"] == 3:
                from ._custody_audit import check_version
                check_version(old, facts, self._manifest["bindings"], row.birth_revision)
                if old is None:
                    self._new_resource.add(incarnation)
            self._resource_dirty.add(incarnation)
        elif kind == 'tombstone':
            if (type(value) is not list or len(value) != 2 or any(type(v) is not str or not v for v in value)):
                raise ValueError('invalid keyed encounter')
            pair = tuple(value)
            if pair in self._key_pairs and self._key_pairs[pair] != row.identity:
                raise ValueError('conflicting retained key identity')
            self._key_pairs[pair] = row.identity
            self._resource_dirty.add(row.identity)
        elif kind == 'body':
            if type(value) is not dict or type(value.get('role')) is not str:
                raise ValueError('invalid body role')
            if value['role'] not in (*BODY_FIELDS, 'capture.prior', 'capture.invocation', 'capture.subject',
                                     'capture.prompt', 'semantic.value', 'submission.result', 'terminal.output', 'plan.delta', 'plan.refusal'):
                raise ValueError('unknown body role')
            role = value['role']
            if role == 'plan.delta':
                self._verify_plan_delta(row, value)
                return
            if role == 'plan.refusal':
                self._verify_local_refusal(row, value)
                return
            if role in ('semantic.value', 'submission.result'):
                op = value['operation_id']
                if op not in self._dispatched_ops or op in self._nonentries:
                    raise ValueError('result body without dispatch')
                self._packed(value['value'], ['output', self._operations[op]])
            elif role in ('capture.prior', 'capture.invocation', 'capture.subject', 'terminal.output'):
                self._packed(value['value'])
            elif role == 'observed' and value['value'].get('raw') is not None:
                if value['value'].get('status') == 'known_not_entered':
                    raise ValueError('nonentry cannot have a raw result')
                raw = value['value']['raw']
                if self._communication:
                    self._communication.observed(value['operation_id'],raw)
                if 'typed' in raw:
                    self._packed(raw['typed'], ['output', self._operations[value['operation_id']]])
        else:
            raise ValueError('unknown logical record kind')

    def _verify_delivery(self, kind, operation, data):
        from ._plan_state import _ref_from_data
        if self._delivery_audit is None:
            raise ValueError('scheduled delivery in ordinary history')
        role, recipient, scope = data['role'], data['recipient'], data['scope_id']
        audit = self._delivery_audit
        if kind == 'plan.delivery_closed':
            audit.close(scope, operation, role, recipient)
            return
        if kind == 'plan.reference_delivered':
            audit.debit(scope, operation, role, recipient, _ref_from_data(data['reference']), data['packed_bytes'])
            return
        # Authority comes from the exact active admitted operation and
        # committed plan, not from the claimed receipt or retained presence.
        node = self._operations.get(operation)
        previous = self._chart_previous
        if (node != self._chart_node or previous is None
                or previous[:3] != (node, operation, 'admitted')
                or operation in self._dispatched_ops or operation in self._chart_processed_ops):
            raise ValueError('delivery outside exact admitted preparation')
        limits = self._plan.limits
        order = self._plan.active
        if role == 'decision':
            decl = self._nodes[self._plan_node]['schedule']
            callbacks = {self._plan_node + ':' + r for r in ('facts', 'selector') if decl.get(r) is not None}
            if node != self._plan_node or order is not None or recipient not in callbacks:
                raise ValueError('decision delivery recipient not authorized')
            refs = tuple(ref for t in decl.get('decision_sources', ())
                         if (ref := self._plan.information_ref(t)) is not None)
            count_limit, byte_limit = limits.decision_sources, limits.observation_bytes
        elif role in ('causal', 'information'):
            if (order is None or operation not in self._plan_worker_ops
                    or recipient != order.task.id or self._nodes[node].get('order_input') is not True):
                raise ValueError('worker delivery recipient not authorized')
            if role == 'causal':
                refs = order.prerequisites + (() if order.seed is None else (order.seed,))
                count_limit, byte_limit = None, limits.worker_reference_bytes
            else:
                # Selection already verified this exact immutable recipient
                # vector before admitting the order. Selection can suspend
                # its own prior proof; that cannot rewrite the captured grant.
                refs = order.information
                count_limit, byte_limit = limits.information_per_delivery, limits.observation_bytes
        else:
            raise ValueError('unknown delivery role')
        refs = tuple(dict.fromkeys(refs))
        if type(data['references']) is not list or tuple(_ref_from_data(r) for r in data['references']) != refs:
            raise ValueError('delivery vector differs from authorized ordered scope')
        def size(reference):
            # These are already integrity-decoded immutable occurrences in
            # this private projection. Never fetch an unrelated application
            # value, and cache only its exact canonical envelope length.
            identity = reference.value_id
            if identity not in self._delivery_lengths:
                self._delivery_lengths[identity] = len(self.encode(self.collections['occurrences'][identity]))
            return self._delivery_lengths[identity]
        # Reconstruct the additional ceiling from the immutable manifest.
        # A delivery event never gets to declare its own attempts or bytes.
        for cap in self._manifest.get('scope', {}).get('recipient_limits', ()):
            if (role, recipient) == (cap['role'], cap['recipient']):
                if count_limit is None or cap['attempts'] < count_limit:
                    count_limit = cap['attempts']
                if byte_limit is None or cap['bytes'] < byte_limit:
                    byte_limit = cap['bytes']
        audit.open(scope, operation, role, recipient, refs, sizes=size,
                   count_limit=count_limit, bytes_limit=byte_limit)

    def _verify_local_refusal(self, row, body):
        from ._refusal import observation, local_policy_scope
        op = body.get('operation_id')
        policy = self._manifest.get('policy')
        fact = self._policy_facts.get(op, {})
        if self._manifest.get('inherited_policies'):
            authority = self._authority_for(op)
            local_policy = authority is not None and authority.local_prohibition
            revision = policy['revision'] if policy else 'compatibility'
        else:
            local_policy = type(policy) is dict and local_policy_scope(policy,body.get('rules'))
            revision = policy.get('revision') if type(policy) is dict else None
        if (self._plan is None or self._local_refusal is not None or self._plan_new_delta is not None
                or body.get('run_id') != self.run_id or body.get('head') != self._plan_head
                or self._plan.active is not None or self._plan_origin is not None
                or body.get('node') != self._plan_node or self._operations.get(op) != self._plan_node
                or op in self._plan_control_activations or op in self._dispatched_ops
                or not local_policy or body.get('policy_revision') != revision
                or fact.get('allowed') is not False or fact.get('reason') != body.get('reason')
                or fact.get('rules') != body.get('rules')):
            raise ValueError('local refusal lacks declared scope or exact denied admission')
        d = self._nodes[self._plan_node]['schedule']
        local = (self._manifest['scope']['local_refusal'] is True if 'scope' in self._manifest
                 else type(d.get('refusal_limit')) is int and d['refusal_limit'] > 0)
        if d.get('rich_decisions') is not True or not local:
            raise ValueError('local continuation not enabled in schedule')
        record = observation(self._plan, body)
        self._plan_control_activations.add(op)
        self._policy_facts.pop(op, None)
        self._local_refusal = (row.identity, body, record)

    def _verify_plan_delta(self, row, body):
        from ._plan_state import Disposition, plan_from_data
        from ._scheduled import amendment_subject, verify_adoption
        from .approval import ApprovalRequest, ApprovalDecision
        expected_fields = ('role', 'run_id', 'previous', 'node', 'activation_id', 'delta', 'approval', 'event', 'instruction_events')
        if type(body.get('delta')) is not dict:
            raise ValueError('invalid plan delta carrier')
        if body['delta'].get('kind') in ('settle', 'return'):
            expected_fields += ('origin',)
        if (self._plan is None or tuple(body) != expected_fields
                or body['run_id'] != self.run_id or body['previous'] != self._plan_head
                or self._plan_new_delta is not None):
            raise ValueError('invalid plan delta scope or predecessor')
        delta, node, activation = body['delta'], body['node'], body['activation_id']
        kind = delta['kind']
        if kind in ('select', 'complete'):
            if (node != self._plan_node or self._operations.get(activation) != node
                    or activation in self._dispatched_ops or activation in self._plan_control_activations or body['event'] != ('selected' if kind == 'select' else 'complete')):
                raise ValueError('invalid scheduling activation')
            self._require_policy(activation,control=True)
        elif kind in ('settle', 'return'):
            origin = self._plan_origin
            phase = 'ready'
            if (origin and kind == 'settle' and origin.event != 'yield_case'
                    and self._manifest['format'] == 3
                    and (self._nodes[self._plan_node]['recovery'] or self._manifest['recovery']) == 'hold'):
                phase = 'adjudication'
                prior = self._last_scoped
                if (prior['state'] != 'ready' or prior['callback_pending']
                        or prior['callback_released'] or prior['holds']):
                    raise ValueError('order disposition lacks fresh adjudication entry')
            if (origin is None or self._plan.active is None or node != self._plan_node
                    or activation is not None or origin.order_id != self._plan.active.id
                    or not matches_origin(body['origin'], origin.as_data()) or body['event'] != origin.event
                    or self._chart_node != self._plan_node
                    or (origin.landing != self._plan_node and origin.control_operation_id is None)
                    or self._chart_previous != (self._plan_node, None, phase, None, origin.value_id)):
                raise ValueError('order settlement/return lacks exact acknowledged origin')
            if kind == 'settle':
                if origin.event == 'yield_case' and (not self._plan.carrying
                        or not self._plan.isolation.holds(origin.operation_id, origin.order_id)
                        or delta['disposition'] != Disposition('blocked', 'yield_case').as_data()):
                    raise ValueError('carry must settle exact held order without credit')
                disposition = Disposition.from_data(delta['disposition'])
                result = disposition.result
                if result is not None:
                    value_row = self.rows.get(('value', result.value_id))
                    settlement_row = self.rows.get(('settlement', result.settlement_id))
                    if value_row is None or settlement_row is None or result.settlement_id not in self._plan_worker_ops:
                        raise ValueError('missing order result or settlement')
                    # Admission order is causal. A later, unsuccessful composite
                    # cannot borrow the pointer of an earlier successful producer.
                    for candidate in reversed(self._operations):
                        if candidate == result.settlement_id:
                            break
                        if (candidate in self._plan_worker_ops and self._nodes[self._operations[candidate]]['kind']
                                in ('Subworkflow','Region','ParallelGroup')):
                            raise ValueError('older producer behind an intervening invocation')
                    value = self.decode(value_row.payload)
                    settlement = self.decode(settlement_row.payload)
                    if (origin.event not in ('succeeded', 'approved')
                            or result.value_id != origin.value_id or result.settlement_id != origin.producer_operation_id
                            or value['producer_operation_id'] != result.settlement_id
                            or settlement['status'] != 'succeeded' or settlement['requires_reconciliation'] is not False):
                        raise ValueError('order evidence is not exact earned origin')
            elif (not self._plan.pending_return or self._plan_last_delta is None
                  or self._plan_last_delta['delta']['kind'] != 'settle'
                  or not matches_origin(self._plan_last_delta['origin'], body['origin'])):
                raise ValueError('order return lacks matching disposition')
        elif kind in ('amend', 'reopen'):
            if node != self._plan_node or activation is not None or body['event'] is not None:
                raise ValueError('plan change outside scheduling boundary')
            if kind == 'amend':
                approval = body['approval']
                if type(approval) is not dict or tuple(approval) != ('request', 'decision', 'at'):
                    raise ValueError('missing exact amendment approval')
                request = ApprovalRequest(**approval['request'])
                decision = ApprovalDecision(**approval['decision'])
                successor = plan_from_data(delta['successor'])
                if request.request_id != delta['decision_id'] or request.node != node:
                    raise ValueError('wrong amendment request identity')
                actor = timer = None
                if 'scope' in self._manifest:
                    config = self._manifest['scope']
                    actor = config['actor']
                    timer = request.subject['timer']
                    start, duration, expiry = timer['origin'], timer['duration'], timer['expires']
                    cap = config['amendment']['deployment_cap']
                    deadline = self._last_scoped['deadline']
                    if (tuple(timer) != ('origin','duration','expires')
                            or any(type(n) not in (int,float) or not math.isfinite(n)
                                   for n in (start, duration, expiry))
                            or duration <= 0 or start < 0 or start > approval['at']
                            or cap is not None and duration > cap
                            or expiry != (start + duration if deadline is None else min(start + duration,deadline))
                            or expiry != request.expires_at):
                        raise ValueError('invalid scoped amendment clock')
                verify_adoption(request, decision, run_id=self.run_id,
                    subject=amendment_subject(self.run_id, self._plan.plan.revision, successor, self._plan_head,
                                              state=self._plan, actor=actor, timer=timer),
                    at=approval['at'])
        else:
            raise ValueError('unknown plan delta kind')
        if kind != 'amend' and body['approval'] is not None:
            raise ValueError('unexpected plan approval')
        actual = self._plan.apply_with_instruction_events(delta)
        if self.encode(actual) != self.encode(body['instruction_events']):
            raise ValueError('instruction history does not match committed delta')
        if kind in ('select', 'complete'):
            self._plan_control_activations.add(activation)
            self._policy_facts.pop(activation, None)
        self._plan_summary = self._plan.summary()
        if kind in ('select', 'return'):
            self._plan_worker_ops.clear()
        if kind == 'return':
            self._plan_origin = None
        self._plan_head = row.identity
        self._plan_last_delta = body
        self._plan_new_delta = body

    def _verify_plan_root(self, root, active, revision):
        if (self._plan is None) != (root['format'] not in PLAN_FORMATS):
            raise ValueError('manifest and logical plan format disagree')
        if active['phase'] == 'adjudication':
            origin = self._plan_origin
            if (root['format'] not in SCOPED_FORMATS or origin is None or self._plan is None
                    or self._plan.pending_return or origin.event == 'yield_case'
                    or active['node'] != self._plan_node or active['activation_id'] is not None
                    or active['value_id'] != origin.value_id or active['event'] is not None
                    or active['request'] or active['capture'] or self._chart_new_choice
                    or (self._nodes[self._plan_node]['recovery'] or self._manifest['recovery']) != 'hold'):
                raise ValueError('adjudication lacks its acknowledged order origin')
        if self._plan is None:
            if active['node'] != self._chart_node:
                raise ValueError('ordinary root differs from acknowledged chart configuration')
            if self._chart_new_choice is not None:
                choice = self._chart_new_choice
                # Legacy ordinary Format 3 can close immediately after the
                # choice, before resetting the old activation. Ready prefixes
                # must reset it; closing/ended retain only that exact old op.
                if (active['value_id'] != choice['value_id']
                        or (active['state'] not in ('closing', 'ended') and
                            (active['phase'] != 'ready' or active['activation_id'] is not None))
                        or (active['state'] in ('closing', 'ended') and
                            active['activation_id'] not in (None, choice['operation']))):
                    raise ValueError('ordinary chart acknowledgement not atomic')
                self._chart_new_choice = None
            self._chart_previous = (active['node'], active['activation_id'], active['phase'], active['event'], active['value_id'])
            return
        if self._plan.isolation is not None:
            # The accepted case delta and still-active mask overlap at handoff.
            # Rebuild the indexed postings even on a fact-only revision.
            for row in root['scope']['cases']:
                self._plan.case_change(row)
            if root['scope']['cases']:
                self._plan_summary = self._plan.summary()
            terminal = active['terminal']
            if self._plan.carrying and terminal:
                if terminal['outcome'] == 'completed':
                    raise ValueError('completion while carrying')
                if terminal['output'] is not None and (
                        self._manifest['scope']['terminal_policy'] != 'report'
                        or self.encode(terminal['output']['envelope']['payload']) !=
                           self.encode(active['value']['envelope']['payload'])
                        or not any(ev.result.value_id == active['value_id']
                                   and self._plan.isolation.permits(self._plan.plan, task)
                                   for task, ev in self._plan._index.effective_defaults.items())):
                    raise ValueError('unearned output while carrying')
        if active['event'] == 'yield_case':
            order = self._plan.active
            if (not self._plan.carrying or order is None or self._unresolved
                    or not self._plan.isolation.can_carry(self._plan, order, active['node'])
                    or not self._plan.isolation.holds(active['activation_id'], order.id)):
                raise ValueError('carrying event lacks exact suspended obligation')
        self._delivery_audit.finish_prefix()
        self._approval_audit.finish(active, self._nodes, self._operations)
        # An acknowledged wait is not an authorization cache. The runtime
        # must record a fresh policy observation on the next charged drive.
        # Preserve facts for already acknowledged event/intent boundaries.
        if active['state']=='waiting' or (active['state']=='reconciling' and active['phase'] in ('admitted','prepared')):
            self._policy_authority=None
        if active['node'] in self._plan_returns and active['phase']=='event' and active['event']=='succeeded':
            self._require_policy(active['activation_id'],control=True)
        if self._new_admission is not None:
            if (active['phase'] != 'admitted' or active['activation_id'] != self._new_admission
                    or active['node'] != self._operations[self._new_admission]
                    or active['event'] is not None):
                raise ValueError('scheduled admission not atomic with admitted activation')
            self._new_admission = None
        from ._plan_state import validate_summary
        plan = root['plan']
        if type(plan) is not dict or tuple(plan) != ('head', 'summary', 'origin'):
            raise ValueError('invalid plan root projection')
        validate_summary(plan['summary'])
        expected = {'inline': None} if self._plan_head is None else ref(self.rows[('body', self._plan_head)])
        if plan['head'] != expected or plan['summary'] != self._plan_summary:
            raise ValueError('plan root does not match verified deltas')
        expected_origin = None if self._plan_origin is None else self._plan_origin.as_data()
        if not matches_origin(plan['origin'], expected_origin) or active['node'] != self._chart_node:
            raise ValueError('root does not match acknowledged chart/origin')
        if self._chart_new_choice is not None:
            if (active['phase'] != 'ready' or active['activation_id'] is not None
                    or active['value_id'] != self._chart_new_choice['value_id']
                    or active['event'] is not None):
                raise ValueError('chart choice acknowledgement not atomic')
            self._chart_new_choice = None
        if self._local_refusal is not None:
            if (not self._local_refusal_event or self._plan_new_delta is not None
                    or active['node'] != self._plan_node or active['activation_id'] is not None
                    or active['phase'] != 'ready' or active['state'] != 'ready'):
                raise ValueError('refusal not closed at its charged scheduling boundary')
            self._local_refusal = None
            self._local_refusal_event = False
        if self._new_idle is not None:
            if (active['node']!=self._plan_node or active['activation_id'] is not None
                    or active['phase']!='ready' or active['state']!='ready' or active['event'] is not None
                    or self._plan_new_delta is not None or self._plan.active is not None):
                raise ValueError('idle visit not acknowledged at quiescent scheduling boundary')
            self._new_idle=None
        body = self._plan_new_delta
        if body is not None:
            kind = body['delta']['kind']
            if kind in ('select', 'complete'):
                if (active['phase'] != 'event' or active['node'] != body['node']
                        or active['activation_id'] != body['activation_id'] or active['event'] != body['event']):
                    raise ValueError('plan decision not atomic with pending chart event')
            elif kind in ('settle', 'return', 'amend', 'reopen'):
                if (active['state'] != 'ready' or active['phase'] != 'ready' or active['node'] != self._plan_node
                        or active['activation_id'] is not None or active['request'] is not None or active['holds']
                        or active['terminal'] is not None or active['cancel_requested']):
                    raise ValueError('plan change not committed at quiescent return')
                if kind in ('amend', 'reopen') and not self._plan_previous_quiescent:
                    raise ValueError('plan change lacks quiescent predecessor')
            if kind == 'amend' and (body['approval']['at'] > active['clock']['upper'] or active['clock']['unknown']
                    or (active['deadline'] is not None and body['approval']['request']['expires_at'] > active['deadline'])
                    or (self._plan_last_clock is not None and body['approval']['at'] < self._plan_last_clock['lower'])):
                raise ValueError('amendment clock evidence invalid')
            if not self._announced_delta:
                raise ValueError('missing plan announcement')
            self._announced_delta = False
            self._plan_new_delta = None
        self._plan_last_clock = active['clock']
        self._plan_previous_quiescent = (
            active['state'] == 'ready' and active['phase'] == 'ready'
            and active['node'] == self._plan_node and active['activation_id'] is None
            and active['request'] is None and not active['holds']
            and active['terminal'] is None and not active['cancel_requested']
            and self._plan.active is None)
        if active['state'] in ('ready', 'waiting', 'reconciling'):
            if self._plan.active is not None and active['node'] == self._plan_node and active['event'] != 'selected' and self._plan_origin is None:
                raise ValueError('active order at scheduler without pending selection')
            if self._plan.pending_return and self._plan_origin is None:
                raise ValueError('active disposition lacks pending chart return')
        if active['activation_id'] is None:
            self._policy_facts.clear()
        self._chart_previous = (active['node'], active['activation_id'], active['phase'], active['event'], active['value_id'])
        if active['state'] == 'ended' and active['terminal']['published_outcome'] == 'completed':
            if not self._plan.completed or self._plan.active is not None or not self._plan.required_satisfied:
                raise ValueError('completed run lacks plan completion evidence')

    def _packed(self, value, expected_slot=None):
        # Metadata-only validation of the exact codec envelope. Actual typed
        # reconstruction is still performed by the original codec on resume.
        if type(value) is not dict or tuple(value) != ('slot','envelope'):
            raise ValueError('invalid packed value shape')
        slot, env = value['slot'], value['envelope']
        if expected_slot is not None and slot != expected_slot:
            raise ValueError('typed producer slot mismatch')
        if slot == ['input']:
            shape = self._manifest['input']
        elif slot == ['terminal']:
            shape = self._manifest['output']
        elif type(slot) is list and len(slot) == 2 and slot[1] in self._nodes:
            node = self._nodes[slot[1]]
            if slot[0] == 'input':
                shape = node.get('input', ['json'])
            elif slot[0] == 'output':
                shape = node['output']
            elif slot[0] == 'mapped':
                shape = node['mapped']
            else:
                raise ValueError('invalid packed slot')
        else:
            raise ValueError('invalid packed slot')
        if (type(env) is not dict or tuple(env) != ('format','schema','payload','sha256')
                or type(env['format']) is not int or env['format'] != 1 or env['schema'] != shape
                or sha256(self.encode(env['payload'])).hexdigest() != env['sha256']):
            raise ValueError('packed value envelope mismatch')

    def validate_prefix(self, active, root, revision):
        # Counts come from already verified admission events, not mutable ledger
        # caches. The genesis value precedes its value-record event in the same
        # mutation, so check at the boundary rather than per record.
        if self.run_id is None:
            return
        if self._communication is not None:
            self._communication.prefix(active)
        ledger = active['ledger']
        named = ledger['named']
        if (type(ledger['turns']) is not int or ledger['turns'] != len(self._admitted_ops)
                or type(ledger['dispatches']) is not int or ledger['dispatches'] != len(self._dispatched_ops)
                or any(type(n) is not int or n != self._charges.get(k, 0) for k, n in named.items())
                or not self._charges.keys() <= named.keys()):
            raise ValueError('ledger differs from verified admission facts')
        if self._new_value_ids != self._new_occurrence_ids or active['value_id'] not in self._value_ids:
            raise ValueError('value/occurrence index mismatch')
        if self._new_capture_ids:
            cap = active['capture']
            if (cap is None or self._new_capture_ids != {cap['id']}
                    or cap['prior_id'] != active['value_id'] or cap['operation_id'] != active['activation_id']):
                raise ValueError('capture not bound to current preparation')
            self._new_capture_ids.clear()
        for identity in self._new_value_ids:
            producer = self.decode(self.rows[('value', identity)].payload)
            operation, kind = producer['producer_operation_id'], producer['producer_kind']
            if operation is None:
                if kind != 'input' or identity != self.first or producer['parents']:
                    raise ValueError('invalid original producer')
                slot = ['input']
            else:
                node = self._operations[operation]
                slot = ['mapped' if kind == 'output_map' else 'output', node]
            self._packed(self.collections['occurrences'][identity], slot)
            if operation is not None and kind != 'output_map':
                # The immutable occurrence must name the actual semantic
                # result at its birth, not any equal bytes from this operation.
                semantic = root['semantic']['inline']
                cap = active['capture']
                wrapper = self.decode(self.rows[('occurrence', identity)].payload)
                if (semantic is None or semantic.get('raw_id') != identity
                        or cap is None or cap['operation_id'] != operation
                        or producer['parents'] != [cap['prior_id']]
                        or wrapper != semantic['value'] or 'ref' not in wrapper):
                    raise ValueError('occurrence selected semantic source mismatch')
                body = self.resolve(wrapper, 'body', revision)
                if body['capture_id'] != cap['id']:
                    raise ValueError('occurrence selected capture mismatch')
        semantic = root['semantic']['inline']
        selected = None if semantic is None else semantic['value']
        if selected is not None and 'ref' in selected:
            body = self.resolve(selected, 'body', revision)
            scope = (body['operation_id'], body['capture_id'])
            if self._semantic_selection is not None and scope == self._semantic_scope and selected != self._semantic_selection:
                raise ValueError('established semantic source changed')
            if body['role'] == 'submission.result' and selected != self._semantic_selection:
                effective = root['effective']['inline']
                if effective is None or effective['result'] != selected:
                    raise ValueError('semantic selected submission mismatch')
            # A raw ID, once present, must continue naming its original body.
            raw_id = semantic.get('raw_id')
            if raw_id is not None:
                occurrence = self.rows.get(('occurrence', raw_id))
                if occurrence is None or self.decode(occurrence.payload) != selected:
                    raise ValueError('semantic raw association mismatch')
            self._semantic_selection = selected
            self._semantic_scope = scope
        else:
            self._semantic_selection = None
            self._semantic_scope = None
        self._new_value_ids.clear()
        self._new_occurrence_ids.clear()
        if active['state'] not in ('ready','waiting','closing','reconciling','ended'):
            raise ValueError('invalid logical run state')
        if active['activation_id'] is not None and active['activation_id'] not in self._admitted_ops:
            raise ValueError('unknown active operation')
        if type(active['entered']) is not bool or (active['entered'] and (active['activation_id'] not in self._dispatched_ops or active['activation_id'] in self._settled_ops)):
            raise ValueError('invalid entered operation')
        if self._terminal_events != int(active['state'] == 'ended'):
            raise ValueError('terminal history mismatch')
        # Check both directions for a keyed resource. A tombstone may precede
        # its resource version in the same mutation, never at a revision boundary.
        for incarnation in self._resource_dirty:
            facts = self.collections['resources'].get(incarnation)
            if facts is None:
                raise ValueError('keyed encounter lacks resource version')
            if self._manifest["format"] == 3:
                from ._custody_audit import check_root
                check_root(facts, active, incarnation in self._new_resource,
                           self._release_facts.pop(incarnation, None))
            key = facts['identity']['session_key']
            expected = None if key is None else [facts['identity']['binding'], key]
            if self.collections['tombstones'].get(incarnation) != expected:
                raise ValueError('resource/keyed encounter index mismatch')
        if self._release_facts:
            raise ValueError("orphan custody observation")
        self._new_resource.clear()
        self._resource_dirty.clear()
        if self._manifest_digest != active['manifest']:
            raise ValueError('definition fingerprint mismatch')

    def resolve(self, wrapper, kind, revision, *, identity=None):
        a = address(wrapper, kind)
        row = self.rows.get((kind,a['id']))
        if (row is None or row.ordinal != a['ordinal'] or row.birth_revision > revision
                or (identity is not None and row.identity != identity)):
            raise ValueError('invisible or mismatched reference')
        # During cold verification the decoded record is immutable and the
        # referring revision is checked on every edge. The cache is local to
        # one audit, never an authority source for hot saves.
        if self.run_id is not None:
            # The admission fold has already expanded and authenticated each
            # occurrence at its birth. Share that private representation,
            # rather than retaining a second decoded historical value owner.
            # Explicit history/result projections still detach at publication.
            if kind == 'occurrence':
                return self.collections['occurrences'][row.identity]
            key = (kind, row.identity)
            if key not in self._resolved:
                self._resolved[key] = self.decode(row.payload)
            return self._resolved[key]
        return self.expand_occurrence(row) if kind == 'occurrence' else self.decode(row.payload)

    def expand_occurrence(self, row):
        wrapper = self.decode(row.payload)
        if type(wrapper) is dict and tuple(wrapper) == ('inline',):
            return wrapper['inline']
        body = self.resolve(wrapper, 'body', row.birth_revision)
        if type(body) is not dict or body.get('role') not in ('semantic.value', 'submission.result'):
            raise ValueError('invalid occurrence result source')
        value_row = self.rows.get(('value', row.identity))
        if value_row is None or value_row.birth_revision > row.birth_revision:
            raise ValueError('occurrence result producer missing')
        producer = self.decode(value_row.payload)
        if producer.get('producer_operation_id') != body.get('operation_id'):
            raise ValueError('occurrence result producer mismatch')
        if body['role'] == 'submission.result':
            self.check_submission_source(wrapper, body, row.birth_revision)
        return body['value']

    def check_submission_source(self, wrapper, body, revision):
        if tuple(body) != ('role','submission_id','operation_id','capture_id','value'):
            raise ValueError('invalid submission result body')
        submission = self.rows.get(('submission', submission_key(body['submission_id'])))
        if submission is None or submission.birth_revision > revision:
            raise ValueError('result source submission missing')
        source = self.decode(submission.payload)['body']
        if (source['id'] != body['submission_id'] or source['result'] != wrapper
                or source['operation_id'] != body['operation_id']
                or source['capture_id'] != body['capture_id']):
            raise ValueError('result provenance mismatch')

    def expand_submission(self, row):
        value = self.decode(row.payload)
        body = dict(value['body'])
        if type(body['id']) is not str or submission_key(body['id']) != row.identity:
            raise ValueError('submission identity mismatch')
        wrapper = body['result']
        if wrapper == {'inline': None}:
            body['result'] = None
        else:
            result = self.resolve(wrapper, 'body', row.birth_revision)
            if (type(result) is not dict or tuple(result) != ('role','submission_id','operation_id','capture_id','value')
                    or result['role'] != 'submission.result' or result['submission_id'] != body['id']
                    or result['operation_id'] != body['operation_id'] or result['capture_id'] != body['capture_id']):
                raise ValueError('submission result provenance mismatch')
            body['result'] = result['value']
        return {**value, 'body': body}

    def expand_capture(self, value, revision):
        result = dict(value)
        for field in ('prior', 'invocation', 'subject'):
            wrapper = value[field]
            if wrapper == {'inline': None} and field == 'subject':
                result[field] = None
                continue
            if type(wrapper) is not dict or type(wrapper.get('ref')) is not dict:
                raise ValueError('invalid capture reference')
            kind = wrapper['ref'].get('kind')
            if kind == 'occurrence':
                result[field] = self.resolve(wrapper, kind, revision, identity=value['prior_id'])
            elif kind == 'body' and field != 'prior':
                body = self.resolve(wrapper, kind, revision)
                if (type(body) is not dict or tuple(body) != ('role','operation_id','capture_id','value')
                        or body['role'] != 'capture.' + field or body['operation_id'] != value['operation_id']
                        or body['capture_id'] != value['id']):
                    raise ValueError('capture body role or scope mismatch')
                result[field] = body['value']
            else:
                raise ValueError('invalid capture reference kind')
        if 'prompt' in value:
            wrapper = value['prompt']
            if wrapper == {'inline': None}:
                result['prompt'] = None
            else:
                body = self.resolve(wrapper, 'body', revision)
                if (type(body) is not dict or tuple(body) != ('role','operation_id','capture_id','value')
                        or body['role'] != 'capture.prompt' or body['operation_id'] != value['operation_id']
                        or body['capture_id'] != value['id'] or not (type(body['value']) is str or (
                            type(body['value']) is dict and body['value'].get('version') == 'rw165.packet/1'
                            and 'communication' in self._manifest['bindings'][self._nodes[value['node']]['binding']]))):
                    raise ValueError('invalid captured prompt')
                result['prompt'] = body['value']
        return result

    def expand_request(self, value, revision):
        result = dict(value)
        subject = dict(value['subject'])
        row = self.rows.get(('capture', subject.get('capture_id')))
        if row is None or row.birth_revision > revision:
            raise ValueError('request capture missing or invisible')
        capture = self.decode(row.payload)
        if capture['operation_id'] != value['operation_id']:
            raise ValueError('request/capture scope mismatch')
        for field, source in (('input', 'invocation'), ('subject', 'subject'), ('prompt', 'prompt')):
            if field not in subject:
                continue
            wrapper = subject[field]
            if type(wrapper) is dict and tuple(wrapper) == ('inline',):
                subject[field] = wrapper['inline']
                continue
            if wrapper != capture.get(source) or type(wrapper) is not dict or tuple(wrapper) != ('ref',):
                raise ValueError('request reference not bound to its capture')
            kind = wrapper['ref']['kind']
            body = self.resolve(wrapper, kind, row.birth_revision,
                                identity=capture['prior_id'] if kind == 'occurrence' else None)
            if kind == 'body':
                if (type(body) is not dict or tuple(body) != ('role','operation_id','capture_id','value')
                        or body['role'] != 'capture.' + source or body['operation_id'] != value['operation_id']
                        or body['capture_id'] != capture['id']):
                    raise ValueError('request source role mismatch')
                body = body['value']
            elif kind != 'occurrence' or source == 'prompt':
                raise ValueError('request source kind mismatch')
            subject[field] = body
        result['subject'] = subject
        return result

    def expand_result(self, field, wrapper, revision, capture, operation_id):
        if type(wrapper) is not dict or tuple(wrapper) != ('inline',):
            raise ValueError('invalid result wrapper')
        value = wrapper['inline']
        if value is None:
            return None
        value = dict(value)
        key = 'value' if field == 'semantic' else 'result'
        address_value = value[key]
        if address_value == {'inline': None}:
            value[key] = None
            return value
        body = self.resolve(address_value, 'body', revision)
        scope = operation_id if capture is None else capture['operation_id']
        capture_id = None if capture is None else capture['id']
        if (type(body) is not dict or body.get('operation_id') != scope
                or body.get('capture_id') != capture_id):
            raise ValueError('result body scope mismatch')
        if body.get('role') == 'submission.result':
            self.check_submission_source(address_value, body, revision)
            if field == 'effective' and (not value.get('result_refs') or body['submission_id'] != value['result_refs'][0]):
                raise ValueError('effective result source mismatch')
        elif field != 'semantic' or tuple(body) != ('role','operation_id','capture_id','value') or body.get('role') != 'semantic.value':
            raise ValueError('invalid result role')
        value[key] = body['value']
        return value

    def expand_terminal(self, wrapper, revision, current_id):
        if type(wrapper) is not dict or tuple(wrapper) != ('inline',):
            raise ValueError('invalid terminal wrapper')
        value = wrapper['inline']
        if value is None:
            return None
        if type(value) is not dict:
            raise ValueError('invalid terminal value')
        terminal = dict(value)
        if 'output' in terminal:
            output = terminal['output']
            if output == {'inline': None}:
                terminal['output'] = None
            elif isinstance(output, dict) and isinstance(output.get('ref'), dict):
                kind = output['ref'].get('kind')
                if kind == 'occurrence':
                    terminal['output'] = self.resolve(output, kind, revision, identity=current_id)
                elif kind == 'body':
                    body = self.resolve(output, kind, revision)
                    if type(body) is not dict or tuple(body) != ('role','value') or body['role'] != 'terminal.output':
                        raise ValueError('terminal output role mismatch')
                    terminal['output'] = body['value']
                else:
                    raise ValueError('invalid terminal output kind')
            else:
                raise ValueError('invalid terminal output wrapper')
        return terminal

    def expand(self, root, revision, run_id, *, include_history=True):
        if (type(root) is not dict or type(root.get('format')) is not int or root['format'] not in FORMATS
                or tuple(root) != root_fields(root['format'], physical=True)
                or root['run_id'] != run_id or self.first is None):
            raise ValueError('invalid logical root')
        out = {}
        for field in FIELDS:
            if field in HISTORY:
                if include_history:
                    out[field] = self.collections[field]
            elif field == 'definition':
                out[field] = self.resolve(root[field], 'definition', revision, identity='0')
            elif field in ('original','value'):
                out[field] = self.resolve(root[field], 'occurrence', revision,
                                          identity=self.first if field == 'original' else root['value_id'])
            elif field in ('semantic','effective'):
                out[field] = self.expand_result(field, root[field], revision, out['capture'], root['activation_id'])
            elif field == 'terminal':
                out[field] = self.expand_terminal(root[field], revision, root['value_id'])
            elif field in BODY_FIELDS or field in ('capture','request'):
                wrapper = root[field]
                if wrapper == {'inline': None}:
                    out[field] = None
                    continue
                kind = field if field in ('capture','request') else 'body'
                val = self.resolve(wrapper,kind,revision)
                if kind == 'body':
                    cap = out['capture']
                    scope = root['activation_id'] if cap is None else cap['operation_id']
                    capture_id = None if cap is None else cap['id']
                    if (type(val) is not dict or tuple(val) != ('role','operation_id','capture_id','value')
                            or val['role'] != field or val['operation_id'] != scope or val['capture_id'] != capture_id):
                        raise ValueError('body role or scope mismatch')
                    val = val['value']
                else:
                    row = self.rows[(kind, address(wrapper, kind)['id'])]
                    if kind == 'capture':
                        val = self.expand_capture(val, row.birth_revision)
                    else:
                        val = self.expand_request(val, row.birth_revision)
                    key = 'id' if kind == 'capture' else 'request_id'
                    if val[key] != address(wrapper,kind)['id']:
                        raise ValueError('capture/request identity mismatch')
                    # The accepted terminal wrapper may retain the last capture
                    # after the coordinator clears the active operation. It
                    # cannot be used for continuation in closing/ended state.
                    inactive_capture = (kind == 'capture' and root['activation_id'] is None
                                        and root['state'] in ('closing', 'ended')
                                        and root['terminal'] != {'inline': None})
                    if not inactive_capture and val['operation_id'] != root['activation_id']:
                        raise ValueError('capture/request scope mismatch')
                out[field] = val
            else:
                out[field] = deepcopy(root[field])
        scoped = root['format'] in SCOPED_FORMATS
        if scoped != (out['definition']['format'] == 3):
            raise ValueError('mixed root and definition versions')
        if scoped:
            from ._scoped_audit import check_attempt, check_nonentry
            from ._authority_audit import check as check_authority
            from ._case_audit import CaseIndex, check as check_cases
            if self._case_index is None:
                self._case_index = CaseIndex()
            for key in SCOPED_FIELDS:
                out[key] = root[key]
            if 'plan' in root:
                out['plan'] = root['plan']
            previous = self._last_scoped
            check_attempt(previous, out, revision)
            events = self.collections['events']
            delta = events[self._last_authority_event:]
            self._last_issue_policy = check_authority(previous, out, revision, delta, self._last_issue_policy)
            self._last_authority_event = len(events)
            operation = root['activation_id']
            if out['phase'] == 'intent' and out['attempt'] and out['attempt']['revision'] == revision:
                self._intent_consent = (previous['request'] or {}).get('expires_at')
            if check_nonentry(previous, out, revision, delta, self._intent_consent,
                              unresolved=bool(self._unresolved),
                              conflict=operation in self._settled_ops or operation in self._receipt_ops):
                self._nonentries.add(operation)
            settlement = self.rows.get(('settlement', operation))
            # At reservation the live scheduler admits only an operation of
            # the current order, before its chart origin has been recorded.
            # Case postings from this root are installed only after the check.
            worker = self._plan_origin is None and operation in self._plan_worker_ops
            out['scope'] = check_cases(None if previous is None else previous['scope'], out,
                    revision, previous=previous, unresolved=bool(self._unresolved), index=self._case_index,
                    worker_plan=self._plan if worker else None,
                    eligibility_changed=bool(self._resource_dirty or self._plan_new_delta),
                    evidence=self._case_evidence.get(operation, ()),
                    settlement=None if settlement is None else self.decode(settlement.payload))
            # Only the latest view is retained. Collections belong to the
            # projection itself and cannot be changed by later physical roots.
            self._last_scoped = {k: v for k, v in out.items() if k not in HISTORY}
        summary = inspection_summary(out)
        settlement = self.rows.get(('settlement', root['activation_id']))
        summary['settlement'] = None if settlement is None else ref(settlement)
        if root['_inspection'] != summary:
            raise ValueError('inspection summary mismatch')
        if root['_unresolved'] != sorted(self._unresolved):
            raise ValueError('unresolved resource projection mismatch')
        # Raw representation projections have no authenticated run or event contract.
        if self.run_id is not None:
            from ._clock import clock_prefix
            if self._prior_clock is None:
                events = self.collections['events']
                if not events or events[0]['kind'] != 'run.started':
                    raise ValueError('missing run.started')
                limits = events[0]['data']['limits']
            else:
                limits = None
            self._prior_clock = clock_prefix(self._prior_clock, out, out['definition'], limits,
                                              custody=scoped and bool(self._unresolved))
        self.validate_prefix(out, root, revision)
        if self.run_id is not None:
            self._verify_plan_root(root, out, revision)
        if root['format'] in PLAN_FORMATS:
            out['plan'] = deepcopy(root['plan'])
        return deepcopy(out) if include_history else out


def projections(history, rows, decode, run_id, *, after=-1, limit=None, encode=None):
    projection = Projection(decode, run_id=run_id if encode is not None else None, encode=encode)
    cursor = 0
    for revision, (raw, _) in enumerate(history):
        while cursor < len(rows) and rows[cursor].birth_revision == revision:
            projection.add(rows[cursor]); cursor += 1
        if revision <= after and encode is not None:
            projection.expand(decode(raw), revision, run_id, include_history=False)
        if revision > after:
            yield revision, projection.expand(decode(raw),revision,run_id)
            if limit is not None:
                limit -= 1
                if not limit:
                    return


def audit_projection(history, rows, decode, encode, run_id, *, capture_slots=None, return_projection=False):
    """Verify each historical root's closure at its own revision, fold once."""
    projection = Projection(decode, run_id=run_id, encode=encode, capture_slots=capture_slots)
    cursor = 0
    last = None
    for revision, (raw, _) in enumerate(history):
        while cursor < len(rows) and rows[cursor].birth_revision == revision:
            projection.add(rows[cursor])
            cursor += 1
        last = projection.expand(decode(raw), revision, run_id,
                                 include_history=revision == len(history) - 1)
    if cursor != len(rows) or last is None:
        raise ValueError('incomplete logical history')
    return (last, projection) if return_projection else last


class AuditFold:
    """Private disposable logical fold for the full physical snapshot audit.

    Retains the verified logical records and indexes needed by replay, but
    not the earlier physical roots or frame dictionaries. Never exposes a
    partly verified history. A caller must discard this object on failure.
    """

    def __init__(self, decode, encode, run_id, *, capture_slots=None):
        self.projection = Projection(decode, run_id=run_id, encode=encode,
                                     capture_slots=capture_slots)
        self.run_id = run_id
        self._revision = -1
        self._last = None
        self._finished = False

    def add_revision(self, revision, raw, suffix):
        if self._finished or type(revision) is not int or revision != self._revision + 1:
            raise ValueError('noncontiguous logical history')
        # The previous root has not been retained. Each prefix is validated
        # once, with its own exact suffix, before accepting the next revision.
        for row in suffix:
            if row.birth_revision != revision:
                raise ValueError('record outside logical revision')
            self.projection.add(row)
        root = self.projection.decode(raw)
        self._last = self.projection.expand(root, revision, self.run_id,
                                            include_history=False)
        self._revision = revision

    def finish(self, checkpoint):
        if (self._finished or self._last is None or checkpoint.run_id != self.run_id
                or checkpoint.revision != self._revision):
            raise ValueError('incomplete logical history')
        # Physical audit has already verified the final root against the head.
        # Do not re-run the stateful prefix validator on that root. Assemble
        # the same ordered fields as the eager reference and detach once.
        out = {field: self.projection.collections[field] if field in HISTORY
               else self._last[field] for field in FIELDS}
        if self._last['format'] in SCOPED_FORMATS:
            out.update({k: self._last[k] for k in SCOPED_FIELDS})
        if 'plan' in self._last:
            out['plan'] = self._last['plan']
        self._finished = True
        self._last = None
        return deepcopy(out)

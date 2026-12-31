"""Inert scoped approval checks over successive acknowledged roots.

The store authenticates captures and receipts. This fold checks the native
lifetime, policy intersection, source and continuation independently of the
live coordinator. It never evaluates a predicate.
"""
import math
from ._codec import ordered_bytes
from ._scheduled_contract import verify_ordered_subject


def _duration(value):
    if type(value) not in (float, int) or value <= 0 or not math.isfinite(value):
        raise ValueError("invalid approval duration")
    return value


def _limit(root, request, timer, observation=None):
    definition = root['definition']
    value = definition['scope']['resolved'][request['node']]
    if request['purpose'] == 'procedural':
        if root['approval_timeout'] is not None:
            raise ValueError('a procedural gate cannot carry operational authority')
        return value['gate_seconds']['seconds']
    policy = definition['policy']
    if (policy is None and definition.get('inherited_policies')
            and root['run_id'].startswith('rw16:child:') and timer['decision_cap'] is not None):
        # The aggregate cap comes from the exact active ancestor rules.
        # No local rule participates in this intersection.
        policy = dict(timeout=300, permits=[], prohibits=[], approvals={}, rules=[])
    if request['purpose'] != 'operational' or policy is None:
        raise ValueError('missing policy')
    caps = [value['approval_seconds']['seconds'], policy['timeout']]
    node = next(n for n in definition['nodes'] if n['node'] == request['node'])
    if node['approval_timeout'] is not None:
        caps.append(node['approval_timeout'])
    if definition.get('inherited_policies'):
        from ._policy_audit import layered_observation
        local = definition['policy']
        if local is not None and 'refusal_scopes' not in local:
            local = dict(local,refusal_scopes=['global']*len(local['rules']))
        result=layered_observation(dict(definition,policy=local),node,observation,root['run_id'])
        if not result.allowed or result.requirement!=request['required_by']:
            raise ValueError('invalid approved scope')
        layers=([local] if local else [])+definition['inherited_policies']
        for dec,active in zip(layers,observation['layers'],strict=True):
            caps.append(_duration(dec['timeout']))
            offset=sum(len(dec[k]) for k in ('permits','prohibits','approvals'))
            for identity in active['rules']:
                index=int(identity)-offset
                if index>=0 and dec['rules'][index][3] is not None:
                    caps.append(_duration(dec['rules'][index][3]))
    if timer['decision_cap'] is not None:
        caps.append(timer['decision_cap'])
    rules = [(k, 'permit', None, None, None) for k in sorted(policy['permits'])]
    rules += [(k, 'prohibit', None, None, None) for k in sorted(policy['prohibits'])]
    rules += [(k, 'approval', v, None, None) for k, v in sorted(policy['approvals'].items())]
    rules += policy['rules']
    possible = []
    for i, (key, mode, principal, cap, predicate) in enumerate(rules):
        kind, name = key.split(':', 1)
        if not (name in node['effects'] if kind == 'effect' else node[kind] == name):
            continue
        if predicate is not None and str(i) not in timer['rules']:
            continue
        possible.append(str(i))
        if mode == 'prohibit' or (mode == 'approval' and principal != request['required_by']):
            raise ValueError('approval contradicts declared policy')
        if mode == 'approval' and cap is not None:
            caps.append(cap)
    if timer['rules'] != possible:
        raise ValueError('incorrect active rule set')
    limit = min(map(_duration, caps))
    if _duration(root['approval_timeout']) != limit:
        raise ValueError('approval grant exceeds active ceiling')
    return limit


def _issue(root, revision, req, timer, issue, policy):
    if (set(timer) != {'version', 'request', 'operation', 'purpose', 'principal', 'origin',
                      'issued_revision', 'domain', 'duration', 'native_expiry', 'entry_expiry',
                      'decision_cap', 'rules'} or timer['version'] != 3
            or type(timer['issued_revision']) is not int or timer['issued_revision'] != revision
            or timer['request'] != req['request_id'] or timer['operation'] != req['operation_id']
            or timer['purpose'] != req['purpose'] or timer['principal'] != req['required_by']
            or timer['domain'] != root['clock']['domain'] or req['node'] != root['node']
            or req['operation_id'] != root['activation_id'] or req['run_id'] != root['run_id']
            or request_scope(req) != (issue['request_id'], issue['purpose'], issue['required_by'])
            or ordered_bytes(req['subject']['timer']) != ordered_bytes(timer)
            or policy is None or policy['allowed'] is not True or timer['rules'] != policy['rules']):
        raise ValueError('unbound approval issue')
    subject = req['subject']
    verify_ordered_subject(subject)
    if (subject['approval_version'] != 3 or subject['ordered_subject_version'] != 3
            or subject['capture_id'] != root['capture']['id']
            or any(subject[k] != req[k] for k in ('purpose', 'required_by', 'node'))):
        raise ValueError('incorrect request scope')
    start = timer['origin']
    if type(start) not in (int, float) or not root['start'] <= start <= root['clock']['lower']:
        raise ValueError('unearned approval origin')
    duration = _limit(root, req, timer, policy)
    native = None if duration is None else start + duration
    effective = min((v for v in (native, root['deadline']) if v is not None), default=None)
    if (timer['duration'] != duration or timer['native_expiry'] != native
            or timer['entry_expiry'] != effective or req['expires_at'] != effective
            or native is not None and not start < native < float('inf')):
        raise ValueError('incorrect approval lifetime')


def request_scope(req):
    return req['request_id'], req['purpose'], req['required_by']


def check(previous, root, revision, events, last=None):
    prior = None if previous is None else previous['request']
    decision = None if previous is None else previous['decision']
    active = root['request']
    timer = root['authority']
    # An asynchronous pre-approval drain can itself publish checkpoints.
    # Keep exactly one declaration observation for the same active operation.
    policy = last[1] if last and last[0] == root['activation_id'] else None
    for event in events:
        kind, data = event['kind'], event['data']
        if kind == 'policy.evaluated' and event['operation_id'] == root['activation_id']:
            policy = data
        if kind not in ('approval.requested', 'approval.decided', 'approval.consumed', 'approval.invalidated'):
            continue
        if kind == 'approval.requested':
            if prior is not None or active is None or timer is None:
                raise ValueError('approval issue has no unique pending subject')
            _issue(root, revision, active, timer, data, policy)
            prior = active
        if (prior is None or data['request_id'] != prior['request_id']
                or event['operation_id'] != prior['operation_id']):
            raise ValueError('approval event is not for the outstanding request')
        if kind == 'approval.decided':
            if (decision is not None or data['purpose'] != prior['purpose'] or type(data['approved']) is not bool
                    or data['source'] not in ('manual', 'automatic', 'unspecified')):
                raise ValueError('invalid decision')
            decision = {k: prior[k] for k in ('run_id', 'request_id', 'operation_id', 'purpose', 'subject_digest')}
            decision.update(approved=data['approved'], source=data['source'])
        if kind == 'approval.consumed':
            disposition = data['disposition']
            if data.get('source') != (None if decision is None else decision['source']):
                raise ValueError('incorrect consent source')
            if disposition == 'expired':
                if (prior['expires_at'] is None or root['clock']['lower'] < prior['expires_at']
                        or decision is not None and not decision['approved']):
                    raise ValueError('unproven approval expiry')
            elif decision is None or disposition != ('approved' if decision['approved'] else 'rejected'):
                raise ValueError('consumption differs from decision')
        if kind == 'approval.invalidated':
            if data['purpose'] != prior['purpose'] or (data['reason'] == 'withdrawn' and
                    (decision is not None and not decision['approved'] or root['entered'])):
                raise ValueError('invalid withdrawal')
        if kind in ('approval.consumed', 'approval.invalidated'):
            prior = decision = None
    if (ordered_bytes(active) != ordered_bytes(prior)
            or ordered_bytes(decision) != ordered_bytes(root['decision'])
            or (active is None) != (timer is None)):
        raise ValueError('approval root disagrees with evidence')
    if active is not None:
        if (root['phase'] != 'prepared' or root['requirement'] != active['required_by']
                or root['node'] != active['node']
                or root['activation_id'] != active['operation_id']):
            raise ValueError('approval escaped its activation')
        if previous is not None and previous['request'] is not None and (
                ordered_bytes(previous['authority']) != ordered_bytes(timer)
                or previous['approval_timeout'] != root['approval_timeout']):
            raise ValueError('approval timer renewed')
    return None if policy is None or root['activation_id'] is None else (root['activation_id'], policy)

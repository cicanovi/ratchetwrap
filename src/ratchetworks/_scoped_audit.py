"""Inert declaration and local attempt checks. No resolution or callbacks on read."""
import math


def _duration(seconds, *, absent=False):
    if seconds is None and absent:
        return
    if type(seconds) not in (float, int) or not 0 < seconds or not math.isfinite(seconds):
        raise ValueError('invalid elapsed duration')


def _effective(item, cap, *, absent=False):
    if (type(item) is not dict or set(item) != {'preferred_seconds', 'origin', 'deployment_cap', 'seconds'}
            or item['origin'] not in ('stock', 'deployment', 'workflow', 'binding', 'action', 'node', 'delegated')
            or item['deployment_cap'] != cap):
        raise ValueError('unbound setting')
    preferred = item['preferred_seconds']
    _duration(preferred, absent=absent)
    _duration(item['deployment_cap'], absent=True)
    _duration(item['seconds'], absent=absent)
    candidates = [v for v in (cap, preferred) if v is not None]
    if item['seconds'] != min(candidates, default=None):
        raise ValueError('setting differs from controlling bounds')


def check_declaration(manifest):
    scoped = manifest['format'] == 3
    if scoped != ('scope' in manifest) or scoped != ('environment' in manifest):
        raise ValueError('mixed manifest versions')
    for node in manifest['nodes']:
        if 'schedule' in node and node['schedule']['semantics'] != (3 if scoped else 2):
            raise ValueError('mixed scheduled semantics')
        if scoped != ('interruption_safe' in node):
            raise ValueError('mixed effect semantics')
    if not scoped:
        return
    env = manifest['environment']
    if (type(env) is not dict or set(env) != {'implementation','build','sqlite','platform'}
            or any(type(value) is not str or not value for value in env.values())):
        raise ValueError('missing exact environment')
    scope = manifest['scope']
    if (type(scope) is not dict or type(scope['version']) is not int or scope['version'] != 1
            or any(type(scope[k]) is not int or scope[k] <= 0 for k in ('submission_limit', 'provenance_limit'))
            or type(scope['decision_limit']) is not int or scope['decision_limit'] < 0
            or type(scope['handoff']) is not bool or type(scope['local_refusal']) is not bool
            or scope['terminal_policy'] not in ('hold','block','report')
            or any(scope[k] not in ('hold','end','route') for k in
                   ('failure','mapping_failure','preparation_failure'))):
        raise ValueError('invalid scoped declaration')
    settings = scope['resolved']
    expected = set()
    for node in manifest['nodes']:
        safe = node['interruption_safe']
        if type(safe) is not bool or (safe and node['effect'][0] != 'result_only'):
            raise ValueError('invalid effect declaration')
        if node['kind'] in ('Schedule','Return','Route'):
            continue
        names = {'gate_seconds'} if 'label' in node else {'operation_seconds','approval_seconds'}
        values = settings[node['node']]
        if set(values) != names:
            raise ValueError('invalid node settings')
        for key in names:
            _effective(values[key], scope['caps'][key], absent=key == 'gate_seconds')
        expected.add(node['node'])
    if set(settings) != expected:
        raise ValueError('unexpected resolved node')
    _effective(scope['amendment'], scope['caps']['amendment_seconds'])


def check_attempt(previous, root, revision):
    """An attempt starts at dispatch, before any executor or acquisition."""
    timer = root['attempt']
    if type(root['entered']) is not bool or root['entered'] != (timer is not None):
        raise ValueError('unbound attempt timer')
    if timer is None:
        return
    if (type(timer) is not dict or tuple(timer) != ('operation','origin','expires','domain','revision')
            or timer['operation'] != root['activation_id'] or timer['operation'] is None
            or type(timer['revision']) is not int or type(timer['origin']) not in (int, float)
            or type(timer['expires']) not in (int, float) or not math.isfinite(timer['expires'])
            or timer['origin'] < root['start'] or timer['origin'] > root['clock']['upper']):
        raise ValueError('invalid attempt identity or origin')
    prior = previous and previous['attempt']
    if prior is not None:
        if prior != timer:
            raise ValueError('attempt timer renewed')
        return
    limit = root['definition']['scope']['resolved'][root['node']]['operation_seconds']['seconds']
    if (timer['revision'] != revision or timer['domain'] != root['clock']['domain']
            or timer['expires'] != timer['origin'] + limit or timer['expires'] <= timer['origin']
            or root['phase'] != 'intent' or previous is None
            or root['ledger']['dispatches'] != previous['ledger']['dispatches'] + 1):
        raise ValueError('attempt does not match dispatch')


def check_nonentry(previous, root, revision, events, consent, *, unresolved, conflict):
    """Verify a positive local refusal from its immediately preceding dispatch.

    A legacy observation with no local cause has no route capability. Keep
    the original evidence through a hold, decision and native event.
    """
    reason = 'attempt_expired_before_entry'
    obs = root['observed'] or {}
    old = previous and previous['observed'] or {}
    local = obs.get('reason') == reason
    prior = old.get('reason') == reason
    marks = [e for e in events if e['kind'] == 'operation.not_entered']
    sent = [e for e in events if e['kind'] == 'chart.event_processed'
            and e['data']['event'] == 'not_entered']
    if sent and (not prior or len(sent) != 1 or previous['phase'] != 'event'
                 or previous['event'] != 'not_entered'
                 or sent[0]['operation_id'] != previous['activation_id']):
        raise ValueError('nonentry choice lacks pending event')
    if not local:
        if (root['event'] == 'not_entered' or any(e['data']['reason'] == reason for e in marks)
                or prior and (not sent or root['phase'] != 'ready')):
            raise ValueError('missing local nonentry proof')
        return False
    facts = root['effective'] or {}
    if (not previous or conflict or root['entered'] or root['effect'] != 'not_dispatched'
            or root['request'] or root['decision'] or root['semantic'] or root['evidence']
            or facts.get('effect') or facts.get('result') or root['validation_conflict']
            or root['phase'] not in ('known_nonentry', 'event', 'closing', 'ended')
            or any(previous[k] != root[k] for k in ('ledger', 'value_id', 'node'))
            or previous['activation_id'] != root['activation_id'] and not (
                previous['phase'] == 'closing' and root['phase'] == 'ended'
                and root['state'] == 'ended' and root['activation_id'] is None)
            or root['capture']['id'] != previous['capture']['id']):
        raise ValueError('nonentry conflicts with activation facts')
    if not prior:
        timer = previous['attempt']
        lo, hi = obs.get('lower'), obs.get('upper')
        if (previous['phase'] != 'intent' or not previous['entered'] or previous['observed']
                or previous['cancel_requested'] or previous['terminal'] or root['terminal']
                or timer['revision'] != revision - 1 or previous['clock']['unknown']
                or root['phase'] != 'known_nonentry' or root['cancel_requested']
                or type(lo) not in (float, int) or type(hi) not in (float, int)
                or not previous['clock']['lower'] <= lo <= root['clock']['lower']
                or not previous['clock']['upper'] <= hi <= root['clock']['upper']
                or not timer['expires'] <= lo <= hi
                or any(b is not None and hi >= b for b in (root['deadline'], consent))
                or obs != dict(status='known_not_entered', raw=None, origin='local',
                               reason=reason, lower=lo, upper=hi)
                or len(marks) != 1 or marks[0]['operation_id'] != timer['operation']
                or marks[0]['data']['reason'] != reason
                or not hi - root['start'] <= marks[0]['elapsed'] <= root['clock']['upper']):
            raise ValueError('unearned local attempt expiry')
    elif marks or old != obs or previous['phase'] != 'known_nonentry' and root['phase'] == 'known_nonentry':
        raise ValueError('nonentry observation changed or repeated')
    if (previous['phase'] == 'known_nonentry' and root['phase'] != 'event'
            and any(r['stage'] == 'applied' and r['action'] == 'route_outcome'
                    for r in root['scope']['decisions'])):
        raise ValueError('routed case without event')
    if root['phase'] == 'event' or root['event'] is not None:
        if (root['event'] != 'not_entered' or root['refusal'] != reason
                or not any(e[0] == root['node'] and e[2] == 'not_entered'
                           for e in root['definition']['edges'])):
            raise ValueError('wrong nonentry route')
        if previous['phase'] == 'known_nonentry':
            mode = root['definition']['scope']['failure']
            paid = any(r['action'] == 'route_outcome' and r['stage'] == 'applied'
                       for r in root['scope']['decisions'])
            if (root['phase'] != 'event' or unresolved or root['cleanup'] == 'unconfirmed'
                    or root['cancel_requested'] or mode == 'end' or paid != (mode == 'hold')):
                raise ValueError('unearned nonentry route')
    elif previous['event'] == 'not_entered' or sent:
        raise ValueError('nonentry route lost')
    return not prior

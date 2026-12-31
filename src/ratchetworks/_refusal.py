"""Bounded redacted observations of exact, non-authorizing policy refusals."""
from dataclasses import dataclass
from hashlib import sha256

from ._codec import ordered_bytes
from ._plan_state import order_data, order_from_data
from .plan import PlanError


@dataclass(frozen=True, slots=True)
class RefusalObservation:
    task_id: str
    generation: int
    plan_revision: str
    head: str | None
    proposal_digest: str
    cause: str
    policy_revision: str
    reason: str
    ordinal: int


def identity(order, selection, generation):
    body = order_data(order)
    del body['id']  # ephemeral proposed ID is not a fresh computation
    del body['cause']  # reason text is not a fresh computation
    return sha256(ordered_bytes({'order': body, 'selection': list(selection),
                                 'generation': generation})).hexdigest()


def validate_proposal(state, order, selection):
    if type(selection) is not dict or tuple(selection) not in ((), ('repeat_reason',), ('rebase_reason',)):
        raise PlanError('invalid refused proposal mode')
    extra = order.prerequisites[len(state.plan.dependencies(order.task.id)):]
    kwargs = dict(information=order.information, extra_inputs=extra)
    if 'repeat_reason' in selection:
        expected = state.preview_repeat(order.task.id, selection['repeat_reason'], order.id, **kwargs)
    elif 'rebase_reason' in selection:
        expected = state.preview_rebase(order.task.id, selection['rebase_reason'], order.id, **kwargs)
    else:
        expected = state.make_order(order.task.id, order.id, **kwargs)
    if ordered_bytes(order_data(order)) != ordered_bytes(order_data(expected)):
        raise PlanError('refusal does not describe an exact prospective order')


def observation(state, body):
    if type(body) is not dict or tuple(body) != ('role', 'run_id', 'head', 'node', 'operation_id',
            'order', 'selection', 'policy_revision', 'reason', 'rules', 'ordinal'):
        raise PlanError('invalid local refusal record')
    if body['role'] != 'plan.refusal' or body['reason'] != 'policy_denied' or type(body['ordinal']) is not int or body['ordinal'] < 1:
        raise PlanError('invalid local refusal identity')
    order = order_from_data(body['order'])
    validate_proposal(state, order, body['selection'])
    gen = state._generation.get(order.task.id, 0)
    return RefusalObservation(order.task.id, gen, order.plan_revision, body['head'],
        identity(order, body['selection'], gen), order.cause, body['policy_revision'], body['reason'], body['ordinal'])


def local_policy_scope(manifest, rules):
    """Validate a recorded decision's declaration-level permission to continue.

    Runtime predicate truth is a trusted observed fact, not re-evaluated during
    recovery. A fabricated active rule index cannot grant local continuation.
    """
    if (type(manifest) is not dict or type(rules) is not list
            or any(type(r) is not str for r in rules) or len(set(rules)) != len(rules)):
        return False
    scopes = manifest.get('refusal_scopes')
    declared = manifest.get('rules')
    if type(scopes) is not list or type(declared) is not list or len(scopes) != len(declared):
        return False
    modes = [('permit', 'global')] * len(manifest['permits']) + [('prohibit', 'global')] * len(manifest['prohibits']) + [('approval', 'global')] * len(manifest['approvals'])
    modes += [(r[1], scope) for r, scope in zip(declared, scopes)]
    selected = []
    previous = -1
    for idx in rules:
        if type(idx) is not str or not idx.isascii() or not idx.isdigit() or len(idx) > len(str(len(modes) - 1)):
            return False
        i = int(idx)
        if str(i) != idx or i >= len(modes) or i <= previous:
            return False
        previous = i
        selected.append(modes[i])
    prohibitions = [scope for mode, scope in selected if mode == 'prohibit']
    return bool(prohibitions and all(s == 'local' for s in prohibitions) and any(mode == 'permit' for mode, _ in selected))

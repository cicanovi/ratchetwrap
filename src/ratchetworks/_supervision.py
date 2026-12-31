"""Conservative necessary-selection bound, independent of execution authority.

The caller fixes the authenticated successor and all non-selection authority.
The bound is intentionally incomplete; it does not solve feasibility.
"""
from ._occurrence_index import OccurrenceIndex
from .plan import Plan, PlanError


def _static_closure(plan):
    required = set(plan.required)
    todo = list(required)
    while todo:
        for dep in plan.dependencies(todo.pop()):
            if dep not in required:
                required.add(dep)
                todo.append(dep)
    return required


def _proof_dependencies(index, ref):
    seen, todo = set(), [ref]
    while todo:
        current = todo.pop()
        if current in seen:
            continue
        seen.add(current)
        ev = index.valid.get(current)
        if ev is not None:
            todo.extend(ev.order.prerequisites)
    return seen


def necessary_work(state, successor):
    if type(successor) is not Plan or successor.instance != state.plan.instance:
        raise PlanError('invalid successor for grant supervision')
    if state.active is not None:
        raise PlanError('supervision requires settled predecessor')
    unchanged = {t.id for t in successor.tasks if t.id in state.plan._by_id
                 and t.evidence_identity == state.plan.task(t.id).evidence_identity
                 and successor.dependencies(t.id) == state.plan.dependencies(t.id)}
    cohorts = {t: entries for t, entries in state._cohorts.items() if t in unchanged}
    defaults = {t: ev for t, ev in state._accepted.items() if t in unchanged}
    projection = OccurrenceIndex(successor, cohorts, defaults)
    mandatory = _static_closure(successor)
    # Retained invalid proof can recur. Count a fresh selection only when
    # the designated proof is absent/irreversibly invalid, or the exact proof
    # is masked by an unresolved instruction which cannot be discharged by
    # another task. A different-basis debt does not mask the new default.
    recurrent = projection.recurrent_candidates()
    masks = {i.incumbent: i.task_id for i in state._unresolved_instructions()
             if i.incumbent is not None and i.task_id in unchanged
             and i.incumbent in recurrent}
    base = {t for t in mandatory if t not in projection.designated
            or projection.designated[t] not in recurrent
            or projection.designated[t] in masks}
    residuals = []
    for target in sorted((mandatory - base) & projection.defaults.keys()):
        proof = _proof_dependencies(projection, projection.defaults[target].result)
        blocked = {masks[r] for r in proof if r in masks}
        if blocked:
            # Replacing an intermediate proof cannot change an already
            # earned consumer's exact vector. An upstream action cannot
            # discharge a descendant's queued repeat or unmask its exact
            # incumbent. A selection of the consumer or masked source is
            # therefore necessary on every completion of this objective.
            support = blocked | {target}
            if not support & base:
                residuals.append((1, frozenset(support)))
    # Credit all retained candidates optimistically (even currently invalid),
    # plus one new result per already-counted source selection. Every further
    # source selection can earn at most one new occurrence. Source limits
    # are applied to optimistic supply. Restored retained proofs were already
    # credited, so they cannot make this deficit an overestimate.
    for rule in successor.binding_rules:
        if rule.target not in base or not rule.minimum:
            continue
        credit = 0
        limits = dict(rule.source_limits)
        for source in rule.sources:
            available = len(projection.by_task.get(source, ())) + int(source in base)
            ceiling = limits.get(source, rule.maximum)
            if not rule.allow_multiple:
                ceiling = min(ceiling, 1)
            credit += min(available, ceiling)
        deficit = max(0, rule.minimum - credit)
        if deficit:
            residuals.append((deficit, frozenset(rule.sources)))
    used, extra = set(), 0
    for cost, support in sorted(residuals, key=lambda x: (-x[0], len(x[1]), tuple(sorted(x[1])))):
        if support and not used & support:
            extra += cost
            used.update(support)
    lower = len(base) + extra
    remaining = state.grant - state.selected
    return {'static_minimum_selections': lower, 'remaining_grant': remaining,
            'grant_shortfall': max(0, lower - remaining)}

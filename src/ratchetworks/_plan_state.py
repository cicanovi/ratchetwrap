"""Private plan-state fold (no executor or storage ownership).

The coordinator is the only intended caller. Each record is an exact, validated
transition, not a worker's status claim. Durable admission must bind records to
the owning run's mutation stream and independently verify result provenance.
This module deliberately knows nothing about the statechart or SQLite.
"""
from dataclasses import asdict, dataclass, replace
from collections import defaultdict
from heapq import heappop, heappush
from typing import Literal

from ._occurrence_index import OccurrenceIndex
from .plan import (AcceptedEvidence, BindingRule, CurrentRule, HistoryRule, ReferenceLimits,
                   EligibleTask, SelectionView, Criterion, EvidenceRef, Judgment, Plan,
                   PlanError, Task, WorkOrder, _count, _digest, _id, _ids,
                   _json, _check_refs)


def _exact(data, fields):
    if type(data) is not dict or set(data) != set(fields.split()):
        raise PlanError('invalid plan record fields')
    return data


def task_from_data(data):
    if type(data) is not dict:
        raise PlanError('invalid task carrier')
    d = _exact(data, 'id route scope prerequisites criteria priority occurrence_limit attempt_limit payload'
               + (' task_limit' if 'task_limit' in data else '')
               + (' cohort_limit' if 'cohort_limit' in data else ''))
    return Task(d['id'], route=d['route'], scope=d['scope'],
                prerequisites=d['prerequisites'], priority=d['priority'],
                occurrence_limit=d['occurrence_limit'], attempt_limit=d['attempt_limit'],
                task_limit=d.get('task_limit'), cohort_limit=d.get('cohort_limit', 1),
                criteria=[Criterion(**_exact(c, 'id version')) for c in d['criteria']], payload=d['payload'])


def plan_from_data(data):
    optional = ('binding_rules', 'information_sources', 'history_rules', 'current_rules')
    if type(data) is not dict:
        raise PlanError('invalid plan carrier')
    d = _exact(data, 'instance revision tasks required binding_order'
               + ''.join(' ' + k for k in optional if k in data))
    if any(type(d[k]) is not list for k in optional if k in d):
        raise PlanError('invalid plan declaration vector')
    return Plan(d['instance'], d['revision'], [task_from_data(t) for t in d['tasks']],
                required=d['required'], binding_order=d['binding_order'],
                binding_rules=tuple(BindingRule.from_data(r) for r in d.get('binding_rules', ())),
                information_sources=d.get('information_sources', ()),
                history_rules=tuple(HistoryRule.from_data(r) for r in d.get('history_rules', ())),
                current_rules=None if 'current_rules' not in d else tuple(CurrentRule.from_data(r) for r in d['current_rules']))


def _ref_from_data(data):
    return EvidenceRef(**_exact(data, 'task_id order_id value_id settlement_id'))


def order_data(order):
    data = {'id': order.id, 'plan_instance': order.plan_instance,
            'plan_revision': order.plan_revision, 'task': order.task.as_data(),
            'occurrence': order.occurrence, 'attempt': order.attempt,
            'prerequisites': [asdict(r) for r in order.prerequisites], 'cause': order.cause,
            'previous_order_id': order.previous_order_id, 'seed': None if order.seed is None else asdict(order.seed)}
    if order.information:
        data['information'] = [asdict(r) for r in order.information]
    return data


def order_from_data(data):
    if type(data) is not dict:
        raise PlanError('invalid work-order carrier')
    d = _exact(data, 'id plan_instance plan_revision task occurrence attempt prerequisites cause previous_order_id seed'
               + (' information' if 'information' in data else ''))
    return WorkOrder(d['id'], d['plan_instance'], d['plan_revision'], task_from_data(d['task']),
                     d['occurrence'], d['attempt'], tuple(_ref_from_data(r) for r in d['prerequisites']),
                     d['cause'], d['previous_order_id'], None if d['seed'] is None else _ref_from_data(d['seed']),
                     tuple(_ref_from_data(r) for r in d.get('information', ())))


def _judgment_from_data(data):
    d = _exact(data, 'criterion satisfied value_id settlement_id reason')
    return Judgment(Criterion(**_exact(d['criterion'], 'id version')), d['satisfied'],
                    d['value_id'], d['settlement_id'], d['reason'])


def _basis(task, dependencies, generation=0):
    return _digest({'task': task.evidence_identity, 'generation': generation,
                    'dependencies': [asdict(r) for r in dependencies]})


@dataclass(frozen=True, slots=True)
class Disposition:
    """A trusted result for the selected order; no authority in isolation."""
    kind: Literal['accepted', 'blocked', 'deferred']
    reason: str
    result: EvidenceRef | None = None
    judgments: tuple[Judgment, ...] = ()
    basis_local: bool = False
    retain_prior: bool = False
    retain_cohort: bool = False
    withdraw_refs: tuple[EvidenceRef, ...] = ()

    def __post_init__(self):
        if self.kind not in ('accepted', 'blocked', 'deferred'):
            raise PlanError('unknown disposition')
        _id(self.reason)
        if self.result is not None and type(self.result) is not EvidenceRef:
            raise PlanError('invalid result reference')
        if type(self.judgments) is not tuple or any(type(j) is not Judgment for j in self.judgments):
            raise PlanError('invalid disposition judgments')
        _ids(j.criterion.id for j in self.judgments)
        if self.kind == 'accepted' and self.result is None:
            raise PlanError('accepted disposition requires exact evidence')
        if self.judgments and self.result is None:
            raise PlanError('judgments require exact evidence')
        if self.result is not None and any(j.value_id != self.result.value_id or j.settlement_id != self.result.settlement_id for j in self.judgments):
            raise PlanError('judgment basis mismatch')

        _check_refs(self.withdraw_refs)
        for name in ('basis_local', 'retain_prior', 'retain_cohort'):
            if type(getattr(self, name)) is not bool:
                raise PlanError('invalid disposition flag')
        conclusive = self.result is not None and bool(self.judgments) and all(j.satisfied is not None for j in self.judgments)
        if self.basis_local and (self.kind != 'blocked' or not conclusive):
            raise PlanError('basis-local blocker requires earned conclusive diagnostic')
        if self.retain_prior and (self.kind != 'deferred' or not conclusive or self.basis_local):
            raise PlanError('retain-prior requires earned conclusive deferred trial')
        if (self.retain_cohort and self.kind != 'accepted') or (self.withdraw_refs and not self.retain_cohort):
            raise PlanError('withdrawal requires an accepted cohort disposition')

    @classmethod
    def from_data(cls, data):
        if type(data) is not dict:
            raise PlanError('invalid disposition carrier')
        optional = ('basis_local', 'retain_prior', 'retain_cohort', 'withdraw_refs')
        d = _exact(data, 'kind reason result judgments' + ''.join(' ' + k for k in optional if k in data))
        ref = None if d['result'] is None else _ref_from_data(d['result'])
        return cls(d['kind'], d['reason'], ref, tuple(_judgment_from_data(j) for j in d['judgments']),
                   d.get('basis_local', False), d.get('retain_prior', False), d.get('retain_cohort', False),
                   tuple(_ref_from_data(r) for r in d.get('withdraw_refs', ())))

    def as_data(self):
        return {'kind': self.kind, 'reason': self.reason,
                'result': None if self.result is None else asdict(self.result),
                'judgments': [asdict(j) for j in self.judgments],
                **{k: True for k in ('basis_local', 'retain_prior', 'retain_cohort') if getattr(self, k)},
                **({'withdraw_refs': [asdict(r) for r in self.withdraw_refs]} if self.withdraw_refs else {})}


@dataclass(frozen=True, slots=True)
class Instruction:
    """Exact admitted reconsideration; never inferred from a derived view."""
    ordinal: int
    task_id: str
    generation: int
    basis: str
    refs: tuple[EvidenceRef, ...]
    mode: Literal['repeat', 'retry']
    reason: str
    incumbent: EvidenceRef | None
    prior_order_id: str


@dataclass(frozen=True, slots=True)
class InstructionEvent:
    instruction: Instruction
    resolution: Literal['queued', 'discharged', 'superseded', 'reinstated', 'retired']
    cause: str
    new_basis: str | None = None

    def as_data(self):
        instruction = asdict(self.instruction)
        instruction['refs'] = [asdict(ref) for ref in self.instruction.refs]
        return {'instruction': instruction, 'resolution': self.resolution,
                'cause': self.cause, 'new_basis': self.new_basis}


class PlanState:
    """Single serial protected fold. Indexes carry no admission authority."""

    def __init__(self, plan, grant, *, routes, scope, limits=None,
                 grant_supervision=None, allow_exact_history=False):
        if type(plan) is not Plan:
            raise PlanError('expected plan')
        self.routes, self.scope = _ids(routes), _ids(scope)
        plan.validate_scope(routes=self.routes, scope=self.scope)
        self.limits = ReferenceLimits() if limits is None else limits
        if type(self.limits) is not ReferenceLimits:
            raise PlanError('invalid immutable reference ceilings')
        self.limits.validate(plan)
        if grant_supervision not in (None, 'strict', 'advisory') or type(allow_exact_history) is not bool:
            raise PlanError('invalid supervision or history declaration')
        self.grant_supervision = grant_supervision
        self.allow_exact_history = allow_exact_history
        self._validate_history_authority(plan)
        self.plan = plan
        self.grant = _count(grant)
        self.selected = 0
        self.active = None
        self.pending_return = False
        self.completed = False
        self._accepted = {}  # designated default, including temporarily masked proof
        self._cohorts = {}   # exact retained evidence by task/order
        self._blocked = {}   # currently applicable task-wide or basis-local stop
        self._basis_blockers = {}  # exact (task, basis) -> original order and disposition
        self._judgments = {}
        self._generation = {}
        self._last = {}
        self._sequence = {}
        self._last_by_task = {}
        self._lifetime_caps = {t.id: t.task_limit for t in plan.tasks if t.task_limit is not None}
        self._occurrence_counts = {}
        self._instructions = {}
        # Superseded active entries whose exact proof can become usable again.
        # The original ordinal, authority and mask survive until discharge or
        # proven irreversible invalidation. Indexed by task and original basis.
        self._instruction_debt = {}
        self._instruction_events = []
        self._instruction_ordinal = 0
        self._active_mask = None
        self._selected_refs = {}
        self._history = {}
        self._earned = {}
        self._history_ordinal = 0
        self.isolation = None
        self._case_masks = set()
        self._extra_observation = False
        self._orders = set()
        self._revisions = {plan.revision}
        self._receipts = {}
        self._rebuild()

    def _validate_history_authority(self, plan):
        if not self.allow_exact_history and any(r.exact_picks for r in plan.history_rules):
            raise PlanError('exact historical picks exceed declared authority')

    @property
    def _reopened(self):
        # Read-only compatibility projection for older diagnostic readers.
        return {t: (i.basis, i.mode, i.reason) for t, i in self._instructions.items()}

    @property
    def instruction_events(self):
        return tuple(self._instruction_events)

    @property
    def applicable(self):
        return dict(self._index.effective_defaults)

    def _unresolved_instructions(self):
        yield from self._instructions.values()
        for entries in self._instruction_debt.values():
            yield from entries.values()

    @property
    def carrying(self):
        return self.isolation is not None and bool(self.isolation.reasons)

    def case_change(self, case):
        """Update the affected proofs without disturbing independent reasons."""
        if self.isolation is None:
            if case['status'] == 'carrying':
                raise PlanError('uncommissioned case carry')
            return
        if not self.isolation.change(self.plan, case):
            return
        refs = self._index.by_task.get(case['task'], ())
        if case['status'] == 'carrying':
            self._case_masks.update(refs)
            changed = self._index.set_masks(add=refs)
        else:
            self._case_masks.difference_update(refs)
            remove = {r for r in refs if r != self._active_mask and not self._still_masked(r)}
            changed = self._index.set_masks(remove=remove)
        self._mark(self._opportunities(changed))

    def _still_masked(self, ref):
        if ref is None:
            return False
        current = self._instructions.get(ref.task_id)
        return (ref in self._case_masks or (current is not None and current.incumbent == ref)
                or any(i.incumbent == ref for i in self._instruction_debt.get(ref.task_id, {}).values()))

    def _rebuild(self):
        self.binding_rules = {r.target: r for r in self.plan.binding_rules}
        self._history_rules = {r.target: r for r in self.plan.history_rules}
        self._current_rules = None if self.plan.current_rules is None else {r.target: frozenset(r.sources) for r in self.plan.current_rules}
        self._dependents = defaultdict(set)
        self._positions = {t.id: i for i, t in enumerate(self.plan.tasks)}
        for task in self.plan.tasks:
            for source in self.plan.dependencies(task.id):
                self._dependents[source].add(task.id)
        for rule in self.plan.binding_rules:
            for source in rule.sources:
                self._dependents[source].add(rule.target)
        masks = {i.incumbent for i in self._unresolved_instructions() if i.incumbent is not None}
        if self._active_mask is not None:
            masks.add(self._active_mask)
        self._index = OccurrenceIndex(self.plan, self._cohorts, self._accepted, masks)
        self._applicable = self._index.defaults
        self._valid_occurrences = self._index.valid
        self._eligible = set()
        self._repeatable = set()
        self._dirty = set(self.plan._by_id)
        self._required = frozenset(self.plan.required)
        self._missing_required = set(self._required - self._index.effective_defaults.keys())

    def _opportunities(self, proofs):
        opportunities = set(proofs)
        for source in proofs:
            direct = self._dependents.get(source, ())
            self._index.counters['readiness_edges'] += len(direct)
            opportunities.update(direct)
        return opportunities

    def _mark(self, opportunities):
        # Debts, blockers and spent allowances affect this task. Only
        # changed proofs can invalidate another task's inputs.
        for task in opportunities:
            self._index.counters['dirty_writes'] += 1
            self._dirty.add(task)
            if task in self._required:
                if task in self._index.effective_defaults:
                    self._missing_required.discard(task)
                else:
                    self._missing_required.add(task)

    def _deps(self, task_id, *, settled=False):
        projection = self._applicable if settled else self._index.effective_defaults
        deps = self.plan.dependencies(task_id)
        if any(d not in projection for d in deps):
            return None
        return tuple(projection[d].result for d in deps)

    def _refs_hold(self, task_id, refs, *, settled=False):
        projection = self._applicable if settled else self._index.effective_defaults
        valid = self._index.valid if settled else self._index.effective
        static = self.plan.dependencies(task_id)
        if tuple(r.task_id for r in refs[:len(static)]) != static:
            return False
        if any(t not in projection for t in static) or tuple(projection[t].result for t in static) != refs[:len(static)]:
            return False
        rule = self.binding_rules.get(task_id)
        extra = refs[len(static):]
        if rule is None:
            return not extra
        return (rule.fits(r.task_id for r in extra) and all(r in valid for r in extra)
                and (rule.tracking_mode == 'pinned' or all(r.task_id in projection and projection[r.task_id].result == r for r in extra)))

    def _basis_refs(self, task_id, *, settled=False):
        static = self._deps(task_id, settled=settled)
        if static is None:
            return None
        extra = self._selected_refs.get(task_id, ())
        if task_id not in self.binding_rules:
            return static
        refs = static + extra
        return refs if self._refs_hold(task_id, refs, settled=settled) else None

    def _basis(self, task_id, *, settled=True):
        refs = self._basis_refs(task_id, settled=settled)
        return None if refs is None else _basis(self.plan.task(task_id), refs, self._generation.get(task_id, 0))

    def occurrence_refs(self, task_id):
        self.plan.task(task_id)
        return self._index.refs(task_id)

    def _available_for_rule(self, rule):
        projection = self._index.effective_defaults
        if rule.tracking_mode == 'pinned':
            return tuple(ref for task in rule.sources for ref in self._index.refs(task))
        return tuple(projection[t].result for t in rule.sources if t in projection)

    def _extra(self, task, extra):
        _check_refs(extra)
        rule = self.binding_rules.get(task)
        if rule is None:
            if extra:
                raise PlanError('undeclared binding inputs')
            return ()
        if not rule.fits(r.task_id for r in extra):
            raise PlanError('binding quota or source violation')
        if any(r not in self._index.effective for r in extra):
            raise PlanError('unavailable exact binding evidence')
        if rule.tracking_mode == 'default' and any(self._index.effective_defaults.get(r.task_id) is None or self._index.effective_defaults[r.task_id].result != r for r in extra):
            raise PlanError('binding requires current default')
        return extra

    def _lifetime_available(self, task):
        cap = self._lifetime_caps.get(task)
        return cap is None or self._sequence.get(task, 0) < cap

    def _instruction_ready(self, inst):
        return (inst.generation == self._generation.get(inst.task_id, 0)
                and self._refs_hold(inst.task_id, inst.refs)
                and inst.basis == _basis(self.plan.task(inst.task_id), inst.refs, inst.generation))

    def _ready(self, task_id):
        task = self.plan.task(task_id)
        self._index.counters['readiness_visits'] += 1
        inst = self._instructions.get(task_id)
        if inst is not None:
            prior = self._last.get((task_id, inst.basis))
            return (prior is not None and self._instruction_ready(inst)
                    and (prior.attempt < task.attempt_limit if inst.mode == 'retry' else
                         self._lifetime_available(task_id) and self._basis_occurrences(task_id, inst.basis) < task.occurrence_limit))
        if task_id in self._index.effective_defaults or not self._lifetime_available(task_id):
            return False
        if task_id in self._blocked:
            return False
        if self._deps(task_id) is None:
            return False
        rule = self.binding_rules.get(task_id)
        if rule is not None:
            # The proposal still must present its exact, authorized ordered
            # vector and pass per-basis accounting. This is only readiness.
            return rule.has_minimum(self._available_for_rule(rule))
        if task_id in self._last_by_task:
            basis = self._basis(task_id, settled=False)
            if (task_id, basis) in self._last:
                return False
        return True

    def _can_repeat(self, t):
        if t not in self._index.effective_defaults or t in self._instructions or not self._lifetime_available(t):
            return False
        basis = self._basis(t, settled=False)
        return basis is not None and self._basis_occurrences(t, basis) < self.plan.task(t).occurrence_limit

    def _flush(self, allowed=None):
        # A scoped query must not walk or materialize unrelated dirty work.
        # Global membership is recomputed only when explicitly requested.
        pending = self._dirty if allowed is None else {t for t in allowed if t in self._dirty}
        for t in pending:
            if t not in self.plan._by_id:
                continue
            (self._eligible.add if self._ready(t) else self._eligible.discard)(t)
            (self._repeatable.add if self._can_repeat(t) else self._repeatable.discard)(t)
        if allowed is None:
            self._dirty.clear()
        else:
            self._dirty.difference_update(pending)

    def _filter(self, allowed):
        if allowed is None:
            return None
        result = set(_ids(allowed))
        if not result <= self.plan._by_id.keys():
            raise PlanError('unknown filter or disposition task')
        return result

    def _ordered(self, members, allowed=None):
        selected = members if allowed is None else (t for t in allowed if t in members)
        if self.carrying and (members is self._eligible or members is self._repeatable):
            selected = (t for t in selected if self.isolation.permits(self.plan, t))
        return tuple(sorted(selected, key=self._positions.__getitem__))

    def view(self, *, allowed=None):
        if self.active is not None:
            raise PlanError('active order must be serviced first')
        allow = self._filter(allowed)
        self._flush(allow)
        items = self._ordered(self._eligible, allow)
        return SelectionView(self.plan.instance, self.plan.revision,
                             tuple(self._eligible_task(t) for t in items),
                             selected=self.selected, grant=self.grant)

    def _eligible_task(self, task_id):
        # Retry instructions bind an exact vector. A different current input
        # basis starts fresh, even when a historical judgment remains visible.
        task = self.plan.task(task_id)
        instruction = self._instructions.get(task_id)
        basis = None
        if instruction is not None:
            basis = instruction.basis
        elif task_id in self._last_by_task:
            basis = self._basis(task_id, settled=False)
        last = self._last.get((task_id, basis))
        judgment = self._judgments.get(task_id)
        return EligibleTask(task_id, task.priority, task,
                            attempts_used=0 if last is None else last.attempt,
                            occurrences_used=self._basis_occurrences(task_id, basis),
                            last_disposition=None if judgment is None else judgment[1].kind)

    def batch_readiness(self, *, allowed=None):
        """Free structural query. No author callback, policy or authority.

        An explicit scoped query does not enumerate unrelated ready entries.
        A carried order takes precedence over any new selection. The reported
        global objective is independent of the requested filter.
        """
        allow = self._filter(allowed)
        if self.active is None:
            self._flush(allow)
            eligible = self._ordered(self._eligible, allow)
            repeatable = self._ordered(self._repeatable, allow)
        else:
            eligible = repeatable = ()
        return {**self.summary(), 'eligible': eligible, 'repeatable': repeatable,
                'allowed': None if allow is None else self._ordered(allow),
                'remaining_grant': self.grant-self.selected,
                'scope_conflict': bool(self.active is not None and allow is not None
                                       and self.active.task.id not in allow)}

    def excluded_ready(self, allowed):
        """Explicit excluded-ID output; do not construct unrelated Task views."""
        allow = self._filter(allowed)
        if allow is None:
            return ()
        self._flush()
        return tuple(sorted(t for t in self._eligible - allow if not self.carrying or self.isolation.permits(self.plan,t)))

    def decision_view(self, *, allowed=None, facts=None, sources=()):
        view = self.view(allowed=allowed)
        allow = self._filter(allowed)
        # This public view explicitly contains complete global membership.
        self._flush()
        sources = _ids(sources)
        if len(sources) > self.limits.decision_sources or not set(sources) <= set(self.plan.information_sources):
            raise PlanError('decision observation sources exceed authority')
        targets = self.binding_rules.keys() if allow is None else allow & self.binding_rules.keys()
        if self.carrying:
            targets = ()  # no dynamic binding or selector observations during a carry
        history_targets = self._history_rules.keys() if allow is None else allow & self._history_rules.keys()
        return replace(view, selected=self.selected, grant=self.grant, facts=facts,
                       global_eligible=self._ordered(self._eligible), global_repeatable=self._ordered(self._repeatable),
                       repeatable=self._ordered(self._repeatable, allow),
                       observations=tuple((t, self.information_ref(t)) for t in sources),
                       alternative_sources=tuple((t, self._available_for_rule(self.binding_rules[t])) for t in sorted(targets, key=self._positions.__getitem__)),
                       historical=tuple((t, self.historical_refs(t)) for t in sorted(history_targets, key=self._positions.__getitem__)),
                       required_satisfied=self.required_satisfied)

    def information_ref(self, task):
        if self.carrying or task not in self.plan.information_sources:
            return None
        ev = self._index.effective_defaults.get(task)
        if ev is not None:
            return ev.result
        record = self._judgments.get(task)
        if record is not None and task not in self._instructions and not self._still_masked(record[1].result) and self._refs_hold(task, record[0].prerequisites):
            return record[1].result
        return None

    def historical_refs(self, target):
        self.plan.task(target)
        rule = self._history_rules.get(target)
        if rule is None:
            return ()
        sources = rule.sources
        if self.carrying:
            if not self.isolation.permits(self.plan, target):
                return ()
            sources = tuple(t for t in sources if self._detached_history(target, t))
        candidates = [(ordinal, ref) for t in sources for generation, ordinal, ref in self._history.get(t, ())
                      if generation == self._generation.get(t, 0)]
        return tuple(ref for _, ref in sorted(candidates)[-rule.maximum:])

    def _detached_history(self, target, source):
        # A history rule can supply another observation of an already closed
        # predecessor. It cannot introduce a new footprint or satisfy a debt.
        return (source in self.plan.dependencies(target)
                and self.isolation.permits(self.plan, source)
                and self.isolation.permits(self.plan, target))

    def validate_information(self, references, target):
        _check_refs(references)
        if self.carrying and any(not self._detached_history(target, r.task_id) for r in references):
            raise PlanError('diagnostic reference outside closed predecessor set')
        if len(references) > self.limits.information_per_delivery:
            raise PlanError('information delivery count exceeds ceiling')
        current = self.plan.information_sources if self._current_rules is None else self._current_rules.get(target, ())
        rule = self._history_rules.get(target)
        history = None
        count = 0
        for ref in references:
            if ref.task_id in current and self.information_ref(ref.task_id) == ref:
                continue
            if rule is None or ref.task_id not in rule.sources:
                raise PlanError('undeclared information recipient or source')
            if rule.exact_picks and self.allow_exact_history:
                ok = self._earned.get(ref.order_id) == (self._generation.get(ref.task_id, 0), ref)
            else:
                if history is None:
                    history = set(self.historical_refs(target))
                ok = ref in history
            if not ok:
                raise PlanError('stale or unearned historical information')
            count += 1
        if rule is not None and count > rule.maximum:
            raise PlanError('historical recipient count exceeds ceiling')
        return references

    def _construct_order(self, task_id, order_id, *, allowed=None, information=(), extra_inputs=(), instruction=None, rebase=None):
        _id(order_id)
        if self.active is not None or self.selected >= self.grant:
            raise PlanError('active order or selection grant prevents new selection')
        allow = self._filter(allowed)
        task = self.plan.task(task_id)
        if allow is not None and task_id not in allow:
            raise PlanError('selector proposed outside filter')
        if order_id in self._orders:
            raise PlanError('order identity already committed')
        if self.carrying:
            self.isolation.require(self.plan, task_id)
        self.validate_information(information, task_id)
        inst = self._instructions.get(task_id) if instruction is None else instruction
        deps = self._deps(task_id)
        if deps is None:
            raise PlanError('unavailable static prerequisites')
        if inst is not None:
            if rebase is not None or not self._instruction_ready(inst):
                raise PlanError('queued instruction not serviceable')
            if extra_inputs and deps + self._extra(task_id, extra_inputs) != inst.refs:
                raise PlanError('queued instruction exact basis differs')
            refs = inst.refs
        else:
            refs = deps + self._extra(task_id, extra_inputs)
        basis = _basis(task, refs, self._generation.get(task_id, 0))
        prior = self._last.get((task_id, basis))
        seed = None
        if inst is not None:
            if prior is None or basis != inst.basis:
                raise PlanError('queued instruction prior order missing')
            cause = inst.reason
            if inst.mode == 'retry':
                if prior.attempt >= task.attempt_limit:
                    raise PlanError('retry allowance exhausted')
                occurrence, attempt = prior.occurrence, prior.attempt + 1
            else:
                if self._basis_occurrences(task_id, basis) >= task.occurrence_limit:
                    raise PlanError('repeat allowance exhausted')
                occurrence, attempt = self._sequence.get(task_id, 0) + 1, 1
                seed = inst.incumbent
        elif rebase is not None:
            _id(rebase)
            record = self._judgments.get(task_id)
            if task_id not in self.binding_rules or record is None or (task_id not in self._index.effective_defaults and not record[1].basis_local) or record[0].prerequisites == refs:
                raise PlanError('rebase requires an existing conclusive alternative basis')
            if self._basis_occurrences(task_id, basis) >= task.occurrence_limit:
                raise PlanError('rebase basis allowance exhausted')
            occurrence, attempt, cause = self._sequence.get(task_id, 0) + 1, 1, rebase
        else:
            if task_id in self._index.effective_defaults or task_id in self._blocked or prior is not None:
                raise PlanError('unchanged attempted basis requires authorized reopening')
            occurrence, attempt, cause = self._sequence.get(task_id, 0) + 1, 1, 'new_basis'
        if attempt == 1 and not self._lifetime_available(task_id):
            raise PlanError('task lifetime allowance exhausted')
        # Admission itself suspends an exact incumbent. Do not accept a
        # causal vector whose proof would cease to be available at that very
        # selection. Historical information is not part of this vector.
        current = self._accepted.get(task_id)
        mask = inst.incumbent if inst is not None else (None if current is None else current.result)
        if mask is not None and mask not in self._index.masked and self._index.inputs_affected(refs, (mask,)):
            raise PlanError('selection would suspend causal input')
        return WorkOrder(order_id, self.plan.instance, self.plan.revision, task, occurrence, attempt,
                         refs, cause, self._last_by_task.get(task_id), seed, information)

    def make_order(self, task_id, order_id, *, allowed=None, information=(), extra_inputs=()):
        return self._construct_order(task_id, order_id, allowed=allowed, information=information, extra_inputs=extra_inputs)

    def _prepare_instruction(self, task_id, mode, reason):
        if self.carrying:
            self.isolation.require(self.plan, task_id)
        if self.active is not None or task_id in self._instructions:
            raise PlanError('cannot reopen active or already queued task')
        task = self.plan.task(task_id)
        refs = self._basis_refs(task_id, settled=True)
        if refs is None:
            raise PlanError('no settled basis to reopen')
        generation = self._generation.get(task_id, 0)
        basis = _basis(task, refs, generation)
        prior = self._last.get((task_id, basis))
        incumbent = self._applicable.get(task_id)
        if prior is None:
            raise PlanError('no prior unchanged occurrence to reopen')
        _id(reason)
        if mode == 'retry':
            if incumbent is not None or prior.attempt >= task.attempt_limit:
                raise PlanError('retry unavailable')
        elif mode == 'repeat':
            if incumbent is None or self._basis_occurrences(task_id, basis) >= task.occurrence_limit or not self._lifetime_available(task_id):
                raise PlanError('repeat unavailable')
        else:
            raise PlanError('unsupported reopening mode')
        return Instruction(self._instruction_ordinal + 1, task_id, generation, basis, refs, mode, reason,
                           None if incumbent is None else incumbent.result, prior.id)

    def _queue(self, inst):
        self._instruction_ordinal = inst.ordinal
        self._instructions[inst.task_id] = inst
        self._instruction_events.append(InstructionEvent(inst, 'queued', inst.reason))
        affected = self._index.set_masks(add=(() if inst.incumbent is None else (inst.incumbent,)))
        self._mark(self._opportunities(affected) | {inst.task_id})
        self.completed = False

    def reopen(self, task_id, mode, reason):
        self._queue(self._prepare_instruction(task_id, mode, reason))

    def preview_repeat(self, task_id, reason, order_id, *, allowed=None, information=(), extra_inputs=()):
        inst = self._prepare_instruction(task_id, 'repeat', reason)
        return self._construct_order(task_id, order_id, allowed=allowed, information=information,
                                     extra_inputs=extra_inputs, instruction=inst)

    def preview_rebase(self, task_id, reason, order_id, *, allowed=None, information=(), extra_inputs=()):
        return self._construct_order(task_id, order_id, allowed=allowed, information=information,
                                     extra_inputs=extra_inputs, rebase=reason)

    def _accept_selection(self, order):
        task_id = order.task.id
        basis = _basis(order.task, order.prerequisites, self._generation.get(task_id, 0))
        self._orders.add(order.id)
        if order.information and any(r.task_id not in self.plan.dependencies(task_id) for r in order.information):
            # Unbounded historical provenance is outside the closed handoff lane.
            self._extra_observation = True
        self._last[(task_id, basis)] = order
        if order.attempt == 1:
            key = (task_id, basis)
            self._occurrence_counts[key] = self._occurrence_counts.get(key, 0) + 1
            self._sequence[task_id] = order.occurrence
        self._last_by_task[task_id] = order.id
        self.selected += 1
        self.completed = False
        self.active = order
        inst = self._instructions.pop(task_id, None)
        if inst is not None:
            self._instruction_events.append(InstructionEvent(inst, 'discharged', order.id))
        self._blocked.pop(task_id, None)
        self._basis_blockers.pop((task_id, basis), None)
        ev = self._accepted.get(task_id)
        self._active_mask = inst.incumbent if inst is not None else (None if ev is None else ev.result)
        affected = self._index.set_masks(add=(() if self._active_mask is None else (self._active_mask,)))
        # Crucially, the committed basis is unchanged during a trial.
        self._mark(self._opportunities(affected) | {task_id})

    def select(self, order, *, allowed=None):
        if type(order) is not WorkOrder:
            raise PlanError('expected frozen work order')
        extra = order.prerequisites[len(self.plan.dependencies(order.task.id)):]
        if order != self.make_order(order.task.id, order.id, allowed=allowed, information=order.information, extra_inputs=extra):
            raise PlanError('stale or invalid frozen order')
        self._accept_selection(order)

    def select_repeat(self, order, reason):
        if type(order) is not WorkOrder:
            raise PlanError('expected frozen work order')
        inst = self._prepare_instruction(order.task.id, 'repeat', reason)
        extra = order.prerequisites[len(self.plan.dependencies(order.task.id)):]
        if order != self._construct_order(order.task.id, order.id, information=order.information, extra_inputs=extra, instruction=inst):
            raise PlanError('stale repeat order')
        self._queue(inst)
        self._accept_selection(order)

    def select_rebase(self, order, reason):
        if type(order) is not WorkOrder:
            raise PlanError('expected frozen work order')
        extra = order.prerequisites[len(self.plan.dependencies(order.task.id)):]
        if order != self.preview_rebase(order.task.id, reason, order.id, information=order.information, extra_inputs=extra):
            raise PlanError('stale rebase order')
        self._accept_selection(order)

    def _basis_occurrences(self, task_id, basis):
        return self._occurrence_counts.get((task_id, basis), 0)

    @staticmethod
    def _proof_can_recur(index, refs):
        """Conservative reachability: a removed exact witness cannot be minted
        again. A merely invalid retained witness may recur; do not guess.
        This checks only the exact ancestral closure, never unrelated tasks.
        """
        seen, todo = set(), list(refs)
        while todo:
            ref = todo.pop()
            if ref in seen:
                continue
            seen.add(ref)
            index.counters['recurrence_visits'] += 1
            ev = index.candidates.get(ref)
            if ev is None:
                return False
            index.counters['recurrence_edges'] += len(ev.order.prerequisites)
            todo.extend(ev.order.prerequisites)
        return True

    def _instruction_can_recur(self, inst):
        return (inst.task_id in self.plan._by_id
                and inst.generation == self._generation.get(inst.task_id, 0)
                and self._proof_can_recur(self._index, inst.refs + (() if inst.incumbent is None else (inst.incumbent,))))

    def _close_instruction(self, inst, cause, *, from_debt=False):
        task = inst.task_id
        if from_debt:
            entries = self._instruction_debt[task]
            del entries[inst.basis]
            if not entries:
                del self._instruction_debt[task]
        else:
            del self._instructions[task]
        self._instruction_events.append(InstructionEvent(inst, 'retired', cause))
        affected = set()
        ref = inst.incumbent
        if ref is not None and not self._still_masked(ref):
            affected.update(self._index.set_masks(remove=(ref,)))
        return affected

    def _resolve_committed_changes(self, proofs, cause, *, inspect=()):
        affected = self._opportunities(proofs) | set(inspect)
        # Only settled changes may supersede active entries. Keep a durable
        # unresolved debt where the exact proof can recur; don't delete an
        # earned occurrence simply because its current basis changed.
        todo, queued = [], set()
        def schedule(tasks):
            for task in tasks:
                if task in self._positions and task not in queued:
                    queued.add(task)
                    heappush(todo, (self._positions[task], task))
        schedule(affected)
        while todo:
            _, task = heappop(todo)
            queued.remove(task)
            inst = self._instructions.get(task)
            if inst is not None and (inst.generation != self._generation.get(task, 0)
                                     or not self._refs_hold(task, inst.refs, settled=True)):
                if self._instruction_can_recur(inst):
                    del self._instructions[task]
                    self._instruction_debt.setdefault(task, {})[inst.basis] = inst
                    self._instruction_events.append(InstructionEvent(inst, 'superseded', cause, self._basis(task, settled=True)))
                else:
                    changed = self._close_instruction(inst, cause)
                    changed = self._opportunities(changed)
                    schedule(changed - {task})
                    affected.update(changed)
            debts = self._instruction_debt.get(task, {})
            for pending in sorted(debts.values(), key=lambda i: i.ordinal):
                if not self._instruction_can_recur(pending):
                    changed = self._close_instruction(pending, cause, from_debt=True)
                    changed = self._opportunities(changed)
                    schedule(changed - {task})
                    affected.update(changed)
            if task not in self._instructions:
                # At most one serial active entry; other unresolved exact
                # debts stay masked. Reinstatement doesn't renew any cap.
                candidates = [i for i in self._instruction_debt.get(task, {}).values()
                              if self._refs_hold(task, i.refs, settled=True)]
                if candidates:
                    inst = min(candidates, key=lambda i: i.ordinal)
                    entries = self._instruction_debt[task]
                    del entries[inst.basis]
                    if not entries:
                        del self._instruction_debt[task]
                    self._instructions[task] = inst
                    self._instruction_events.append(InstructionEvent(inst, 'reinstated', cause, inst.basis))
            if task in self._blocked:
                prior = self._judgments.get(task)
                # A task-wide stop is not implicitly converted into a new
                # opportunity by another task's changed causal basis.
                if prior is not None and prior[1].basis_local and not self._refs_hold(task, prior[0].prerequisites, settled=True):
                    self._blocked.pop(task, None)
            if task not in self._blocked and task not in self._index.defaults:
                # Look up exactly the current basis, not a historical scan.
                # A previously unavailable local blocker can become current
                # again without a new selection or an allowance refund.
                if task in self._last_by_task:
                    basis = self._basis(task, settled=True)
                    previous = self._basis_blockers.get((task, basis))
                    if previous is not None:
                        self._judgments[task] = previous
                        self._blocked[task] = (basis, previous[1].kind, previous[1].reason)
        self._mark(affected)

    def settle(self, order_id, disposition):
        if self.active is None or self.active.id != order_id or self.pending_return:
            raise PlanError('no unsettled order in scope')
        if type(disposition) is not Disposition:
            raise PlanError('expected trusted disposition')
        order = self.active
        task = order.task.id
        if disposition.result is not None and (disposition.result.order_id != order.id or disposition.result.task_id != task):
            raise PlanError('result refers to another order')
        if any(j.criterion not in order.task.criteria for j in disposition.judgments):
            raise PlanError('judgment uses undeclared criterion')
        accepted = AcceptedEvidence(order, disposition.result, disposition.judgments) if disposition.kind == 'accepted' else None
        incumbent = self._index.candidates.get(order.seed) if order.seed is not None else self._accepted.get(task)
        retained = disposition.retain_prior
        if retained and (incumbent is None or incumbent.result not in self._index.valid or not self._refs_hold(task, incumbent.order.prerequisites, settled=True)):
            raise PlanError('no valid incumbent to retain')
        old_cohort = self._cohorts.get(task, {})
        if disposition.retain_cohort:
            if any(r.order_id not in old_cohort or old_cohort[r.order_id].result != r for r in disposition.withdraw_refs):
                raise PlanError('withdrawal not an exact retained occurrence')
            cohort = {oid: ev for oid, ev in old_cohort.items() if ev.result not in disposition.withdraw_refs}
            cohort[order.id] = accepted
            if len(cohort) > order.task.cohort_limit:
                raise PlanError('cohort capacity exceeded; explicit withdrawal required')
        elif retained:
            cohort = dict(old_cohort)
        else:
            cohort = {} if accepted is None else {order.id: accepted}
        # A later occurrence may legitimately use a descendant of an older
        # exact pinned witness, provided the settlement preserves that proof.
        # An accepted result cannot certify a vector that its own committed
        # withdrawal or default rotation makes invalid. Recheck before any
        # mutation, using only affected actual proof edges.
        if accepted is not None and not retained and order.prerequisites:
            removed = set(self._index.by_task.get(task, ())) - {ev.result for ev in cohort.values()}
            if self._index.designated.get(task) != accepted.result:
                removed.update(self._index.followers.get(task, ()))
            if self._index.inputs_affected(order.prerequisites, removed):
                raise PlanError('settlement would invalidate causal input')
        # All proposal/disposition validation above precedes mutation.
        self._cohorts[task] = cohort
        if not retained:
            self._selected_refs[task] = order.prerequisites[len(self.plan.dependencies(task)):]
            if accepted is not None:
                self._accepted[task] = accepted
            else:
                self._accepted.pop(task, None)
                basis = _basis(order.task, order.prerequisites, self._generation.get(task, 0))
                self._blocked[task] = (basis, disposition.kind, disposition.reason)
                if disposition.basis_local:
                    self._basis_blockers[(task, basis)] = (order, disposition)
            self._judgments[task] = (order, disposition)
        if disposition.result is not None:
            gen = self._generation.get(task, 0)
            if self.allow_exact_history:
                self._earned[order.id] = (gen, disposition.result)
            if self.limits.history_per_source:
                self._history_ordinal += 1
                old = self._history.get(task, ())
                self._history[task] = (old + ((gen, self._history_ordinal, disposition.result),))[-self.limits.history_per_source:]
        affected = self._index.replace(task, cohort, self._accepted.get(task))
        if self._active_mask is not None and not self._still_masked(self._active_mask):
            affected.update(self._index.set_masks(remove=(self._active_mask,)))
        self._active_mask = None
        # A blocker whose unavailable prerequisite never formed an accepted
        # proof can still depend on the changed source. Include declared direct
        # consumers in resolution, without scanning unrelated tasks.
        self._resolve_committed_changes(affected, order_id, inspect=(task,))
        self.pending_return = True

    def returned(self, order_id):
        if self.active is None or self.active.id != order_id or not self.pending_return:
            raise PlanError('no committed return in scope')
        self.active = None
        self.pending_return = False

    def grant_shortfall(self, successor):
        from ._supervision import necessary_work
        return necessary_work(self, successor)

    def amend(self, successor, *, predecessor, decision_id):
        if self.carrying:
            raise PlanError('resolve live case before changing its plan')
        _id(decision_id)
        _id(predecessor)
        if type(successor) is not Plan:
            raise PlanError('expected successor plan')
        key = _digest({'predecessor': predecessor, 'successor': successor.as_data()})
        if decision_id in self._receipts:
            old, receipt = self._receipts[decision_id]
            if old != key:
                raise PlanError('conflicting amendment decision identity')
            return receipt
        if self.active is not None or predecessor != self.plan.revision:
            raise PlanError('amendment requires current quiescent predecessor')
        if successor.instance != self.plan.instance or successor.revision in self._revisions:
            raise PlanError('invalid successor identity')
        successor.validate_scope(routes=self.routes, scope=self.scope)
        self.limits.validate(successor)
        self._validate_history_authority(successor)
        # Caps and spent accounting are monotonic across revisions/retirement.
        for task in successor.tasks:
            t = task.id
            cap = self._lifetime_caps.get(t)
            if cap is not None and (task.task_limit is None or task.task_limit > cap):
                raise PlanError('task lifetime authority cannot increase')
            if task.task_limit is not None and task.task_limit < self._sequence.get(t, 0):
                raise PlanError('task lifetime below committed spend')
        unchanged = {t.id for t in successor.tasks if t.id in self.plan._by_id and t.evidence_identity == self.plan.task(t.id).evidence_identity and successor.dependencies(t.id) == self.plan.dependencies(t.id)}
        cohorts = {t: dict(self._cohorts.get(t, {})) for t in unchanged if t in self._cohorts}
        defaults = {t: ev for t, ev in self._accepted.items() if t in unchanged}
        trial_index = OccurrenceIndex(successor, cohorts, defaults)
        # A semantic generation change removes its exact witnesses. Retained
        # candidates that are only currently invalid remain distinct from
        # effective proof. Only a missing exact ancestor proves irreversibility.
        recurrent = trial_index.recurrent_candidates()
        cohorts = {t: {oid: ev for oid, ev in entries.items() if ev.result in recurrent}
                   for t, entries in cohorts.items()}
        defaults = {t: ev for t, ev in defaults.items() if ev.result in recurrent}
        if any(len(cohorts.get(t.id, ())) > t.cohort_limit for t in successor.tasks):
            raise PlanError('cohort cap would strand retained evidence')
        # Preflight both active and dormant obligations. An unchanged
        # declaration with temporarily unavailable proof is not cancellation.
        next_instructions = {}
        next_debt = {}
        resolutions = []
        for inst in self._unresolved_instructions():
            t = inst.task_id
            if t not in unchanged or not all(ref in recurrent for ref in inst.refs + (() if inst.incumbent is None else (inst.incumbent,))):
                resolutions.append(InstructionEvent(inst, 'retired', decision_id))
                continue
            new = successor.task(t)
            old = self.plan.task(t)
            prior = self._last[(t, inst.basis)]
            if ((inst.mode == 'retry' and new.attempt_limit < old.attempt_limit
                 and prior.attempt >= new.attempt_limit) or
                (inst.mode == 'repeat' and (
                    (new.occurrence_limit < old.occurrence_limit and self._basis_occurrences(t, inst.basis) >= new.occurrence_limit)
                    or (new.task_limit is not None and (old.task_limit is None or new.task_limit < old.task_limit)
                        and self._sequence.get(t, 0) >= new.task_limit)))):
                raise PlanError('amendment would strand pending instruction')
            if self._instructions.get(t) == inst:
                next_instructions[t] = inst
            else:
                next_debt.setdefault(t, {})[inst.basis] = inst
        feasibility = self.grant_shortfall(successor) if self.grant_supervision is not None else None
        if self.grant_supervision == 'strict' and feasibility['grant_shortfall']:
            raise PlanError('strict supervisor refuses proven grant shortfall')
        previous_applicable = set(self._applicable)
        old_plan = self.plan
        for task in old_plan.tasks:
            if task.id not in unchanged:
                self._generation[task.id] = self._generation.get(task.id, 0) + 1
        self.plan = successor
        self._revisions.add(successor.revision)
        self._lifetime_caps.update({t.id: t.task_limit for t in successor.tasks if t.task_limit is not None})
        self._accepted = defaults
        self._cohorts = cohorts
        self._instructions = next_instructions
        self._instruction_debt = next_debt
        self._instruction_events.extend(resolutions)
        self._selected_refs = {t: refs for t, refs in self._selected_refs.items() if t in unchanged}
        self._judgments = {t: r for t, r in self._judgments.items() if t in unchanged}
        self._blocked = {t: b for t, b in self._blocked.items() if t in unchanged}
        self.completed = False
        self._rebuild()
        self._resolve_committed_changes((), decision_id, inspect=successor._by_id)
        # Keep task-wide stops and their exact conclusive record even when
        # an upstream proof becomes unusable. Observation still checks basis.
        self._judgments = {t: r for t, r in self._judgments.items()
                           if t in self._blocked or all(ref in recurrent for ref in r[0].prerequisites)}
        receipt = (successor.revision, tuple(sorted(previous_applicable - self._applicable.keys())))
        if feasibility is not None:
            receipt += (tuple(feasibility.items()),)
        self._receipts[decision_id] = (key, receipt)
        return receipt

    @property
    def required_satisfied(self):
        return not self._missing_required and not self.carrying

    def _criterion_status(self, task, applicable):
        record = self._judgments.get(task.id)
        judgments = {}
        if record is not None and (self.active is None or self.active.task.id != task.id) and task.id not in self._instructions and not self._still_masked(record[1].result) and record[0].task.evidence_identity == task.evidence_identity and self._refs_hold(task.id, record[0].prerequisites):
            judgments = {j.criterion: j for j in record[1].judgments}
        return tuple({'id': c.id, 'version': c.version,
                      'state': ('unevaluated' if c not in judgments else 'unknown' if judgments[c].satisfied is None else 'satisfied' if judgments[c].satisfied else 'unsatisfied'),
                      'value_id': None if c not in judgments else judgments[c].value_id,
                      'settlement_id': None if c not in judgments else judgments[c].settlement_id,
                      'applicable': task.id in applicable and c in judgments} for c in task.criteria)

    def status(self):
        applicable = self._index.effective_defaults
        result = self.summary()
        eligible = None if self.active is not None else {e.id for e in self.view().eligible}
        result['required'] = self.plan.required
        result['remaining_grant'] = self.grant - self.selected
        result['tasks'] = tuple({'id': t.id,
            'disposition': ('active' if self.active is not None and t.id == self.active.task.id else
                            'applicable' if t.id in applicable else 'reopened' if t.id in self._instructions else
                            self._blocked[t.id][1] if t.id in self._blocked else 'unresolved'),
            'evidence': None if t.id not in applicable else asdict(applicable[t.id].result),
            'criteria': self._criterion_status(t, applicable),
            'missing_prerequisites': tuple(d for d in self.plan.dependencies(t.id) if d not in applicable),
            'eligibility': ('unknown' if eligible is None else 'eligible' if t.id in eligible else 'ineligible')}
            for t in self.plan.tasks)
        return result

    def summary(self):
        return {'instance': self.plan.instance, 'revision': self.plan.revision,
                'selected': self.selected, 'grant': self.grant,
                'active_order': None if self.active is None else self.active.id,
                'active_task': None if self.active is None else self.active.task.id,
                'pending_return': self.pending_return, 'applicable': len(self._index.effective_defaults),
                'blocked': len(self._blocked), 'required_satisfied': self.required_satisfied,
                'completed': self.completed}

    def mark_complete(self):
        if self.active is not None or not self.required_satisfied:
            raise PlanError('required work is not complete')
        self.completed = True

    def apply_with_instruction_events(self, record):
        """Return exactly the instruction events of this protected delta."""
        start = len(self._instruction_events)
        self.apply(record)
        return [event.as_data() for event in self._instruction_events[start:]]

    def apply(self, record):
        if type(record) is not dict:
            raise PlanError('invalid delta')
        kind = record.get('kind')
        if kind == 'select':
            optional = ('repeat_reason', 'rebase_reason')
            _exact(record, 'kind order' + ''.join(' ' + k for k in optional if k in record))
            order = order_from_data(record['order'])
            if 'repeat_reason' in record and 'rebase_reason' in record:
                raise PlanError('ambiguous selection disposition')
            if 'repeat_reason' in record:
                self.select_repeat(order, record['repeat_reason'])
            elif 'rebase_reason' in record:
                self.select_rebase(order, record['rebase_reason'])
            else:
                self.select(order)
        elif kind == 'settle':
            _exact(record, 'kind order_id disposition')
            self.settle(record['order_id'], Disposition.from_data(record['disposition']))
        elif kind == 'return':
            _exact(record, 'kind order_id')
            self.returned(record['order_id'])
        elif kind == 'reopen':
            _exact(record, 'kind task_id mode reason')
            self.reopen(record['task_id'], record['mode'], record['reason'])
        elif kind == 'complete':
            _exact(record, 'kind')
            self.mark_complete()
        elif kind == 'amend':
            _exact(record, 'kind successor predecessor decision_id')
            if record['decision_id'] in self._receipts:
                raise PlanError('duplicate recorded amendment')
            self.amend(plan_from_data(record['successor']), predecessor=record['predecessor'], decision_id=record['decision_id'])
        else:
            raise PlanError('unknown plan delta')

def validate_summary(data):
    """Strict redacted checkpoint projection; no user callback or payload."""
    _exact(data, 'instance revision selected grant active_order active_task pending_return applicable blocked required_satisfied completed')
    for name in ('instance', 'revision'):
        _id(data[name])
    for name in ('selected', 'grant', 'applicable', 'blocked'):
        _count(data[name])
    if (data['selected'] > data['grant'] or
            data['applicable'] + data['blocked'] > data['selected']):
        raise PlanError('invalid summary expenditure')
    if (data['active_order'] is None) != (data['active_task'] is None):
        raise PlanError('inconsistent active order summary')
    if data['active_order'] is not None:
        _id(data['active_order']); _id(data['active_task'])
        if data['selected'] == 0:
            raise PlanError('active order without committed selection')
    if any(type(data[k]) is not bool for k in ('pending_return', 'required_satisfied', 'completed')):
        raise PlanError('invalid summary flags')
    if data['pending_return'] and data['active_order'] is None:
        raise PlanError('return without active order')
    if data['completed'] and (not data['required_satisfied'] or data['active_order'] is not None):
        raise PlanError('invalid completion summary')


def validate_null_head_summary(data, *, origin=None, initial_plan=None, grant=None):
    """Reject logically impossible summaries when plan head is null."""
    validate_summary(data)
    if (origin is not None or data['selected'] != 0 or data['applicable'] != 0
            or data['blocked'] != 0 or data['active_order'] is not None
            or data['active_task'] is not None or data['pending_return']
            or data['completed']):
        raise PlanError('plan root does not match verified deltas')
    if initial_plan is not None:
        if (data['instance'] != initial_plan.get('instance')
                or data['revision'] != initial_plan.get('revision')
                or (grant is not None and data['grant'] != grant)
                or data['required_satisfied'] != (not initial_plan.get('required'))):
            raise PlanError('plan root does not match verified deltas')

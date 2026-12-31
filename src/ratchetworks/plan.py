"""Pure scheduling declarations and proposal logic.

These types carry no execution authority. The coordinator must validate and
commit every selection, evidence judgment and plan change. Payloads use the
ordered, narrow JSON subset: order-sensitive configuration is not silently
canonicalized into a different worker input.
"""
from dataclasses import dataclass, field
from graphlib import CycleError, TopologicalSorter
from hashlib import sha256
import json
from types import MappingProxyType
from typing import Any, Literal
from collections import Counter

from ._codec import CodecError, ordered_bytes


class PlanError(ValueError):
    """Invalid plan, stale proposal or inconsistent evidence."""


def _id(value):
    if type(value) is not str or not value.strip() or '\x00' in value:
        raise PlanError('expected nonempty identity')
    try:
        value.encode('utf-8')
    except UnicodeError as exc:
        raise PlanError('invalid identity encoding') from exc
    return value


def _sequence(values):
    if isinstance(values, (str, bytes, dict, set, frozenset)):
        raise PlanError('expected ordered sequence')
    try:
        return tuple(values)
    except TypeError as exc:
        raise PlanError('expected ordered sequence') from exc


def _ids(values):
    items = tuple(_id(v) for v in _sequence(values))
    if len(items) != len(set(items)):
        raise PlanError('duplicate identity')
    return items


def _count(value):
    if type(value) is not int or value < 0:
        raise PlanError('expected nonnegative integer')
    return value


def _json(value):
    try:
        return ordered_bytes(value)
    except CodecError as exc:
        raise PlanError('unsupported plan payload') from exc


def _digest(value):
    return sha256(_json(value)).hexdigest()


@dataclass(frozen=True, slots=True)
class Criterion:
    id: str
    version: str

    def __post_init__(self):
        _id(self.id)
        _id(self.version)


@dataclass(frozen=True, slots=True, init=False)
class Task:
    id: str
    route: str
    scope: tuple[str, ...]
    prerequisites: tuple[str, ...]
    criteria: tuple[Criterion, ...]
    priority: int
    occurrence_limit: int
    attempt_limit: int
    task_limit: int | None
    cohort_limit: int
    _payload: bytes = field(repr=False)
    _fingerprint: str = field(repr=False, compare=False)
    _evidence_identity: str = field(repr=False, compare=False)

    def __init__(self, id: str, *, route: str, scope, criteria,
                 payload: Any = None, prerequisites=(), priority=0,
                 occurrence_limit=1, attempt_limit=1, task_limit=None, cohort_limit=1):
        scope = _ids(scope)
        prerequisites = _ids(prerequisites)
        criteria = _sequence(criteria)
        if not scope or not criteria or any(type(c) is not Criterion for c in criteria):
            raise PlanError('explicit scope and criteria required')
        _ids(c.id for c in criteria)
        if type(priority) is not int or not _count(occurrence_limit) or not _count(attempt_limit):
            raise PlanError('invalid priority or occurrence limit')
        if task_limit is not None:
            _count(task_limit)
        if not _count(cohort_limit):
            raise PlanError('invalid cohort limit')
        object.__setattr__(self, 'task_limit', task_limit)
        object.__setattr__(self, 'cohort_limit', cohort_limit)
        for name, value in [('id', _id(id)), ('route', _id(route)),
                            ('scope', scope), ('criteria', criteria),
                            ('prerequisites', prerequisites), ('priority', priority),
                            ('occurrence_limit', occurrence_limit), ('attempt_limit', attempt_limit), ('_payload', _json(payload))]:
            object.__setattr__(self, name, value)
        data = self.as_data()
        object.__setattr__(self, '_fingerprint', _digest(data))
        for field in ('priority', 'occurrence_limit', 'attempt_limit'):
            del data[field]
        data.pop('task_limit', None)
        data.pop('cohort_limit', None)
        object.__setattr__(self, '_evidence_identity', _digest(data))

    @property
    def payload(self):
        return json.loads(self._payload)

    def as_data(self):
        return {'id': self.id, 'route': self.route, 'scope': list(self.scope),
                'prerequisites': list(self.prerequisites),
                'criteria': [{'id': c.id, 'version': c.version} for c in self.criteria],
                'priority': self.priority, 'occurrence_limit': self.occurrence_limit,
                'attempt_limit': self.attempt_limit,
                'payload': self.payload,
                **({'task_limit': self.task_limit} if self.task_limit is not None else {}),
                **({'cohort_limit': self.cohort_limit} if self.cohort_limit != 1 else {})}

    @property
    def fingerprint(self):
        return self._fingerprint

    @property
    def evidence_identity(self):
        # Ranking and allowance edits do not change the computation or its
        # evidence. They also cannot reset the counts for this input basis.
        return self._evidence_identity


@dataclass(frozen=True, slots=True)
class ReferenceLimits:
    """Trusted finite deployment ceilings; plan edits cannot enlarge these.

    Counts and bytes constrain different resources. Causal inputs, diagnostic
    information, and historical retention are separate surfaces. Zero history
    or observation bytes disables that optional surface.
    """
    information_sources: int = 8
    decision_sources: int = 8
    information_per_delivery: int = 8
    history_per_source: int = 0
    binding_per_target: int = 256
    cohort_per_task: int = 256
    observation_bytes: int = 0
    worker_reference_bytes: int | None = None

    def __post_init__(self):
        for name in ('information_sources', 'decision_sources',
                     'information_per_delivery', 'history_per_source',
                     'binding_per_target', 'cohort_per_task', 'observation_bytes'):
            _count(getattr(self, name))
        if self.worker_reference_bytes is not None:
            _count(self.worker_reference_bytes)
        if not self.cohort_per_task:
            raise PlanError('cohort deployment ceiling must be positive')

    def validate(self, plan):
        if len(plan.information_sources) > self.information_sources:
            raise PlanError('information source ceiling exceeded')
        if any(rule.maximum > self.history_per_source for rule in plan.history_rules):
            raise PlanError('historical retention ceiling exceeded')
        if any(rule.maximum > self.binding_per_target for rule in plan.binding_rules):
            raise PlanError('binding cardinality ceiling exceeded')
        if any(task.cohort_limit > self.cohort_per_task for task in plan.tasks):
            raise PlanError('cohort retention ceiling exceeded')


@dataclass(frozen=True, slots=True)
class BindingRule:
    """Ordered candidate sources. Tracking and multiplicity are independent."""
    target: str
    sources: tuple[str, ...]
    minimum: int = 1
    maximum: int = 1
    allow_multiple: bool = False
    source_limits: tuple[tuple[str, int], ...] = ()
    tracking: Literal['default', 'pinned'] | None = None

    def __post_init__(self):
        _id(self.target)
        sources = _ids(self.sources)
        object.__setattr__(self, 'sources', sources)
        if (type(self.allow_multiple) is not bool or self.target in sources
                or _count(self.minimum) > _count(self.maximum)
                or (not self.allow_multiple and self.maximum > len(sources))
                or self.tracking not in (None, 'default', 'pinned')):
            raise PlanError('invalid binding declaration')
        if self.tracking == 'default' and self.allow_multiple:
            raise PlanError('multi-occurrence source binding requires pinned tracking')
        rows = []
        for pair in _sequence(self.source_limits):
            row = _sequence(pair)
            if len(row) != 2 or row[0] not in sources:
                raise PlanError('invalid per-source bound')
            rows.append((_id(row[0]), _count(row[1])))
        _ids(source for source, _ in rows)
        object.__setattr__(self, 'source_limits', tuple(rows))

    @property
    def tracking_mode(self):
        return self.tracking or ('pinned' if self.allow_multiple else 'default')

    def fits(self, ids):
        ids = tuple(ids)
        counts = Counter(ids)
        return (self.minimum <= len(ids) <= self.maximum
                and counts.keys() <= set(self.sources)
                and (self.allow_multiple or all(n <= 1 for n in counts.values()))
                and all(counts[t] <= cap for t, cap in self.source_limits))

    def has_minimum(self, refs):
        counts = Counter(r.task_id for r in refs if r.task_id in self.sources)
        limits = dict(self.source_limits)
        return sum(min(n if self.allow_multiple else min(n, 1), limits.get(t, n))
                   for t, n in counts.items()) >= self.minimum

    def as_data(self):
        return {'target': self.target, 'sources': list(self.sources),
                'minimum': self.minimum, 'maximum': self.maximum,
                **({'allow_multiple': True} if self.allow_multiple else {}),
                **({'source_limits': [list(x) for x in self.source_limits]} if self.source_limits else {}),
                **({'tracking': self.tracking} if self.tracking is not None else {})}

    @classmethod
    def from_data(cls, data):
        if type(data) is not dict or not set(data) <= {'target', 'sources', 'minimum', 'maximum', 'allow_multiple', 'source_limits', 'tracking'} or not {'target','sources','minimum','maximum'} <= data.keys():
            raise PlanError('invalid binding carrier')
        rule = cls(**data)
        if ordered_bytes(rule.as_data()) != ordered_bytes(data):
            raise PlanError('noncanonical binding carrier')
        return rule


@dataclass(frozen=True, slots=True)
class CurrentRule:
    target: str
    sources: tuple[str, ...]

    def __post_init__(self):
        _id(self.target)
        object.__setattr__(self, 'sources', _ids(self.sources))

    def as_data(self):
        return {'target': self.target, 'sources': list(self.sources)}

    @classmethod
    def from_data(cls, data):
        if type(data) is not dict or set(data) != {'target', 'sources'} or type(data['sources']) is not list:
            raise PlanError('invalid current recipient carrier')
        return cls(**data)


@dataclass(frozen=True, slots=True)
class HistoryRule:
    target: str
    sources: tuple[str, ...]
    maximum: int = 2
    exact_picks: bool = False

    def __post_init__(self):
        _id(self.target)
        object.__setattr__(self, 'sources', _ids(self.sources))
        if not self.sources or not _count(self.maximum) or type(self.exact_picks) is not bool:
            raise PlanError('invalid history declaration')

    def as_data(self):
        return {'target': self.target, 'sources': list(self.sources), 'maximum': self.maximum,
                **({'exact_picks': True} if self.exact_picks else {})}

    @classmethod
    def from_data(cls, data):
        if type(data) is not dict or not {'target','sources','maximum'} <= data.keys() or not set(data) <= {'target','sources','maximum','exact_picks'}:
            raise PlanError('invalid history carrier')
        rule = cls(**data)
        if ordered_bytes(rule.as_data()) != ordered_bytes(data):
            raise PlanError('noncanonical history carrier')
        return rule


def validate_binding_rules(plan, rules):
    rules = _sequence(rules)
    if any(type(r) is not BindingRule for r in rules):
        raise PlanError('expected binding rule')
    _ids(r.target for r in rules)
    for rule in rules:
        if rule.target not in plan._by_id or not set(rule.sources) <= plan._by_id.keys():
            raise PlanError('unknown binding task')
        if set(rule.sources) & set(plan.dependencies(rule.target)):
            raise PlanError('binding duplicates static dependency')
    return rules


@dataclass(frozen=True, slots=True, init=False)
class Plan:
    instance: str
    revision: str
    tasks: tuple[Task, ...]
    required: tuple[str, ...]
    binding_order: tuple[str, ...]
    binding_rules: tuple[BindingRule, ...]
    information_sources: tuple[str, ...]
    history_rules: tuple[HistoryRule, ...]
    current_rules: tuple[CurrentRule, ...] | None
    _by_id: Any = field(repr=False, compare=False)
    _dependencies: Any = field(repr=False, compare=False)
    _topological: tuple[str, ...] = field(repr=False, compare=False)
    _fingerprint: str = field(repr=False, compare=False)

    def __init__(self, instance, revision, tasks, *, required, binding_order=(),
                 binding_rules=(), information_sources=(), history_rules=(), current_rules=None):
        tasks = _sequence(tasks)
        if any(type(t) is not Task for t in tasks):
            raise PlanError('expected task definitions')
        _ids(t.id for t in tasks)
        required, binding_order = _ids(required), _ids(binding_order)
        by_id = {t.id: t for t in tasks}
        if not set((*required, *binding_order)) <= by_id.keys():
            raise PlanError('unknown required or ordered task')
        dependencies = {t.id: t.prerequisites for t in tasks}
        for previous, current in zip(binding_order, binding_order[1:]):
            if previous not in dependencies[current]:
                dependencies[current] = (*dependencies[current], previous)
        if any(not set(deps) <= by_id.keys() for deps in dependencies.values()):
            raise PlanError('unknown prerequisite')
        try:
            topo = tuple(TopologicalSorter(dependencies).static_order())
        except CycleError as exc:
            raise PlanError('cyclic dependency or binding order') from exc
        for name, value in [('instance', _id(instance)), ('revision', _id(revision)),
                            ('tasks', tasks), ('required', required), ('binding_order', binding_order),
                            ('_by_id', MappingProxyType(by_id)),
                            ('_dependencies', MappingProxyType(dependencies)), ('_topological', topo)]:
            object.__setattr__(self, name, value)
        object.__setattr__(self, 'binding_rules', validate_binding_rules(self, binding_rules))
        sources = _ids(information_sources)
        if not set(sources) <= by_id.keys():
            raise PlanError('unknown information source')
        object.__setattr__(self, 'information_sources', sources)
        for name, values, cls in (('history_rules', history_rules, HistoryRule),
                                  ('current_rules', current_rules, CurrentRule)):
            if name == 'current_rules' and values is None:
                object.__setattr__(self, name, None)
                continue
            values = _sequence(values)
            if any(type(r) is not cls for r in values):
                raise PlanError('invalid information recipient rule')
            _ids(r.target for r in values)
            if any(r.target not in by_id or not set(r.sources) <= set(sources) for r in values):
                raise PlanError('unknown recipient or undeclared information source')
            object.__setattr__(self, name, values)
        object.__setattr__(self, '_fingerprint', _digest(self.as_data()))

    def task(self, task_id):
        try:
            return self._by_id[task_id]
        except (KeyError, TypeError) as exc:
            raise PlanError('unknown task') from exc

    def dependencies(self, task_id):
        self.task(task_id)
        return self._dependencies[task_id]

    def validate_scope(self, *, routes, scope):
        routes, scope = set(_ids(routes)), set(_ids(scope))
        if any(t.route not in routes or not set(t.scope) <= scope for t in self.tasks):
            raise PlanError('task outside declared routes or scope')

    def as_data(self):
        return {'instance': self.instance, 'revision': self.revision,
                'tasks': [t.as_data() for t in self.tasks],
                'required': list(self.required), 'binding_order': list(self.binding_order),
                **({'binding_rules': [r.as_data() for r in self.binding_rules]} if self.binding_rules else {}),
                **({'information_sources': list(self.information_sources)} if self.information_sources else {}),
                **({'history_rules': [r.as_data() for r in self.history_rules]} if self.history_rules else {}),
                **({'current_rules': [r.as_data() for r in self.current_rules]} if self.current_rules is not None else {})}

    @property
    def fingerprint(self):
        return self._fingerprint


@dataclass(frozen=True, slots=True)
class EvidenceRef:
    task_id: str
    order_id: str
    value_id: str
    settlement_id: str

    def __post_init__(self):
        for v in (self.task_id, self.order_id, self.value_id, self.settlement_id):
            _id(v)


@dataclass(frozen=True, slots=True)
class Judgment:
    criterion: Criterion
    satisfied: bool | None
    value_id: str
    settlement_id: str
    reason: str

    def __post_init__(self):
        if type(self.criterion) is not Criterion or (self.satisfied is not None and type(self.satisfied) is not bool):
            raise PlanError('invalid criterion judgment')
        for v in (self.value_id, self.settlement_id, self.reason):
            _id(v)


@dataclass(frozen=True, slots=True)
class WorkOrder:
    id: str
    plan_instance: str
    plan_revision: str
    task: Task
    occurrence: int
    attempt: int
    prerequisites: tuple[EvidenceRef, ...]
    cause: str
    previous_order_id: str | None = None
    seed: EvidenceRef | None = None
    information: tuple[EvidenceRef, ...] = ()

    def __post_init__(self):
        for v in (self.id, self.plan_instance, self.plan_revision, self.cause):
            _id(v)
        if type(self.task) is not Task or not _count(self.occurrence) or not _count(self.attempt):
            raise PlanError('invalid order identity')
        if type(self.prerequisites) is not tuple or any(type(r) is not EvidenceRef for r in self.prerequisites):
            raise PlanError('invalid prerequisite evidence')
        _ids(r.order_id for r in self.prerequisites)
        if type(self.information) is not tuple or any(type(r) is not EvidenceRef for r in self.information):
            raise PlanError('invalid decision information')
        _ids(r.order_id for r in self.information)
        if self.previous_order_id is not None:
            _id(self.previous_order_id)
            if self.previous_order_id == self.id:
                raise PlanError('order cannot precede itself')
        if self.seed is not None and (type(self.seed) is not EvidenceRef or self.seed.task_id != self.task.id
                or self.seed.order_id == self.id):
            raise PlanError('invalid prior occurrence seed')


@dataclass(frozen=True, slots=True)
class AcceptedEvidence:
    order: WorkOrder
    result: EvidenceRef
    judgments: tuple[Judgment, ...]

    def __post_init__(self):
        if type(self.order) is not WorkOrder or type(self.result) is not EvidenceRef:
            raise PlanError('invalid accepted evidence')
        if self.result.order_id != self.order.id or self.result.task_id != self.order.task.id:
            raise PlanError('evidence belongs to another order')
        if type(self.judgments) is not tuple or any(type(j) is not Judgment for j in self.judgments):
            raise PlanError('invalid evidence judgments')
        _ids(j.criterion.id for j in self.judgments)
        if {j.criterion for j in self.judgments} != set(self.order.task.criteria):
            raise PlanError('missing or mismatched criteria')
        if any(j.value_id != self.result.value_id or j.settlement_id != self.result.settlement_id for j in self.judgments):
            raise PlanError('judgment does not reference the accepted result')
        if any(j.satisfied is not True for j in self.judgments):
            raise PlanError('unsatisfied or unknown criterion')


def applicable_evidence(plan: Plan, observed):
    """Return only evidence with an intact exact causal basis.

    This is a pure projection, not a proof of worker settlement or owner
    authorization. The coordinator must establish provenance before admission.
    """
    result = {}
    for task_id in plan._topological:
        evidence = observed.get(task_id)
        if evidence is None:
            continue
        if type(evidence) is not AcceptedEvidence or evidence.order.task.id != task_id:
            raise PlanError('invalid evidence index')
        if evidence.order.plan_instance != plan.instance or evidence.order.task.evidence_identity != plan.task(task_id).evidence_identity:
            continue
        dependencies = plan.dependencies(task_id)
        if any(d not in result for d in dependencies):
            continue
        if evidence.order.prerequisites != tuple(result[d].result for d in dependencies):
            continue
        result[task_id] = evidence
    return result


@dataclass(frozen=True, slots=True)
class EligibleTask:
    id: str
    priority: int
    task: Task
    attempts_used: int = 0
    occurrences_used: int = 0
    last_disposition: str | None = None


@dataclass(frozen=True, slots=True)
class SelectionView:
    plan_instance: str
    revision: str
    eligible: tuple[EligibleTask, ...]
    facts: Any = None
    selected: int = 0
    grant: int = 0
    repeatable: tuple[str, ...] = ()
    observations: tuple = ()
    global_eligible: tuple[str, ...] = ()
    global_repeatable: tuple[str, ...] = ()
    historical: tuple = ()
    alternative_sources: tuple = ()
    refusals: tuple = ()
    refusal_records: tuple = ()
    required_satisfied: bool = False
    records: tuple = ()
    remaining_turns: int | None = None
    remaining_dispatches: int | None = None
    remaining_named: tuple = ()
    _reader: Any = field(default=None, repr=False, compare=False)

    def read_observation(self, reference):
        if self._reader is None:
            raise PlanError('decision observation has no active delivery scope')
        return self._reader(reference)

    @property
    def ordinal(self):
        return self.selected

    @property
    def remaining_selections(self):
        return self.grant - self.selected


def _check_refs(refs):
    if type(refs) is not tuple or any(type(ref) is not EvidenceRef for ref in refs):
        raise PlanError('expected ordered exact references')
    _ids(ref.order_id for ref in refs)


@dataclass(frozen=True, slots=True)
class SelectProposal:
    task_id: str
    information: tuple[EvidenceRef, ...] = ()
    extra_inputs: tuple[EvidenceRef, ...] = ()

    def __post_init__(self):
        _id(self.task_id)
        _check_refs(self.information)
        _check_refs(self.extra_inputs)


@dataclass(frozen=True, slots=True)
class RepeatProposal:
    task_id: str
    reason: str
    information: tuple[EvidenceRef, ...] = ()
    extra_inputs: tuple[EvidenceRef, ...] = ()

    def __post_init__(self):
        _id(self.task_id)
        _id(self.reason)
        _check_refs(self.information)
        _check_refs(self.extra_inputs)


@dataclass(frozen=True, slots=True)
class RebaseProposal:
    task_id: str
    reason: str
    extra_inputs: tuple[EvidenceRef, ...]
    information: tuple[EvidenceRef, ...] = ()

    def __post_init__(self):
        _id(self.task_id)
        _id(self.reason)
        _check_refs(self.information)
        _check_refs(self.extra_inputs)


@dataclass(frozen=True, slots=True)
class CompleteProposal:
    pass


@dataclass(frozen=True, slots=True)
class AbstainProposal:
    reason: str = 'selector_abstained'

    def __post_init__(self):
        _id(self.reason)


def default_selector(view: SelectionView):
    """Higher priority first, then ascending stable task ID."""
    if not view.eligible:
        return None
    return min(view.eligible, key=lambda t: (-t.priority, t.id)).id


def selection_view(plan: Plan, applicable, *, excluded=(), blocked=(), allowed=None):
    excluded, blocked = set(_ids(excluded)), set(_ids(blocked))
    allowed = set(plan._by_id) if allowed is None else set(_ids(allowed))
    if not (excluded | blocked | allowed) <= plan._by_id.keys():
        raise PlanError('unknown filter or disposition task')
    ready = tuple(EligibleTask(t.id, t.priority, t) for t in plan.tasks
                  if t.id not in applicable and t.id not in excluded and t.id not in blocked
                  and t.id in allowed and all(d in applicable for d in plan.dependencies(t.id)))
    return SelectionView(plan.instance, plan.revision, ready)


def check_proposal(view, proposal):
    if proposal is not None and (type(proposal) is not str or proposal not in {t.id for t in view.eligible}):
        raise PlanError('selector proposed ineligible task')
    return proposal


def additional_selections(grant, selected, service_limit, serviced):
    for value in (grant, selected, service_limit, serviced):
        _count(value)
    if selected > grant or serviced > service_limit:
        raise PlanError('inconsistent selection accounting')
    return min(grant - selected, service_limit - serviced)

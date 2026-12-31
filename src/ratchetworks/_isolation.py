"""Opt-in closed footprints for serial recovery. These are trusted contracts.

A worker receives only its own task and authorized plan references. Closed
coordinates are logical read/write/authority/effect destinations including
aliases. Arbitrary Python side effects cannot be inferred by the runtime.
"""
from collections import Counter
from dataclasses import dataclass
from .plan import PlanError
from .exceptions import DefinitionError


def _name(name):
    if type(name) is not str or not name.strip() or '*' in name:
        raise ValueError('expected a closed, exact coordinate')


@dataclass(frozen=True, slots=True)
class Footprint:
    node: str
    targets: tuple[str, ...]
    aliases: tuple[tuple[str, str], ...] = ()

    def __post_init__(self):
        _name(self.node)
        if type(self.targets) is not tuple or not self.targets or type(self.aliases) is not tuple:
            raise ValueError('expected closed, immutable worker scope')
        for token in self.targets:
            _name(token)
        if len(set(self.targets)) != len(self.targets):
            raise ValueError('duplicate footprint coordinate')
        for alias in self.aliases:
            if type(alias) is not tuple or len(alias) != 2:
                raise ValueError('expected an alias pair')
            _name(alias[0])
            _name(alias[1])


@dataclass(frozen=True, slots=True)
class RecipientLimit:
    role: str
    recipient: str
    attempts: int
    bytes: int

    def __post_init__(self):
        if type(self.role) is not str or self.role not in ('causal', 'information', 'decision'):
            raise ValueError('unknown recipient role')
        if type(self.recipient) is not str or not self.recipient.strip():
            raise ValueError('expected a specific recipient')
        if any(type(n) is not int or n < 0 for n in (self.attempts, self.bytes)):
            raise ValueError('recipient limits must be finite nonnegative counts')


def narrow(limits, role, recipient, attempts, size):
    """Intersect, never widen the order's existing exact role grant."""
    for rule in limits:
        if rule['role'] == role and rule['recipient'] == recipient:
            attempts = rule['attempts'] if attempts is None else min(attempts, rule['attempts'])
            size = rule['bytes'] if size is None else min(size, rule['bytes'])
    return attempts, size


def validate_definition(definition, scope):
    from .nodes.schedule import Schedule
    from .nodes.function import Function
    edges = [e for e in definition.edges if e.event == 'yield_case']
    if scope is None or not scope.handoff:
        if edges or (scope is not None and scope.footprints):
            raise DefinitionError('carrying transitions require explicit scoped handoff')
    if scope is None:
        return
    routes = {f.node for f in scope.footprints}
    if len(routes) != len(scope.footprints) or len({(l.role, l.recipient) for l in scope.recipient_limits}) != len(scope.recipient_limits):
        raise DefinitionError('duplicate footprint or delivery limit')
    if not (scope.handoff or scope.recipient_limits):
        return
    schedules = [(k, v) for k,v in definition.actions.items() if isinstance(v, Schedule)]
    if not schedules:
        raise DefinitionError('plan options require a schedule')
    name, schedule = schedules[0]
    for limit in scope.recipient_limits:
        if limit.role == 'decision':
            valid = limit.recipient in {name+':'+role for role in ('selector','facts') if getattr(schedule, role) is not None}
        else:
            valid = limit.recipient in schedule.plan._by_id
        if not valid:
            raise DefinitionError('unknown plan recipient')
    if not scope.handoff:
        return
    if (not edges or not {e.source for e in edges} <= routes <= set(schedule.routes)
            or schedule.decision_sources or schedule.facts is not None):
        raise DefinitionError('handoff requires closed, projected worker and decision surfaces')
    for route in routes:
        spec = definition.metadata[route]
        if (type(definition.actions[route]) is not Function or spec.order_input_map is None
                or spec.resource is not None or spec.requirements
                or spec.charges):
            raise DefinitionError('handoff worker must use detached order projection and no shared resources')


class Isolation:
    """Index closed task dependencies once per declaration. Track case reasons separately.

    Only the restricted, pure, one-landing return graph is eligible for a detached handoff.
    Unclassified reads, guards and additional steps are ineligible while a
    case is carried. A carry source is not itself a continuation candidate.
    """

    def __init__(self, footprints, workers, edges, landings):
        aliases = {}

        def root(t):
            while t in aliases:
                t = aliases[t]
            return t

        for f in footprints:
            for a, b in f['aliases']:
                a, b = root(a), root(b)
                if a != b:
                    aliases[a] = b
        self.aliases = {k:root(k) for k in aliases}
        self.coordinates = {}
        self.detached = set()
        self.sources = set()
        for f in footprints:
            name = f['node']
            fields = workers[name]
            self.coordinates[name] = frozenset(root(t) for t in (*f['targets'], fields['action'], *fields['effects']))
            outgoing = [(dst, event, guard) for src,dst,event,guard,*_ in edges if src == name]
            if any(event == 'yield_case' and dst in landings and guard is None for dst,event,guard in outgoing):
                self.sources.add(name)
            if (fields['effect'][0] == 'result_only' and fields['interruption_safe'] is True
                    and not fields['effects'] and fields['maps'][1] is None
                    and all(dst in landings and guard is None for dst,_,guard in outgoing)):
                self.detached.add(name)
        self.reasons = {}
        self._by_operation = {}
        self._owners = Counter()
        self._subjects = Counter()
        self._coordinates = Counter()
        self._plan = None
        self._closures = {}

    def closure(self, plan, task):
        if plan is not self._plan:
            self._plan = plan
            self._closures = {}
            self._dynamic = {r.target for r in plan.binding_rules}
        if task not in self._closures:
            seen, coords, todo = set(), set(), [task]
            while todo:
                key = todo.pop()
                if key in seen:
                    continue
                current = plan.task(key)
                if (key in self._dynamic or current.route not in self.coordinates
                        or any('*' in token for token in current.scope)
                        or key != task and current.route not in self.detached):
                    self._closures[task] = None
                    return None
                seen.add(key)
                coords.update(self.aliases.get(token,token) for token in current.scope)
                coords.update(self.coordinates.get(current.route, ()))
                todo.extend(plan.dependencies(key))
            self._closures[task] = seen, coords
        return self._closures[task]

    def can_carry(self, state, order, node):
        if (node not in self.sources or node != order.task.route or order.information
                or state._extra_observation or len(state._revisions) != 1):
            return False
        # Only offer this capability if some genuinely different work is
        # currently available under a closed disjoint footprint.
        plan = state.plan
        prior = self.closure(plan, order.task.id)
        if prior is None:
            return False
        state._flush()
        for key in state._eligible:
            if plan.task(key).route not in self.detached or not self.permits(plan, key):
                continue
            current = self.closure(plan, key)
            if current and prior[0].isdisjoint(current[0]) and prior[1].isdisjoint(current[1]):
                return True
        return False

    def permits(self, plan, task):
        if not self.reasons:
            return True
        worker = plan.task(task).route
        if worker not in self.detached:
            return False
        current = self.closure(plan, task)
        if current is None:
            return False
        return (all(k not in self._subjects for k in current[0]) and
                all(t not in self._coordinates for t in current[1]))

    def holds(self, operation, order):
        return operation in self._by_operation and self._by_operation[operation][1] == order

    def change(self, plan, case):
        """Maintain subject and alias postings for one case, never a snapshot."""
        identity, task = case['id'], case['task']
        adding = case['status'] == 'carrying'
        if adding == (identity in self.reasons):
            return False
        operation = case['operation']
        closure = self.closure(plan, task)
        if (closure is None or plan.task(task).route != case['node']
                or case['node'] not in self.sources):
            raise PlanError('case lacks commissioned footprint')
        if adding:
            if operation in self._by_operation:
                raise PlanError('duplicate carry source')
            self.reasons[identity] = task
            self._by_operation[operation] = identity, case['order']
        else:
            if (self.reasons[identity] != task or
                    self._by_operation.get(operation) != (identity, case['order'])):
                raise PlanError('case identity changed')
            del self.reasons[identity], self._by_operation[operation]
        for index, keys in zip((self._subjects, self._coordinates), closure):
            for key in keys:
                index[key] += 1 if adding else -1
                if not index[key]:
                    del index[key]
        self._owners[task] += 1 if adding else -1
        if not self._owners[task]:
            del self._owners[task]
        # If another operation on this same task remains outstanding, its
        # occurrence masks do not move. A dependency blocker never owns them.
        return self._owners[task] == int(adding)

    def require(self, plan, task):
        if not self.permits(plan, task):
            raise PlanError('work conflicts with unresolved case or lacks a detached route')


def live_isolation(definition, scope, landings):
    from dataclasses import asdict
    workers = {}
    for f in scope.footprints:
        spec = definition.metadata[f.node]
        workers[f.node] = dict(action=spec.action, effects=list(spec.effects),
                               effect=[spec.effect_contract.mode, spec.effect_contract.failure_safe],
                               interruption_safe=spec.effect_contract.interruption_safe,
                               maps=[spec.order_input_map, spec.output_map])
    edges = [(e.source,e.target,e.event,e.guard) for e in definition.edges]
    return Isolation([asdict(f) for f in scope.footprints], workers, edges, landings)


def cold_isolation(definition):
    workers = {n['node']: n for n in definition['nodes']}
    landings = {n for n, spec in workers.items() if spec['kind'] in ('Schedule','Return')}
    scope = definition.get('scope', {})
    carries = [e for e in definition['edges'] if e[2] == 'yield_case']
    if not scope.get('handoff'):
        if carries:
            raise PlanError('carry lacks handoff declaration')
        return None
    footprints = scope['footprints']
    if not carries or any(e[3] is not None or e[1] not in landings for e in carries):
        raise PlanError('invalid carrying landing')
    schedule = next(n['schedule'] for n in workers.values() if n['kind'] == 'Schedule')
    if schedule['decision_sources'] or schedule['facts'] is not None:
        raise PlanError('unbounded scheduling inputs')
    for f in footprints:
        row = workers[f['node']]
        if (row['kind'] != 'Function' or row.get('order_input') is not True
                or f['node'] not in schedule['routes'] or row['resource'] is not None
                or row['requirements'] or row['charges']):
            raise PlanError('invalid detached worker')
    return Isolation(footprints, workers, definition['edges'], landings)

"""Derived occurrence proof and availability indexes, not authority.

Only immutable earned records supplied by the owning fold enter this index.
Settled validity is distinct from effective availability. Masking a proof
never removes it. Reverse links include invalid candidates so a committed
change can also restore dependent proofs. A filtered query does not enumerate
unrelated candidates. Declaration edits may deliberately rebuild the index.
"""
from collections import defaultdict, deque


class OccurrenceIndex:
    def __init__(self, plan, cohorts, defaults, masks=()):
        self.plan = plan
        self.rules = {r.target: r for r in plan.binding_rules}
        self.candidates = {}
        self.by_task = {}
        self.reverse = defaultdict(set)
        self.followers = defaultdict(set)
        self.designated = {t: ev.result for t, ev in defaults.items()}
        self.masked = set(masks)
        self.valid = {}
        self.effective = {}
        self.defaults = {}
        self.effective_defaults = {}
        self.counters = defaultdict(int)
        for task, entries in cohorts.items():
            for ev in entries.values():
                self._insert(ev)
        for ev in defaults.values():
            if ev.result not in self.candidates:
                self._insert(ev)
        self._recompute(set(self.candidates))

    def _follow(self, ev, i):
        rule = self.rules.get(ev.order.task.id)
        return (i < len(self.plan.dependencies(ev.order.task.id))
                or rule is None or rule.tracking_mode == 'default')

    def _insert(self, ev):
        ref = ev.result
        self.candidates[ref] = ev
        self.by_task.setdefault(ref.task_id, set()).add(ref)
        for i, dep in enumerate(ev.order.prerequisites):
            self.reverse[dep].add(ref)
            if self._follow(ev, i):
                self.followers[dep.task_id].add(ref)

    def _remove(self, ref):
        ev = self.candidates.pop(ref)
        self.by_task[ref.task_id].remove(ref)
        if not self.by_task[ref.task_id]:
            del self.by_task[ref.task_id]
        for i, dep in enumerate(ev.order.prerequisites):
            self.reverse[dep].discard(ref)
            if not self.reverse[dep]:
                del self.reverse[dep]
            if self._follow(ev, i):
                self.followers[dep.task_id].discard(ref)
                if not self.followers[dep.task_id]:
                    del self.followers[dep.task_id]

    def _closure(self, roots):
        seen, todo = set(), list(roots)
        while todo:
            ref = todo.pop()
            if ref in seen:
                continue
            seen.add(ref)
            self.counters['proof_visits'] += 1
            edges = self.reverse.get(ref, ())
            self.counters['proof_edges'] += len(edges)
            todo.extend(edges)
        return seen

    def inputs_affected(self, refs, roots):
        """Check exact prospective invalidation without changing proof state.

        Follow only actual reverse proof edges. Candidate declarations and
        authorized diagnostic reads do not introduce causal edges. Stop at
        the first proposed input found in the affected closure.
        """
        targets = set(refs)
        if not targets:
            return False
        seen, todo = set(), list(roots)
        while todo:
            ref = todo.pop()
            if ref in seen:
                continue
            seen.add(ref)
            self.counters['prospective_visits'] += 1
            if ref in targets:
                return True
            edges = self.reverse.get(ref, ())
            self.counters['prospective_edges'] += len(edges)
            todo.extend(edges)
        return False

    def recurrent_candidates(self):
        """Full-edit/proof-analysis helper, not a hot-path readiness query.

        Exact proof identity cannot recur if any ancestor has been removed.
        Retained but currently invalid candidates are credited optimistically.
        Do not confuse this set with valid/effective or grant any read access.
        """
        impossible = {ref for ref, ev in self.candidates.items()
                      if any(parent not in self.candidates for parent in ev.order.prerequisites)}
        return self.candidates.keys() - self._closure(impossible)

    def _intrinsic(self, ev):
        order = ev.order
        task_id = order.task.id
        if task_id not in self.plan._by_id or order.plan_instance != self.plan.instance:
            return False
        if order.task.evidence_identity != self.plan.task(task_id).evidence_identity:
            return False
        deps = self.plan.dependencies(task_id)
        refs = order.prerequisites
        if tuple(r.task_id for r in refs[:len(deps)]) != deps:
            return False
        rule = self.rules.get(task_id)
        extras = refs[len(deps):]
        if rule is None and extras:
            return False
        if rule is not None and not rule.fits(r.task_id for r in extras):
            return False
        return all(not self._follow(ev, i) or self.designated.get(ref.task_id) == ref
                   for i, ref in enumerate(refs))

    def _project(self, touched, projection, *, masks):
        # Rebuild only the affected proof closure. Each edge is visited once
        # here; a cycle has no independent founding witness and never enters.
        for ref in touched:
            projection.pop(ref, None)
        waiting = defaultdict(list)
        missing = {}
        ready = deque()
        for ref in touched:
            self.counters['candidate_visits'] += 1
            ev = self.candidates.get(ref)
            if ev is None or ref in masks or not self._intrinsic(ev):
                continue
            deps = ev.order.prerequisites
            self.counters['candidate_edges'] += len(deps)
            if any(dep not in touched and dep not in projection for dep in deps):
                continue
            missing[ref] = sum(dep in touched for dep in deps)
            for dep in deps:
                if dep in touched:
                    waiting[dep].append(ref)
            if not missing[ref]:
                ready.append(ref)
        while ready:
            ref = ready.popleft()
            projection[ref] = self.candidates[ref]
            for child in waiting.get(ref, ()):
                missing[child] -= 1
                if missing[child] == 0:
                    ready.append(child)

    def _update_defaults(self, tasks):
        for task in tasks:
            ref = self.designated.get(task)
            for source, destination in ((self.valid, self.defaults),
                                        (self.effective, self.effective_defaults)):
                if ref in source:
                    destination[task] = source[ref]
                else:
                    destination.pop(task, None)

    def _recompute(self, touched):
        tasks = {r.task_id for r in touched}
        self._project(touched, self.valid, masks=())
        self._project(touched, self.effective, masks=self.masked)
        self._update_defaults(tasks)
        return tasks

    def _membership(self, refs):
        # Count exact pins as well as the designated defaults. A visit in
        # the reverse closure does not imply that a proof actually changed.
        return {r: (r in self.valid, r in self.effective, r in self.candidates) for r in refs}

    def _changes(self, before, touched):
        return {r.task_id for r, state in self._membership(touched).items()
                if before.get(r, (False, False, False)) != state}

    def replace(self, task, cohort, default):
        """Publish settled candidate/default changes and affected closure."""
        old = set(self.by_task.get(task, ()))
        new = {ev.result: ev for ev in cohort.values()}
        if default is not None:
            new[default.result] = default
        previous_default = self.designated.get(task)
        next_default = None if default is None else default.result
        roots = old ^ new.keys()
        if previous_default != next_default:
            roots.update(self.followers.get(task, ()))
            if previous_default is not None:
                roots.add(previous_default)
            if next_default is not None:
                roots.add(next_default)
        touched = self._closure(roots)
        before = self._membership(touched)
        for ref in old - new.keys():
            self._remove(ref)
        for ref in new.keys() - old:
            self._insert(new[ref])
        if next_default is None:
            self.designated.pop(task, None)
        else:
            self.designated[task] = next_default
        touched.update(self._closure(roots))
        self._recompute(touched)
        self._update_defaults({task})
        changed = self._changes(before, touched)
        if previous_default != next_default:
            changed.add(task)
        return changed

    def set_masks(self, *, add=(), remove=()):
        add, remove = set(add), set(remove)
        if add & remove:
            raise ValueError('contradictory mask transition')
        changed = (add - self.masked) | (remove & self.masked)
        self.masked.difference_update(remove)
        self.masked.update(add)
        touched = self._closure(changed)
        before = self._membership(touched)
        self._project(touched, self.effective, masks=self.masked)
        tasks = {r.task_id for r in touched}
        self._update_defaults(tasks)
        return self._changes(before, touched)

    def refs(self, task, *, effective=True):
        projection = self.effective if effective else self.valid
        refs = self.by_task.get(task, ())
        self.counters['requested_ref_visits'] += len(refs)
        return tuple(sorted((r for r in refs if r in projection),
                            key=lambda r: (projection[r].order.occurrence,
                                           projection[r].order.attempt, r.order_id)))

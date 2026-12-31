"""One serial governed coordinator; upstream statechart owns progression."""
import asyncio
import math
import inspect
import time
from copy import deepcopy
from contextvars import ContextVar
from dataclasses import dataclass, asdict
from enum import StrEnum
from uuid import uuid4
from types import MappingProxyType
from typing import Any

from statemachine.exceptions import TransitionNotAllowed
from .context import Context, TransitionEvidence
from ._codec import CodecError
from ._durable import SQLiteStore, DurableRunError, start_durable, resume_durable, _pack, _unpack
from .integrations.statechart import compile_chart
from .integrations.acp import NegotiatedFeatureMissing, SessionHandle, join_owned
from .exceptions import OperationTimeout, DefinitionError, InvalidResult
from .nodes.agent import Agent, AgentProfile, RetireSession
from .exceptions import EntryClosed
from .nodes.function import Function, validate_value
from .nodes.gate import Gate
from .nodes.schedule import Schedule, Return
from ._scheduled import Scheduling, BatchStatus
from ._plan_state import order_data
from .outcomes import Outcome, RunResult, CleanupStatus, AgentReceipt
from .budget import Budget, Ledger, positive_seconds
from .profile import Scope, Preferences, resolve
from .policy import Policy, PolicyDecision, evaluated
from .approval import ApprovalRequest, ApprovalDecision
from .contracts import Operation, Assessment, EffectObservation, EffectStatus, SessionIntent, digest, optional_digest
from .capabilities import host_satisfies, negotiated_satisfies
from .events import Event, Settlement, ValueRecord


_driver_ancestry = ContextVar("ratchetworks_driver_ancestry", default=())


def uid():
    return uuid4().hex


class RunState(StrEnum):
    READY = "ready"
    WAITING = "waiting"
    CLOSING = "closing"
    RECONCILING = "reconciling"
    ENDED = "ended"


@dataclass(frozen=True, slots=True)
class RunStatus:
    state: RunState
    request: ApprovalRequest | None = None
    result: RunResult | None = None
    expired: bool = False
    revision: int | None = None
    holds: tuple[str, ...] = ()
    run_id: str | None = None
    operation_id: str | None = None
    phase: str | None = None
    evidence_refs: tuple[str, ...] = ()

    @property
    def waiting(self):
        return self.state == RunState.WAITING


@dataclass(frozen=True, slots=True)
class ApplicationState:
    value_id: str
    value: Any


@dataclass(slots=True)
class _Prepared:
    operation: Operation
    action: Any
    value: Any
    contract: Any
    subject: Any
    requirement: str | None = None
    prior: Any = None
    prior_id: str | None = None
    approval_timeout: float | None = None


class _InputMappingError(Exception):
    pass


def _mapped(mapper, *values):
    value = mapper(*(deepcopy(v) for v in values))
    if inspect.isawaitable(value):
        if inspect.iscoroutine(value):
            value.close()
        raise ValueError("mapping must return a synchronous value")
    return deepcopy(value)


class _ActionPreparationError(Exception):
    def __init__(self, status):
        self.status = status


class Runtime:
    def __init__(self, *, max_steps=None, agent_bindings=None, policy=None,
                 budget=None, clock=time.monotonic, retain_across_waits=False,
                 store=None, deployment_revision=None, unresolved_effects="end",
                 scope=None, run_preferences=None, recovery_chooser=None,
                 composition=None, policy_view="family"):
        from .composition import Composition
        if composition is not None and type(composition) is not Composition:
            raise ValueError("expected Composition")
        if policy_view not in ("family","local","snapshot"):
            raise ValueError("unsupported policy observation")
        self.composition, self.policy_view = composition, policy_view
        if scope is not None and type(scope) is not Scope:
            raise ValueError("expected Scope")
        if run_preferences is not None and (type(run_preferences) is not Preferences or scope is None
                or not dict(run_preferences.items()).keys() <= scope.delegated):
            raise ValueError("preference override requires deployment delegation")
        if (recovery_chooser is None) != (scope is None or scope.chooser_revision is None):
            raise ValueError("trusted recovery chooser requires a revision and callback")
        if recovery_chooser is not None and (not callable(recovery_chooser) or inspect.iscoroutinefunction(recovery_chooser)):
            raise ValueError("expected synchronous recovery chooser")
        self.scope = scope
        self.run_preferences = run_preferences
        self.recovery_chooser = recovery_chooser
        if max_steps is not None and (type(max_steps) is not int or max_steps <= 0):
            raise ValueError("max_steps must be a positive integer")
        if policy is not None and not isinstance(policy, Policy):
            raise ValueError("expected Policy")
        if budget is not None and not isinstance(budget, Budget):
            raise ValueError("expected Budget")
        if budget is not None and max_steps is not None and budget.dispatches != max_steps:
            raise ValueError("conflicting dispatch limits")
        n = 100 if max_steps is None else max_steps
        self.budget = budget if budget is not None else Budget(
            turns=n, dispatches=n, deadline_seconds=1800 if policy is not None else None)
        self.max_steps = self.budget.dispatches
        self.agent_bindings = MappingProxyType(dict(agent_bindings or {}))
        self.policy = policy
        self.clock = clock
        if type(retain_across_waits) is not bool:
            raise ValueError("retain_across_waits must be Boolean")
        self.retain_across_waits = retain_across_waits
        if store is not None and (not isinstance(store, SQLiteStore) or clock is not time.monotonic):
            raise ValueError("durable runs require a SQLiteStore and its own clock")
        if unresolved_effects not in {"end", "hold"} or (store is None and unresolved_effects != "end"):
            raise ValueError("invalid unresolved-effect mode")
        self.store = store
        self.deployment_revision = deployment_revision
        self.unresolved_effects = unresolved_effects

    def effective_scope(self, definition):
        if self.scope is None and any(getattr(p, "transport", None) is not None for p in self.agent_bindings.values()):
            raise ValueError("transport settings require explicit deployment Scope")
        local = self.scope
        if local and any(getattr(action, "_managed", False) for action in definition.actions.values()):
            from dataclasses import replace
            names = {a.binding for a in definition.actions.values() if isinstance(a, Agent)}
            local = replace(local, bindings={k: v for k, v in local.bindings.items() if k in names})
        scope = resolve(definition, local, self.run_preferences, self.recovery_chooser)
        for name, spec in definition.metadata.items():
            if spec.effect_contract.interruption_safe and (
                    scope is None or not isinstance(definition.actions[name], Function)
                    or getattr(definition.actions[name], "_managed", False) or spec.effects or spec.resource is not None):
                raise DefinitionError("interruption safety requires an isolated scoped Function")
        return scope

    def start(self, workflow, inputs=None):
        return self._start_definition(workflow.freeze(), inputs)

    def _start_definition(self, definition, inputs):
        from ._family import managed,open_root
        if managed(definition) or self.composition is not None:
            return open_root(self,definition,inputs)
        if self.store is not None:
            return start_durable(self, definition, inputs)
        run = Run(definition, inputs, self.policy, self.budget,
                   dict(self.agent_bindings), self.clock, self.retain_across_waits,
                   scope=self.effective_scope(definition))
        run._host = self
        return run

    def resume(self, run_id, workflow):
        if self.store is None:
            raise ValueError("resume requires durable storage")
        definition=workflow.freeze()
        from ._family import managed,open_root
        if managed(definition) or self.composition is not None:
            return open_root(self,definition,resume=run_id)
        return resume_durable(self, run_id, definition)

    async def run(self, workflow, inputs=None, *, approver=None):
        if workflow is not None:
            definition = workflow.freeze()
            if self.store is not None and self.effective_scope(definition) is not None:
                raise DefinitionError("scoped durable workflows require managed start and explicit park")
            if any(isinstance(a, Schedule) for a in definition.actions.values()):
                raise DefinitionError("scheduled workflows require managed start/advance_batch")
            starter = self.start(workflow, inputs) if "start" in self.__dict__ else self._start_definition(definition, inputs)
        else:
            starter = self.start(workflow, inputs)
        async with starter as run:
            if run._scheduler is not None:
                raise DefinitionError("scheduled workflows require managed start/advance_batch")
            return await self._run_owned(run, approver)

    async def _run_owned(self, run, approver):
        while True:
            status = await run.advance()
            if status.state == RunState.RECONCILING:
                if run._terminal_intent is not None:
                    await run.aclose()
                else:
                    run._cancel_requested = True
                    run._emergency_settle("interrupted", "recovery_required")
                    run._finish(Outcome.BLOCKED, "recovery_required", ", ".join(status.holds))
                    await run._join_terminal()
                if run.status.result is None:
                    raise DurableRunError("run requires explicit managed recovery")
                return run.status.result
            if not status.waiting:
                return status.result
            if approver is None:
                run._finish(Outcome.BLOCKED, "interactive_approval_required")
                await run._join_terminal()
                return run.status.result
            request = status.request or (run.requests[0] if run.requests else None)
            if request is None:
                raise DurableRunError("managed subtree requires explicit recovery")
            subject = run if run._family is None else run._family.runs[request.run_id]
            clock = subject._parent._clock if request.purpose == "adoption" else subject._clock
            task = asyncio.current_task()
            cancellation_baseline = task.cancelling()
            # The timeout context distinguishes its own expiration from a
            # TimeoutError raised by application code. One callback per request.
            timer = None
            failed = False
            answer = None
            try:
                answer = approver(request)
                if inspect.isawaitable(answer):
                    timer = asyncio.timeout(None if request.expires_at is None else max(0, request.expires_at - clock()))
                    async with timer:
                        answer = await answer
            except asyncio.CancelledError:
                run.cancel()
                raise
            except Exception:
                failed = True
            except BaseException:
                run._finish(Outcome.FAILED, "abnormal_exit")
                raise
            # asyncio.timeout restores its own cancellation count on exit.
            # A remaining increase is caller cancellation, even when the
            # approver swallowed CancelledError and returned valid consent.
            if task.cancelling() > cancellation_baseline:
                run.cancel()
                raise asyncio.CancelledError
            if run._state in {RunState.CLOSING, RunState.ENDED}:
                await run._join_terminal()
                return run.status.result
            if request.purpose == "adoption":
                if clock() >= request.expires_at or (timer is not None and timer.expired()):
                    continue
            elif subject._observe_wait_expiry(request, timer is not None and timer.expired()):
                continue
            if failed:
                run._finish(Outcome.BLOCKED, "approver_error")
                await run._join_terminal()
                return run.status.result
            try:
                run.decide(answer)
            except ValueError:
                if request.purpose != "adoption" and subject._observe_wait_expiry(request, False):
                    continue
                run._finish(Outcome.BLOCKED, "approval_mismatch")
                await run._join_terminal()
                return run.status.result


_LOCAL_EXPIRY = "attempt_expired_before_entry"


class Run:
    """Single-loop coordinator with optional durable ownership. Not thread-safe."""
    def __init__(self, definition, inputs, policy, budget, bindings, clock, retain_across_waits=False,
                 *, durable=False, restoring=False, scope=None, managed_id=None):
        self._family = self._descriptor = self._graph = self._parent = self._barrier = None
        self._scope = scope
        self._authority = None
        self._durable = None
        self._durable_enabled = durable
        self._park_in_progress = False
        self._dispatch_consent_deadline = None
        self._value_slot = ["input"]
        self._definition, self._policy, self._bindings = definition, policy, bindings
        self._scheduler = Scheduling(definition) if any(isinstance(a, Schedule) for a in definition.actions.values()) else None
        self._clock, self._ledger = clock, Ledger(budget)
        self._start = clock()
        self._deadline = None if budget.deadline_seconds is None else self._start + budget.deadline_seconds
        self._id = None if restoring else (managed_id if managed_id is not None else uid())
        self._events, self._values, self._settlements, self._receipts = [], [], [], []
        self._state = RunState.READY
        self._node = definition.initial
        self._driver = self._loop = self._chart = None
        self._driver_token = None
        self._pending = self._request = self._decision = self._result = None
        self._entered = False
        self._entry_status = None
        self._cancel_requested = False
        self._cancel_baseline = 0
        self._wait_expiry = None
        self._activation_id = None
        self._failure = None
        self._effect = EffectStatus.NOT_DISPATCHED
        self._reconcile = False
        self._retain_across_waits = retain_across_waits
        self._keyed = any(isinstance(a, Agent) and a.session is not None for a in definition.actions.values())
        if self._keyed and budget.deadline_seconds is None and scope is None:
            raise DefinitionError("retained sessions require a finite run deadline")
        if self._keyed and retain_across_waits and not durable and clock is not time.monotonic:
            raise DefinitionError("retention across waits requires the default monotonic clock")
        self._owned = False
        self._entry_expiry = None
        self._peer_reason = None
        self._residents = set()
        self._sessions = {}  # key -> reserved or acquired handle; retired handles remain tombstones
        self._resources = {}  # acquired/attempted handles -> fresh operation ID or None
        self._cleanup_status = CleanupStatus.NOT_REQUIRED
        self._terminal_intent = None
        self._closing_task = None
        self._driver_done = None
        self._idle_timer = None
        self._idle_generation = 0
        self._attempt_timer = None
        self._cases = None
        if getattr(self, "_scope", None) is not None and durable:
            from ._cases import Cases
            self._cases = Cases(self)
        for node, action in definition.actions.items():
            if not definition.metadata[node].charges <= budget.named.keys():
                raise DefinitionError("missing named allocation")
            if isinstance(action, RetireSession):
                peer = bindings.get(action.key[0])
                if peer is None or not peer.trusted_local or peer.session_scope != "run":
                    raise DefinitionError("retirement requires an owned retained binding")
            if isinstance(action, Agent):
                profile = bindings.get(action.binding)
                if not isinstance(profile, AgentProfile):
                    raise DefinitionError(f"missing ACP profile for binding: {action.binding}")
                if profile.trusted_local is not True:
                    raise DefinitionError(f"ACP profile must explicitly acknowledge local trust: {action.binding}")
                if action.session is not None and profile.session_scope != "run":
                    raise DefinitionError(f"profile does not permit retained sessions: {action.binding}")
        if restoring:
            return
        self._chart = compile_chart(definition, acknowledge=True) if managed_id else compile_chart(definition)
        self._original = deepcopy(validate_value(definition.input_type, deepcopy(inputs)))
        self._value = deepcopy(self._original)
        self._record("run.started", mode="restrictive" if policy is not None else "compatibility",
                     workflow_revision=definition.revision, policy_revision=self._revision,
                     limits={"turns": budget.turns, "dispatches": budget.dispatches,
                             "named": dict(budget.named), "deadline_seconds": budget.deadline_seconds})
        self._committed_value_id = self._record_value(None, "input", self._value, ()).value_id

    @property
    def effective_scope(self):
        return self._scope

    @property
    def run_id(self):
        return self._id

    @property
    def family_events(self):
        return () if self._family is None else tuple(deepcopy(self._family.log.notes))

    @property
    def family_budget(self):
        return None if self._family is None else self._family.balance(self)

    @property
    def requests(self):
        if self._family is None:
            return (self.status.request,) if self.status.request else ()
        return self._family.requests()

    @property
    def managed_holds(self):
        return self._family.holds() if self._family and self._parent is None else ()

    def release_callback(self, subject):
        self._check_mutator_loop()
        if self._family is None or self._parent is not None:
            raise ValueError("only a family root can release this callback")
        return self._family.release_callback(self, subject)

    def hierarchy(self, *, offset=0, limit=64):
        if type(limit) is not int or not 1 <= limit <= 256 or type(offset) is not int or offset<0:
            raise ValueError("invalid page")
        return () if self._family is None else self._family.status()[offset:offset+limit]

    def request_adaptation(self, run_id, *, adoption, request_id, port=None):
        self._check_mutator_loop()
        self._durable_check()
        from ._managed import request_adaptation
        return request_adaptation(self,run_id,adoption,request_id,port)

    def withdraw_adaptation(self,run_id,request_id):
        self._check_mutator_loop()
        self._durable_check()
        from ._managed import withdraw
        return withdraw(self,run_id,request_id)

    @property
    def recovery(self):
        """Privileged, local service for scoped durable runs."""
        if self._cases is None:
            raise ValueError("managed recovery requires a durable scoped run")
        return self._cases

    def _durable_check(self):
        if getattr(self, "_retirement", None) is not None:
            raise RuntimeError("resource retirement in progress")
        if self._cases is not None and self._cases.busy:
            raise RuntimeError("reentrant recovery service")
        if self._durable is not None and self._state != RunState.ENDED:
            self._durable.check()
        if self._park_in_progress:
            raise RuntimeError("run is parking")

    def _checkpoint(self, phase=None):
        if self._durable is not None:
            return self._durable.save(self, phase)
        return False

    def _linked(self, run_id):
        self._check_mutator_loop()
        self._durable_check()
        if (self._family is None or self._parent is not None or run_id == self.run_id
                or run_id not in self._family.runs or self._family.log.links[run_id]['seal']):
            raise ValueError("unknown live child")
        return self._family.runs[run_id]

    def child_status(self, run_id):
        """Inspect an active linked run without exposing its drive capability."""
        return self._linked(run_id).status

    def reconcile_child(self, run_id, submission):
        """Submit exact evidence locally. A reply never drives a child."""
        return self._linked(run_id).reconcile(submission)

    def child_recovery(self, run_id):
        """Root-owned scoped recovery service for an individual linked run."""
        return self._linked(run_id).recovery

    def reconcile(self, submission):
        from ._reconcile import reconcile
        return reconcile(self, submission)

    def _hold(self, *conditions):
        self._durable.holds.update(conditions)
        if self._cases is not None and "effect" in conditions:
            from ._reconcile import derive
            derive(self)
            self._durable.holds.update(conditions)
        if "evidence_conflict" in conditions:
            self._durable.validation_conflict = True
        if "callback" in conditions:
            self._durable.callback_pending = True
            self._durable.callback_released = False
        self._durable.continue_requested = False
        self._state = RunState.RECONCILING
        self._disarm_idle()
        self._checkpoint()
        if self._loop is not None:
            self._arm_idle()

    def _bind_loop(self):
        loop = asyncio.get_running_loop()
        if self._loop is not None and self._loop is not loop:
            raise RuntimeError("run belongs to another event loop")
        self._loop = loop

    def _check_mutator_loop(self):
        if self._loop is None or self._state == RunState.ENDED:
            return
        try:
            loop = asyncio.get_running_loop()
        except RuntimeError:
            loop = None
        if loop is not self._loop:
            raise RuntimeError("run belongs to another event loop")

    def _guard_close(self):
        self._bind_loop()
        if (self._driver is asyncio.current_task() or
                self._driver_token is not None and self._driver_token in _driver_ancestry.get()):
            raise RuntimeError("active driver ancestry cannot close itself; request stop instead")

    async def __aenter__(self):
        self._bind_loop()
        self._durable_check()
        if self._owned or self._driver is not None or (self._state != RunState.READY and
                (self._durable is None or self._state not in {RunState.WAITING, RunState.RECONCILING, RunState.CLOSING, RunState.ENDED})):
            raise RuntimeError("run cannot enter another ownership scope")
        self._owned = True
        return self

    async def __aexit__(self, exc_type, exc, tb):
        if self._durable is not None and self._durable.parked:
            self._owned = False
            return False
        # An invalid caller must not release the legitimate owner scope.
        self._guard_close()
        try:
            await self.aclose()
        except BaseException as cleanup:
            if exc is None:
                raise
            # Never mask the exception already leaving the owner's scope.
            exc.add_note(f"owner scope cleanup failed: {cleanup!r}")
        finally:
            self._owned = False
        return False

    def _disarm_idle(self):
        self._idle_generation += 1
        if self._idle_timer is not None:
            self._idle_timer.cancel()
            self._idle_timer = None

    def _arm_idle(self):
        self._disarm_idle()
        if (not self._resources or self._driver is not None or self._park_in_progress
                or self._state not in {RunState.READY, RunState.WAITING, RunState.RECONCILING}):
            return
        delay = self._remaining()
        if self._scope is not None:
            for handle in self._resources:
                if handle.lease is not None:
                    remaining = handle.lease.remaining()
                    delay = min(delay, handle.limits.poll_seconds, remaining or 0)
        elif self._durable is not None:
            delay = min(delay, 1.)
        if delay != float("inf"):
            self._idle_timer = self._loop.call_later(max(0., delay), self._idle_due, self._idle_generation)

    async def _join_retirement(self):
        task = getattr(self, "_retirement", None)
        if (task is None and self._scope is not None and self._resources
                and self._idle_timer is not None and self._driver is None):
            # A synchronous caller can arrive before a delayed loop callback.
            self._check_mutator_loop()
            self._idle_timer.cancel()
            self._idle_due(self._idle_generation)
            task = getattr(self, "_retirement", None)
        if task is not None:
            self._check_mutator_loop()
            await join_owned(task)

    async def _retire_idle(self, due, uncertain):
        try:
            for handle in due:
                await self._close_resource(handle)
            if self._cancel_requested:
                self._finish(Outcome.CANCELLED, "cancelled")
            elif self._late():
                self._finish(Outcome.BLOCKED, "deadline_exceeded")
            elif self._cleanup_status == CleanupStatus.UNCONFIRMED:
                if self._durable is not None:
                    self._hold("resource_release")
                else:
                    self._finish(Outcome.BLOCKED, "cleanup_unconfirmed")
            elif uncertain:
                if self._durable is not None and self._scope.idle_uncertainty == "hold":
                    self._hold("clock")
                else:
                    self._finish(Outcome.BLOCKED, "clock_uncertain")
        finally:
            self._retirement = None
            if self._durable is None or not self._durable.sealed:
                self._arm_idle()

    @staticmethod
    def _retire_due(handle):
        if handle.lease is None:
            return None
        remaining = handle.lease.remaining()
        if remaining is None or remaining <= 0:
            reason = "lease_uncertain" if remaining is None else "lease_expired"
            handle.invalidate(reason, operation_id=None)
            return reason
        return None

    def _idle_due(self, token):
        if (token != self._idle_generation or self._driver is not None
                or self._state not in {RunState.READY, RunState.WAITING, RunState.RECONCILING} or not self._resources):
            return
        if not self._late():
            if self._scope is not None:
                total_uncertain = self._durable is not None and self._durable.clock.uncertain(self._deadline)
                uncertain = total_uncertain
                due = []
                for handle in self._resources:
                    reason = self._retire_due(handle)
                    if reason or total_uncertain:
                        due.append(handle)
                        uncertain |= reason == "lease_uncertain"
                if due:
                    self._disarm_idle()
                    self._retirement = self._loop.create_task(self._retire_idle(due, uncertain))
                else:
                    self._arm_idle()
                return
            if self._durable is not None and self._durable.clock.uncertain(self._deadline):
                # There is no safe time authority for new work. Retire the live
                # duties rather than reschedule an already-due idle timer.
                self._emergency_settle("interrupted", "clock_uncertain")
                self._finish(Outcome.BLOCKED, "clock_uncertain")
            else:
                self._arm_idle()
            return
        self._emergency_settle("interrupted", "deadline_exceeded")
        self._finish(Outcome.BLOCKED, "deadline_exceeded")

    def _session_intent(self, action, profile):
        if action.session is None:
            return SessionIntent(action.binding, None, "fresh", uid(), None, 0)
        key = (action.binding, action.session)
        if key not in self._sessions:
            self._sessions[key] = SessionHandle(action.binding, profile, uid(), action.session, self._record)
        handle = self._sessions[key]
        return SessionIntent(action.binding, action.session,
                             "create" if handle.session_id is None else "continue",
                             handle.incarnation_id, handle.session_id, handle.ordinal)

    def _session_viable(self, op):
        intent = op.session
        if intent is None or intent.key is None:
            return True
        handle = self._sessions[(intent.binding, intent.key)]
        if (self._retire_due(handle) == "lease_uncertain" and self._durable is not None
                and self._scope.idle_uncertainty == "hold"):
            self._hold("clock")
            return False
        if handle.closing or handle.tainted or (
                handle.proc is not None and handle.proc.returncode is not None):
            self._block("session_unavailable")
            return False
        actual = SessionIntent(intent.binding, intent.key,
                               "create" if handle.session_id is None else "continue",
                               handle.incarnation_id, handle.session_id, handle.ordinal)
        if actual != intent:
            self._block("session_identity_changed")
            return False
        if intent.intent == "continue":
            if not handle.available:
                self._block("session_unavailable")
                return False
            if any(req.property.startswith("acp.feature:") and not negotiated_satisfies(req, handle.reported)
                   for req in op.requirements):
                self._block("negotiated_feature_missing")
                return False
        return True

    def _peer_subject(self, op):
        from .communication import prompt_manifest
        owner, branch = self._family, self._descriptor or {}
        parent_id = self._parent.run_id if self._parent else None
        if owner is None and self._durable is not None and self._durable.family:
            # Restore compares the frozen request before attaching live handles.
            owner = self._durable.family
            link = owner.links[self._id]
            parent_id = link["parent"]
            branch = link.get("descriptor") or {}
        runtime = self._durable.runtime if self._durable else getattr(self, "_host", None)
        order = op.work_order
        return dict(
            schema="rw165.subject/1",
            root=owner.root_id if owner else self._id,
            branch=self._id, parent=parent_id,
            placement={k: branch.get(k) for k in
                       ("definition", "adoption", "segment", "member", "rank", "site", "max_bytes")},
            workflow=op.workflow_revision, policy=op.policy_revision, site=op.node,
            order=None if order is None else [order.id, order.occurrence, order.attempt],
            operation=op.operation_id, session=asdict(op.session),
            deployment=getattr(runtime, "deployment_revision", None),
            profile=digest(op.profile.declaration(self._scope is not None)),
            content=prompt_manifest(op.prompt),
            last_use=self._definition.actions[op.node].last_use)

    def _resident_pool(self):
        if self._family is not None:
            return self._family.residents, self._family.limits.resident_capacity
        # The number of distinct retained keys is statically bounded by the
        # finite definition. Only one additional fresh turn can run here.
        return self._residents, len(self._definition.actions) + 1

    def _confirmed_retirement(self):
        """Acknowledge a completed lifecycle action after loss of its local return.

        This never reattaches, closes a second time, or substitutes approval
        for unconfirmed custody. All three observations are from this run.
        """
        d,p=self._durable,self._pending
        if not (d and p and isinstance(p.action,RetireSession) and d.phase=="intent" and
                self._entered and d.observed is None and not d.unresolved_resources()):
            return False
        target=p.operation.resource
        item=d.resources.get(target,{})
        if not (item.get("connection_closed") and item.get("direct_child_exited")):
            return False
        pair=p.action.key
        identity=item["identity"]
        if (identity["binding"],identity["session_key"])!=pair:
            return False
        return any(event.kind=="acp.retired" and event.operation_id==p.operation.operation_id
                   and event.data.get("incarnation_id")==target and event.data.get("confirmed") is True
                   for event in self._events)

    async def _retire_peer(self, handle, operation_id, mode):
        fields = dict(operation_id=operation_id, incarnation_id=handle.incarnation_id,
                      binding=handle.binding, session_key=handle.key, mode=mode)
        self._record("acp.retire_intent", **fields)
        self._checkpoint()
        # Publish release evidence and its lifecycle disposition in one revision.
        if self._durable is not None:
            handle.history=lambda kind,data:self._durable.resource_event(self,kind,data,retiring=True)
        confirmed = await self._close_resource(handle, retiring=True)
        self._record("acp.retired", **fields, confirmed=confirmed)
        self._checkpoint()
        if not confirmed and mode == "conditional":
            raise RuntimeError("unconfirmed session retirement")

    async def _agent_turn(self, op, timeout):
        self._peer_reason = self._entry_failure = None
        self._entry_samples = []
        intent = op.session
        if intent.key is None:
            handle = SessionHandle(intent.binding, op.profile, intent.incarnation_id, observe=self._record)
        else:
            handle = self._sessions[(intent.binding, intent.key)]
        if op.profile.communication is not None:
            self._record("acp.intent", subject=self._peer_subject(op))
            self._checkpoint()
        if self._scope is not None and handle.lease is None:
            from ._custody import Lease
            from .nodes.agent import TransportLimits
            handle.limits = op.profile.transport or TransportLimits()
            revision = None if self._durable is None else self._durable.revision + 1
            handle.lease = Lease(self._clock, handle.limits, revision)
        if self._scope is not None:
            attempt = self._attempt_timer
            handle.live_bounds = (self._deadline, None if attempt is None else attempt["expires"])
        pool, capacity = self._resident_pool()
        if handle not in pool and len(pool) >= capacity:
            self._entry_failure = EntryClosed("spawn", "resident_capacity_exhausted")
            raise self._entry_failure
        pool.add(handle)
        def entry(stage):
            try:
                return self._admit_entry(stage)
            except EntryClosed as refusal:
                self._entry_failure = refusal
                raise
        handle.admit = entry
        self._resources[handle] = op.operation_id if intent.key is None else None
        if self._durable is not None:
            handle.history = lambda kind, data: self._durable.resource_event(self, kind, data)
        try:
            raw, receipt = await handle.turn(op.prompt, op.operation_id, timeout, op.requirements)
        finally:
            evidence = getattr(handle, "evidence", None)
            if op.profile.communication is not None and evidence and evidence.get("operation_id") == op.operation_id:
                self._peer_reason = evidence.get("reason")
                self._record("acp.turn", evidence=deepcopy(evidence), admissions=self._entry_samples)
        return raw, receipt

    async def _close_resource(self, handle, *, retiring=False):
        if handle not in self._resources:
            return
        try:
            acquired, confirmed = await handle.close(self._resources[handle])
        except asyncio.CancelledError:
            # close() joins its owned task. A later terminal finalizer can
            # retrieve the same observation without running cleanup twice.
            raise
        except Exception:
            acquired, confirmed = True, False
            handle.emergency_stop()
            handle.record("executor.cleanup_observed", operation_id=self._resources[handle],
                          direct_child_exited=False, connection_closed=False, kill_sent=False)
        if not confirmed:
            self._cleanup_status = CleanupStatus.UNCONFIRMED
        elif acquired and self._cleanup_status == CleanupStatus.NOT_REQUIRED:
            self._cleanup_status = CleanupStatus.OBSERVED
        if confirmed:
            self._resident_pool()[0].discard(handle)
        if handle.profile.communication is not None:
            proof = getattr(handle, "evidence", None) or {}
            self._record("acp.closed", operation_id=proof.get("operation_id", self._resources[handle]),
                         incarnation_id=handle.incarnation_id, binding=handle.binding, session_key=handle.key,
                         acquired=acquired, confirmed=confirmed, closure=deepcopy(proof.get("closure")))
        del self._resources[handle]
        if not retiring:
            self._checkpoint()
        return confirmed

    async def _drain(self, *, all_resources=False, waiting=False):
        # A different retained handle can become tainted during an awaited close.
        # Re-scan the finite owned set; each pass removes at least one handle.
        while True:
            due = tuple(h for h in self._resources if all_resources or h.key is None
                        or (waiting and h.limits is not None and not h.limits.retain_across_waits)
                        or self._retire_due(h) or h.tainted or h.closing
                        or (h.proc is not None and h.proc.returncode is not None))
            if not due:
                return self._cleanup_status != CleanupStatus.UNCONFIRMED
            for handle in due:
                await self._close_resource(handle)

    def _start_finalizer(self):
        if self._state == RunState.CLOSING and self._driver is None and self._closing_task is None:
            self._closing_task = self._loop.create_task(self._finalize())

    async def _finalize(self):
        try:
            if self._family is not None:
                await self._family.drain(self)
            await self._drain(all_resources=True)
        except BaseException:
            # Only a forced interruption of the owned finalizer itself reaches
            # here; ordinary waiter cancellation is shielded by join_owned.
            self._cleanup_status = CleanupStatus.UNCONFIRMED
            for handle, op_id in tuple(self._resources.items()):
                handle.emergency_stop()
                handle.record("executor.cleanup_interrupted", operation_id=op_id,
                              direct_child_exited=False)
            self._resources.clear()
        finally:
            self._publish_terminal()

    async def _join_terminal(self):
        self._start_finalizer()
        if self._closing_task is not None:
            await join_owned(self._closing_task)

    async def park(self, *, retire=False):
        await self._join_retirement()
        self._guard_close()
        self._durable_check()
        if self._durable is None or type(retire) is not bool:
            raise ValueError("park requires durable storage and a Boolean retirement option")
        if self._driver is not None or self._state not in {RunState.READY, RunState.WAITING, RunState.RECONCILING}:
            raise RuntimeError("run is not quiescent")
        if self._resources and not retire:
            raise RuntimeError("live resources must be explicitly retired before parking")
        if self._family is not None:
            await self._family.drain(self,park=True,retire=retire)
        self._park_in_progress = True
        self._disarm_idle()
        try:
            if self._resources:
                retired = {h.incarnation_id for h in self._resources}
                for handle in self._resources:
                    handle.tainted = True
                await self._drain(all_resources=True)
                if self._cleanup_status == CleanupStatus.UNCONFIRMED:
                    self._hold("resource_release")
                    raise DurableRunError("resource retirement unconfirmed")
                if (self._pending is not None and self._pending.operation.session is not None
                        and self._pending.operation.session.incarnation_id in retired):
                    if self._request is not None:
                        self._record("approval.invalidated", request_id=self._request.request_id,
                                     purpose=self._request.purpose, reason="session_retired")
                    self._request = self._decision = self._wait_expiry = self._authority = None
                    if self._state == RunState.WAITING:
                        self._state = RunState.READY
            self._record("run.parked")
            self._checkpoint()
            self._durable.parked = True
            self._durable.close()
            if self._family is not None and self._parent is None:
                self._family.log.close()
        finally:
            self._park_in_progress = False
            if not self._durable.parked and not self._durable.sealed:
                self._arm_idle()

    async def aclose(self):
        await self._join_retirement()
        if self._durable is not None and self._durable.parked:
            return
        self._guard_close()
        if self._park_in_progress:
            raise RuntimeError("run is parking")
        if self._durable is not None and self._durable.sealed:
            try:
                for handle in tuple(self._resources):
                    handle.history = None
                    try:
                        await handle.close(self._resources[handle])
                    except BaseException:
                        handle.emergency_stop()
                self._resources.clear()
            finally:
                self._durable.close()
            return
        if (self._durable is not None and self._cancel_requested and self._driver is None
                and self._state not in {RunState.CLOSING, RunState.ENDED}):
            self._durable_check()
            self._emergency_settle("cancelled", "cancelled")
            self._finish(Outcome.CANCELLED, "cancelled")
            await self._join_terminal()
            return
        if self._durable is not None and self._state == RunState.RECONCILING and self._driver is None:
            if self._terminal_intent is not None:
                self._publish_terminal()
                return
            self._cancel_requested = True
            self._emergency_settle("interrupted", "recovery_closed")
            self._finish(Outcome.CANCELLED, "recovery_closed")
            await self._join_terminal()
            return
        self._durable_check()
        interrupted = None
        if self._state not in {RunState.CLOSING, RunState.ENDED}:
            self.cancel()
        handoff = self._driver_done
        if self._driver is not None and handoff is not None:
            try:
                await join_owned(handoff)
            except asyncio.CancelledError as exc:
                interrupted = exc
        try:
            await self._join_terminal()
        except asyncio.CancelledError as exc:
            interrupted = interrupted or exc
        if interrupted is not None:
            raise interrupted

    @property
    def _revision(self):
        return self._policy.revision if self._policy is not None else "compatibility"

    def _record(self, kind, *, operation_id=..., **data):
        if self._state == RunState.ENDED:
            return
        if kind == 'policy.evaluated' and getattr(self, '_layer_observation', None):
            data['layers'] = self._layer_observation
            self._layer_observation = None
        if operation_id is ...:
            operation_id = self._activation_id
        if self._durable_enabled:
            data["utc"] = time.time()
        event = Event(sequence=len(self._events)+1, run_id=self._id,
                      kind=kind, operation_id=operation_id,
                      elapsed=self._clock()-self._start, data=deepcopy(data))
        self._admit_fact("event", event)
        self._events.append(event)

    def _admit_fact(self, kind, model):
        if self._durable is not None and (kind != "event" or not self._durable.sealed):
            self._durable.record_fact(kind, model)

    def _stage_value(self, operation_id, kind, value, parents):
        v = ValueRecord(value_id=uid(), producer_operation_id=operation_id,
                        producer_kind=kind, parents=parents, content_digest=optional_digest(value))
        data = v.model_dump(mode="json")
        if self._durable_enabled:
            data["utc"] = time.time()
        event = Event(sequence=len(self._events)+1, run_id=self._id, kind="value.recorded",
                      operation_id=operation_id, elapsed=self._clock()-self._start, data=data)
        return v, event

    def _record_value(self, operation_id, kind, value, parents):
        v, event = self._stage_value(operation_id, kind, value, parents)
        self._admit_fact("value", v)
        self._admit_fact("event", event)
        self._values.append(v)
        self._events.append(event)
        return v

    def batch_ready(self, *, ids=None):
        """Report structural work opportunities without spending a turn.

        Not a permit or an exact feasibility guarantee. Policy, time, consent
        and author decisions are evaluated only by a charged drive. Explicit
        filters do not change global completion or authorize new references.
        """
        self._durable_check()
        if self._scheduler is None:
            raise DefinitionError('batch readiness requires a scheduled run')
        scheduler = self._scheduler
        if self._driver is not None:
            raise RuntimeError('cannot inspect a half-applied scheduling mutation')
        info = scheduler.state.batch_readiness(allowed=ids)
        return {**info, 'run_state': self._state.value,
                'pending_origin': scheduler.origin is not None,
                'scope_conflict': info['scope_conflict'] and scheduler.origin is None,
                'remaining_turns': self._ledger.budget.turns-self._ledger.turns,
                'remaining_dispatches': self._ledger.budget.dispatches-self._ledger.dispatches,
                'remaining_named': {k:v-self._ledger.named[k] for k,v in self._ledger.budget.named.items()}}

    @property
    def plan_status(self):
        if self._scheduler is None:
            return None
        self._durable_check()
        return self._scheduler.public_status()

    def prepare_amendment(self, successor, *, timeout=None):
        if self._scheduler is None:
            raise ValueError("run has no plan")
        if timeout is None:
            timeout = 300 if self._scope is None else self._scope.amendment_seconds
        return self._scheduler.prepare_amendment(self, successor, timeout)

    def amend(self, successor, request, decision):
        if self._scheduler is None:
            raise ValueError("run has no plan")
        return self._scheduler.amend(self, successor, request, decision)

    def reopen(self, task_id, *, mode, reason):
        if self._scheduler is None:
            raise ValueError("run has no plan")
        return self._scheduler.reopen(self, task_id, mode, reason)

    def request_batch_pause(self):
        self._durable_check()
        self._check_mutator_loop()
        if self._scheduler is None or self._scheduler.batch is None:
            raise ValueError("no active batch")
        self._scheduler.batch.pause = True

    @property
    def application_state(self):
        return ApplicationState(self._committed_value_id, deepcopy(self._value))

    @property
    def events(self):
        if self._durable is not None:
            return self._durable.fact_projection("event", Event)
        return tuple(deepcopy(self._events))

    @property
    def budget(self):
        return self._ledger.snapshot()

    @property
    def status(self):
        if self._barrier and self._state == RunState.READY and self._barrier!='active':
            requests=self._family.requests()
            return RunStatus(RunState.WAITING if requests else RunState.RECONCILING,
                             request=requests[0] if len(requests)==1 else None,run_id=self._id,
                             operation_id=self._activation_id,
                             holds=() if requests and self._barrier=="pending_subtree" else (self._barrier,),
                             phase="managed",revision=self._durable.revision if self._durable else None)
        return RunStatus(self._state, deepcopy(self._request) if self._state in {RunState.WAITING, RunState.RECONCILING} and self._decision is None else None,
                         deepcopy(self._result), self._request is not None and
                         self._request.expires_at is not None and self._clock() >= self._request.expires_at and
                         (self._durable is None or not self._durable.clock.uncertain(self._request.expires_at)),
                         self._durable.revision if self._durable else None,
                         tuple(sorted(self._durable.holds)) if self._durable else (),
                         self._id, self._activation_id,
                         self._durable.phase if self._durable else None,
                         (((f"settlement:{self._activation_id}",) if self._durable.settlement_record(self._activation_id) is not None else ())
                          + self._durable.representation.submission_ids(all_operations=True)) if self._durable else ())

    def _late(self):
        if self._durable is not None:
            return self._deadline is not None and not self._durable.clock.uncertain(self._deadline) and self._clock() >= self._deadline
        return self._deadline is not None and self._clock() >= self._deadline

    def _time_hold(self, expiry=None):
        if self._durable is not None and (self._durable.clock.uncertain(self._deadline) or self._durable.clock.uncertain(expiry)):
            self._hold("clock")
            return True
        return False

    def _remaining(self):
        if self._family is not None:
            return self._family.remaining(self)
        return float("inf") if self._deadline is None else self._deadline-self._clock()

    def _check_cancelled(self):
        if self._cancel_requested or (self._driver is not None and
                self._driver.cancelling() > self._cancel_baseline):
            self._cancel_requested = True
            raise asyncio.CancelledError

    def _observe_wait_expiry(self, request, timer_expired):
        """Private observation from wrapper; never accept it from workflow data."""
        if self._request is None or request.request_id != self._request.request_id:
            return False
        if self._late() or (request.expires_at is not None and self._clock() >= request.expires_at) or timer_expired:
            cause = ("deadline_exceeded" if self._late() or (
                self._deadline is not None and request.expires_at == self._deadline)
                     else "approval_expired")
            self._wait_expiry = (request.request_id, cause)
            return True
        return False

    def _expiry_cause(self):
        if self._late():
            return "deadline_exceeded"
        if self._request is None or (self._durable is not None and self._recorded_refusal()):
            return None
        if self._wait_expiry is not None and self._wait_expiry[0] == self._request.request_id:
            return self._wait_expiry[1]
        if self._request.expires_at is not None and self._clock() >= self._request.expires_at:
            return "approval_expired"
        return None

    def _finish(self, outcome, reason=None, detail=None, output=None):
        if self._terminal_intent is not None:
            return
        if self._cases is not None and outcome == Outcome.COMPLETED and self._cases.terminal("open_case"):
            return
        if self._cases is not None and self._cases._carried:
            self._reconcile = True
        # Prepare application output before publishing a terminal state.
        try:
            output = deepcopy(output)
            if output is not None:
                deepcopy(output)  # verify that ordinary inspection can detach it
        except Exception:
            outcome, reason, detail, output = Outcome.FAILED, "invalid_final_output", None, None
        if outcome == Outcome.COMPLETED:
            self._check_cancelled()
            if self._late():
                outcome, reason, detail, output = Outcome.BLOCKED, "deadline_exceeded", None, None
        if self._request is not None:
            self._record("approval.invalidated", request_id=self._request.request_id,
                         purpose=self._request.purpose, reason=reason or "run_ended")
        self._request = self._decision = self._wait_expiry = self._authority = None
        self._disarm_idle()
        if self._durable is not None:
            packed = None
            if (outcome == Outcome.COMPLETED or
                    self._cases is not None and output is not None and self._scope.terminal_policy == "report"):
                try:
                    slot = ["terminal"] if self._definition.output_type is not None else self._durable.value["slot"]
                    packed, output = _pack(self._definition, slot, output)
                except CodecError:
                    outcome, reason, detail, output = Outcome.BLOCKED, "terminal_encoding_error", None, None
            self._durable.terminal = {"outcome": outcome.value, "reason": reason, "detail": detail, "output": packed}
        if self._local_nonentry() and self._cases._next:
            self._cases._consume("revoked")
        self._terminal_intent = (outcome, reason, detail, output)
        self._record("run.terminal_intent", outcome=outcome.value, reason=reason, terminal=self._node)
        self._state = RunState.CLOSING
        self._checkpoint("closing")
        if self._resources or (self._family is not None and self._family.has_open_children(self)):
            self._start_finalizer()
        else:
            self._publish_terminal()

    def _publish_terminal(self):
        if self._state == RunState.ENDED:
            return
        outcome, reason, detail, output = self._terminal_intent
        if self._durable is not None and self._durable.unresolved_resources():
            self._cleanup_status = CleanupStatus.UNCONFIRMED
        if outcome == Outcome.COMPLETED and self._cleanup_status == CleanupStatus.UNCONFIRMED:
            outcome, reason, detail, output = Outcome.BLOCKED, "cleanup_unconfirmed", None, None
        event = Event(sequence=len(self._events)+1, run_id=self._id,
                      kind="run.ended", operation_id=self._activation_id,
                      elapsed=self._clock()-self._start,
                      data={"outcome": outcome.value, "reason": reason, **self._ledger.snapshot(),
                            **({"utc": time.time()} if self._durable_enabled else {})})
        self._admit_fact("event", event)
        d = self._durable
        facts = (None if d is None else d.fact_projections({"event": Event, "settlement": Settlement,
                                                           "value": ValueRecord, "receipt": AgentReceipt}))
        result = RunResult(outcome=outcome, state=self._node, steps=self._ledger.dispatches,
                           turns=self._ledger.turns, output=output, detail=detail or reason,
                           run_id=self._id, reason=reason, budget=self._ledger.snapshot(),
                           events=(*self._events, event) if facts is None else facts["event"],
                           settlements=tuple(self._settlements) if facts is None else facts["settlement"],
                           values=tuple(self._values) if facts is None else facts["value"],
                           agent_receipts=tuple(self._receipts) if facts is None else facts["receipt"],
                           effect_status=self._effect, requires_reconciliation=self._reconcile,
                           committed_value_id=self._committed_value_id, cleanup_status=self._cleanup_status)
        # No host callback or await between these commits.
        self._events.append(event)
        if d is None:
            self._result = result
        self._pending = None
        self._activation_id = None
        self._state = RunState.ENDED
        if self._durable is not None:
            self._durable.terminal.update(published_outcome=outcome.value, published_reason=reason,
                                          published_detail=detail or reason)
            try:
                self._checkpoint("ended")
            except DurableRunError:
                # Never expose a terminal result which lacks a durable ack.
                self._result = None
                self._state = RunState.RECONCILING
                raise
            self._result = result
            self._durable.close()
            if self._family is not None and self._parent is None:
                self._family.log.close()

    def _block(self, reason, detail=None):
        self._record("operation.blocked", reason=reason)
        self._finish(Outcome.BLOCKED, reason, detail)

    def decide(self, decision):
        self._durable_check()
        if (self._family is not None and self._parent is None and isinstance(decision,ApprovalDecision)
                and decision.run_id!=self.run_id):
            self._check_mutator_loop()
            return self._family.decide(decision)
        if self._cases is not None and self._cases._next:
            raise ValueError("pending acknowledged recovery decision")
        self._check_mutator_loop()
        req = self._request
        uncertain = (self._durable is not None and req is not None and
                     (self._durable.clock.uncertain(req.expires_at) or self._durable.clock.uncertain(self._deadline)))
        eligible_state = self._state == RunState.WAITING or (uncertain and self._state == RunState.RECONCILING)
        if (not eligible_state or req is None or self._decision is not None or
            not isinstance(decision, ApprovalDecision) or type(decision.approved) is not bool or
            type(decision.source) is not str or decision.source not in {"unspecified", "manual", "automatic"} or
            decision != (req.approve() if decision.approved else req.reject()) or
            (self._expiry_cause() is not None and not uncertain)):
            if self._state not in {RunState.CLOSING, RunState.ENDED}:
                self._record("approval.rejected_input", reason="approval_mismatch_or_expired")
            raise ValueError("approval mismatch or expired")
        if uncertain and decision.approved:
            self._hold("clock")
            raise ValueError("approval time authority is uncertain")
        if uncertain and req.expires_at is not None and self._durable.clock.interval()[0] >= req.expires_at:
            raise ValueError("approval expired")
        self._decision = decision
        self._state = RunState.READY
        if self._durable is not None and not decision.approved:
            if req.purpose == "operational" or not self._durable.clock.uncertain(self._deadline):
                self._durable.holds.discard("clock")
            if self._durable.holds:
                self._state = RunState.RECONCILING
        self._record("approval.decided", request_id=req.request_id, purpose=req.purpose,
                     approved=decision.approved, source=decision.source)
        self._checkpoint("prepared")

    def _recorded_refusal(self, purpose=None):
        return (self._request is not None and self._decision is not None and not self._decision.approved
                and (purpose is None or self._request.purpose == purpose))

    def cancel(self):
        if self._family is not None and self._state not in {RunState.CLOSING,RunState.ENDED}:
            self._check_mutator_loop()
            if not self._family.log.stopped(self.run_id):
                self._family.log.stop(self.run_id,'cancelled')
        if getattr(self, "_retirement", None) is not None:
            self._check_mutator_loop()
            self._cancel_requested = True
            return
        self._durable_check()
        self._check_mutator_loop()
        if self._state in {RunState.CLOSING, RunState.ENDED} or self._cancel_requested:
            return
        self._cancel_requested = True
        self._disarm_idle()
        if self._driver is not None:
            self._driver.cancel()
        else:
            if self._durable is not None:
                if self._terminal_intent is not None:
                    self._publish_terminal()
                    return
                self._emergency_settle("interrupted", "recovery_cancelled")
            self._finish(Outcome.CANCELLED, "cancelled")

    def _prepare(self, op_id):
        node = self._node
        action = self._definition.actions[node]
        spec = self._definition.metadata[node]
        if spec.input_map is not None or spec.order_input_map is not None:
            try:
                prior = deepcopy(self._value)
                if spec.order_input_map is not None:
                    if self._scheduler is None or self._scheduler.active is None:
                        raise ValueError("order projection requires active work")
                    value = self._scheduler.project(self, spec.order_input_map, prior)
                else:
                    value = _mapped(spec.input_map, prior)
            except Exception:
                if self._durable is not None and self._durable.sealed:
                    raise
                raise _InputMappingError from None
        else:
            prior = deepcopy(self._value)
            value = deepcopy(prior)
        profile = prompt = None
        if isinstance(action, Agent):
            kind = "agent"
            profile = self._bindings[action.binding]
            try:
                value, prompt = action.prepare(value)
                if profile.communication is not None:
                    from .communication import check_prompt
                    check_prompt(prompt, profile.communication, action.binding,
                                 recipient_limit=self._descriptor.get("max_bytes") if self._descriptor else None)
                elif type(prompt) is not str:
                    raise ValueError("a Packet requires an explicit communication contract")
            except Exception:
                raise _ActionPreparationError("failed") from None
        elif isinstance(action, Function):
            kind = "invocation" if getattr(action,"_managed",False) else "function"
            try:
                value = action.prepare(value)
            except Exception:
                raise _ActionPreparationError("failed") from None
        else:
            kind = "gate"
        value = deepcopy(value)
        resource = deepcopy(spec.resource(deepcopy(value))) if spec.resource else None
        if isinstance(action, RetireSession):
            target = self._sessions.get(action.key)
            if target is None or not target.available or target not in self._resources:
                raise _ActionPreparationError("failed")
            if resource is not None:
                raise _ActionPreparationError("failed")
            resource = target.incarnation_id
        if resource is not None:
            digest(resource)
        session = self._session_intent(action, profile) if kind == "agent" else None
        op = Operation(self._id, op_id, node, spec.action, kind, spec.effects,
                       spec.charges, resource, deepcopy(value), prompt, profile,
                       self._definition.revision, self._revision, spec.requirements,
                       self._scope.operation_seconds(node) if self._scope else getattr(action, "timeout", None), session,
                       None if self._scheduler is None else self._scheduler.active)
        subject = deepcopy(action.subject(deepcopy(value)) if action.subject else value) if kind == "gate" else None
        return _Prepared(op, action, value, spec.effect_contract, subject,
                         prior=prior, prior_id=self._committed_value_id)

    def _control(self,operation):
        if self._family is not None:
            return self._family.authorize(self,operation)
        return evaluated(self._policy,deepcopy(operation),self._ledger.snapshot())

    def _turn_limit(self):
        if self._family is None:
            return self._ledger.budget.turns
        return self._ledger.turns+self.family_budget["available"]["turns"]

    def _exhausted(self,charges):
        if self._family is not None:
            available=self.family_budget["available"]
            if not available["dispatches"]:
                return "dispatch_budget_exhausted"
            if any(not available["named"].get(k,0) for k in charges):
                return "named_budget_exhausted"
        return self._ledger.available(charges)

    def _authorize(self, p, *, check_session=True):
        try:
            decision = (PolicyDecision(True, "compatibility") if self._policy is None and self._family is None else
                        self._control(p.operation))
            if not isinstance(decision, PolicyDecision) or type(decision.allowed) is not bool:
                raise ValueError("invalid policy decision")
            if decision.allowed and decision.approval_required is not None:
                self._consent_limit(p, decision)
        except Exception:
            self._block("policy_error")
            return None
        self._record("policy.evaluated", allowed=decision.allowed, reason=decision.reason,
                     rules=list(decision.rule_ids))
        if not decision.allowed:
            self._block("policy_denied")
            return None
        for req in p.operation.requirements:
            if not host_satisfies(req, p.operation.kind):
                self._block("requirement_unmet")
                return None
        if check_session and not self._session_viable(p.operation):
            return None
        return decision

    def _consent_limit(self, p, decision):
        node = p.operation.node
        limits = [positive_seconds(self._policy.approval_timeout if self._policy else 300)]
        declared = self._definition.metadata[node].approval_timeout
        if declared is not None:
            limits.append(declared)
        if self._scope is not None:
            limits.append(self._scope.approval_seconds(node))
        if decision.approval_timeout is not None:
            limits.append(positive_seconds(decision.approval_timeout))
        elif self._scope is None:
            limits.append(300.0)
        if self._policy is None:
            return min(limits)
        offset = len(self._policy.permits) + len(self._policy.prohibits) + len(self._policy.approvals)
        for rule_id in decision.rule_ids:
            index = int(rule_id) - offset
            if index >= 0:
                rule = self._policy.rules[index]
                if rule.approval_timeout is not None:
                    limits.append(rule.approval_timeout)
        return min(limits)

    def _approval_subject(self, p, requirement):
        op = p.operation
        purpose = "procedural" if op.kind == "gate" else "operational"
        content = {"subject": p.subject} if purpose == "procedural" else {
            "input": op.input, "prompt": op.prompt,
            "profile": None if op.profile is None else op.profile.declaration(self._scope is not None),
        }
        if purpose == "operational" and op.session is not None:
            content["session"] = asdict(op.session)
            if op.profile.communication is not None or p.action.last_use:
                content["communication_subject"] = self._peer_subject(op)
        content.update(action=op.action, node=op.node, resource=op.resource,
                       effects=sorted(op.effects), charges=sorted(op.charges),
                       requirements=[asdict(r) for r in op.requirements], timeout=op.timeout,
                       workflow_revision=op.workflow_revision, policy_revision=op.policy_revision,
                       purpose=purpose, required_by=requirement)
        if op.work_order is not None:
            content["work_order"] = order_data(op.work_order)
        if isinstance(p.action, Function) and p.action._configuration is not None:
            content["configuration"] = p.action.configuration
        if self._durable is not None:
            content = self._durable.approval_content(p, content)
        else:
            key = "subject" if purpose == "procedural" else "input"
            if optional_digest(content[key]) is None:
                from dataclasses import replace
                from hashlib import sha256
                from ._codec import ordered_bytes
                from ._durable import _schema
                spec = self._definition.metadata[op.node]
                if purpose == "procedural":
                    slot = self._value_slot if p.action.subject is None and spec.input_map is None else ["input", op.node]
                else:
                    slot = (["input", op.node] if getattr(p.action, "input_type", None) is not None or spec.input_map is not None or spec.order_input_map is not None
                            else self._value_slot)
                if _schema(self._definition, slot) is None:
                    raise CodecError("undeclared approval representation")
                packed, detached = _pack(self._definition, slot, content[key])
                if purpose == "procedural":
                    p.subject = detached
                else:
                    p.value = detached
                    p.operation = replace(op, input=_unpack(self._definition, packed))
                content[key] = packed
                content["capture_id"] = uid()
                content["capture_digest"] = sha256(ordered_bytes(content)).hexdigest()
        if self._scope is not None:
            content.update(approval_version=3, ordered_subject_version=3, timer=self._authority)
        if self._scope is not None or self._scheduler is not None or (self._durable is None and isinstance(p.action, Function) and p.action._configuration is not None):
            from ._scheduled_contract import bind_ordered_subject
            content = bind_ordered_subject(content)
        return content

    async def _ask(self, p, requirement, decision):
        op = p.operation
        purpose = "procedural" if op.kind == "gate" else "operational"
        if isinstance(p.action, RetireSession) and not self._retain_across_waits:
            self._block("session_retention_required_for_approval")
            return
        if (op.session is not None and op.session.intent == "continue"
                and (not self._retain_across_waits or
                     op.profile.transport is not None and not op.profile.transport.retain_across_waits)):
            self._block("session_retention_required_for_approval")
            return
        if not self._retain_across_waits or (purpose == "procedural" and op.timeout is None):
            if not await self._drain(all_resources=True):
                self._block("cleanup_unconfirmed")
                return
        elif not await self._drain(waiting=True):
            self._block("cleanup_unconfirmed")
            return
        self._check_cancelled()
        if self._late():
            self._block("deadline_exceeded")
            return
        if not self._session_viable(op):
            return
        if self._time_hold():
            return
        if self._scope is None:
            try:
                content = self._approval_subject(p, requirement)
                binding = digest(content)
            except Exception:
                self._block("unsupported_approval_subject")
                return
            self._check_cancelled()
            if self._late():
                self._block("deadline_exceeded")
                return
        # A new grant must not use the uncertain upper endpoint as its origin.
        origin = self._durable.clock.interval()[0] if self._durable is not None else self._clock()
        duration = op.timeout if purpose == "procedural" else p.approval_timeout
        native = None if duration is None else origin + duration
        if native is not None and not origin < native < float("inf"):
            self._block("invalid_approval_interval")
            return
        expires = native
        if self._deadline is not None:
            expires = self._deadline if native is None else min(native, self._deadline)
        identity = uid()
        if self._scope is not None:
            self._authority = {
                "version": 3, "request": identity, "operation": op.operation_id,
                "purpose": purpose, "principal": requirement, "origin": origin,
                "issued_revision": None if self._durable is None else self._durable.revision + 1,
                "domain": None if self._durable is None else self._durable.clock.domain,
                "duration": duration, "native_expiry": native, "entry_expiry": expires,
                "decision_cap": decision.approval_timeout, "rules": list(decision.rule_ids)}
            try:
                content = self._approval_subject(p, requirement)
                binding = digest(content)
            except Exception:
                self._block("unsupported_approval_subject")
                return
            self._check_cancelled()
            if self._late():
                self._block("deadline_exceeded")
                return
        self._request = ApprovalRequest(self._id, identity, op.operation_id, op.node, purpose,
                                        requirement, binding, deepcopy(content), expires)
        if self._scope is not None or self._durable is not None or self._scheduler is not None or (isinstance(p.action, Function) and p.action._configuration is not None) or "capture_id" in content:
            from dataclasses import replace
            from hashlib import sha256
            from ._codec import ordered_bytes
            self._request = replace(self._request, ordered_digest=sha256(ordered_bytes(content)).hexdigest())
        self._state = RunState.WAITING
        self._record("approval.requested", request_id=self._request.request_id,
                     purpose=purpose, required_by=requirement)
        if self._resources:
            self._record("executor.retained_wait", operation_id=None, count=len(self._resources))
        self._checkpoint("prepared")

    async def _send(self, event, *, refusal_reason=None, plan_precommitted=False):
        self._check_cancelled()
        if self._late():
            self._block("deadline_exceeded")
            return
        source = self._node
        if event == "exhausted" and self._request is not None:
            self._record("approval.invalidated", request_id=self._request.request_id,
                         purpose=self._request.purpose, reason="named_budget_exhausted")
            self._request = self._decision = self._wait_expiry = self._authority = None
            self._state = RunState.READY
        evidence = None
        if self._durable is not None:
            if event == "not_entered" and self._local_nonentry():
                if self._time_hold():
                    return
                if self._cases._next:
                    # Commit use and the native event together, after the
                    # final stop check. An earlier stop revokes the choice.
                    self._cases.apply_nonentry()
            self._durable.event, self._durable.refusal = event, refusal_reason
            if self._durable.evidence is not None:
                data = dict(self._durable.evidence)
                data["effect_status"] = EffectStatus(data["effect_status"])
                evidence = TransitionEvidence(**data)
            if not plan_precommitted:
                self._durable.before_callback(self, "event")
        if self._time_hold():
            return
        acknowledged = False
        trace = []
        try:
            context = Context(deepcopy(self._original), deepcopy(self._value), self._ledger.dispatches, evidence,
                              None if self._scheduler is None else self._scheduler.active,
                              next((s.reason for s in reversed(self._settlements)
                                    if s.operation_id == self._activation_id), None))
            self._check_cancelled()
            if self._late():
                self._block("deadline_exceeded")
                return
            if self._durable is not None and self._durable.clock.uncertain(self._deadline):
                self._hold("clock")
                return
            if event == "interrupted" and not any(e.source == source and e.event == event for e in self._definition.edges):
                self._record("chart.event_refused", event=event)
                self._block("no_permitted_transition")
                return
            kwargs = {} if self._scheduler is None and self._family is None else {'rw_edge_trace': trace}
            sent = self._chart.send(event, rw_context=context, **kwargs)
            if inspect.isawaitable(sent):
                await sent
            self._node, = self._chart.configuration_values
            extra = {}
            if self._scheduler is not None:
                if len(trace) != 1:
                    raise DurableRunError('native chart did not acknowledge one exact edge')
                extra = self._scheduler.acknowledge_choice(self, source, event, trace[0])
            elif self._family is not None:
                from ._progression import check_edge
                if len(trace)!=1:
                    raise DurableRunError("unacknowledged managed choice")
                check_edge(self._definition.edges,trace[0],source,event,self._node)
                extra=dict(edge_ordinal=trace[0],value_id=self._committed_value_id)
            self._record("chart.event_processed", event=event, source=source,
                         configuration=list(self._chart.configuration_values), **extra)
            if self._scheduler is not None or self._family is not None:
                # The choice (including same-target edge identity) becomes
                # durable before any dependent settlement, timeout, or next
                # selection. Recovery starts at the chosen configuration.
                self._pending = self._request = self._decision = self._wait_expiry = self._authority = None
                self._activation_id = None
                if self._durable is not None:
                    self._durable.reset_activation(self)
                acknowledged = True
                if self._family is not None:
                    if (event=='succeeded' and getattr(self._definition.actions[source], '_managed', False)
                            and self._family.find('join',self._id,invocation=self._events[-1].operation_id)):
                        self._family.once('land',self._id,invocation=self._events[-1].operation_id,
                            value_id=self._committed_value_id,ordinal=trace[0],target=self._node)
                    self._family.log.note('arrival',self._id,dict(source=source,event=event,ordinal=trace[0],
                        target=self._node,value_id=self._committed_value_id,operation=self._events[-1].operation_id))
            self._check_cancelled()
            if self._late():
                self._block("deadline_exceeded")
        except TransitionNotAllowed:
            self._node, = self._chart.configuration_values
            self._record("chart.event_refused", event=event)
            self._check_cancelled()
            if self._late():
                self._block("deadline_exceeded")
            else:
                outcome = {"failed": Outcome.FAILED, "timed_out": Outcome.TIMED_OUT}.get(event, Outcome.BLOCKED)
                self._finish(outcome, refusal_reason or "no_permitted_transition",
                             self._failure or refusal_reason or f"no permitted transition for {event}")
        except Exception:
            if self._durable is not None and self._durable.sealed:
                raise
            self._node, = self._chart.configuration_values
            if (self._scheduler is not None or self._family is not None) and not acknowledged and (trace or self._node != source):
                # Never publish a target lacking the verified native choice.
                if self._durable is not None:
                    self._durable.sealed = True
                    self._durable.representation.index.seal()
                    raise DurableRunError('unacknowledged chart configuration')
            self._check_cancelled()
            if self._late():
                self._block("deadline_exceeded")
            else:
                self._finish(Outcome.FAILED, "chart_error")
        finally:
            if self._state != RunState.RECONCILING:
                self._pending = self._request = self._decision = self._wait_expiry = self._authority = None
                self._activation_id = None
        if self._durable is not None and self._state == RunState.READY and not acknowledged:
            self._durable.reset_activation(self)

    def _commit_settlement(self, p, status, observed, reconcile, reason):
        if not self._entered:
            return
        settlement = Settlement(operation_id=p.operation.operation_id, status=status,
                                effect_status=observed.status, requires_reconciliation=reconcile, reason=reason)
        self._effect, self._reconcile = observed.status, reconcile
        self._admit_fact("settlement", settlement)
        self._settlements.append(settlement)
        self._record("operation.settled", status=status, effect_status=observed.status.value,
                     requires_reconciliation=reconcile, reason=reason)
        self._entered = False
        self._entry_status = None
        if self._durable is not None and self._durable.semantic is not None:
            self._durable.semantic["effect_complete"] = observed.complete
            if (self._cases is not None and status == "interrupted" and not reconcile
                    and self._durable.semantic.get("interrupted")):
                # Freeze the chart's evidence with the interrupted settlement.
                # A takeover before integration must see precisely the same
                # guard input as uninterrupted continuation.
                self._durable.evidence = dict(
                    operation_id=p.operation.operation_id, status=status, node=p.operation.node,
                    effect_status=observed.status.value, effect_complete=observed.complete,
                    result_origin="recovered" if self._durable.semantic["value"] is not None else "none",
                    origin="reconciliation", evidence_revision=self._durable.revision + 1,
                    session_available=False if p.operation.session is not None else None)
        self._checkpoint("settled")

    def _emergency_settle(self, status, reason):
        # Do not call an assessor (it may have caused the abnormal exit).
        if self._entered and self._pending is not None:
            actual = self._entry_status or status
            if self._durable is not None and self._durable.observed is not None:
                semantic = self._durable.semantic
                actual = semantic["status"] if semantic else (
                    "returned_unvalidated" if self._durable.observed["status"] == "returned"
                    else self._durable.observed["status"])
            from ._reconcile import project_effect
            observation, unresolved = (project_effect(self) if self._durable is not None else (None, True))
            self._commit_settlement(self._pending, actual,
                                    observation or EffectObservation(EffectStatus.UNKNOWN), unresolved, reason)
        elif self._durable is not None:
            from ._reconcile import project_effect
            observation, unresolved = project_effect(self)
            if observation is not None:
                self._effect, self._reconcile = observation.status, unresolved

    def _settle(self, p, status, output=None, reason=None):
        self._entry_status = status
        contract = p.contract
        observed = EffectObservation(EffectStatus.UNKNOWN)
        assessment_failed = False
        if contract.assess is not None:
            try:
                candidate = contract.assess(Assessment(deepcopy(p.operation), status, deepcopy(output)))
                if not isinstance(candidate, EffectObservation):
                    raise ValueError("invalid assessment")
                observed = candidate
            except Exception:
                assessment_failed = True
                self._record("effect.assessment_failed")
                if reason is None:
                    reason = "effect_assessment_error"
        if status == "succeeded":
            reconcile = assessment_failed or (contract.mode == "material" and not observed.complete)
        else:
            safe = (observed.status == EffectStatus.CONFIRMED_ABSENT or
                    (contract.failure_safe and not assessment_failed and observed.status != EffectStatus.CONFIRMED_PRESENT) or
                    (self._scope is None and self._policy is None and contract.mode == "unspecified" and contract.assess is None))
            reconcile = not safe
        if self._scope is not None and status != "succeeded" and self._scope.failure == "hold":
            # A declared pure/absent failure can be explicitly routed by the owner.
            # Keep assessment truth independent of progression preference.
            reconcile = True
        self._commit_settlement(p, status, observed, reconcile, reason)

    def _local_nonentry(self):
        d = self._durable
        return (self._cases is not None and d.phase == "known_nonentry"
                and (d.observed or {}).get("reason") == _LOCAL_EXPIRY)

    async def _nonentry(self, local):
        # Only an acknowledged, local proof may cross this boundary on
        # takeover. Earlier generic refusals carry no such authority.
        if not local:
            self._block("authority_lost_after_intent")
            return
        self._check_cancelled()
        if self._time_hold():
            return
        if self._late():
            self._block("deadline_exceeded")
            return
        disposition = self._scope.failure
        if disposition == "end" or (disposition == "hold" and self._cases is None):
            self._block(_LOCAL_EXPIRY)
            return
        if self._resources:
            await self._drain(all_resources=True)
        if (self._resources or self._cleanup_status == CleanupStatus.UNCONFIRMED
                or self._durable is not None and self._durable.unresolved_resources()):
            if self._cases is not None:
                self._hold("resource_release", _LOCAL_EXPIRY)
            else:
                self._block("cleanup_unconfirmed")
            return
        if disposition == "hold":
            self._hold(_LOCAL_EXPIRY)
        elif not self._nonentry_edge():
            self._block(_LOCAL_EXPIRY)
        else:
            await self._send("not_entered", refusal_reason=_LOCAL_EXPIRY)

    def _nonentry_edge(self):
        return any(e.source == self._node and e.event == "not_entered" for e in self._definition.edges)

    async def _dispatch(self,p):
        if self._family is None or getattr(p.action,"_managed",False):
            return await self._dispatch_admitted(p)
        async with self._family.slot(self):
            if not self._family.check(self):
                self._block("ancestor_authority_lost")
                return
            decision=self._authorize(p)
            if decision is None:
                return
            if (decision.approval_required!=p.requirement or
                    (p.requirement is not None and self._consent_limit(p, decision) < p.approval_timeout)):
                self._block("approval_requirement_changed")
                return
            expiry = self._dispatch_consent_deadline
            if self._time_hold(expiry):
                return
            if expiry is not None and self._clock() >= expiry:
                self._block("approval_expired")
                return
            return await self._dispatch_admitted(p)

    async def _dispatch_admitted(self, p):
        self._check_cancelled()
        op = p.operation
        timeout = min(op.timeout, self._remaining())
        if timeout <= 0:
            self._block("deadline_exceeded")
            return
        if not self._session_viable(op):
            return
        if self._scope is not None:
            origin = self._clock()
            expires = origin + op.timeout
            if not math.isfinite(expires) or expires <= origin:
                self._block("unrepresentable_timeout")
                return
            if self._durable is not None:
                if self._time_hold(expires):
                    return
                self._attempt_timer = dict(operation=op.operation_id, origin=origin,
                    expires=expires, domain=list(self._clock.domain),
                    revision=self._durable.revision + 1)
        self._entry_expiry = expires if self._scope is not None else (
            self._clock() + timeout if self._family is not None or op.kind == "agent" else None)
        admission_budget = self._ledger.snapshot() if self._durable is not None else None
        self._ledger.enter(op.charges)
        self._entered = True
        self._entry_status = None
        self._record("operation.dispatched", charges=sorted(op.charges), dispatches=1,
                     executor=op.profile.id if op.profile else op.kind)
        recovered_ack = self._checkpoint("intent")
        if self._scope is not None or self._durable is not None:
            expiry = self._dispatch_consent_deadline
            admission_ok = True
            if recovered_ack and self._policy is not None:
                try:
                    decision = evaluated(self._policy, deepcopy(op), admission_budget)
                    admission_ok = (isinstance(decision, PolicyDecision) and decision.allowed is True
                                    and decision.approval_required == p.requirement
                                    and (p.requirement is None or self._consent_limit(p, decision) >= p.approval_timeout))
                except Exception:
                    admission_ok = False
            local = False
            if self._scope is None:
                # Preserve legacy post-intent authority and refusal semantics.
                refuse = (not admission_ok or self._late() or (expiry is not None and self._clock() >= expiry)
                          or self._clock.uncertain(self._deadline) or self._clock.uncertain(expiry)
                          or self._cancel_requested)
                if not refuse:
                    timeout = min(op.timeout, self._remaining())
            else:
                # One final sample governs permission and remaining time.
                # No second read can turn nonentry into a worker timeout.
                if self._durable is None:
                    lo = hi = self._clock()
                    known = True
                else:
                    self._durable.check()
                    lo, hi = self._clock.interval()
                    known = not self._clock.unknown
                refuse = (not admission_ok or self._cancel_requested or not known
                          or any(bound is not None and hi >= bound for bound in (self._deadline, expiry)))
                timeout = min(timeout, expires - hi)
                if self._deadline is not None:
                    timeout = min(timeout, self._deadline - hi)
                local = not refuse and lo >= expires
            if refuse or timeout <= 0:
                reason = _LOCAL_EXPIRY if local else "authority_lost_after_intent"
                self._entered = False
                self._effect = EffectStatus.NOT_DISPATCHED
                if self._durable is not None:
                    observation = dict(status="known_not_entered", raw=None, origin="local")
                    if local:
                        observation.update(reason=reason, lower=lo, upper=hi)
                    self._durable.observed = observation
                self._record("operation.not_entered", reason=reason)
                self._checkpoint("known_nonentry")
                await self._nonentry(local)
                return
        if self._family is not None and not self._family.enter(self,op):
            self._entered=False
            self._effect=EffectStatus.NOT_DISPATCHED
            if self._durable is not None:
                self._durable.observed=dict(status="known_not_entered",raw=None,origin="local")
            self._record("operation.not_entered",reason="authority_lost_after_intent")
            self._checkpoint("known_nonentry")
            await self._nonentry(False)
            return
        if self._family is not None:
            try:
                remaining = self._admit_entry("worker")
            except EntryClosed as exc:
                await self._refused_entry(exc)
                return
            timeout = min(timeout, remaining)
        await self._execute_admitted(p,timeout)

    def _admit_entry(self, stage):
        """Check the live clock after the last potentially blocking publication."""
        if self._family and not self._family.check(self):
            raise EntryClosed(stage)
        if self._durable is not None:
            self._durable.check()
        if self._cancel_requested:
            raise EntryClosed(stage)
        remaining = float("inf")
        run = self
        while run is not None:
            bounds = [run._deadline]
            if run is self:
                bounds.extend((self._dispatch_consent_deadline, self._entry_expiry))
            if run._durable is not None:
                _, upper = run._clock.interval()
                if run._clock.unknown and any(x is not None for x in bounds):
                    raise EntryClosed(stage)
            else:
                upper = run._clock()
            if run is self:
                instant = upper
            for bound in bounds:
                if bound is not None:
                    remaining = min(remaining, bound - upper)
            if run._parent:
                bound = run._descriptor["expires"]
                parent = run._parent
                now = parent._clock.interval()[1] if parent._durable else parent._clock()
                remaining = min(remaining, bound - now)
            run = run._parent
        if remaining <= 0 or not remaining > 0:
            raise EntryClosed(stage)
        if stage != "worker":
            self._entry_samples.append(dict(stage=stage, upper=instant, deadline=self._deadline,
                          approval=self._dispatch_consent_deadline, attempt=self._entry_expiry))
        return remaining

    async def _refused_entry(self, exc):
        self._entered = False
        self._effect = EffectStatus.NOT_DISPATCHED
        if self._durable is not None:
            self._durable.observed = dict(status="known_not_entered", raw=None, origin="local")
        self._record("operation.not_entered", reason=exc.reason, stage=exc.stage)
        self._checkpoint("known_nonentry")
        self._block(exc.reason)

    async def _execute_admitted(self,p,timeout):
        op=p.operation
        output = None
        reason = None
        # Invocation, durable observation, validation, and representation
        # are distinct boundaries. User exception classes confer no authority.
        try:
            if getattr(p.action,"_managed",False):
                from ._managed import invoke, WAIT
                raw_value=await invoke(self,p,timeout)
                if raw_value is WAIT:
                    return
            elif isinstance(p.action, RetireSession):
                handle = self._sessions.get(p.action.key)
                if handle not in self._resources or handle.incarnation_id != op.resource:
                    self._entry_failure = EntryClosed("retire", "session_unavailable")
                    raise self._entry_failure
                await self._retire_peer(handle, op.operation_id, "conditional")
                raw_value = p.value
            elif op.kind == "agent":
                raw_value, receipt = await self._agent_turn(op, timeout)
                self._admit_fact("receipt", receipt)
                self._receipts.append(receipt)
            else:
                raw_value = await p.action.invoke_prepared(p.value, timeout)
        except EntryClosed as exc:
            if exc is getattr(self, "_entry_failure", None):
                await self._refused_entry(exc)
                return
            status, reason, self._failure = "failed", "action_error", "EntryClosed"
        except OperationTimeout:
            status, reason, self._failure = "timed_out", "action_timeout", "action timed out"
        except NegotiatedFeatureMissing:
            status, reason, self._failure = "failed", "negotiated_feature_missing", "required ACP feature not negotiated"
        except InvalidResult:
            status, reason, self._failure = "invalid_result", "invalid_result", "executor reported invalid result"
        except Exception as exc:
            if self._family is not None and isinstance(exc,DurableRunError):
                raise
            # ACP lifecycle recording may itself fail inside the adapter.
            # Preserve a genuine coordinator seal, not a user-raised namesake.
            if self._durable is not None and self._durable.sealed:
                raise
            status, reason = "failed", "action_error"
            if op.kind == "agent" and op.profile.communication is not None:
                reason = self._peer_reason or "transport_error"
            self._failure = type(exc).__name__
        else:
            if self._durable is not None:
                self._durable.observe(self, raw_value, agent=op.kind == "agent")
            try:
                if (op.kind == "agent" and op.profile.communication is not None
                        and p.action.output_type not in (str, None)):
                    from .communication import strict_json
                    strict_json(raw_value)
                output = p.action.validate_output(raw_value)
                output = deepcopy(output)
            except Exception:
                output = None
                status, reason = "invalid_result", "invalid_result"
                self._failure = ("ACP agent output did not satisfy the JSON result contract"
                                 if op.kind == "agent" else "function output did not satisfy the result contract")
            else:
                status, self._failure = "succeeded", None
        if self._durable is not None:
            try:
                output = self._durable.semantic_result(self, status, output, reason)
            except CodecError:
                await self._drain(all_resources=True)
                self._hold("result_encoding", "assessment", *(["resource_release"] if self._cleanup_status == CleanupStatus.UNCONFIRMED else []))
                return
        self._settle(p, status, output, reason)
        await self._integrate(p, status, output, reason)

    def _assign_unmapped(self, p, output, raw):
        self._value, self._committed_value_id = output, raw.value_id
        self._value_slot = ["output", p.operation.node]
        if self._durable is not None:
            self._durable.value = self._durable.semantic["value"]
            self._checkpoint("settled")

    def _complete_earned_unmapped(self):
        d, p = self._durable, self._pending
        if (d is None or p is None or d.phase != "settled" or d.semantic is None
                or d.semantic["status"] != "succeeded" or d.semantic["value"] is None
                or d.semantic.get("interrupted") or d.unresolved_resources()
                or self._cleanup_status == CleanupStatus.UNCONFIRMED or self._resources
                or self._definition.metadata[p.operation.node].output_map is not None):
            return
        output = _unpack(self._definition, d.semantic["value"])
        if not d.semantic.get("raw_id"):
            raw = self._record_value(p.operation.operation_id,
                "recovered_result" if d.semantic.get("result_origin") == "recovered" else p.operation.kind,
                output, (p.prior_id,))
            d.semantic["raw_id"] = raw.value_id
            d.record_occurrence(raw.value_id, d.semantic["value"], raw=True)
        else:
            raw = d.value_record(d.semantic["raw_id"])
        if self._committed_value_id != raw.value_id:
            self._assign_unmapped(p, output, raw)

    async def _integrate(self, p, status, output, reason, *, interrupted=False):
        op = p.operation
        mapper = self._definition.metadata[op.node].output_map
        raw = None
        if status == "succeeded":
            if self._durable is not None and self._durable.semantic.get("raw_id"):
                raw = self._durable.value_record(self._durable.semantic["raw_id"])
            else:
                raw = self._record_value(op.operation_id, "recovered_result" if interrupted or (self._durable is not None and self._durable.semantic.get("result_origin") == "recovered") else op.kind, output, (p.prior_id,))
                if self._durable is not None:
                    self._durable.semantic["raw_id"] = raw.value_id
                    self._durable.record_occurrence(raw.value_id, self._durable.semantic["value"], raw=True)
                    self._checkpoint("settled")
        if isinstance(p.action, Agent) and p.action.last_use:
            session = op.session
            handle = self._sessions.get((session.binding, session.key))
            if handle in self._resources:
                await self._retire_peer(handle, op.operation_id, "last_use")
        # Fresh and retired resources are drained before automatic progression.
        cleanup_ok = await self._drain()
        self._check_cancelled()
        if not cleanup_ok:
            if self._durable is not None and self._durable.runtime.unresolved_effects == "hold":
                self._hold("resource_release", *( ["effect"] if self._reconcile else []))
                return
            if status == "succeeded":
                if self._reconcile:
                    self._finish(Outcome.BLOCKED, self._settlements[-1].reason or "effect_unconfirmed",
                                 self._failure)
                else:
                    self._block("cleanup_unconfirmed")
            else:
                primary = {"failed": Outcome.FAILED, "invalid_result": Outcome.FAILED,
                           "timed_out": Outcome.TIMED_OUT}[status]
                self._finish(Outcome.BLOCKED if reason == "negotiated_feature_missing" else primary,
                             reason, self._failure)
            return
        if status == "succeeded":
            if mapper is None:
                self._assign_unmapped(p, output, raw)
            else:
                self._check_cancelled()
                if not self._late() and not self._reconcile:
                    if self._time_hold():
                        return
                    if self._durable is not None:
                        self._durable.before_callback(self, "mapping")
                    try:
                        mapped = _mapped(mapper, p.prior, output)
                        mapped_type = self._definition.metadata[op.node].mapped_type
                        if mapped_type is None:
                            mapped_type = self._definition.state_type
                        if mapped_type is not None:
                            mapped = validate_value(mapped_type, mapped)
                        deepcopy(mapped)
                    except Exception:
                        self._check_cancelled()
                        self._record("operation.output_mapping_failed", reason="output_mapping_error")
                        if self._scope is not None and not self._late():
                            if self._scope.mapping_failure == "hold" and self._cases is not None:
                                self._hold("mapping")
                                return
                            if self._scope.mapping_failure == "route" and p.contract.mode == "result_only":
                                await self._send("failed", refusal_reason="output_mapping_error")
                                return
                        self._finish(Outcome.BLOCKED if self._late() else Outcome.FAILED,
                                     "deadline_exceeded" if self._late() else "output_mapping_error")
                        return
                    packed = None
                    if self._durable is not None:
                        try:
                            packed, mapped = _pack(self._definition, ["mapped", op.node], mapped)
                        except CodecError:
                            self._hold("mapped_encoding")
                            return
                    value, event = self._stage_value(op.operation_id, "output_map", mapped,
                                                     (p.prior_id, raw.value_id))
                    self._check_cancelled()
                    if self._late():
                        self._record("operation.output_mapping_discarded", reason="deadline_exceeded")
                        self._block("deadline_exceeded")
                        return
                    if self._time_hold():
                        return
                    self._value, self._committed_value_id = mapped, value.value_id
                    self._value_slot = ["mapped", op.node]
                    self._admit_fact("value", value)
                    self._admit_fact("event", event)
                    self._values.append(value)
                    self._events.append(event)
                    if self._durable is not None:
                        self._durable.value = packed
                        self._durable.record_occurrence(value.value_id, packed)
        self._check_cancelled()
        outcome = {"failed": Outcome.FAILED, "invalid_result": Outcome.FAILED,
                   "timed_out": Outcome.TIMED_OUT}.get(status, Outcome.BLOCKED)
        # A mapped successor and pending event must be committed together.
        if not (status == "succeeded" and mapper is not None and not self._reconcile) and self._time_hold():
            return
        if self._late():
            self._finish(outcome, "deadline_exceeded")
        elif reason == "negotiated_feature_missing":
            self._finish(Outcome.BLOCKED, reason)
        elif self._scope is not None and status != "succeeded" and self._scope.failure == "end" and not interrupted:
            self._finish(outcome, reason or status, self._failure)
        elif self._reconcile:
            if self._durable is not None and (self._cases is not None or self._durable.runtime.unresolved_effects == "hold"):
                await self._drain(all_resources=True)
                self._hold("effect", *(["resource_release"] if self._cleanup_status == CleanupStatus.UNCONFIRMED else []))
            else:
                self._finish(outcome, reason or self._settlements[-1].reason or "effect_unconfirmed", self._failure)
        else:
            await self._send("interrupted" if interrupted else "failed" if status == "invalid_result" else status,
                             refusal_reason=reason if status == "invalid_result" else None)

    @staticmethod
    def _recovery_effect_eligible(p, status, observed):
        if status == "succeeded":
            return observed.complete if p.contract.mode == "material" else (observed.complete or observed.status == EffectStatus.CONFIRMED_ABSENT)
        return observed.status == EffectStatus.CONFIRMED_ABSENT

    async def _recover_activation(self):
        """Service an explicitly authorized recovery without another entry."""
        d, p = self._durable, self._pending
        if d.holds or p is None or (d.unresolved_resources() and not self._resources):
            self._hold("resource_release" if d.unresolved_resources() else "recovery_unavailable")
            return
        phase = d.phase
        used_effect = phase in {"intent", "observed", "validated"} or self._reconcile
        effective = d.effective or {}
        supplied = effective.get("effect")
        observation = None if supplied is None else EffectObservation(EffectStatus(supplied["status"]), supplied["complete"])
        recovered = effective.get("result")
        if recovered is not None and (d.semantic is None or d.semantic["value"] is None):
            from ._codec import ordered_bytes
            try:
                value = _unpack(self._definition, recovered)
                validated = validate_value(getattr(p.action, "output_type", None), value)
                packed, _ = _pack(self._definition, ["output", p.operation.node], validated)
                if ordered_bytes(packed) != ordered_bytes(recovered):
                    raise ValueError("recovered result changed during validation")
            except Exception:
                self._hold("recovered_result_invalid")
                return
        interrupted = d.observed is None or bool(d.semantic and d.semantic.get("interrupted"))
        if phase in {"intent", "observed", "validated"}:
            if observation is None:
                self._hold("assessment")
                return
            if phase == "intent":
                interrupted = True
                d.semantic = {"status": "succeeded" if recovered is not None else "interrupted",
                              "reason": "interrupted", "value": recovered, "interrupted": True}
                if recovered is not None:
                    d.select_recovered_result()
            elif d.semantic is None:
                raw = d.observed["raw"]
                if raw is None and recovered is None:
                    self._hold("result_encoding")
                    return
                if raw is None and recovered is not None:
                    d.semantic = {"status": "succeeded", "reason": None, "value": recovered,
                                  "result_origin": "recovered"}
                    d.select_recovered_result()
                else:
                    d.before_callback(self, "observed")
                    try:
                        if "raw_text" in raw:
                            if (p.operation.profile.communication is not None
                                    and p.action.output_type not in (str,None)):
                                from .communication import strict_json
                                try:
                                    strict_json(raw["raw_text"])
                                except ValueError as exc:
                                    raise InvalidResult("invalid JSON contract") from exc
                            result = p.action.validate_output(raw["raw_text"])
                        else:
                            result = p.action.validate_output(raw["json"] if "json" in raw else _unpack(self._definition, raw["typed"]))
                    except InvalidResult:
                        if recovered is not None:
                            self._hold("evidence_conflict")
                            return
                        d.semantic = {"status": "invalid_result", "reason": "invalid_result", "value": None}
                    else:
                        try:
                            packed, _ = _pack(self._definition, ["output", p.operation.node], result)
                        except CodecError:
                            d.semantic = {"status": "succeeded", "reason": None, "value": None,
                                          "unencodable": True, "type": f"{type(result).__module__}.{type(result).__qualname__}"}
                            self._checkpoint("validated")
                            self._hold("result_encoding")
                            return
                        if recovered is not None:
                            from ._codec import ordered_bytes
                            if ordered_bytes(recovered) != ordered_bytes(packed):
                                self._hold("evidence_conflict")
                                return
                        d.semantic = {"status": "succeeded", "reason": None, "value": packed}
            elif d.semantic["status"] == "succeeded" and d.semantic["value"] is None:
                if recovered is None:
                    self._hold("result_encoding")
                    return
                d.semantic["value"], d.semantic["result_origin"] = recovered, "recovered"
                d.select_recovered_result()
            d.semantic["interrupted"] = interrupted
            d.semantic["effect_complete"] = observation.complete
            if not interrupted and not self._recovery_effect_eligible(p, d.semantic["status"], observation):
                self._commit_settlement(p, d.semantic["status"], observation, True, d.semantic["reason"])
                self._hold("effect")
                return
            self._commit_settlement(p, "interrupted" if interrupted else d.semantic["status"], observation, False, d.semantic["reason"])
        elif observation is not None and effective.get("effect_refs"):
            # Supplementary evidence updates effective eligibility only.
            if not interrupted and d.semantic is not None and not self._recovery_effect_eligible(p, d.semantic["status"], observation):
                self._hold("effect")
                return
            self._effect, self._reconcile = observation.status, False
        if interrupted and recovered is not None and d.semantic is not None and d.semantic["value"] is None:
            d.semantic.update(status="succeeded", value=recovered, result_origin="recovered")
            d.select_recovered_result()
        if d.semantic is None:
            self._hold("outcome")
            return
        if interrupted or (used_effect and effective.get("effect_refs")) or d.evidence is not None or d.semantic.get("result_origin") == "recovered":
            evidence = {"operation_id": p.operation.operation_id, "status": "interrupted" if interrupted else d.semantic["status"],
                          "node": p.operation.node, "effect_status": self._effect.value,
                          "effect_complete": observation.complete if observation is not None else d.semantic.get("effect_complete", False),
                          "result_origin": "recovered" if d.semantic.get("result_origin") == "recovered" or interrupted and d.semantic["value"] is not None else "observed" if d.semantic["value"] is not None else "none",
                          "origin": "reconciliation", "evidence_revision": d.revision,
                          "session_available": False if p.operation.session is not None else None}
            # Until the event is committed, a newly resolved evidence basis may
            # replace its prospective view. Callback-only release keeps it.
            if d.evidence is None or any(d.evidence[k] != v for k, v in evidence.items() if k != "evidence_revision"):
                d.evidence = evidence
        output = None if d.semantic["value"] is None else _unpack(self._definition, d.semantic["value"])
        await self._integrate(p, d.semantic["status"], output, d.semantic["reason"], interrupted=interrupted)

    def _approval_disposition(self):
        if self._time_hold(self._request.expires_at if self._request is not None and not self._recorded_refusal() else None):
            return None
        cause = self._expiry_cause()
        if cause == "deadline_exceeded":
            self._block(cause)
            return None
        if cause == "approval_expired":
            return "expired"
        if self._decision is None:
            self._state = RunState.WAITING
            self._checkpoint("prepared")
            return None
        return "approved" if self._decision.approved else "rejected"

    def _withdraw_pending(self):
        req = self._request
        if (self._scope is None or self._entered or self._recorded_refusal()
                or req is None or self._pending is None or self._durable is None
                or self._durable.phase != "prepared" or self._terminal_intent or self._cancel_requested):
            raise ValueError("no withdrawable pending request")
        self._record("approval.invalidated", request_id=req.request_id,
                     purpose=req.purpose, reason="withdrawn")
        self._request = self._decision = self._wait_expiry = self._authority = None
        self._pending.approval_timeout = self._pending.requirement = None
        self._durable.holds.discard("decision")
        if not self._durable.clock.uncertain(self._deadline):
            self._durable.holds.discard("clock")
        self._state = RunState.RECONCILING if self._durable.holds else RunState.READY

    def _consume_approval(self, disposition):
        self._dispatch_consent_deadline = self._request.expires_at if self._request.purpose == "operational" and disposition == "approved" else None
        source = {} if self._decision is None else {"source": self._decision.source}
        self._record("approval.consumed", request_id=self._request.request_id,
                     disposition=disposition, **source)
        self._request = self._decision = self._wait_expiry = self._authority = None
        self._state = RunState.READY

    async def _drive(self, max_activations=None):
        serviced = 0
        if self._chart is None:
            self._chart = compile_chart(self._definition, restored=self._node if self._durable else None,
                                        **({"acknowledge":True} if self._family is not None else {}))
        while self._state not in {RunState.CLOSING, RunState.ENDED, RunState.RECONCILING}:
            self._node, = self._chart.configuration_values
            self._check_cancelled()
            if self._durable is not None and self._durable.terminate_requested:
                if self._terminal_intent is not None:
                    self._publish_terminal()
                    break
                self._emergency_settle("interrupted", "recovery_terminated")
                self._finish(Outcome.BLOCKED, "recovery_terminated")
                break
            if self._time_hold(self._request.expires_at if self._request is not None and not self._recorded_refusal() else None):
                break
            if self._expiry_cause() == "deadline_exceeded":
                if self._entered:
                    self._emergency_settle("interrupted", "deadline_exceeded")
                self._block("deadline_exceeded")
                break
            if self._request is None and not await self._drain():
                if self._durable is not None and self._durable.phase in {"intent", "observed", "validated", "settled", "mapping", "event"}:
                    self._hold("resource_release")
                else:
                    self._block("cleanup_unconfirmed")
                break
            self._check_cancelled()
            if self._expiry_cause() == "deadline_exceeded":
                self._block("deadline_exceeded")
                break
            if self._node in self._definition.terminals:
                if self._cases is not None and await self._cases.actuate():
                    continue
                outcome = self._definition.terminals[self._node]
                if outcome == Outcome.COMPLETED and self._scheduler is not None and (
                        self._scheduler.active is not None or not self._scheduler.state.completed
                        or not self._scheduler.state.required_satisfied):
                    self._block("plan_not_complete")
                    break
                if self._durable is not None and outcome == Outcome.COMPLETED and self._definition.output_type is not None:
                    self._durable.before_callback(self, "terminal_validation")
                try:
                    output = validate_value(self._definition.output_type, self._value) if outcome == Outcome.COMPLETED else None
                    self._check_cancelled()
                    if outcome == Outcome.COMPLETED and self._time_hold():
                        break
                    if self._late():
                        self._block("deadline_exceeded")
                    else:
                        self._finish(outcome, detail=self._failure, output=output)
                except Exception:
                    if self._durable is not None and self._durable.sealed:
                        raise
                    self._finish(Outcome.FAILED, "deadline_exceeded" if self._late() else "invalid_final_output")
                break
            if self._late():
                self._block("deadline_exceeded")
                break
            if self._scheduler is not None and self._scheduler.origin is not None and self._node == self._scheduler.node:
                if self._cases is not None and await self._cases.actuate():
                    continue
                if not self._scheduler.service_origin(self):
                    break
                # Direct disposition/return is not a new charged visit.
                continue
            if self._scheduler is not None and self._node == self._scheduler.node and self._scheduler.before_visit(self):
                return
            if max_activations is not None and serviced >= max_activations:
                return
            serviced += 1
            if self._cases is not None and await self._cases.actuate():
                continue
            if (self._family is not None and self._entered and self._pending is not None
                    and getattr(self._pending.action,"_managed",False)
                    and (self._durable is None or self._durable.phase=="intent")):
                self._barrier=None
                await self._execute_admitted(self._pending,min(self._remaining(),self._pending.operation.timeout))
                if self._barrier:
                    return
                continue
            if self._confirmed_retirement():
                if self._barrier == "active":
                    self._barrier = None
                p = self._pending
                self._durable.observe(self, p.value)
                output = self._durable.semantic_result(self, "succeeded", p.value, None)
                self._settle(p, "succeeded", output, None)
                await self._integrate(p, "succeeded", output, None)
                continue
            if self._durable is not None and self._durable.continue_requested:
                if self._durable.phase in {"intent", "observed", "validated", "settled", "mapping"}:
                    await self._recover_activation()
                    continue
            if self._durable is not None and self._durable.phase == "known_nonentry":
                await self._nonentry(self._local_nonentry())
                continue
            if self._durable is not None and self._durable.phase in {"settled", "mapping", "event"}:
                if self._durable.phase == "event":
                    await self._send(self._durable.event, refusal_reason=self._durable.refusal)
                else:
                    semantic = self._durable.semantic
                    output = None if semantic["value"] is None else _unpack(self._definition, semantic["value"])
                    await self._integrate(self._pending, semantic["status"], output, semantic["reason"],
                                          interrupted=semantic.get("interrupted", False))
                continue
            if self._scheduler is not None and isinstance(self._definition.actions.get(self._node), Return):
                if not await self._scheduler.visit_return(self):
                    break
                continue
            if self._scheduler is not None and self._node == self._scheduler.node:
                if not await self._scheduler.visit(self):
                    return
                continue
            if self._pending is None:
                if (self._activation_id is None and self._family is not None
                        and self._id in self._family.regions):
                    # The preceding cleanup may have suspended. A scoped request
                    # is still timely until the actual turn admission below.
                    from ._managed import pending_cut
                    if pending_cut(self):
                        return
                if self._activation_id is None and self._ledger.turns >= self._turn_limit():
                    self._block("turn_budget_exhausted", "step budget exhausted" if self._ledger.available(()) == "dispatch_budget_exhausted" else None)
                    break
                if self._activation_id is None:
                    op_id = self._activation_id = uid()
                    self._ledger.turns += 1
                    self._record("turn.admitted", operation_id=op_id, node=self._node, turns=1)
                    if self._scheduler is not None:
                        self._scheduler.worker_admitted(op_id)
                    self._checkpoint("admitted")
                else:
                    op_id = self._activation_id
                    if self._durable is not None:
                        self._durable.before_callback(self, "admitted")
                from .nodes.route import Route
                route=self._definition.actions[self._node]
                if type(route) is Route:
                    from ._managed import visit_route
                    await visit_route(self,route,op_id)
                    continue
                try:
                    self._pending = self._prepare(op_id)
                except _InputMappingError:
                    self._check_cancelled()
                    self._block("deadline_exceeded" if self._late() else "input_mapping_error")
                    break
                except _ActionPreparationError as exc:
                    self._record("operation.preparation_failed", reason="preparation_error", status=exc.status)
                    self._check_cancelled()
                    if self._late():
                        self._block("deadline_exceeded")
                        break
                    if self._cases is not None and self._scope.preparation_failure == "hold":
                        self._hold("preparation")
                        break
                    if (self._scope.preparation_failure == "route" if self._scope is not None else self._policy is None):
                        self._failure = "action preparation failed"
                        await self._send(exc.status, refusal_reason="preparation_error")
                        continue
                    self._block("preparation_error")
                    break
                except Exception:
                    if self._durable is not None and self._durable.sealed:
                        raise
                    self._check_cancelled()
                    self._block("deadline_exceeded" if self._late() else "preparation_error")
                    break
                self._record("operation.prepared", node=self._node, kind_name=self._pending.operation.kind)
                if self._durable is not None:
                    try:
                        self._durable.capture_prepared(self)
                    except CodecError:
                        self._block("durable_preparation_encoding")
                        break
            p = self._pending
            self._check_cancelled()
            if self._time_hold(self._request.expires_at if self._request is not None and not self._recorded_refusal() else None):
                break
            if self._late():
                self._block("deadline_exceeded")
                break
            decision = self._authorize(p, check_session=self._request is None)
            self._check_cancelled()
            if decision is None:
                break
            if self._late():
                self._block("deadline_exceeded")
                break
            gate = p.operation.kind == "gate"
            needed = p.action.label if gate else decision.approval_required
            if not gate:
                exhausted = self._exhausted(p.operation.charges)
                if exhausted:
                    self._record("budget.exhausted", reason=exhausted)
                    if exhausted == "named_budget_exhausted":
                        if not await self._drain():
                            self._block("cleanup_unconfirmed")
                            break
                        await self._send("exhausted", refusal_reason="named_budget_exhausted")
                        continue
                    self._block(exhausted, "step budget exhausted")
                    break
            if self._request is not None:
                if needed != p.requirement or (not gate and self._consent_limit(p, decision) < p.approval_timeout):
                    self._block("approval_requirement_changed")
                    break
                disposition = self._approval_disposition()
                if disposition is None:
                    break
                if not gate and disposition != "approved":
                    # Refusal needs no viable transport. Seal it before cleanup.
                    self._consume_approval(disposition)
                    self._block("approval_" + disposition)
                    break
                if not self._session_viable(p.operation):
                    break
                before = len(self._resources)
                cleanup_ok = await self._drain()
                self._check_cancelled()
                if self._late():
                    self._block("deadline_exceeded")
                    break
                if len(self._resources) != before:
                    # A real asynchronous drain can outlive a policy predicate's
                    # prior observation. Recheck admission, not the prepared packet.
                    decision = self._authorize(p, check_session=False)
                    self._check_cancelled()
                    if decision is None:
                        break
                    if self._late():
                        self._block("deadline_exceeded")
                        break
                    if ((p.action.label if gate else decision.approval_required) != p.requirement
                            or (not gate and self._consent_limit(p, decision) < p.approval_timeout)):
                        self._block("approval_requirement_changed")
                        break
                    if not gate and (exhausted := self._exhausted(p.operation.charges)):
                        self._record("budget.exhausted", reason=exhausted)
                        if exhausted == "named_budget_exhausted" and cleanup_ok:
                            await self._send("exhausted", refusal_reason=exhausted)
                            continue
                        self._block(exhausted if cleanup_ok else "cleanup_unconfirmed")
                        break
                disposition = self._approval_disposition()
                if disposition is None:
                    break
                if not gate and disposition != "approved":
                    self._consume_approval(disposition)
                    self._block("approval_" + disposition)
                    break
                if not self._session_viable(p.operation):
                    break
                if not cleanup_ok:
                    self._block("cleanup_unconfirmed")
                    break
                self._consume_approval(disposition)
                if gate:
                    await self._send(disposition)
                    continue
            elif needed is not None:
                p.requirement = needed
                p.approval_timeout = None if gate else self._consent_limit(p, decision)
                await self._ask(p, needed, decision)
                return
            if gate:
                self._block("missing_gate_approval")
                break
            await self._dispatch(p)
            self._dispatch_consent_deadline = None
            if self._barrier:
                return

    async def advance_batch(self, *, limit, ids=None):
        await self._join_retirement()
        self._durable_check()
        if self._scheduler is None:
            raise ValueError("run has no plan")
        if self._driver is not None:
            raise RuntimeError("run already has an active driver")
        self._check_mutator_loop()
        scheduler = self._scheduler
        batch = scheduler.begin(limit, ids)
        if batch.reason is not None:
            return BatchStatus(self.status, batch.reason, 0, 0, limit, scheduler.public_status(),
                               allowed=batch.allowed, carried_order=batch.carried_order)
        scheduler.batch = batch
        try:
            status = await self._advance()
            reason = (status.state.value if status.state != RunState.READY else batch.reason or "activation_boundary")
            return BatchStatus(status, reason, batch.serviced, batch.selected, limit,
                               scheduler.public_status(), batch.excluded, batch.allowed, batch.carried_order)
        finally:
            scheduler.batch = None

    async def advance(self, *, max_activations=None):
        await self._join_retirement()
        if self._scheduler is None:
            return await self._advance(max_activations=max_activations)
        self._durable_check()
        if self._driver is not None:
            raise RuntimeError("run already has an active driver")
        scheduler = self._scheduler
        limit = self._scope.service_limit if self._scope else None
        batch = scheduler.begin(limit or max(1, scheduler.state.grant + 1), None)
        scheduler.batch = batch
        try:
            return await self._advance(max_activations=max_activations)
        finally:
            scheduler.batch = None

    async def _advance(self, *, max_activations=None):
        self._durable_check()
        if self._driver is not None:
            raise RuntimeError("run already has an active driver")
        if max_activations is not None and (type(max_activations) is not int or max_activations <= 0):
            raise ValueError("max_activations must be a positive integer")
        self._check_mutator_loop()
        if self._durable is not None and self._state not in {RunState.CLOSING, RunState.ENDED}:
            self._bind_loop()
            if self._keyed and not self._owned:
                raise RuntimeError("retained sessions require async with Run ownership")
            if self._cancel_requested:
                self._emergency_settle("cancelled", "cancelled")
                self._finish(Outcome.CANCELLED, "cancelled")
                await self._join_terminal()
                return self.status
            if self._cases is not None and self._cases.before_drive():
                await self._join_terminal()
                return self.status
            # Only bypass the ordinary disposition path when uncertainty of
            # the independent run deadline prevents that path from running.
            # A refused request itself needs no time authority or renewal.
            if (self._recorded_refusal("operational") and not (self._durable.holds - {"clock"})
                    and self._durable.clock.uncertain(self._deadline)):
                self._consume_approval("rejected")
                self._block("approval_rejected")
                await self._join_terminal()
                return self.status
            # This is accounting for an already observed success, not a new
            # activation or authorization to run any callback.
            self._complete_earned_unmapped()
        if self._state == RunState.RECONCILING:
            return self.status
        if self._durable is not None and not self._durable.terminate_requested and self._state not in {RunState.CLOSING, RunState.ENDED} and (
                self._durable.clock.uncertain(self._deadline) or
                (self._request is not None and not self._recorded_refusal() and self._durable.clock.uncertain(self._request.expires_at))):
            self._hold("clock")
            return self.status
        if max_activations is not None:
            if type(max_activations) is not int or max_activations <= 0:
                raise ValueError("max_activations must be a positive integer")
            if self._keyed and self._durable is None and self._clock is not time.monotonic:
                raise DefinitionError("bounded retained execution requires the default monotonic clock")
        if self._state == RunState.ENDED:
            return self.status
        self._bind_loop()
        if self._state == RunState.CLOSING:
            await self._join_terminal()
            return self.status
        if self._keyed and not self._owned:
            raise RuntimeError("retained sessions require async with Run ownership")
        if (self._state == RunState.WAITING and self._request is not None
                and self._decision is None and not self._cancel_requested
                and self._expiry_cause() is None):
            return self.status
        self._disarm_idle()
        self._driver = asyncio.current_task()
        self._driver_done = self._loop.create_future()
        self._cancel_baseline = self._driver.cancelling()
        self._driver_token = object()
        ancestry = _driver_ancestry.set((*_driver_ancestry.get(), self._driver_token))
        primary = None
        try:
            await self._drive(max_activations)
            if (self._durable is not None and self._state == RunState.RECONCILING and self._resources
                    and (not self._retain_across_waits or self._scope is not None)):
                if not await self._drain(all_resources=not self._retain_across_waits, waiting=True):
                    self._hold("resource_release")
        except asyncio.CancelledError as exc:
            self._cancel_requested = True
            self._emergency_settle("cancelled", "cancelled")
            self._finish(Outcome.CANCELLED, "cancelled")
            primary = exc
        except DurableRunError as exc:
            primary = exc
            self._state = RunState.RECONCILING
        except Exception as exc:
            self._emergency_settle("failed", "runtime_error")
            if self._cancel_requested or self._driver.cancelling() > self._cancel_baseline:
                self._finish(Outcome.CANCELLED, "cancelled")
                primary = asyncio.CancelledError()
            else:
                self._finish(Outcome.FAILED, "runtime_error", type(exc).__name__)
        except BaseException as exc:
            self._emergency_settle("failed", "abnormal_exit")
            self._finish(Outcome.FAILED, "abnormal_exit")
            primary = exc
        finally:
            self._driver_token = None
            _driver_ancestry.reset(ancestry)
            self._driver = None
            if self._durable is None or not self._durable.sealed:
                self._start_finalizer()
                self._arm_idle()
            self._driver_done.set_result(None)
        try:
            if self._durable is None or not self._durable.sealed:
                await self._join_terminal()
        except BaseException as exc:
            primary = primary or exc
        if primary is not None:
            raise primary
        return self.status

"""Scoped recovery over the existing exclusive run handle.

The owner of a live handle is the trusted local evidence authority. Actor names
are pinned provenance, never bearer credentials. No external/provider input
should be passed directly to this interface. One delta per affected record
is published with the mutation that actually changes its state.
"""
from __future__ import annotations

import inspect
from copy import deepcopy
from dataclasses import asdict, dataclass
from enum import StrEnum
from uuid import uuid4

from .contracts import EffectObservation, EffectStatus
from .outcomes import Outcome


class RecoveryAction(StrEnum):
    HOLD = "hold"
    CONTINUE_EXACT = "continue_exact"
    REPEAT_PHASE = "repeat_phase"
    ROUTE_OUTCOME = "route_outcome"
    YIELD_CASE = "yield_case"
    WITHDRAW_PENDING = "withdraw_pending"
    TERMINATE = "terminate"


@dataclass(frozen=True, slots=True)
class Choice:
    """Manual act, or 'strategy' to consult the trusted configured chooser."""
    id: str
    run_id: str
    case_id: str
    revision: int
    actor: str
    action: str = "hold"


@dataclass(frozen=True, slots=True)
class CaseEvidence:
    """Late observation of an already carried operation, with no result credit."""
    id: str
    run_id: str
    case_id: str
    operation: str
    revision: int
    actor: str
    effect: EffectObservation
    reference: str


@dataclass(frozen=True, slots=True)
class RecoveryView:
    run_id: str
    case_id: str
    revision: int
    operation: str | None
    order: str | None
    capture: str | None
    phase: str
    reasons: tuple[str, ...]
    allowed: tuple[str, ...]
    remaining: int


def _empty():
    return {"cases": {}, "decisions": {}, "late": {}}


class Cases:
    def __init__(self, run):
        self._run = run
        self._data = _empty()
        self._changes = _empty()
        self._open = {}
        self._carried = {}
        self._operations = {}
        self._late = set()
        self._next = self._current = self._interrupted = None
        self.busy = False

    @property
    def revision(self):
        return self._run._durable.revision

    @property
    def remaining(self):
        return self._run._scope.decision_limit - len(self._data["decisions"])

    def cases(self):
        return tuple(deepcopy(row) for row in self._data["cases"].values())

    def open_cases(self):
        return tuple(deepcopy(row) for row in self._open.values())

    def receipt(self, identity):
        return deepcopy(self._data["decisions"].get(identity) or self._data["late"].get(identity))

    def dump(self):
        return {k: list(rows.values()) for k, rows in self._changes.items()}

    def committed(self):
        self._changes = _empty()

    def _put(self, bucket, row, *, loading=False):
        key = row["id"]
        self._data[bucket][key] = row
        if not loading:
            self._changes[bucket][key] = row
        if bucket == "late":
            self._late.add(row["input"]["case_id"])
        if bucket == "cases":
            if row["status"] in ("open", "carrying", "pending"):
                self._open[key] = row
            else:
                self._open.pop(key, None)
            if row["status"] == "carrying":
                self._carried[key] = row
                self._operations[row["operation"]] = row["order"]
            else:
                self._carried.pop(key, None)
                self._operations.pop(row["operation"], None)
            if row["status"] in ("pending", "open"):
                self._current = row
            elif self._current and self._current["id"] == key:
                self._current = None
            if not loading and self._run._scheduler is not None and row["order"] is not None:
                self._run._scheduler.sync_cases(self._run, row)

    def load(self, state):
        for k, rows in state.items():
            for row in rows:
                self._put(k, row, loading=True)
                if k == "decisions" and row["stage"] == "reserved":
                    self._interrupted = row
                if k == "decisions" and row["stage"] == "authorized":
                    self._next = row
        self.committed()

    def sync(self):
        """Bind new holds and requests to the exact first acknowledged boundary."""
        r = self._run
        d = r._durable
        if self._interrupted:
            self._put("decisions", dict(self._interrupted, stage="held", action="hold",
                                        reason="interrupted", final=self.revision + 1))
            self._interrupted = None
            d.holds.add("decision")
            from .runtime import RunState
            r._state = RunState.RECONCILING
        if d.terminal is not None:
            return
        req = None if r._request is None else r._request.request_id
        old = self._current
        if old and old["status"] == "pending" and req != old["request"]:
            self._put("cases", dict(old, status="resolved"))
            old = None
        if old or self._next or not (req or d.holds):
            return
        order = r._scheduler.active if r._scheduler else None
        self._put("cases", dict(
            id=uuid4().hex, opened=self.revision + 1, phase=d.phase,
            operation=r._activation_id, node=r._node, request=req,
            capture=None if d.capture is None else d.capture["id"],
            task=None if order is None else order.task.id,
            order=None if order is None else order.id,
            reasons=sorted(d.holds), status="pending" if req else "open"))

    def _check(self, request, expected_type):
        r = self._run
        if (type(request) is not expected_type or type(request.revision) is not int
                or expected_type is Choice and type(request.action) not in (str, RecoveryAction)
                or expected_type is CaseEvidence and (type(request.effect) is not EffectObservation
                    or type(request.operation) is not str or type(request.reference) is not str)):
            raise ValueError("invalid recovery submission")
        from ._provenance import evidence_id
        evidence_id(request.id, r._scope.submission_limit)
        if (type(request.actor) is not str or request.actor != r._scope.actor
                or type(request.run_id) is not str or request.run_id != r.run_id
                or type(request.case_id) is not str):
            raise ValueError("wrong recovery authority or scope")
        r._durable_check()
        r._check_mutator_loop()
        if self.busy or r._driver is not None:
            raise RuntimeError("active recovery or driver")
        old = self.receipt(request.id)
        if old is not None:
            if old["input"] != asdict(request):
                raise ValueError("conflicting recovery identity")
            # A duplicate receives the prior *decision*, independent of
            # subsequent consumption. receipt() also reports its current use.
            if old.get("stage") in ("revoked", "applied"):
                old["stage"] = "authorized"
            return old
        if (r._terminal_intent or r._cancel_requested or self._next
                or request.revision != self.revision):
            raise ValueError("stale, stopped or committed recovery")

    def _effect(self):
        return (self._run._durable.effective or {}).get("effect")

    def _pure(self):
        p = self._run._pending
        return (p is not None and p.operation.kind == "function"
                and p.contract.interruption_safe and p.contract.mode == "result_only"
                and not p.operation.effects and p.operation.session is None
                and p.operation.resource is None and self._effect() is None
                and p.contract.assess is None)

    def allowed(self):
        """Passive, provisional capability set. Actual entry always rechecks."""
        r = self._run
        d = r._durable
        row = self._current
        if not row or r._terminal_intent or r._cancel_requested:
            return ()
        actions = ["hold", "terminate"]
        if row["request"] and r._request is not None and not r._recorded_refusal():
            if d.phase == "prepared" and not r._entered:
                actions.append("withdraw_pending")
            return tuple(actions)
        if d.phase == "known_nonentry" and r._local_nonentry():
            from .runtime import _LOCAL_EXPIRY
            facts = d.effective or {}
            if (row["phase"] == d.phase and row["operation"] == r._activation_id
                    and row["capture"] == d.capture["id"] and r._nonentry_edge()
                    and r._scope.failure == "hold" and not (d.holds - {"decision", _LOCAL_EXPIRY})
                    and not (r._resources or d.unresolved_resources() or d.validation_conflict
                             or r._cleanup_status.value == "unconfirmed" or r._entered
                             or r._request or r._decision or d.semantic or facts.get("effect")
                             or facts.get("result"))):
                actions.append("route_outcome")
            return tuple(actions)
        holds = d.holds - {"decision", "effect", "assessment", "outcome", "callback",
                           "preparation", "mapping", "mapped_encoding"}
        if (holds or d.unresolved_resources() or r._resources or r._cleanup_status.value == "unconfirmed"
                or row["operation"] != r._activation_id or r._decision is not None):
            return tuple(actions)
        effect = self._effect()
        if "callback" in d.holds or self._next and self._next["action"] == "repeat_phase":
            if (d.phase in ("admitted", "mapping", "event", "terminal_validation", "adjudication")
                    or d.phase == "observed" and effect and (
                        effect["status"] == "confirmed_absent" or effect["complete"])):
                actions.append("repeat_phase")
            return tuple(actions)
        exact = (d.effective or {}).get("result")
        absent = bool(effect and effect["status"] == "confirmed_absent")
        p = r._pending
        status = (d.semantic or {}).get("status")
        safe = absent or bool(effect and effect["complete"])
        if d.phase == "intent" and exact is None:
            if absent or self._pure():
                actions.append("route_outcome")
        elif (d.phase in ("admitted", "mapping") and d.holds & {"preparation", "mapping", "mapped_encoding"}):
            actions.append("repeat_phase")
            if d.phase == "admitted":
                actions.append("route_outcome")
        elif d.phase in ("intent", "validated", "settled", "observed", "mapping") and p:
            if safe and (status == "succeeded" or exact is not None or d.phase == "observed"):
                if p.contract.mode != 'material' or effect["complete"]:
                    actions.append("continue_exact")
            elif (absent or self._pure()) and status in ("failed", "timed_out", "invalid_result", "interrupted"):
                actions.append("route_outcome")
        if (d.phase in ("intent", "settled", "mapping") and exact is None
                and (status != "succeeded" or "mapping" in d.holds or "mapped_encoding" in d.holds)
                and r._scheduler is not None and r._scheduler.can_yield(r)):
            actions.append("yield_case")
        return tuple(actions)

    def choose(self, request):
        """Reserve a debit before invoking a synchronous strategy, then publish its result."""
        from .runtime import RunState
        old = self._check(request, Choice)
        if old is not None:
            return old
        r = self._run
        d = r._durable
        row = self._current
        if (not row or request.case_id != row["id"] or self.remaining <= 0
                or type(request.action) not in (str, RecoveryAction)
                or request.action not in {*RecoveryAction, "strategy"}):
            raise ValueError("unknown case, action or exhausted decision grant")
        permitted = self.allowed()
        debit = dict(id=request.id, input=asdict(request), stage="reserved",
                     debit=len(self._data["decisions"]) + 1, allowed=list(permitted),
                     strategy=r._scope.chooser_revision if request.action == "strategy" else None,
                     action=None, reason=None, final=None)
        debit["input"]["action"] = str(request.action)
        self._put("decisions", debit)
        d.holds.add("decision")
        r._state = RunState.RECONCILING
        d.save(r)
        action, reason = str(request.action), None
        if action == "strategy":
            facts = RecoveryView(r.run_id, row["id"], request.revision,
                                 row["operation"], row["order"], row["capture"], d.phase,
                                 tuple(sorted(d.holds - {"decision"})), permitted, self.remaining)
            self.busy = True
            try:
                answer = r._scope.recovery_chooser(facts)
                if inspect.iscoroutine(answer):
                    answer.close()
                if type(answer) not in (str, RecoveryAction):
                    action, reason = "hold", "invalid_response"
                else:
                    action = str(answer)
            except Exception:
                action, reason = "hold", "strategy_failed"
            finally:
                self.busy = False
        if action not in permitted:
            action, reason = "hold", "not_permitted"
        if action not in ("hold", "terminate", "withdraw_pending") and (
                d.clock.uncertain(r._deadline) or r._late() or r._cancel_requested):
            action, reason = "hold", "authority_changed"
        result = dict(debit, stage="held" if action == "hold" else "authorized",
                      action=action, reason=reason, final=self.revision + 1)
        self._put("decisions", result)
        if action != "hold":
            self._next = result
            d.holds.discard("decision")
            r._state = RunState.READY
        d.save(r)
        return deepcopy(result)

    def after_derive(self):
        """Called after ordinary cold safety checks, including a first takeover."""
        r = self._run
        d = r._durable
        if (d.phase == "event" and d.event == "yield_case" and r._scheduler is not None
                and r._scheduler.active and self._operations.get(r._activation_id) == r._scheduler.active.id):
            # Event delivery acknowledges handoff only, never effect resolution.
            d.holds.difference_update({"effect", "outcome"})
        if self._next:
            if self._next["action"] not in self.allowed():
                self._consume("revoked")
                d.holds.add("decision")
            else:
                d.holds.clear()
                d.recovery_requested = False

    def _consume(self, stage="applied"):
        item = self._next
        self._next = None
        self._put("decisions", dict(item, stage=stage))

    def apply_nonentry(self):
        d = self._run._durable
        self._consume()
        self._put("cases", dict(self._current, status="routed"))
        d.holds.clear()
        d.recovery_requested = d.continue_requested = False
        d.requested_disposition = None

    def before_drive(self):
        """Only owner stop or pre-intent withdrawal can override uncertain time."""
        if self._next and self._next["action"] == "terminate":
            r = self._run
            # A cut at the emergency settlement still owes the stop. Publish
            # its consumption with terminal intent, never with settlement.
            r._emergency_settle("interrupted", "recovery_terminated")
            self._consume()
            r._finish(Outcome.BLOCKED, "recovery_terminated")
            return True
        if self._next and self._next["action"] == "withdraw_pending":
            r = self._run
            self._consume()
            self._put("cases", dict(self._current, status="resolved"))
            r._withdraw_pending()
            r._checkpoint()
            return True
        return False

    async def actuate(self):
        """Execute only the acknowledged capability through the existing native paths."""
        from .runtime import RunState
        if self._next is None:
            return False
        r = self._run
        d = r._durable
        action = self._next["action"]
        if action not in self.allowed():
            self._consume("revoked")
            r._hold("decision")
            return True
        if d.phase == "known_nonentry" and r._local_nonentry():
            from .runtime import _LOCAL_EXPIRY
            await r._send("not_entered", refusal_reason=_LOCAL_EXPIRY)
            return True
        row = self._current
        if action != "yield_case":
            self._consume()
        d.holds.clear()
        d.recovery_requested = False
        d.continue_requested = False
        d.requested_disposition = None
        r._state = RunState.READY
        if action == "yield_case":
            if r._entered:
                # The case, not an invented absence, owns the uncertainty.
                # Authorize remains owed until settlement is acknowledged.
                d.semantic = dict(status="interrupted", reason="interrupted",
                                  value=None, interrupted=True)
                r._commit_settlement(r._pending, "interrupted", EffectObservation(EffectStatus.UNKNOWN),
                                     True, "interrupted")
            self._consume()
            self._put("cases", dict(row, status="carrying"))
            r._scheduler.start_yield(r)
            await r._send("yield_case")
            return True
        self._put("cases", dict(row, status="routed" if action == "route_outcome" else "resolved"))
        if action == "repeat_phase":
            d.callback_pending = False
            d.callback_released = True
            # Validation interrupted at the observed checkpoint is an
            # integration obligation. Never drop back to executor admission.
            if d.phase == "observed":
                d.continue_requested = True
                await r._recover_activation()
                return True
            d.save(r)
            return False
        if d.phase == "admitted":
            await r._send("failed", refusal_reason="preparation_error")
            return True
        if action == "route_outcome" and self._pure() and not self._effect():
            if r._entered:
                d.semantic = dict(status="interrupted", reason="interrupted",
                                  value=None, interrupted=True)
                r._commit_settlement(r._pending, "interrupted", EffectObservation(EffectStatus.UNKNOWN),
                                     False, "interrupted")
            r._reconcile = False
            await r._send("interrupted" if d.semantic["status"] == "interrupted" else
                          "failed" if d.semantic["status"] == "invalid_result" else d.semantic["status"])
        else:
            d.continue_requested = True
            if action == "route_outcome" and self._effect() and (
                    self._effect()["status"] == "confirmed_absent"):
                r._reconcile = False
            await r._recover_activation()
        return True

    def resolve_yield(self, request):
        old = self._check(request, CaseEvidence)
        if old is not None:
            return old
        r = self._run
        row = self._data["cases"].get(request.case_id)
        earlier = request.case_id in self._late
        if (not row or not (request.case_id in self._carried or earlier)
                or "conflict" in row["reasons"] or r._scheduler is None
                or r._node != r._scheduler.node or r._scheduler.origin or r._scheduler.active or type(request.operation) is not str or request.operation != row["operation"]
                or type(request.effect) is not EffectObservation
                or request.effect.status == EffectStatus.UNKNOWN
                or not earlier and request.effect.status != EffectStatus.CONFIRMED_ABSENT
                or type(request.reference) is not str or not request.reference.strip()
                or len(request.reference) > r._scope.provenance_limit
                or r._activation_id is not None or r._request is not None):
            raise ValueError("late evidence requires exact, quiescent carried absence")
        request.reference.encode()
        body = asdict(request)
        body["effect"]["status"] = request.effect.status.value
        receipt = dict(id=request.id, input=body, revision=self.revision + 1)
        self._put("late", receipt)
        if request.effect.status == EffectStatus.CONFIRMED_PRESENT:
            self._put("cases", dict(row, status="carrying", reasons=sorted(row["reasons"] + ["conflict"])))
        elif not earlier:
            self._put("cases", dict(row, status="resolved"))
        if not self._carried and "open_case" in r._durable.holds:
            r._durable.holds.discard("open_case")
            if self._current and self._current["reasons"] == ["open_case"]:
                self._put("cases", dict(self._current, status="resolved"))
            if not r._durable.holds:
                from .runtime import RunState
                r._state = RunState.READY
        r._checkpoint()
        return deepcopy(receipt)

    def terminal(self, reason):
        """Block or hold a normal completion with unresolved material debt."""
        r = self._run
        if not self._carried:
            return False
        if r._scope.terminal_policy == "hold":
            r._hold("open_case")
        else:
            r._reconcile = True
            output = None
            if (r._scope.terminal_policy == "report" and r._scheduler is not None
                    and r._scheduler.independent_output(r)):
                from .nodes.function import validate_value
                try:
                    output = validate_value(r._definition.output_type, deepcopy(r._value))
                    from ._durable import _pack
                    from ._codec import ordered_bytes
                    slot = ["terminal"] if r._definition.output_type is not None else r._durable.value["slot"]
                    packet, _ = _pack(r._definition, slot, output)
                    if ordered_bytes(packet["envelope"]["payload"]) != ordered_bytes(r._durable.value["envelope"]["payload"]):
                        output = None  # no transformation of the independently earned product
                except Exception:
                    output = None
            r._finish(Outcome.BLOCKED, reason, output=output)
        return True

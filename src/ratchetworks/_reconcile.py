"""Scoped, privileged recovery evidence. This API never drives a workflow.

Trusted local deployment code asserts property-specific facts; a source label
is provenance, not authentication. No resource-release or clock override is
accepted. Model outputs must not be wired directly to this interface.
"""
from dataclasses import dataclass
from hashlib import sha256
from typing import Any

from ._codec import ordered_bytes
from ._durable import _pack, DurableRunError
from ._provenance import text, validate_metadata
from .contracts import EffectObservation, EffectStatus

class _Missing:
    pass

MISSING_RESULT = _Missing()

@dataclass(frozen=True, slots=True)
class Reconciliation:
    submission_id: str
    run_id: str
    operation_id: str | None
    expected_revision: int
    source: str
    observation_ref: str
    observed_at: str
    disposition: str = "hold"
    effect: EffectObservation | None = None
    result: Any = MISSING_RESULT
    capture_id: str | None = None
    supersedes: tuple[str, ...] = ()
    repeat_callback: bool = False
    exact_result: bool = False

@dataclass(frozen=True, slots=True)
class ReconciliationReceipt:
    submission_id: str
    revision: int
    holds: tuple[str, ...]
    eligible: bool

def _body(d, s):
    if type(s) is not Reconciliation or type(s.expected_revision) is not int or s.expected_revision < 0:
        raise ValueError("invalid reconciliation submission")
    if type(s.supersedes) is not tuple:
        raise ValueError("supersession requires distinct evidence identities")
    validate_metadata(s.submission_id, s.source, s.observation_ref, s.observed_at,
                      s.supersedes, d.manifest.get("scope"))
    text(s.run_id, 1024)
    for v in (s.operation_id, s.capture_id):
        if v is not None:
            text(v, 1024)
    if s.disposition not in {"hold", "terminate", "continue"}:
        raise ValueError("invalid disposition")
    if type(s.repeat_callback) is not bool or type(s.exact_result) is not bool:
        raise ValueError("invalid recovery request")
    if s.effect is not None and type(s.effect) is not EffectObservation:
        raise ValueError("invalid effect evidence")
    if len(set(s.supersedes)) != len(s.supersedes):
        raise ValueError("supersession requires distinct evidence identities")
    packed = None
    if s.result is not MISSING_RESULT:
        if not s.exact_result or not s.capture_id:
            raise ValueError("exact result requires capture identity and provenance")
        old = d.representation.submission_record(s.submission_id)
        if old is not None and old["body"]["result"] is not None:
            slot = old["body"]["result"]["slot"]
        else:
            if d.capture is None or d.capture["id"] != s.capture_id:
                raise ValueError("result does not identify captured invocation")
            slot = ["output", d.capture["node"]]
            action = d.definition.actions[slot[1]]
            if d.semantic is not None and d.semantic.get("unencodable"):
                raise ValueError("known validated result is outside the durable representation")
            if d.semantic is None and d.observed is not None and d.observed.get("type"):
                # For an identity validator, the observed raw concrete type
                # constrains the attested output. A declared transformation
                # may have a different validated type; do not guess it.
                from .nodes.agent import Agent
                schema = getattr(action, "output_type", None)
                if schema is None or (isinstance(action, Agent) and schema is str):
                    supplied_type = f"{type(s.result).__module__}.{type(s.result).__qualname__}"
                    if supplied_type != d.observed["type"]:
                        raise ValueError("recovered result contradicts observed concrete type")
                    # Identity validation cannot turn an unrepresentable raw
                    # return into a representable exact output, even when the
                    # outer Python types agree (e.g. dict with tuple vs list).
                    if d.observed["status"] == "returned" and d.observed["raw"] is None:
                        raise ValueError("known observed identity result is outside the durable representation")
        packed, _ = _pack(d.definition, slot, s.result)
    elif s.exact_result:
        raise ValueError("exact_result requires a result")
    return {"id": s.submission_id, "run_id": s.run_id, "operation_id": s.operation_id,
            "expected_revision": s.expected_revision, "source": s.source,
            "observation_ref": s.observation_ref, "observed_at": s.observed_at,
            "disposition": s.disposition, "effect": None if s.effect is None else
            {"status": s.effect.status.value, "complete": s.effect.complete},
            "result": packed, "capture_id": s.capture_id, "supersedes": list(s.supersedes),
            "repeat_callback": s.repeat_callback, "exact_result": s.exact_result}

def _baseline(run):
    d = run._durable
    settled = d.settlement_record(run._activation_id)
    if settled is None:
        return None
    return {"id": f"settlement:{settled.operation_id}", "operation_id": settled.operation_id,
            "effect": {"status": settled.effect_status.value,
                       "complete": bool(d.semantic and d.semantic.get("effect_complete"))},
            "result": None}


def _active(run, prop, provisional=None):
    d = run._durable
    scoped = (d.representation.submission_record(i)["body"] for i in d.representation.submission_ids(run._activation_id))
    rows = [body for body in scoped if body[prop] is not None]
    if provisional is not None and provisional[prop] is not None:
        rows.append(provisional)
    baseline = _baseline(run)
    if baseline is not None and baseline[prop] is not None:
        rows.insert(0, baseline)
    superseded = {i for row in rows for i in row.get("supersedes", ())}
    rows = [row for row in rows if row["id"] not in superseded]
    if prop == "effect":
        rows = [row for row in rows if row[prop]["status"] != "unknown"]
    return rows


def _unanimous(rows, prop):
    if not rows:
        return None, False
    first = rows[0][prop]
    conflict = any(ordered_bytes(row[prop]) != ordered_bytes(first) for row in rows[1:])
    return (None if conflict else first), conflict


def derive(run, *, restoring=False, provisional=None):
    """Compute eligibility from scoped facts, not the owner's disposition.

    Non-derived failure conditions (e.g. a failed mapping encoding) remain
    recorded until explicit resolution. No application callbacks run here.
    """
    d = run._durable
    effects, results = _active(run, "effect", provisional), _active(run, "result", provisional)
    effect, ec = _unanimous(effects, "effect")
    result, rc = _unanimous(results, "result")
    refs = [row["id"] for row in effects if not row["id"].startswith("settlement:")]
    d.effective = {"effect": effect, "result": result, "effect_refs": refs,
                   "result_refs": [row["id"] for row in results]}
    holds = set(d.holds) - {"effect", "assessment", "outcome", "callback", "clock",
                            "resource_release", "event_evidence_changed"}
    if ec or rc or d.validation_conflict:
        holds.add("evidence_conflict")
    else:
        holds.discard("evidence_conflict")
    phase = d.phase
    safe = False
    if effect is not None:
        obs = EffectObservation(EffectStatus(effect["status"]), effect["complete"])
        safe = obs.status == EffectStatus.CONFIRMED_ABSENT or obs.complete
        if safe and d.semantic is not None and not d.semantic.get("interrupted") and run._pending is not None:
            safe = run._recovery_effect_eligible(run._pending, d.semantic["status"], obs)
    if phase == "intent" and not safe and not run._confirmed_retirement():
        # A managed call is resumed through its linked family protocol. It
        # cannot be reassessed as an external leaf or dispatched a second time.
        if not (getattr(d, "family", None) is not None and run._pending is not None
                and getattr(run._pending.action, "_managed", False)
                and d.family.has_entry(run._id, run._activation_id)):
            holds.add("outcome")
    elif phase in {"observed", "validated"} and not safe:
        holds.add("assessment")
    elif (phase in {"settled", "mapping", "event"} and run._reconcile and not safe
          and not (phase == "event" and d.capture is None
                   and run._cases is not None and run._cases._carried)):
        # A scheduler Return has no capture. Carried debt belongs to its
        # originating order and cannot become a hold on another event.
        if run._cases is not None or d.runtime.unresolved_effects == "hold" or d.recovery_requested:
            holds.add("effect")
    if effect is not None and not safe and refs:
        holds.add("effect")
    if phase == "event" and effect is not None and refs:
        frozen = d.evidence or {"effect_status": run._effect.value,
                                "effect_complete": bool(d.semantic and d.semantic.get("effect_complete"))}
        if effect["status"] != frozen["effect_status"] or effect["complete"] != frozen["effect_complete"]:
            holds.add("event_evidence_changed")
    if result is not None:
        holds.discard("result_encoding")
    elif ((phase == "observed" and d.observed is not None
           and d.observed["status"] == "returned" and d.observed["raw"] is None)
          or (phase == "validated" and d.semantic["status"] == "succeeded" and d.semantic["value"] is None)):
        holds.add("result_encoding")
    if restoring and phase in {"admitted", "observed", "mapping", "event", "terminal_validation", "adjudication"}:
        if d.callback_mode(run, phase) == "hold" and not d.callback_released:
            d.callback_pending = True
    if d.callback_pending and not d.callback_released:
        holds.add("callback")
    if (d.unresolved_resources() and not run._resources) or run._cleanup_status.value == "unconfirmed":
        holds.add("resource_release")
    req = run._request
    rejected = run._decision is not None and not run._decision.approved
    if not (rejected and req is not None and req.purpose == "operational"):
        if d.clock.uncertain(run._deadline) or (req is not None and not rejected and d.clock.uncertain(req.expires_at)):
            holds.add("clock")
    d.holds = holds
    d.continue_requested = d.requested_disposition == "continue" and not holds
    d.terminate_requested = d.requested_disposition == "terminate"
    if restoring and run._cases is not None:
        run._cases.after_derive()


def project_effect(run):
    """Terminal projection only; never rewrite a historical settlement."""
    d = run._durable
    rows = _active(run, "effect")
    effect, conflict = _unanimous(rows, "effect")
    if conflict:
        return EffectObservation(EffectStatus.UNKNOWN), True
    if effect is None or not any(not row["id"].startswith("settlement:") for row in rows):
        return None, True
    obs = EffectObservation(EffectStatus(effect["status"]), effect["complete"])
    unresolved = not (obs.status == EffectStatus.CONFIRMED_ABSENT or obs.complete)
    unresolved |= bool(d.holds & {"outcome", "assessment", "result_encoding", "resource_release",
                                  "recovered_result_invalid", "evidence_conflict"})
    return obs, unresolved


def _receipt(row):
    r = row["receipt"]
    return ReconciliationReceipt(row["body"]["id"], r["revision"], tuple(r["holds"]), r["eligible"])

def reconcile(run, submission):
    from .runtime import RunState
    d = run._durable
    if d is None:
        raise ValueError("reconciliation requires durable storage")
    run._durable_check()
    run._check_mutator_loop()
    if run._driver is not None:
        raise RuntimeError("active driver")
    body = _body(d, submission)
    fingerprint = sha256(ordered_bytes(body)).hexdigest()
    old = d.representation.submission_record(submission.submission_id)
    if old is not None:
        if old["digest"] != fingerprint:
            raise ValueError("conflicting submission identity")
        return _receipt(old)
    if run._cases is not None and (submission.disposition != "hold" or submission.repeat_callback
                                   or run._cases._next is not None):
        raise ValueError("submit evidence separately from a paid scoped decision")
    if run._state == RunState.ENDED or run._terminal_intent is not None:
        raise DurableRunError("terminal history is immutable")
    if (submission.run_id != run._id or submission.expected_revision != d.revision
            or submission.operation_id != run._activation_id):
        raise ValueError("stale or mismatched recovery scope")
    if run._state != RunState.RECONCILING and not (run._state == RunState.READY and d.recovery_requested):
        raise ValueError("no recovery disposition pending")
    if body["effect"] is not None or body["result"] is not None:
        if (d.capture is None or (d.observed or {}).get("status") == "known_not_entered"
                or d.phase not in {"intent", "observed", "validated", "settled", "mapping", "event"}
                or not d.representation.has_dispatched(run._activation_id)):
            raise ValueError("no entered operation in scope")
        if body["capture_id"] is not None and body["capture_id"] != d.capture["id"]:
            raise ValueError("capture mismatch")
        if body["result"] is not None and d.semantic is not None:
            if d.semantic["status"] not in {"succeeded", "interrupted"}:
                raise ValueError("cannot replace observed failure with recovered success")
            if d.semantic["value"] is not None and ordered_bytes(body["result"]) != ordered_bytes(d.semantic["value"]):
                raise ValueError("cannot replace established result")
    for i in body["supersedes"]:
        baseline = _baseline(run)
        existing = d.representation.submission_record(i)
        prior = baseline if baseline is not None and baseline["id"] == i else (
            existing["body"] if existing is not None else None)
        if prior is None or prior["operation_id"] != run._activation_id:
            raise ValueError("supersession outside current scope")
        if not any(prior[k] is not None and body[k] is not None for k in ("effect", "result")):
            raise ValueError("supersession lacks replacement evidence")
        if (prior["effect"] is not None and prior["effect"]["status"] != "unknown"
                and body["effect"] is not None and body["effect"]["status"] == "unknown"):
            raise ValueError("unknown is not replacement evidence for a concrete effect")
    if body["repeat_callback"] and ("callback" not in d.holds or d.phase not in {"admitted", "observed", "mapping", "event", "terminal_validation"}):
        raise ValueError("no repeatable held callback")
    # Keep only the affected coordinator fields and this submission private
    # until save acknowledges. A failed handle stays sealed, but its public
    # status must not pretend the proposed disposition was committed.
    fields = ("validation_conflict", "callback_released", "recovery_requested",
              "requested_disposition", "effective", "continue_requested",
              "terminate_requested", "callback_pending")
    before = {k: getattr(d, k) for k in fields}
    old_holds, old_state = set(d.holds), run._state
    old_event_count = len(run._events)
    try:
        if body["result"] is not None and body["supersedes"]:
            d.holds.discard("recovered_result_invalid")
            d.validation_conflict = False
        if body["repeat_callback"]:
            d.callback_released = True
        d.recovery_requested = True
        d.requested_disposition = body["disposition"]
        derive(run, provisional=body)
        run._state = RunState.READY if d.continue_requested or d.terminate_requested else RunState.RECONCILING
        if d.continue_requested and run._request is not None and run._decision is None:
            run._state = RunState.WAITING
        row = {"body": body, "digest": fingerprint, "receipt": {"revision": d.revision + 1,
                    "holds": sorted(d.holds), "eligible": d.continue_requested}}
        d.record_submission(body["id"], row)
        d.submissions[body["id"]] = row
        run._record("recovery.submitted", submission_id=body["id"], disposition=body["disposition"],
                    holds=sorted(d.holds), effect_supplied=body["effect"] is not None,
                    result_supplied=body["result"] is not None)
        d.save(run)
    except BaseException:
        for key, value in before.items():
            setattr(d, key, value)
        d.holds, run._state = old_holds, old_state
        d.submissions.pop(body["id"], None)
        del run._events[old_event_count:]
        d.sealed = True
        d.representation.index.seal()
        raise
    return _receipt(d.representation.submission_record(body["id"]))

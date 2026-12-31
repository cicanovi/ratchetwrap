"""Cold case fold. No coordinator, chooser, chart, policy or application import."""
from __future__ import annotations

from ._codec import ordered_bytes

_ACTIONS = frozenset(("hold", "continue_exact", "repeat_phase", "route_outcome",
                      "yield_case", "withdraw_pending", "terminate"))


def _shape(row, keys):
    if type(row) is not dict or set(row) != set(keys.split()):
        raise ValueError("invalid case ledger shape")


def _same(a, b):
    if ordered_bytes(a) != ordered_bytes(b):
        raise ValueError("case evidence changed")


def _require(value):
    if not value:
        raise ValueError("unearned case transition")


def _id(row, profile, run):
    _require(type(row["id"]) is str and row["id"].strip()
             and not row["id"].startswith(("settlement:", "r4-id:")) and "\0" not in row["id"]
             and len(row["id"]) <= profile["submission_limit"])
    req = row["input"]
    _require(req["run_id"] == run and req["actor"] == profile["actor"] and req["id"] == row["id"]
             and type(req["revision"]) is int and type(req["case_id"]) is str)


def _proposal(case, root, unresolved, *, worker_plan=None):
    """Independently bound the proposed set using only inert observations."""
    actions = ["hold", "terminate"]
    if case["request"]:
        decision = root["decision"]
        if (root["phase"] == "prepared" and root["request"] is not None
                and (decision is None or decision["approved"]) and not root["entered"]):
            actions.append("withdraw_pending")
        return actions
    holds = set(root["holds"]) - {"decision"}
    if root["phase"] == "known_nonentry":
        reason = "attempt_expired_before_entry"
        if ((root["observed"] or {}).get("reason") == reason
                and root["definition"]["scope"]["failure"] == "hold"
                and case["phase"] == root["phase"] and case["operation"] == root["activation_id"]
                and case["capture"] == root["capture"]["id"] and not (holds - {reason})
                and not unresolved and root["cleanup"] != "unconfirmed"
                and any(e[0] == case["node"] and e[2] == "not_entered"
                        for e in root["definition"]["edges"])):
            actions.append("route_outcome")
        return actions
    if (unresolved or root["cleanup"] == "unconfirmed" or root["decision"] is not None
            or case["operation"] != root["activation_id"]
            or holds - {"effect", "assessment", "outcome", "callback", "preparation", "mapping", "mapped_encoding"}):
        return actions
    phase = root["phase"]
    if "callback" in holds:
        effect = (root["effective"] or {}).get("effect") or {}
        if (phase in ("admitted", "mapping", "event", "terminal_validation", "adjudication")
                or phase == "observed" and (effect.get("status") == "confirmed_absent" or effect.get("complete"))):
            actions.append("repeat_phase")
        return actions
    if phase == "admitted" and "preparation" in holds:
        return actions + ["repeat_phase", "route_outcome"]
    node = next((n for n in root["definition"]["nodes"] if n["node"] == case["node"]), None)
    if node is None:
        return actions
    evidence = root["effective"] or {}
    value = evidence.get("result")
    effect = evidence.get("effect") or {}
    absent = effect.get("status") == "confirmed_absent"
    complete = effect.get("complete") is True
    pure = (not effect and node["interruption_safe"] and node["effect"][0] == "result_only"
            and not node["effects"] and not node["resource"] and node["effect"][2] is None)
    status = (root["semantic"] or {}).get("status")
    if phase == "intent" and value is None:
        if absent or pure:
            actions.append("route_outcome")
    elif phase == "mapping" and holds & {"preparation", "mapping", "mapped_encoding"}:
        actions.append("repeat_phase")
    elif phase in ("intent", "observed", "settled", "mapping", "validated") and root["capture"]:
        if (absent or complete) and (status == "succeeded" or value is not None or phase == "observed"):
            if complete or node["effect"][0] != "material":
                actions.append("continue_exact")
        elif (absent or pure) and status in ("timed_out", "failed", "interrupted", "invalid_result"):
            actions.append("route_outcome")
    # The offer is provisional. A refusal or an interrupted chooser can leave
    # this reservation as the only evidence of what the caller could select.
    if (worker_plan is not None and root["definition"]["scope"]["handoff"]
            and phase in ("intent", "settled", "mapping") and value is None
            and (status != "succeeded" or holds & {"mapping", "mapped_encoding"})):
        order = worker_plan.active
        _require(order is not None and case["order"] == order.id and case["task"] == order.task.id
                 and case["node"] == root["node"] and case["capture"] == root["capture"]["id"])
        if worker_plan.isolation.can_carry(worker_plan, order, root["node"]):
            actions.append("yield_case")
    return actions


class CaseIndex:
    """Incrementally checked projection. Discard the entire index on error."""

    def __init__(self):
        self.data = dict(cases=[], decisions=[], late=[])
        self.lookup = dict(cases={}, decisions={}, late={})
        self.offset = dict(cases={}, decisions={}, late={})
        self.active = set()
        self.carry = set()
        self.outstanding = set()
        self.late_cases = set()

    def put(self, bucket, row):
        key = row["id"]
        self.lookup[bucket][key] = row
        sequence = self.data[bucket]
        positions = self.offset[bucket]
        if key not in positions:
            positions[key] = len(sequence)
            sequence.append(row)
        else:
            sequence[positions[key]] = row
        if bucket == "cases":
            (self.active.add if row["status"] in ("pending", "open") else self.active.discard)(key)
            (self.carry.add if row["status"] == "carrying" else self.carry.discard)(key)
        if bucket == "decisions":
            (self.outstanding.add if row["stage"] in ("reserved", "authorized")
             else self.outstanding.discard)(key)
        if bucket == "late":
            self.late_cases.add(row["input"]["case_id"])


def _facts(root, evidence, settlement):
    """Bind decision authority to original observation identities and bytes."""
    source = {}
    if settlement is not None:
        sid = "settlement:" + settlement["operation_id"]
        source[sid] = dict(effect=dict(status=settlement["effect_status"],
                                        complete=bool((root["semantic"] or {}).get("effect_complete"))),
                           result=None, supersedes=[])
    for body in evidence:
        _require(body["operation_id"] == root["activation_id"] and body["disposition"] == "hold"
                 and body["repeat_callback"] is False and body["id"] not in source)
        _require(not body["capture_id"] or body["capture_id"] == (root["capture"] or {}).get("id"))
        _require(set(body["supersedes"]) <= source.keys())
        source[body["id"]] = body
    actual = root["effective"] or {}
    for prop in ("effect", "result"):
        replaced = {i for b in source.values() if b[prop] is not None for i in b["supersedes"]}
        live = {k: b[prop] for k,b in source.items() if k not in replaced and b[prop] is not None
                and not (prop == "effect" and b[prop]["status"] == "unknown")}
        conflict = len({ordered_bytes(x) for x in live.values()}) > 1
        if conflict:
            _require("evidence_conflict" in root["holds"])
        _same(None if conflict else next(iter(live.values()), None), actual.get(prop))
        _same([k for k in live if not k.startswith("settlement:")], actual.get(prop+"_refs", []))


def _interruption(previous, root, revision):
    """The first settled prefix already owes the exact guard argument."""
    capture = previous["capture"]
    facts = previous["effective"] or {}
    value = facts.get("result")
    effect = facts.get("effect") or {"status": "unknown", "complete": False}
    _require(root["phase"] == "settled" and root["activation_id"] == capture["operation_id"]
             and root["semantic"]["interrupted"] is True and not root["entered"])
    _same(value, root["semantic"]["value"])
    _same(root["semantic"]["status"], "succeeded" if value is not None else "interrupted")
    _same(effect["status"], root["effect"])
    _same(effect["complete"], root["semantic"]["effect_complete"])
    _same(root["evidence"], dict(
        operation_id=capture["operation_id"], status="interrupted", node=capture["node"],
        effect_status=effect["status"], effect_complete=effect["complete"],
        result_origin="none" if value is None else "recovered", origin="reconciliation",
        evidence_revision=revision, session_available=None if capture["session"] is None else False))


def check(state, root, revision, *, previous=None, unresolved=False, index=None, evidence=None, settlement=None,
          worker_plan=None, eligibility_changed=False):
    """Verify immutable reservation → decision → native application across every root."""
    delta = root["scope"]
    _shape(delta, "cases decisions late")
    _require(all(type(v) is list for v in delta.values()))
    if previous and previous["phase"] == "adjudication" and root["phase"] != "adjudication":
        _require(root["terminal"] or (root["phase"] == "ready"
                 and root["plan"]["summary"]["pending_return"]
                 and not root["callback_pending"] and not root["callback_released"]))
    if root["phase"] == "adjudication" and previous is not None:
        _require(previous["phase"] in ("ready", "adjudication"))
        _same(previous["plan"]["origin"], root["plan"]["origin"])
        if root["callback_released"] and not previous["callback_released"]:
            _require(previous["callback_pending"] and not root["callback_pending"]
                     and len(delta["decisions"]) == 1
                     and delta["decisions"][0]["stage"] == "applied"
                     and delta["decisions"][0]["action"] == "repeat_phase")
        if previous["callback_pending"] and not root["callback_pending"]:
            _require(root["callback_released"])
    if (previous and previous["evidence"] and previous["evidence"]["status"] == "interrupted"
            and previous["activation_id"] == root["activation_id"] and root["activation_id"] is not None):
        _same(previous["evidence"], root["evidence"])
    if index is None:
        index = CaseIndex()
        for key, rows in (state or {}).items():
            for row in rows:
                index.put(key, row)
    data = index.data
    if not any(delta.values()):
        if root.get("terminal") and root["terminal"]["outcome"] == "completed":
            _require(not index.carry and not index.active)
        if root["holds"] and not root.get("terminal"):
            _require(index.active)
        return data
    profile = root["definition"]["scope"]
    cases, choices, late = (index.lookup[k] for k in ("cases", "decisions", "late"))
    _require(len(delta["decisions"]) + len(delta["late"]) <= 1)
    act = None
    submission = None
    for row in delta["decisions"]:
        _shape(row, "id input stage debit allowed strategy action reason final")
        req = row["input"]
        _shape(req, "id run_id case_id revision actor action")
        _id(row, profile, root["run_id"])
        key = row["id"]
        old = choices.get(key)
        case = cases.get(req["case_id"])
        _require(key not in late and case and case["status"] in ("open", "pending"))
        _require(type(row["debit"]) is int and 1 <= row["debit"] <= profile["decision_limit"])
        stage = row["stage"]
        if old is None:
            _require(req["revision"] + 1 == revision and row["debit"] == len(choices) + 1
                     and req["action"] in _ACTIONS | {"strategy"} and stage == "reserved"
                     and row["reason"] is row["action"] is row["final"] is None
                     and row["strategy"] == (profile["chooser_revision"] if req["action"] == "strategy" else None)
                     and "decision" in root["holds"] and root["state"] == "reconciling"
                     and not root["terminal"] and not root["cancel_requested"]
                     and not index.outstanding and not delta["cases"] and not eligibility_changed)
            # The debit adds an administrative hold. It cannot change the
            # evidence, order, origin, custody or other reasons for the offer.
            if previous is not None:
                _same(sorted(set(previous["holds"]) | {"decision"}), root["holds"])
                _same(previous.get("plan"), root.get("plan"))
                for field in ("phase", "node", "activation_id", "entered", "decision", "cleanup",
                              "cancel_requested", "terminal", "validation_conflict", "semantic", "effective"):
                    _same(previous[field], root[field])
                for field, key in (("capture", "id"), ("request", "request_id")):
                    _same((previous[field] or {}).get(key), (root[field] or {}).get(key))
            if evidence is not None and case["capture"] is not None and not case["request"] and (
                    root["effective"] is not None or evidence):
                _facts(root, evidence, settlement)
            _same(_proposal(case, root, unresolved, worker_plan=worker_plan), row["allowed"])
        elif old["stage"] == "reserved":
            _same({**old, "stage": stage, "action": row["action"], "reason": row["reason"], "final": revision}, row)
            if stage == "authorized":
                _require(row["action"] in row["allowed"] and row["action"] != "hold"
                         and row["reason"] is None and root["state"] == "ready"
                         and (row["action"] == req["action"] or req["action"] == "strategy" and row["strategy"]))
            else:
                _require(stage == "held" and row["action"] == "hold" and "decision" in root["holds"]
                         and row["reason"] in (None, "not_permitted", "invalid_response", "strategy_failed",
                                               "authority_changed", "interrupted"))
                if row["reason"] == "not_permitted" and req["action"] != "strategy":
                    _require(req["action"] not in row["allowed"])
        else:
            _require(old["stage"] == "authorized" and stage in ("applied", "revoked"))
            _same(dict(old, stage=stage), row)
            if stage == "applied":
                act = (req["case_id"], row["action"])
                if act[1] == "terminate":
                    _require(root["terminal"] and root["terminal"]["reason"] == "recovery_terminated"
                             and root["terminal"]["outcome"] == "blocked")
                if act[1] == "withdraw_pending":
                    _require(root["request"] is None and not root["entered"])
                if previous is not None and act[1] in ("route_outcome", "continue_exact"):
                    _require(act[1] in _proposal(case, previous, unresolved))
                    if previous["phase"] == "intent":
                        _interruption(previous, root, revision)
        index.put("decisions", row)
    for row in delta["late"]:
        _shape(row, "id input revision")
        req = row["input"]
        _shape(req, "id run_id case_id operation revision actor effect reference")
        _id(row, profile, root["run_id"])
        case = cases.get(req["case_id"])
        effect = req["effect"]
        _shape(effect, "status complete")
        _require(case and req["operation"] == case["operation"] and req["revision"] == revision - 1
                 and row["revision"] == revision and row["id"] not in late and row["id"] not in choices
                 and type(req["reference"]) is str and req["reference"].strip()
                 and len(req["reference"]) <= profile["provenance_limit"]
                 and root["activation_id"] is None and not root["terminal"] and not root["request"]
                 and not root["plan"]["summary"]["active_order"] and not root["plan"]["origin"]
                 and type(effect["complete"]) is bool and "conflict" not in case["reasons"])
        earlier = case["id"] in index.late_cases
        if effect["status"] == "confirmed_present":
            _require(earlier and case["status"] == "resolved")
            submission = (case["id"], "carrying")
        else:
            _require(effect["status"] == "confirmed_absent" and not effect["complete"]
                     and (case["status"] == "carrying" or earlier))
            if not earlier:
                submission = (case["id"], "resolved")
        index.put("late", row)
    seen = set()
    for case in delta["cases"]:
        _shape(case, "id opened phase operation node request capture task order reasons status")
        key = case["id"]
        status = case["status"]
        _require(type(key) is str and key not in seen and len(key) == 32 and key.isascii()
                 and all(c in "0123456789abcdef" for c in key))
        seen.add(key)
        old = cases.get(key)
        if old is None:
            plan = root.get("plan", {}).get("summary", {})
            request = (root["request"] or {}).get("request_id")
            _require(request or root["holds"])
            _same(dict(id=key, opened=revision, phase=root["phase"], operation=root["activation_id"],
                       node=root["node"], request=request, capture=(root["capture"] or {}).get("id"),
                       task=plan.get("active_task"), order=plan.get("active_order"),
                       reasons=sorted(root["holds"]), status="pending" if request else "open"), case)
        elif submission == (key, status):
            _same(dict(old, status=status, reasons=sorted(old["reasons"] + ["conflict"])
                       if status == "carrying" else old["reasons"]), case)
        else:
            _same(dict(old, status=status), case)
            if old["status"] == "pending" and not root["request"]:
                _require(status == "resolved")
            elif old["reasons"] == ["open_case"] and submission:
                _require(status == "resolved")
            else:
                _require(act and act[0] == key and status == {
                    "yield_case": "carrying", "route_outcome": "routed", "continue_exact": "resolved",
                    "repeat_phase": "resolved", "withdraw_pending": "resolved"}.get(act[1]))
        index.put("cases", case)
    if act and act[1] != "terminate":
        _require(act[0] in seen)
    if submission:
        _require(submission[0] in seen)
    _require(len(index.outstanding) <= 1 and len(index.active) <= 1)
    if root["terminal"] and root["terminal"]["outcome"] == "completed":
        _require(not index.carry and not index.active)
    return data

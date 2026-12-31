"""Inert, per-native-history ACP evidence fold, shared by inspection and recovery.

Only exact declaration-bound operations can contribute protocol observations.
A partial prefix after loss makes no assertion that an unobserved effect was absent.
"""

from hashlib import sha256
from .contracts import digest
from .integrations._acp_options import audit_wire
from .communication import audit_prompt, audit_selection, prompt_manifest


def require(ok, message):
    if not ok:
        raise ValueError("invalid ACP history: " + message)


class CommunicationAudit:
    def __init__(self, run_id, manifest):
        self.run_id, self.manifest = run_id, manifest
        self.captures, self.subjects, self.turns = {}, {}, {}
        self.closed, self.keys, self.latest, self.retirements = {}, {}, {}, {}
        self.receipts, self.retired, self.results = set(), set(), set()
        self.entries = {}
        self.cleanup, self.spawned, self.attempts = {}, set(), {}
        self.consent = {}
        self.ready, self.identities, self.prompting = {}, {}, set()

    def capture(self, node, cap):
        if "binding" in node or node["kind"] == "RetireSession":
            self.captures[cap["operation_id"]] = (node, cap)

    def _subject(self, op, subject, active):
        node, cap = self.captures[op]
        binding = node["binding"]
        profile = self.manifest["bindings"][binding]
        config = profile["communication"]
        session = cap["session"]
        require(
            session["binding"] == binding
            and session["key"] == node["session"]
            and type(session["prior_turn_ordinal"]) is int,
            "different binding, key or ordinal",
        )
        content = prompt_manifest(cap["prompt"])
        audit_prompt(content, config, binding)
        expected = dict(
            schema="rw165.subject/1",
            branch=self.run_id,
            workflow=self.manifest["workflow_revision"],
            policy=(self.manifest["policy"] or {"revision": "compatibility"})["revision"],
            site=node["node"],
            operation=op,
            session=session,
            deployment=self.manifest["deployment"],
            profile=digest(profile),
            content=content,
            last_use=node.get("last_use", False),
            order=None if active is None else [active.id, active.occurrence, active.attempt],
        )
        require(
            subject.keys() == expected.keys() | {"root", "parent", "placement"}
            and all(digest(subject[k]) == digest(v) for k, v in expected.items()),
            "wrong subject",
        )
        if not self.run_id.startswith("rw16:child:"):
            require(
                subject["root"] == self.run_id
                and subject["parent"] is None
                and all(x is None for x in subject["placement"].values()),
                "unlinked placement",
            )
        limit = subject["placement"]["max_bytes"]
        if limit is not None:
            require(content["decoded_bytes"] <= limit, "inherited delivery limit")
        inc = session["incarnation_id"]
        key = (binding, session["key"])
        previous = self.latest.get(inc)
        if session["intent"] == "continue":
            require(
                inc not in self.closed
                and previous
                and previous["complete"]
                and self.ready.get(inc) == previous["operation_id"]
                and self.keys.get(key) == inc
                and session["prior_turn_ordinal"] == previous["turn_ordinal"]
                and session["peer_session_id"] == previous["session_id"],
                "unowned continuation",
            )
            del self.ready[inc]
        else:
            require(
                session["intent"] == ("fresh" if key[1] is None else "create")
                and previous is None
                and inc not in self.closed
                and session["peer_session_id"] is None
                and session["prior_turn_ordinal"] == 0,
                "reused incarnation",
            )
            if key[1] is not None:
                require(key not in self.keys, "retained key resurrected")
                self.keys[key] = inc
        if op in self.consent:
            require(digest(subject) == digest(self.consent[op][0]), "consent subject changed")
        self.subjects[op] = (subject, profile)

    def _admissions(self, session, config, proof, stages):
        """Require a check per protected write. At loss, one final check can precede a failed write."""
        inc = session["incarnation_id"]
        setup, options = proof["setup"], config["wire"]
        sent = proof["wire"]["prompt_sent"]
        launched = inc in self.spawned
        entered = proof["operation_id"] in self.prompting
        self.prompting.discard(proof["operation_id"])
        if config["strict_attribution"] and session["key"] is not None:
            require(not stages and not launched, "retained use under fresh attribution")
        if session["intent"] == "continue":
            # Feature requirements and predicates are per request. The committed
            # session creation and configuration are inherited, not republished.
            prior = self.latest[inc]["setup"]
            for key in (
                "client_capabilities",
                "client_info",
                "protocol_version",
                "agent_info",
                "new_sent",
                "append_sent",
                "session_created",
                "instructions",
                "config_sent",
                "config_accepted",
                "config",
            ):
                require(digest(setup[key]) == digest(prior[key]), "different retained setup")
            required, pending = [], "prompt" if entered else None
        else:
            require(launched or setup["client_info"] is None, "setup without launch")
            required = ["spawn"] if launched else []
            pending = None if launched else "spawn"
            configured = bool(options["instructions"] or options["config"])
            if setup["new_sent"]:
                require(setup["append_sent"] == bool(options["instructions"]), "wrong setup append")
                if configured:
                    required.append("session/new")
            elif configured and setup["protocol_version"] == 1:
                pending = "session/new"
            if setup["session_created"]:
                require(
                    setup["instructions"] == options["instructions"], "wrong setup instructions"
                )
                issued, accepted = len(setup["config_sent"]), len(setup["config_accepted"])
                required.extend(["session/set_config_option"] * issued)
                if issued == accepted < len(options["config"]):
                    pending = "session/set_config_option"
                elif entered and accepted == len(options["config"]):
                    pending = "prompt"
        require(not entered or pending == "prompt", "prompt entry without completed setup")
        if sent:
            require(launched and pending == "prompt", "prompt without admitted setup")
            required.append("prompt")
            pending = None
        # Refusals observed before the final check cannot explain an
        # additional sample. Transport loss at the write itself still can.
        elif proof["reason"] in {
            "entry_closed",
            "feature_missing",
            "config_unavailable",
            "mode_invalid",
            "config_invalid",
            "outbound_frame_limit",
            "outbound_byte_limit",
            "prompt_changed",
        } or (
            pending == "spawn"
            and proof["reason"]
            not in {
                "transport_failure",
                "timeout",
                "local_cancelled",
            }
        ):
            pending = None
        require(
            stages == required or (pending and stages == required + [pending]),
            "wrong admission sequence",
        )

    def _identities(self, session, config, selected):
        """Count identities from completed turns. Only the strict selected ID is visible."""
        inc = session["incarnation_id"]
        limit = config["wire"]["identifiers"]
        require(type(limit) is int and limit > 0, "invalid wire identity bound")
        spent, visible = self.identities.get(inc, (0, set()))
        spent += selected["identities"]
        require(spent <= min(limit, config["max_ids"]), "incarnation identity limit")
        if selected["selected_id"] is not None:
            require(selected["selected_id"] not in visible, "repeated selected message identity")
            visible.add(selected["selected_id"])
        if session["key"] is not None:
            self.identities[inc] = spent, visible

    def prefix(self, root):
        # Replay only admissions in this revision. The root's own clock
        # and any scoped operation timer are verified independently.
        attempt = root.get("attempt")
        if attempt:
            self.attempts[attempt["operation"]] = attempt["expires"]
        for op, (deadline, expires) in self.entries.items():
            require(
                deadline == root["deadline"]
                and (op not in self.attempts or self.attempts[op] == expires),
                "wrong authority window",
            )
        self.entries.clear()

    def event(self, event, active, dispatched):
        op, kind, data = event["operation_id"], event["kind"], event["data"]
        if kind == "executor.spawned" and op in self.subjects:
            inc = data["incarnation_id"]
            require(
                inc == self.subjects[op][0]["session"]["incarnation_id"]
                and op not in self.turns
                and inc not in self.spawned,
                "contradictory launch",
            )
            self.spawned.add(inc)
        if kind == "executor.prompt_entered" and op in self.subjects:
            require(
                data["incarnation_id"] == self.subjects[op][0]["session"]["incarnation_id"]
                and data["incarnation_id"] in self.spawned
                and op not in self.turns
                and op not in self.prompting,
                "contradictory prompt entry",
            )
            self.prompting.add(op)
        if kind == "executor.cleanup_observed":
            self.cleanup[data["incarnation_id"]] = data
        if kind == "operation.not_entered":
            turn = self.turns.get(op)
            require(not turn or not turn["wire"]["prompt_sent"], "known nonentry after prompt")
        if not kind.startswith("acp."):
            return
        if kind == "acp.intent":
            require(op in dispatched and op not in self.subjects, "intent out of sequence")
            self._subject(op, data["subject"], active)
        elif kind == "acp.turn":
            require(
                op in self.subjects and op not in self.turns, "unbound or duplicate observation"
            )
            subject, profile = self.subjects[op]
            s = subject["session"]
            proof = data["evidence"]
            audit_wire(proof, profile["communication"], prompt=subject["content"])
            require(
                proof["binding"] == s["binding"]
                and proof["operation_id"] == op
                and proof["profile_id"] == profile["id"]
                and proof["incarnation_id"] == s["incarnation_id"]
                and proof["turn_ordinal"] == s["prior_turn_ordinal"] + 1
                and (not s["peer_session_id"] or proof["session_id"] == s["peer_session_id"]),
                "turn from a different attempt",
            )
            admissions = data["admissions"]
            stages = [a["stage"] for a in admissions]
            self._admissions(s, profile["communication"], proof, stages)
            previous_upper = 0
            for a in admissions:
                window = (a["deadline"], a["attempt"])
                require(self.entries.setdefault(op, window) == window, "entry window changed")
                require(
                    set(a) == {"upper", "stage", "deadline", "approval", "attempt"}
                    and a["approval"] == self.consent.get(op, (None, None))[1]
                    and type(a["upper"]) in (int, float)
                    and type(a["attempt"]) in (int, float)
                    and all(
                        a[k] is None or type(a[k]) in (int, float) and a["upper"] < a[k]
                        for k in ("deadline", "attempt", "approval")
                    ),
                    "expired admission",
                )
                require(previous_upper <= a["upper"], "nonmonotonic admission")
                previous_upper = a["upper"]
            if proof["complete"]:
                audit_selection(proof["selected"], profile["communication"])
                self._identities(s, profile["communication"], proof["selected"])
                if not profile["communication"]["wire"]["project"]:
                    require(
                        proof["result_sha256"] == proof["selected"]["selected_sha256"],
                        "answer changed",
                    )
                require(
                    proof["selected"]["seen_blocks"]
                    == proof["wire"]["updates"]["agent_message_chunk"],
                    "material count mismatch",
                )
            self.turns[op] = self.latest[s["incarnation_id"]] = proof
        elif kind == "acp.closed":
            inc = data["incarnation_id"]
            require(
                inc not in self.closed
                and type(data["confirmed"]) is bool
                and type(data["acquired"]) is bool,
                "duplicate or untyped close",
            )
            require(inc in self.latest, "close without corresponding peer attempt")
            proof = self.latest[inc]
            subject, profile = self.subjects[proof["operation_id"]]
            require(
                (data["binding"], data["session_key"], op)
                == (proof["binding"], subject["session"]["key"], proof["operation_id"]),
                "cross-session close",
            )
            closure = data["closure"]
            audit_wire(dict(proof, closure=closure), profile["communication"])
            event = self.cleanup.get(inc)
            require(
                data["acquired"] is (event is not None)
                and (data["acquired"] or inc not in self.spawned),
                "missing custody evidence",
            )
            if event:
                require(
                    not closure
                    or all(
                        closure[k] is event[k]
                        for k in ("direct_child_exited", "connection_closed", "kill_sent")
                    ),
                    "unproved process observation",
                )
            require(
                data["confirmed"]
                is bool(
                    closure and closure["direct_child_exited"] and closure["connection_closed"]
                ),
                "unproved peer release",
            )
            self.closed[inc] = data["confirmed"]
            self.identities.pop(inc, None)
            self.ready.pop(inc, None)
        elif kind in ("acp.retire_intent", "acp.retired"):
            inc = data["incarnation_id"]
            node, cap = self.captures[op]
            require(op in dispatched and data["session_key"] is not None, "unowned retirement")
            if data["mode"] == "last_use":
                require(
                    node.get("last_use") is True
                    and cap["session"]["incarnation_id"] == inc
                    and node["binding"] == data["binding"]
                    and node["session"] == data["session_key"],
                    "wrong last use",
                )
            else:
                require(
                    data["mode"] == "conditional"
                    and node["kind"] == "RetireSession"
                    and node["configuration"]
                    == dict(
                        lifecycle="retire/v1", binding=data["binding"], session=data["session_key"]
                    )
                    and cap["resource"] == inc,
                    "different retirement target",
                )
            if "communication" in self.manifest["bindings"][data["binding"]]:
                require(
                    self.keys.get((data["binding"], data["session_key"])) == inc,
                    "unknown retirement owner",
                )
            if kind == "acp.retire_intent":
                require(inc not in self.closed and inc not in self.retirements, "already retired")
                self.retirements[inc] = op
            else:
                require(
                    inc not in self.retired
                    and self.retirements.get(inc) == op
                    and type(data["confirmed"]) is bool,
                    "unpaired retirement",
                )
                if inc in self.latest:
                    require(self.closed.get(inc) is data["confirmed"], "contradictory release")
                self.retired.add(inc)
        else:
            raise ValueError("unknown ACP history event")

    def receipt(self, value):
        op = value["operation_id"]
        if op not in self.subjects:
            require(
                "evidence" not in value
                and "communication" not in self.manifest["bindings"].get(value["binding"], {}),
                "missing intent",
            )
            return
        proof = self.turns.get(op)
        require(
            proof
            and proof["complete"]
            and op not in self.receipts
            and digest(value["evidence"]) == digest(proof)
            and value["protocol_version"] == 1
            and type(value["protocol_version"]) is int
            and all(
                value[k] == proof[k]
                for k in (
                    "binding",
                    "profile_id",
                    "incarnation_id",
                    "session_id",
                    "stop_reason",
                    "turn_ordinal",
                )
            )
            and value["session_key"] == self.subjects[op][0]["session"]["key"],
            "unearned receipt",
        )
        self.receipts.add(op)

    def observed(self, op, raw):
        if op in self.subjects:
            require(
                op in self.receipts
                and set(raw) == {"raw_text"}
                and sha256(raw["raw_text"].encode()).hexdigest() == self.turns[op]["result_sha256"],
                "selected result differs from observation",
            )
            from .integrations._acp_options import audit_projection

            audit_projection(self.turns[op], self.subjects[op][1]["communication"], raw["raw_text"])
            self.results.add(op)

    def settlement(self, value):
        op = value["operation_id"]
        # A valid wire reply may fail the application output contract. It
        # still spends its identities and can precede an authored error route.
        if op in self.results and value["status"] in ("succeeded", "invalid_result"):
            session = self.subjects[op][0]["session"]
            if session["key"] is not None and session["incarnation_id"] not in self.closed:
                self.ready[session["incarnation_id"]] = op
        if op not in self.captures or value["status"] != "succeeded":
            return
        node, cap = self.captures[op]
        if node["kind"] == "RetireSession":
            inc = cap["resource"]
            require(
                inc in self.retired and self.closed.get(inc, True) is True,
                "retirement never completed",
            )
        elif "communication" in self.manifest["bindings"][node["binding"]]:
            require(op in self.receipts and op in self.results, "success missing material evidence")

"""Author choices, bounded ACP receipt grammar. No SDK imports or RPC side effects."""

from dataclasses import dataclass, field, fields
from typing import Callable
import inspect
import json


def _text(x):
    return type(x) is str and bool(x.strip()) and len(x.encode()) <= 1024


@dataclass(frozen=True, slots=True)
class WireOptions:
    """Trusted v1 deployment choices. The presentation callback receives only detached public fields."""

    instructions: str | tuple[str, ...] = ()
    config: tuple[tuple[str, str | bool], ...] = ()
    refusal: str = "legacy"
    project: tuple[str, ...] = ()
    observer: Callable[[dict], None] | None = field(default=None, repr=False, compare=False)
    observer_revision: str | None = None
    notices: bool = False
    queue_limit: int = 8
    frame_bytes: int = 8 * 1024 * 1024
    turn_bytes: int = 32 * 1024 * 1024
    frame_count: int = 32768
    identifiers: int = 4096
    summary_bytes: int = 32768
    display_bytes: int = 8192
    close_seconds: float = 2.0
    required: tuple[str, ...] = ()
    allowed: tuple[str, ...] = (
        "promptCapabilities.image",
        "promptCapabilities.audio",
        "promptCapabilities.embeddedContext",
        "sessionCapabilities.systemPrompt",
        "sessionCapabilities.close",
    )

    def __post_init__(self):
        from ..budget import positive_seconds

        positive_seconds(self.close_seconds)
        for k in (
            "frame_bytes",
            "turn_bytes",
            "frame_count",
            "identifiers",
            "summary_bytes",
            "display_bytes",
            "queue_limit",
        ):
            if type(getattr(self, k)) is not int or getattr(self, k) <= 0:
                raise ValueError("positive ACP bound required")
        if isinstance(self.instructions, str):
            object.__setattr__(self, "instructions", (self.instructions,))
        if (
            self.refusal not in ("legacy", "reject_once")
            or type(self.notices) is not bool
            or self.notices
            and self.observer is None
            or self.observer is not None
            and (
                not callable(self.observer)
                or inspect.iscoroutinefunction(self.observer)
                or inspect.iscoroutinefunction(getattr(self.observer, "__call__", None))
                or not _text(self.observer_revision)
            )
            or self.observer is None
            and self.observer_revision is not None
        ):
            raise ValueError("invalid ACP refusal or presentation contract")
        for name in ("instructions", "required", "allowed", "project"):
            value = getattr(self, name)
            if (
                type(value) is not tuple
                or not all(map(_text, value))
                or (name != "instructions" and len(set(value)) != len(value))
            ):
                raise ValueError("invalid ACP declaration")
        if not set(self.project) <= PROJECTIONS:
            raise ValueError("unsupported ACP projection")
        if (
            type(self.config) is not tuple
            or any(
                type(x) is not tuple
                or len(x) != 2
                or not _text(x[0])
                or not (type(x[1]) is bool or _text(x[1]))
                for x in self.config
            )
            or len(dict(self.config)) != len(self.config)
        ):
            raise ValueError("invalid ACP configuration")

    def declaration(self):
        from hashlib import sha256

        d = {f.name: getattr(self, f.name) for f in fields(self) if f.name != "observer"}
        d["instructions"] = [sha256(x.encode()).hexdigest() for x in self.instructions]
        return json.loads(json.dumps(d, allow_nan=False))


PROJECTIONS = frozenset(
    {
        "usage",
        "tools",
        "plan",
        "plans",
        "commands",
        "session",
        "mode",
        "config",
        "notices",
        "annotations",
    }
)


SUPPORTED = WireOptions().allowed
BOOL_LEAVES = frozenset(SUPPORTED[:3]) | {
    "loadSession",
    "mcpCapabilities.http",
    "mcpCapabilities.sse",
    "mcpCapabilities.acp",
}
MARKERS = frozenset(
    "sessionCapabilities." + n
    for n in (
        "list",
        "delete",
        "additionalDirectories",
        "systemPrompt",
        "fork",
        "archive",
        "status",
        "options",
        "title",
        "resume",
        "close",
    )
) | {"sessionCapabilities.systemPrompt.mode.override", "auth.status", "auth.logout", "providers"}
STOPS = frozenset(("end_turn", "max_tokens", "max_turn_requests", "refusal", "cancelled"))
UPDATES = frozenset(
    (
        "plan_removed",
        "current_mode_update",
        "session_info_update",
        "usage_update",
        "notice",
        "plan",
        "cursor_update",
        "user_message_chunk",
        "agent_message_chunk",
        "agent_thought_chunk",
        "plan_update",
        "available_commands_update",
        "compaction_update",
        "compaction_summary_chunk",
        "prompt_suggestions_update",
        "subagent_update",
        "session_message",
        "session_message_chunk",
        "tool_call",
        "tool_call_update",
        "config_option_update",
    )
)


def feature_state(name, caps):
    """Classify presence before SDK default injection or lossy model conversion."""
    value = caps
    for part in name.split("."):
        if type(value) is not dict:
            return "malformed"
        if part not in value:
            return "missing"
        value = value[part]
    if value is None:
        return "null"
    if name in MARKERS:
        if type(value) is not dict:
            return "malformed"
        if value.get("_meta") is not None and type(value["_meta"]) is not dict:
            return "malformed"
        if name == "sessionCapabilities.systemPrompt" and value.get("mode") is not None:
            mode = value["mode"]
            if (
                type(mode) is not dict
                or mode.get("override") is not None
                and type(mode["override"]) is not dict
            ):
                return "malformed"
        return "marker"
    return "true" if value is True else "false" if value is False else "malformed"


def peer_support(name, caps):
    return feature_state(name, caps) == ("marker" if name in MARKERS else "true")


def _valid(condition):
    if not condition:
        raise ValueError("inconsistent ACP receipt")


REASONS = STOPS | frozenset("""
entry_closed local_cancelled transport_failure timeout callback_failed callback_missing
auth_required bad_permission capabilities_invalid config_drift config_incomplete config_invalid
config_mismatch config_unavailable content_not_admitted empty_message eof feature_missing
foreign_response foreign_update frame_limit fresh_required host_unavailable identifier_limit
identity_invalid idle_limit invalid_annotations invalid_frame invalid_request invalid_response
invalid_session invalid_tool invalid_update invalid_usage late_material local_stdio_required
metadata_loss missing_answer mode_drift mode_invalid outbound_byte_limit outbound_frame_limit
partial_frame permission_cancelled permission_session projection_loss projection_missing prompt_changed
protocol_version request_cancelled response_overflow rpc_error sdk_version text_invalid turn_limit
unknown_update bad_pin block_limit block_size changed_manifest character_limit decoded_limit
empty_prompt encoded_limit feature_not_allowed interleaved_message_id invalid_base64 invalid_content
invalid_contract invalid_json invalid_label invalid_limit invalid_link invalid_manifest invalid_media
invalid_packet invalid_resource invalid_selection invalid_store invalid_unicode invalid_uri media_denied
message_limit missing_message_id missing_pin multiple_messages producer_denied recipient_limit
replayed_message_id stale_pin store_denied store_unavailable unlisted_block unsupported_block wire_limit
wrong_recipient
""".split())


def audit_wire(evidence, config=None, *, prompt=None):
    """Cold verification of protocol evidence. Does not load the SDK or execute a sink."""
    try:
        _audit(evidence, config, prompt)
    except (KeyError, TypeError, IndexError, AttributeError, OverflowError) as error:
        raise ValueError("invalid ACP receipt") from error


def _audit_traffic(e, setup, w):
    """Check disjoint observations inside this turn's material boundary."""

    def require(ok, reason):
        if not ok:
            raise ValueError("inconsistent ACP receipt: " + reason)

    sent, accepted = setup["config_sent"], setup["config_accepted"]
    require(
        (not setup["new_sent"] or setup["protocol_version"] == 1)
        and (not sent or setup["session_created"])
        and isinstance(sent, list)
        and isinstance(accepted, list)
        and accepted == sent[: len(accepted)]
        and len(sent) <= len(accepted) + 1
        and (not w["prompt_sent"] or sent == accepted),
        "setup exchange order",
    )
    terminal = w["terminal_seq"] is not None
    rpc_error = e["reason"] in ("auth_required", "request_cancelled", "rpc_error")
    require(
        terminal == (w["tail_ns"] is not None)
        and (terminal or (e["stop_reason"] is None and not (rpc_error and w["prompt_sent"])))
        and (
            not terminal
            or (
                w["prompt_sent"]
                and w["first_ns"] is not None
                and w["terminal_seq"] == w["frames"] > 0
            )
        ),
        "terminal response boundary",
    )

    # send() marks writes before drain. A permission outcome confirms a
    # separate reply. Other client requests can still be pending on loss.
    permissions = sum(w["permission"].values())
    writes = int(w["prompt_sent"]) + permissions
    replies = int(terminal)
    fresh = e["turn_ordinal"] == 1
    if rpc_error:
        # _response consumes one outstanding request with either a result
        # or an error. A retained setup has no request on this turn.
        require(e["stop_reason"] is None, "RPC error with stop result")
        if not terminal:
            initializing = setup["client_info"] is not None and setup["protocol_version"] is None
            creating = setup["new_sent"] and not setup["session_created"]
            configuring = len(sent) == len(accepted) + 1
            require(
                fresh and (configuring or (e["session_id"] is None and (initializing or creating))),
                "RPC error without matching request",
            )
    if fresh:
        # client_info is prepared before the first write. Only a confirmed
        # handshake proves that exchange. A continuation copies setup.
        handshake = int(setup["protocol_version"] == 1)
        writes += handshake + int(setup["new_sent"]) + len(sent)
        replies += handshake + int(setup["session_created"]) + len(accepted)
        if rpc_error and not terminal:
            # Setup error response. Its request is already included for
            # session/new and setters, but not for a failed initialize.
            writes += 1 - handshake
            replies += 1
    if e["reason"] in ("config_mismatch", "config_incomplete"):
        # These are semantic checks on an actual setter reply, after
        # receipt and before its effective value could be accepted.
        require(
            fresh and not w["prompt_sent"] and len(sent) == len(accepted) + 1,
            "missing setter for rejected echo",
        )
        replies += 1
    if terminal:
        require(w["callback_finished"] == w["callback_started"], "unfinished terminal callback")
        writes += w["denied"]  # Serialized request handlers drained before the response.
    require(
        w["sent_frames"] >= writes and bool(w["sent_frames"]) == bool(w["sent_bytes"]),
        "missing outbound observation",
    )

    # No response can also be an update or an inbound client request.
    # One idle request may straddle a retained boundary. Its permission
    # reply is a turn write but its receive belongs to the side channel.
    requests = w["denied"] + (permissions if fresh else max(0, permissions - 1))
    require(
        sum(w["updates"].values()) + replies + requests <= w["frames"],
        "overlapping inbound observations",
    )
    require(
        replies <= w["handled"]
        and w["callback_started"] + replies + requests <= w["handled"] + w["rejected"],
        "unaccounted handled response or callback",
    )
    require(
        w["bytes"] >= w["frames"] + max(0, w["peak_frame"] - 1)
        and (w["frames"] > 0 or w["bytes"] == 0)
        and (not w["handled"] or w["peak_frame"] > 0)
        and (not terminal or w["bytes"] <= w["frames"] * w["peak_frame"]),
        "inconsistent inbound byte counts",
    )


def _audit(e, config, prompt):
    _valid(type(e) is dict and e["schema"] == "rw165.acp/1")
    declaration = (
        config if isinstance(config, dict) else config.declaration() if config is not None else {}
    )
    wire = declaration.get("wire")
    _valid(all(_text(e[k]) for k in ("binding", "profile_id", "incarnation_id", "operation_id")))
    _valid(type(e["complete"]) is bool and type(e["turn_ordinal"]) is int and e["turn_ordinal"] > 0)
    _valid(e["stop_reason"] in STOPS | {None})
    _valid(e["reason"] in REASONS and e["complete"] == (e["reason"] == "end_turn"))
    _valid(e["reason"] not in STOPS or e["stop_reason"] == e["reason"])
    w = e["wire"]
    _valid(type(w["prompt_sent"]) is bool)
    for key in (
        "frames",
        "rejected",
        "discarded",
        "handled",
        "bytes",
        "sent_frames",
        "sent_bytes",
        "peak_pending",
        "peak_frame",
        "callback_started",
        "callback_finished",
        "denied",
    ):
        _valid(type(w[key]) is int and w[key] >= 0)
    _valid(w["handled"] + w["rejected"] + w["discarded"] == w["frames"] and w["peak_pending"] <= 1)
    _valid(set(w["updates"]) <= UPDATES and all(type(n) is int and n > 0 for n in w["updates"].values()))
    _valid(w["callback_finished"] <= w["callback_started"] <= sum(w["updates"].values()) <= w["frames"])
    _valid(w["peak_frame"] <= w["bytes"] and w["sent_frames"] <= w["sent_bytes"])
    for k in ("first_ns", "tail_ns", "terminal_seq"):
        _valid(w[k] is None or type(w[k]) is int and w[k] >= 0)
    display = w["display"]
    _valid(
        set(display) == {"enqueued", "delivered", "failed", "peak", "dropped", "skipped", "unconfirmed"}
        and all(type(n) is int and n >= 0 for n in display.values())
        and display["enqueued"]
        == display["delivered"] + display["failed"] + display["skipped"] + display["unconfirmed"]
    )
    _valid(set(e["reported"]) <= PROJECTIONS)
    _valid(
        e["reported_at"].keys() == e["reported"].keys()
        and all(type(n) is int and 1 <= n <= e["turn_ordinal"] for n in e["reported_at"].values())
    )
    if wire:
        _valid(display["peak"] <= wire["queue_limit"])
        _valid(wire["observer_revision"] is not None or not any(display.values()))
    _valid(
        set(w["permission"]) <= {"cancelled", "reject_once"}
        and all(type(n) is int and n > 0 for n in w["permission"].values())
    )
    setup = e["setup"]
    _valid(setup["unstable"] is False)
    if e["reason"] == "sdk_version":
        _valid(setup["sdk"] != "1.1.0" and not w["sent_frames"] and not w["frames"])
    else:
        _valid(setup["sdk"] == "1.1.0")
    if setup["protocol_version"] is not None:
        _valid(type(setup["protocol_version"]) is int and setup["protocol_version"] == 1)
    _valid(all(type(setup[k]) is bool for k in ("new_sent", "append_sent", "session_created")))
    _valid(not setup["append_sent"] or setup["new_sent"])
    _valid(not setup["session_created"] or setup["new_sent"] and _text(e["session_id"]))
    _valid(not w["prompt_sent"] or setup["session_created"])
    _audit_traffic(e, setup, w)
    _valid(not setup["protocol_version"] or setup["client_info"] is not None)
    if wire and setup["client_info"] is not None:
        session = {}
        if wire["notices"]:
            session["notices"] = {}
        if any(type(v) is bool for _, v in wire["config"]):
            session["configOptions"] = {"boolean": {}}
        _valid(setup["client_capabilities"] == ({"session": session} if session else {}))
        _valid(setup["client_info"] == dict(name="RatchetWorks ACP adapter", version="16.5"))
    if wire:
        _valid(setup["config_sent"] == [k for k, _ in wire["config"]][: len(setup["config_sent"])])
        _valid(setup["config_accepted"] == setup["config_sent"][: len(setup["config_accepted"])])
        _valid(setup["config"] == {k: v for k, v in wire["config"] if k in setup["config_accepted"]})
        _valid(
            all(
                type(setup["config"][k]) is type(v)
                for k, v in wire["config"]
                if k in setup["config_accepted"]
            )
        )
    for key, f in setup.get("features", {}).items():
        _valid(set(f) == {"presence", "host", "peer", "implemented", "required", "admitted"})
        _valid(f["presence"] in {"true", "false", "marker", "missing", "null", "malformed"})
        _valid(all(type(f[k]) is bool for k in f if k != "presence"))
        _valid(f["peer"] == (f["presence"] == ("marker" if key in MARKERS else "true")))
        _valid(f["implemented"] == (key in SUPPORTED))
        _valid(f["admitted"] == (f["host"] and f["peer"] and f["implemented"]))
        if wire:
            _valid(f["host"] == (key in wire["allowed"]))
        if f["required"] and w["prompt_sent"]:
            _valid(f["admitted"])
    if w["prompt_sent"]:
        _valid(
            all(
                presence == ("marker" if key in MARKERS else "true")
                for key, presence in setup["predicates"].items()
            )
        )
        if wire:
            required = set(wire["required"])
            if wire["instructions"]:
                required.add("sessionCapabilities.systemPrompt")
            if prompt is not None:
                from ..communication import _FEATURES

                required.update(_FEATURES[r["kind"]] for r in prompt["parts"] if r["kind"] in _FEATURES)
            _valid(
                all(
                    setup["features"][k]["required"] and setup["features"][k]["admitted"]
                    for k in required
                )
            )
            _valid(
                setup["append_sent"] == bool(wire["instructions"])
                and setup["instructions"] == wire["instructions"]
            )
            _valid(setup["config_accepted"] == [k for k, _ in wire["config"]])
    if e["complete"]:
        _valid(w["callback_finished"] == w["callback_started"] >= w["updates"]["agent_message_chunk"])
        _valid(type(e["result_sha256"]) is str and len(e["result_sha256"]) == 64)
        _valid(e["stop_reason"] == "end_turn" and _text(e["session_id"]) and w["rejected"] == 0)
        _valid(
            setup["protocol_version"] == 1
            and type(setup["protocol_version"]) is int
            and setup["sdk"] == "1.1.0"
            and setup["unstable"] is False
        )
        _valid(set(SUPPORTED) <= set(setup["features"]))
        _valid(
            w["updates"].get("agent_message_chunk", 0) > 0
            and type(w["terminal_seq"]) is int
            and w["terminal_seq"] == w["frames"]
            and w["handled"] >= 1
        )
        _valid(w["prompt_sent"] is True and w["first_ns"] is not None and w["tail_ns"] >= 0)
        _valid(type(e["selected"]) is dict and e["selected"]["selected_blocks"] > 0)
        if wire:
            _valid(all(setup["features"][f]["admitted"] for f in wire["required"]))
            _valid(setup["config"] == dict(wire["config"]))
            _valid(setup["instructions"] == wire["instructions"])
            _valid(
                not wire["instructions"]
                or setup["features"]["sessionCapabilities.systemPrompt"]["admitted"]
            )
            _valid(
                w["frames"] <= wire["frame_count"]
                and w["bytes"] <= wire["turn_bytes"]
                and w["peak_frame"] <= wire["frame_bytes"]
            )
            _valid(e["selected"]["result"] == declaration["result"])
            _valid(set(wire["project"]) <= e["reported"].keys())
            _valid(
                all(e["reported_at"][k] == e["turn_ordinal"] for k in wire["project"] if k != "config")
            )
            _valid(
                not e["reported"]
                or len(
                    json.dumps(
                        e["reported"], ensure_ascii=False, allow_nan=False, separators=(",", ":")
                    ).encode()
                )
                <= wire["summary_bytes"]
            )
            _valid(wire["project"] or e["selected"]["selected_sha256"] == e["result_sha256"])
            _valid(wire["refusal"] == "reject_once" or "reject_once" not in w["permission"])
            _valid(not (set(wire["project"]) & set(w["loss"])))
    closure = e["closure"]
    if closure:
        _valid(
            closure["session_close"]
            in {
                "unsupported",
                "attempted",
                "acknowledged",
                "already_absent",
                "error",
                "invalid",
                "timeout",
                "lost",
                "skipped",
            }
            and closure["descendants"] == "unknown"
        )
        _valid(
            all(
                type(closure[k]) is bool
                for k in (
                    "connection_closed",
                    "direct_child_exited",
                    "kill_sent",
                    "session_cancel",
                    "request_cancel",
                    "close_sent",
                )
            )
        )
        _valid(closure["close_sent"] == (closure["session_close"] not in {"skipped", "unsupported"}))
        _valid(not closure["session_cancel"] or w["prompt_sent"])
        _valid(
            closure["cancel_scope"]
            in {
                None,
                "initialize",
                "session/new",
                "session/set_config_option",
                "session/prompt",
                "session/close",
            }
        )
        _valid(closure["request_cancel"] or closure["cancel_scope"] is None)
        side = closure["side"]
        if side:
            _valid(
                all(
                    type(side[k]) is int and side[k] >= 0
                    for k in ("frames", "bytes", "handled", "discarded", "rejected", "late", "idle")
                )
            )
            _valid(side["handled"] + side["discarded"] + side["rejected"] == side["frames"])
        if closure["session_close"] == "unsupported":
            _valid(not setup["features"]["sessionCapabilities.close"]["admitted"])
        if closure["session_close"] in {"acknowledged", "already_absent", "error"}:
            _valid(side["handled"] > 0)
        if closure["session_close"] not in {"skipped", "unsupported"}:
            _valid(setup["features"]["sessionCapabilities.close"]["admitted"])
            _valid(closure["close_sent"] is True)


def audit_projection(evidence, config, raw_text):
    """Rebind a selected result and exactly the authorized fields to the observed bytes."""
    from hashlib import sha256
    from ..communication import strict_json
    from .._codec import ordered_bytes

    declaration = config if isinstance(config, dict) else config.declaration()
    _valid(type(raw_text) is str and evidence["complete"] is True)
    raw = raw_text.encode()
    _valid(sha256(raw).hexdigest() == evidence["result_sha256"])
    project = declaration["wire"]["project"]
    if project:
        obj = strict_json(raw_text)
        _valid(type(obj) is dict and obj.keys() == {"answer", "peer_reported"})
        fields = {k: evidence["reported"][k] for k in project}
        _valid(raw == ordered_bytes(dict(answer=obj["answer"], peer_reported=fields)))
        if declaration["blocks"]:
            _valid(type(obj["answer"]) is dict and obj["answer"].keys() == {"blocks"})
            raw = ordered_bytes(obj["answer"])
        else:
            _valid(type(obj["answer"]) is str)
            raw = obj["answer"].encode()
    _valid(sha256(raw).hexdigest() == evidence["selected"]["selected_sha256"])

"""Bounded stdio Transport for agent-client-protocol 1.1.0.

The SDK still owns the request map, protocol router, typed messages, response
delivery and cancellation. This module sees frames *before* lossy conversion.
A single update slot backpressures the SDK's reader until its callback returns.
No display consumer participates in that acknowledgment.
"""

import asyncio
import json
import math
import queue
import threading
import time
from copy import deepcopy
from hashlib import sha256
from importlib.metadata import PackageNotFoundError, version

from ._acp_options import (
    SUPPORTED,
    STOPS,
    UPDATES,
    MARKERS,
    BOOL_LEAVES,
    WireOptions,
    feature_state,
    peer_support,
)


def encode(x):
    return json.dumps(x, separators=(",", ":"), ensure_ascii=False, allow_nan=False).encode("utf8")


def _unique(pairs):
    obj = dict(pairs)
    if len(obj) != len(pairs):
        raise ValueError("duplicate field")
    return obj


def _number(text):
    x = float(text)
    if not math.isfinite(x):
        raise ValueError("non-finite")
    return x


def valid(condition, reason="invalid_frame"):
    if not condition:
        raise ProtocolFault(reason)


class ProtocolFault(RuntimeError):
    def __init__(self, code):
        self.code = code
        super().__init__("unusable ACP turn (" + code + ")")


def label(value, bound=256):
    return (
        type(value) is str
        and value.isprintable()
        and bool(value.strip())
        and len(value.encode()) <= bound
    )


def safe(obj):
    if type(obj) is list:
        return [safe(x) for x in obj]
    if type(obj) is dict:
        return {k: safe(v) for k, v in obj.items() if k != "_meta"}
    return obj


def bump(obj, key, amt=1):
    obj[key] = obj.get(key, 0) + amt


def observations(options):
    return dict(
        frames=0,
        handled=0,
        rejected=0,
        discarded=0,
        bytes=0,
        sent_frames=0,
        sent_bytes=0,
        first_ns=None,
        tail_ns=None,
        peak_frame=0,
        peak_pending=0,
        updates={},
        permission={},
        display=dict(enqueued=0, dropped=0, delivered=0, failed=0, skipped=0, peak=0),
        terminal_seq=None,
        prompt_sent=False,
        suppressed={},
        loss={},
        denied=0,
        callback_started=0,
        callback_finished=0,
    )


def snapshot(stats):
    """Freeze exactly one boundary, independent of subsequent presentation."""
    result = deepcopy(stats)
    delivery = result["display"]
    delivery["unconfirmed"] = (
        delivery["enqueued"] - delivery["delivered"] - delivery["failed"] - delivery["skipped"]
    )
    return result


class Display:
    """One bounded queue and daemon worker per live sink. A stalled sink cannot delay close."""

    _active = set()
    _guard = threading.Lock()

    def __init__(self, options):
        self.options = options
        self.queue = queue.Queue(options.queue_limit)
        self.stop = threading.Event()
        self.worker = threading.Thread(target=self._drain, daemon=True, name="rw-acp-observer")
        self.worker.start()

    def offer(self, obj, stats):
        if len(encode(obj)) > self.options.display_bytes:
            bump(stats, "dropped")
            return
        try:
            self.queue.put_nowait((deepcopy(obj), stats))
        except queue.Full:
            bump(stats, "dropped")
        else:
            bump(stats, "enqueued")
            stats["peak"] = max(stats["peak"], 1, self.queue.qsize())

    def _drain(self):
        while not self.stop.is_set():
            try:
                item, stats = self.queue.get(timeout=0.1)
            except queue.Empty:
                continue
            # A sink that never returns cannot accumulate blocked threads on
            # subsequent acquisitions. Other presentations remain independent.
            identity = id(self.options.observer)
            with self._guard:
                if identity in self._active:
                    bump(stats, "skipped")
                    continue
                self._active.add(identity)
            try:
                self.options.observer(item)
            except BaseException:
                bump(stats, "failed")
            else:
                bump(stats, "delivered")
            finally:
                with self._guard:
                    self._active.remove(identity)

    def close(self):
        self.stop.set()


def _options(raw):
    """Validate the entire offered list, before any SDK list-element filtering."""
    from acp.schema import SetSessionConfigOptionResponse

    valid(type(raw) is list, "config_invalid")
    parsed = SetSessionConfigOptionResponse.model_validate({"configOptions": raw})
    valid(len(parsed.config_options) == len(raw), "config_invalid")
    result = {}
    for option in raw:
        key = option["id"]
        valid(label(key) and key not in result and label(option["name"]), "config_invalid")
        kind = option["type"]
        current = option["currentValue"]
        values = {}
        if kind == "select":
            valid(type(option["options"]) is list and option["options"], "config_invalid")
            seen = set()
            grouped = "group" in option["options"][0]
            for group in option["options"]:
                valid(("group" in group) == grouped, "config_invalid")
                if grouped:
                    valid(
                        label(group["group"])
                        and group["group"] not in seen
                        and label(group["name"])
                        and type(group["options"]) is list
                        and group["options"],
                        "config_invalid",
                    )
                    seen.add(group["group"])
                for row in group["options"] if grouped else [group]:
                    value = row["value"]
                    valid(label(value) and value not in values and label(row["name"]), "config_invalid")
                    values[value] = group["group"] if grouped else None
            valid(type(current) is str and current in values, "config_invalid")
        else:
            valid(kind == "boolean" and type(current) is bool, "config_invalid")
        result[key] = (kind, current, values)
    return result


def _handshake(raw):
    valid(
        type(raw) is dict and type(raw.get("protocolVersion")) is int and raw["protocolVersion"] == 1,
        "protocol_version",
    )
    valid(type(raw.get("agentCapabilities", {})) is dict, "capabilities_invalid")


def _identity(raw):
    if raw is None:
        return None
    valid(type(raw) is dict and label(raw.get("name")) and label(raw.get("version")), "identity_invalid")
    out = {k: raw[k] for k in ("name", "version", "title") if label(raw.get(k))}
    return out


def _features(caps, opts, required):
    result = {}
    for name in sorted(set(SUPPORTED) | set(required) | BOOL_LEAVES | MARKERS):
        host = name in opts.allowed
        peer = peer_support(name, caps)
        implemented = name in SUPPORTED
        result[name] = dict(
            host=host,
            peer=peer,
            implemented=implemented,
            required=name in required,
            presence=feature_state(name, caps),
            admitted=host and peer and implemented,
        )
    return result


def _active_setup(handle):
    return dict(
        config={},
        instructions=[],
        features={},
        sdk=None,
        unstable=False,
        protocol_version=None,
        agent_info=None,
        client_info=None,
        session_created=False,
        client_capabilities={},
        new_sent=False,
        append_sent=False,
        config_sent=[],
        config_accepted=[],
        predicates={},
    )


def start_attempt(handle, operation_id):
    handle.wire_stats = observations(handle.options)
    handle.evidence = dict(
        schema="rw165.acp/1",
        binding=handle.binding,
        profile_id=handle.profile.id,
        incarnation_id=handle.incarnation_id,
        operation_id=operation_id,
        session_id=handle.session_id,
        turn_ordinal=handle.ordinal + 1,
        complete=False,
        reason="pending",
        stop_reason=None,
        wire=handle.wire_stats,
        setup=deepcopy(handle.setup or _active_setup(handle)),
        selected={},
        reported={},
        reported_at={},
        closure={},
        result_sha256=None,
    )
    handle.fault = None
    handle.material_closed = False
    handle.cancel_sent = False
    handle.request_cancel = False
    handle.cancel_scope = None


def preflight(handle, prompt, requirements):
    from .acp import NegotiatedFeatureMissing

    try:
        installed = version("agent-client-protocol")
    except PackageNotFoundError:
        installed = None
    handle.evidence["setup"]["sdk"] = installed if label(installed) else None
    valid(installed == "1.1.0", "sdk_version")
    valid("://" not in handle.profile.command[0], "local_stdio_required")
    h = handle
    required = {
        r.property.split(":", 1)[1] for r in requirements if r.property.startswith("acp.feature:")
    }
    if not h.config:
        h.required = ()
        return
    from ..communication import required_features, Selector

    valid(not h.config.strict_attribution or h.key is None, "fresh_required")
    host = set(h.options.required) | set(required_features(prompt, h.config, h.binding))
    if h.options.instructions:
        host.add("sessionCapabilities.systemPrompt")
    host |= {k for k in required if k in SUPPORTED}
    h.required = host
    h.selector = Selector(
        h.config, previous_ids=h.message_ids, binding=h.binding, operation_id=h.evidence["operation_id"]
    )
    if not host <= set(SUPPORTED).intersection(h.options.allowed):
        h.evidence["setup"]["features"] = _features(h.reported, h.options, host)
        h.fault = "host_unavailable"
        raise NegotiatedFeatureMissing("required ACP feature not entitled")


def feature_check(h, requirements):
    from .acp import NegotiatedFeatureMissing

    h.evidence["setup"]["predicates"] = {
        r.property.split(":", 1)[1]: feature_state(r.property.split(":", 1)[1], h.reported)
        for r in requirements
        if r.property.startswith("acp.feature:")
    }
    features = _features(h.reported, h.options, h.required)
    h.evidence["setup"]["features"] = features
    if any(not features[k]["admitted"] for k in h.required) or any(
        r.property.startswith("acp.feature:")
        and not peer_support(r.property.split(":", 1)[1], h.reported)
        for r in requirements
    ):
        h.fault = "feature_missing"
        raise NegotiatedFeatureMissing("required ACP feature not negotiated")


def _report(h, update, kind, obj):
    """Replace immutable projections; discarded categories never contain private material."""
    state = h.reported_state
    local = h.wire_stats
    opts = h.options
    new = dict(state)
    changed = None
    if kind in {"tool_call", "tool_call_update"}:
        key = obj["toolCallId"]
        valid(label(key), "invalid_tool")
        tools = dict(new.get("tools", {}))
        if (kind == "tool_call") == (key in tools):
            bump(local["loss"], "tool_duplicate" if kind == "tool_call" else "tool_orphan")
            if "tools" in opts.project:
                raise ProtocolFault("projection_loss")
            return
        valid(len(tools) < opts.identifiers or key in tools, "identifier_limit")
        prior = dict(tools.get(key, {}))
        for field in ("name", "title", "kind", "status", "locations"):
            if field in obj and obj[field] is not None:
                if field == "locations":
                    prior[field] = [
                        {k: row[k] for k in ("path", "line") if k in row} for row in obj[field]
                    ]
                else:
                    prior[field] = obj[field]
        if obj.get("content") is not None:
            # Bodies, embedded terminal data and diffs never reach reports.
            tags = [c.get("type") for c in obj["content"] or ()]
            prior["content_kinds"] = [t for t in tags if t in ("content", "diff", "terminal", "session")]
            if "session" in tags:
                bump(local["suppressed"], "nested_tool")
        tools[key] = prior
        new["tools"] = tools
        changed = "tools"
    elif kind == "usage_update":
        valid(
            type(obj.get("used")) is int
            and type(obj.get("size")) is int
            and min(obj["used"], obj["size"]) >= 0,
            "invalid_usage",
        )
        changed = "usage"
        new[changed] = {"used": obj["used"], "size": obj["size"]}
        if obj.get("cost") is not None:
            cost = obj["cost"]
            valid(
                type(cost.get("amount")) in (int, float) and label(cost.get("currency")), "invalid_usage"
            )
            new[changed]["cost"] = {k: cost[k] for k in ("amount", "currency")}
    elif kind == "plan":
        changed = "plan"
        new[changed] = [{k: r[k] for k in ("content", "priority", "status")} for r in obj["entries"]]
    elif kind in ("plan_update", "plan_removed"):
        changed = "plans"
        plans = dict(state.get(changed, {}))
        if kind == "plan_removed":
            plans.pop(obj["planId"], None)
        else:
            plan = obj["plan"]
            key = plan["planId"]
            valid(label(key) and (key in plans or len(plans) < opts.identifiers), "identifier_limit")
            plans[key] = (
                {k: plan[k] for k in ("type", "content") if k in plan}
                if plan["type"] == "markdown"
                else dict(
                    type="items",
                    entries=[
                        {k: r[k] for k in ("content", "priority", "status")} for r in plan["entries"]
                    ],
                )
            )
        new[changed] = plans
    elif kind == "available_commands_update":
        changed = "commands"
        new[changed] = [row["name"] for row in obj["availableCommands"]]
    elif kind == "session_info_update":
        changed = "session"
        new[changed] = dict(new.get(changed, {}))
        for field in ("title", "updatedAt"):
            if field in obj:
                # Without explicit projection, retain presence / clearing only.
                new[changed][field] = (
                    obj[field] if "session" in opts.project or obj[field] is None else True
                )
    elif kind == "current_mode_update":
        changed = "mode"
        new[changed] = obj["currentModeId"]
        valid(h.mode is None or h.mode == new[changed], "mode_drift")
        h.mode = new[changed]
    elif kind == "config_option_update":
        changed = "config"
        options = _options(obj["configOptions"])
        if h.option_snapshot is not None:
            valid(h.option_snapshot == options, "config_drift")
        h.option_snapshot = options
        new[changed] = {k: options[k][1] for k in dict(opts.config) if k in options}
        valid(
            all(
                new[changed].get(k) == v and type(new[changed].get(k)) == type(v) for k, v in opts.config
            ),
            "config_drift",
        )
    elif kind == "notice" and opts.notices:
        changed = "notices"
        new[changed] = {k: obj[k] for k in ("severity", "title", "description") if k in obj}
    elif kind == "agent_message_chunk":
        attrs = obj["content"].get("annotations")
        if attrs:
            changed = "annotations"
            new[changed] = {k: attrs[k] for k in ("audience", "priority") if k in attrs}
    else:
        bump(local["suppressed"], kind)
    if changed is None:
        return
    if len(encode(new)) > opts.summary_bytes:
        bump(local["loss"], changed)
        if changed in opts.project:
            raise ProtocolFault("projection_loss")
        return
    h.reported_state = new
    h.reported_at[changed] = h.ordinal + 1 if h.operation_id else max(h.ordinal, 1)
    if h.display:
        h.display.offer(dict(kind=kind, source="peer_reported", value=new[changed]), local["display"])


def _permission(h, params):
    active = (
        h.operation_id is not None and not h.material_closed and params.get("sessionId") == h.session_id
    )
    result = {"outcome": "cancelled"}
    if not active:
        h.invalidate("idle_or_wrong_session_permission")
        h.fault = "permission_session"
    if h.config and h.options.refusal == "reject_once":
        options = params.get("options", [])
        offered = [o.get("optionId") for o in options if isinstance(o, dict)]
        reject = [
            o.get("optionId") for o in options if isinstance(o, dict) and o.get("kind") == "reject_once"
        ]
        if (
            active
            and len(reject) == 1
            and len(offered) == len(options)
            and all(label(i) for i in offered)
            and len(set(offered)) == len(offered)
        ):
            result = {"outcome": "selected", "optionId": reject[0]}
        else:
            if h.operation_id is not None:
                h.fault = "permission_cancelled"
                h.cancel_needed = True
    return result


def restricted_client(handle):
    from acp import Client, RequestError
    from acp.schema import RequestPermissionResponse

    class RestrictedClient(Client):
        async def request_permission(self, session_id, tool_call, options, **kwargs):
            handle.record("permission.denied", channel="acp.client.permission")
            outcome = _permission(handle, handle.stream.permission)
            return RequestPermissionResponse.model_validate(dict(outcome=outcome))

        async def _unsupported(self, *args, **kwargs):
            raise RequestError.method_not_found("client operation not enabled")

        read_text_file = write_text_file = create_terminal = terminal_output = _unsupported
        wait_for_terminal_exit = kill_terminal = release_terminal = ext_method = _unsupported
        create_elicitation = mcp_message = _unsupported

        async def session_update(self, session_id, update, **kwargs):
            t = handle.stream
            raw = t.current
            try:
                bump(handle.wire_stats, "callback_started")
                t.on_update(session_id, update, raw)
            except Exception as error:
                from ..communication import ContentError

                t.stop(
                    error.code if isinstance(error, (ProtocolFault, ContentError)) else "callback_failed"
                )
            finally:
                bump(handle.wire_stats, "callback_finished")
                t.done.set()

    return RestrictedClient()


class BoundedTransport:
    def __init__(self, handle):
        self.h = handle
        self.options = handle.options
        self.writer, self.reader = handle.proc.stdin, handle.proc.stdout
        self.sent = None
        self.sequence = None
        self.raw_result = None
        self.current = None
        self.permission = None
        self.done = asyncio.Event()
        self.awaiting = None
        self.fatal = False
        self.closed = False
        self.closing_response = None
        self.side = dict(
            idle=0, late=0, updates={}, denied=0, permission=0, discarded=0, handled=0, rejected=0
        )
        self.side_bytes = 0
        self.side_frames = 0
        self.started = None
        self.last = None

    def stop(self, code):
        self.h.fault = self.h.fault or code
        self.h.invalidate(self.h.fault)
        self.fatal = True

    def on_update(self, sid, update, obj):
        h = self.h
        valid(h.session_id == sid and update.session_update == obj["sessionUpdate"], "foreign_update")
        if obj["sessionUpdate"] == "agent_message_chunk":
            self.last = time.monotonic_ns()
            block = obj["content"]
            if h.config:
                identifier = obj.get("messageId")
                if type(identifier) is str and identifier not in h.selector.ids:
                    valid(
                        len(h.message_ids) + len(h.selector.ids) < h.options.identifiers,
                        "identifier_limit",
                    )
                h.selector.accept(block, identifier)
                if h.display:
                    # Stream progress, not answer bodies or identifiers.
                    h.display.offer(
                        dict(
                            kind="agent_message_chunk",
                            source="peer_reported",
                            value=dict(blocks=h.selector.count, bytes=h.selector.decoded),
                        ),
                        h.wire_stats["display"],
                    )
            if block.get("type") == "text":
                text = block["text"]
                valid(type(text) is str, "text_invalid")
                h.text_seen = True
                h.length += len(text)
                h.bytes_seen += len(text.encode())
                valid(
                    h.length
                    <= (
                        h.limits.response_chars
                        if h.limits
                        else h.config.max_characters if h.config else 1_000_000
                    )
                    and (not h.limits or h.bytes_seen <= h.limits.response_bytes),
                    "response_overflow",
                )
                if not h.config and text:
                    h.parts.append(text)
            elif not h.config:
                raise ProtocolFault("content_not_admitted")
        if h.config:
            _report(h, update, obj["sessionUpdate"], obj)

    async def send(self, message):
        m = message.get("method")
        h = self.h
        closing = h.closing or h.material_closed
        if m is None and "error" in message:
            message = dict(message, error=dict(code=message["error"]["code"], message="Request refused"))
        if m == "initialize":
            message["params"]["clientCapabilities"] = client_caps(h)
        if m == "session/prompt":
            valid(message["params"]["prompt"] == h.expected, "prompt_changed")
            valid(not h.tainted and not h.fault, "invalid_session")
        raw = encode(message) + b"\n"
        if m in ("session/prompt", "session/new", "initialize", "session/set_config_option"):
            valid(len(raw) <= self.options.frame_bytes, "outbound_frame_limit")
            valid(
                len(raw) + h.wire_stats["sent_bytes"] <= self.options.turn_bytes, "outbound_byte_limit"
            )
            # No intervening await between the final authority check and write.
            h._before_use()
            if m == "session/prompt" and h.admit:
                h.admit("prompt")
            elif h.admit and (
                m == "session/set_config_option"
                or m == "session/new"
                and (h.options.instructions or h.options.config)
            ):
                h.admit(m)
        if m is not None and "id" in message:
            self.sent = m
            self.sequence = message["id"]
            self.raw_result = None
        if m == "session/prompt":
            self.started = time.monotonic_ns()
            self.last = None
        self.writer.write(raw)
        if m == "session/new":
            h.evidence["setup"].update(new_sent=True, append_sent="systemPrompt" in message["params"])
        if m == "session/set_config_option":
            h.evidence["setup"]["config_sent"].append(message["params"]["configId"])
        if m == "session/prompt":
            h.wire_stats["prompt_sent"] = True
        if m == "session/cancel":
            h.cancel_sent = True
        if m == "$/cancel_request":
            h.request_cancel = True
            h.cancel_scope = self.sent
        if m == "session/close":
            h.close_sent = True
        if not closing:
            bump(h.wire_stats, "sent_frames")
            bump(h.wire_stats, "sent_bytes", len(raw))
        try:
            await self.writer.drain()
            if m is None and self.permission is not None:
                if closing:
                    bump(self.side, "permission")
                result = message.get("result", {}).get("outcome", {}).get("outcome")
                if not closing:
                    bump(
                        h.wire_stats["permission"],
                        "reject_once" if result == "selected" else "cancelled",
                    )
                if h.cancel_needed and not h.cancel_sent:
                    await h.conn.cancel(session_id=h.session_id)
        finally:
            if m is None:
                self.done.set()

    def _response(self, msg):
        h = self.h
        valid(
            self.sent is not None and type(msg["id"]) is int and msg["id"] == self.sequence,
            "foreign_response",
        )
        valid(("result" in msg) != ("error" in msg), "invalid_response")
        response_after_cancel = self.sent == "session/prompt" and h.material_closed and h.interrupted
        if "error" in msg:
            err = msg["error"]
            valid(type(err) is dict and type(err.get("code")) is int and type(err.get("message")) is str)
            if response_after_cancel:
                self.side["response_after_cancel"] = (
                    "request_cancelled" if err["code"] == -32800 else "error"
                )
            elif self.sent == "session/close":
                self.closing_response = "already_absent" if err["code"] == -32002 else "error"
            else:
                h.fault = h.fault or (
                    "auth_required"
                    if err["code"] == -32000
                    else "request_cancelled" if err["code"] == -32800 else "rpc_error"
                )
            msg["error"] = dict(code=err["code"], message="Peer refused")
        else:
            result = msg["result"]
            if self.sent == "initialize":
                _handshake(result)
            elif self.sent == "session/new":
                valid(type(result) is dict and label(result.get("sessionId")), "invalid_session")
            elif self.sent == "session/prompt":
                valid(type(result) is dict and result.get("stopReason") in STOPS, "invalid_response")
                if response_after_cancel:
                    self.side["response_after_cancel"] = result["stopReason"]
                else:
                    h.evidence["stop_reason"] = result["stopReason"]
                if "usage" in result:
                    bump(h.wire_stats["suppressed"], "response_usage")
            elif self.sent == "session/close":
                self.closing_response = (
                    "acknowledged"
                    if (
                        type(result) is dict
                        and set(result) <= {"_meta"}
                        and (result.get("_meta") is None or type(result["_meta"]) is dict)
                    )
                    else "invalid"
                )
            if self.sent in {"initialize", "session/new", "session/set_config_option"}:
                self.raw_result = result
        if self.sent == "session/prompt" and not response_after_cancel:
            stats = h.wire_stats
            h.material_closed = True
            stats["terminal_seq"] = stats["frames"]
            stats["tail_ns"] = time.monotonic_ns() - (self.last or self.started)
        self.sent = None

    async def _finish(self):
        if self.awaiting is None:
            return
        h = self.h
        if not self.done.is_set():
            # SDK callback registration happens in a sibling task. The remaining
            # admission interval, never a sleep heuristic, bounds that handoff.
            deadline = getattr(h, "attempt_deadline", None) if h.operation_id else None
            try:
                async with asyncio.timeout_at(deadline):
                    await self.done.wait()
            except TimeoutError:
                raise ProtocolFault("callback_missing") from None
        self.current = self.permission = None
        if self.awaiting in ("callback", "side"):
            bump(
                h.wire_stats if self.awaiting == "callback" else self.side,
                "rejected" if self.fatal else "handled",
            )
        self.awaiting = None

    def _classify(self, msg, side):
        from acp.schema import SessionNotification, RequestPermissionRequest

        h = self.h
        s = h.wire_stats
        valid(type(msg) is dict and msg.get("jsonrpc") == "2.0")
        if "method" not in msg:
            self._response(msg)
            return "handled"
        method = msg["method"]
        valid(label(method) and not ({"result", "error"} & msg.keys()))
        params = msg.get("params", {})
        valid(type(params) is dict)
        # Opaque metadata must never shadow typed SDK arguments during dispatch.
        params.pop("_meta", None)
        if "id" in msg:
            valid(type(msg["id"]) in (str, int), "invalid_request")
            if method == "session/request_permission":
                self.permission = params
                try:
                    approved = RequestPermissionRequest.model_validate(params)
                    valid(len(approved.options) == len(params["options"]), "bad_permission")
                except Exception:
                    # A malformed offer cannot be selected, even if a permissive
                    # SDK normalized a surviving option into a plausible choice.
                    self.permission = dict(sessionId=params.get("sessionId"), options=[])
                    msg["params"] = dict(
                        sessionId=h.session_id or "missing",
                        toolCall={"toolCallId": "opaque"},
                        options=[],
                    )
            else:
                bump(self.side if side else s, "denied")
            self.done.clear()
            return "pending"
        if method == "$/cancel_request":
            return "handled"
        if method != "session/update":
            if not side:
                bump(
                    s["suppressed"],
                    (
                        method
                        if method in ("auth/status_update", "elicitation/complete", "mcp/message")
                        else "unknown_notification"
                    ),
                )
            return "discarded"
        obj = params.get("update")
        valid(type(obj) is dict)
        kind = obj.get("sessionUpdate")
        if not h.config and kind is None and "toolCallId" in obj:
            return "discarded"  # legacy nonmaterial, never an answer
        valid(kind in UPDATES, "unknown_update")
        bump((self.side if side else s)["updates"], kind)
        material = kind == "agent_message_chunk"
        if side or h.operation_id is None or self.sent != "session/prompt":
            bump(self.side, "late" if h.material_closed else "idle")
            if material or params.get("sessionId") != h.session_id:
                h.fault = "late_material" if material else "foreign_update"
                h.invalidate("idle_or_wrong_session_text" if not h.config else h.fault)
            elif h.config and kind in {"config_option_update", "current_mode_update"}:
                model = SessionNotification.model_validate(params)
                _report(h, model.update, kind, obj)
            elif h.config and kind in {"tool_call_update", "tool_call"}:
                model = SessionNotification.model_validate(params)
                valid(model.update.session_update == kind, "invalid_update")
                bump(self.side, "tool_progress" if kind == "tool_call_update" else "tool_start")
            return "discarded"
        valid(params.get("sessionId") == h.session_id, "foreign_update")
        if h.config and kind in {
            "agent_thought_chunk",
            "user_message_chunk",
            "cursor_update",
            "prompt_suggestions_update",
            "compaction_update",
            "compaction_summary_chunk",
            "subagent_update",
            "session_message",
            "session_message_chunk",
        }:
            bump(s["suppressed"], kind)
            return "discarded"
        model = SessionNotification.model_validate(params)
        valid(model.session_id == h.session_id and model.update.session_update == kind, "invalid_update")
        if h.config and kind in (
            "plan",
            "plan_update",
            "available_commands_update",
            "tool_call",
            "tool_call_update",
        ):
            normalized = model.update.model_dump(mode="json", by_alias=True, exclude_unset=True)
            for k in ("status", "kind", "name", "title"):
                if k in obj and obj[k] is not None and normalized.get(k) != obj[k]:
                    bump(s["loss"], "tools")
                    valid("tools" not in h.options.project, "projection_loss")
                    obj.pop(k)
            for k in ("entries", "availableCommands", "locations", "content"):
                if obj.get(k) is not None:
                    valid(
                        type(obj[k]) is list and len(obj[k]) == len(normalized.get(k, [])),
                        "metadata_loss",
                    )
            if kind == "plan_update":
                valid(
                    len(obj["plan"].get("entries", ())) == len(normalized["plan"].get("entries", ())),
                    "metadata_loss",
                )
        if kind == "agent_message_chunk" and obj["content"].get("annotations") is not None:
            norm = model.update.content.model_dump(by_alias=True, mode="json", exclude_unset=True)
            valid(
                safe(obj["content"]["annotations"]) == safe(norm.get("annotations")),
                "invalid_annotations",
            )
        self.current = obj
        self.done.clear()
        return "pending"

    async def receive(self):
        h = self.h
        side = False
        counting = False
        try:
            while not self.closed:
                await self._finish()
                if self.fatal:
                    return None
                try:
                    raw = await self.reader.readuntil(b"\n")
                except asyncio.IncompleteReadError as exc:
                    if not exc.partial:
                        if self.sent and not h.closing:
                            self.stop("eof")
                        return None
                    if not (h.material_closed or h.closing):
                        bump(h.wire_stats, "frames")
                        bump(h.wire_stats, "bytes", len(exc.partial))
                        counting = True
                    raise ProtocolFault("partial_frame") from None
                except asyncio.LimitOverrunError as exc:
                    if not (h.material_closed or h.closing):
                        bump(h.wire_stats, "frames")
                        bump(h.wire_stats, "bytes", exc.consumed)
                        h.wire_stats["partial_bytes"] = True
                        counting = True
                    raise ProtocolFault("frame_limit") from None
                side = h.material_closed or h.closing
                s = h.wire_stats
                if side:
                    self.side_frames += 1
                    self.side_bytes += len(raw)
                    counting = True
                    valid(
                        self.side_frames <= self.options.frame_count
                        and self.side_bytes <= self.options.turn_bytes,
                        "idle_limit",
                    )
                else:
                    bump(s, "frames")
                    bump(s, "bytes", len(raw))
                    counting = True
                    s["peak_frame"] = max(s["peak_frame"], len(raw))
                    valid(
                        s["frames"] <= self.options.frame_count
                        and s["bytes"] <= self.options.turn_bytes,
                        "turn_limit",
                    )
                    if self.started is not None and s["first_ns"] is None:
                        s["first_ns"] = time.monotonic_ns() - self.started
                valid(len(raw) <= self.options.frame_bytes, "frame_limit")
                msg = json.loads(
                    raw.decode("utf-8"),
                    object_pairs_hook=_unique,
                    parse_float=_number,
                    parse_constant=_number,
                )
                status = self._classify(msg, side)
                if status == "pending":
                    self.awaiting = "side" if side else "callback"
                    if not side:
                        s["peak_pending"] = 1
                elif not side:
                    bump(s, status)
                else:
                    bump(self.side, status)
                counting = False
                if status != "discarded":
                    return msg
            return None
        except Exception as err:
            if counting or self.awaiting:
                bump(self.side if (side or self.awaiting == "side") else h.wire_stats, "rejected")
                self.awaiting = None
            if h.closing:
                if self.sent == "session/close":
                    self.closing_response = "invalid"
            else:
                self.stop(err.code if isinstance(err, ProtocolFault) else "invalid_frame")
            return None

    async def close(self):
        self.closed = True
        self.writer.close()
        await self.writer.wait_closed()


def client_caps(h):
    session = {}
    if h.options.notices:
        session["notices"] = {}
    if any(type(v) is bool for _, v in h.options.config):
        session["configOptions"] = {"boolean": {}}
    return {"session": session} if session else {}


async def connect(h, requirements, operation_id):
    from acp import connect_to_agent
    from acp.schema import ClientCapabilities, Implementation, SystemPrompt, TextContentBlock

    h.stream = BoundedTransport(h)
    h.conn = connect_to_agent(restricted_client(h), h.stream, use_unstable_protocol=False)
    info = {"name": "RatchetWorks ACP adapter", "version": "16.5"}
    setup = h.evidence["setup"]
    setup.update(client_capabilities=client_caps(h), client_info=info)
    await h.conn.initialize(
        protocol_version=1,
        client_capabilities=ClientCapabilities.model_validate(client_caps(h)),
        client_info=Implementation(**info),
    )
    raw = h.stream.raw_result
    h.stream.raw_result = None
    h.version = 1
    h.reported = raw.get("agentCapabilities", {})
    setup.update(protocol_version=1, agent_info=_identity(raw.get("agentInfo")))
    h.record("executor.initialized", operation_id=operation_id, protocol_version=1)
    feature_check(h, requirements)
    # No omnivorous capability snapshot. Retain only normalized registered leaves.
    h.receipt_capabilities = {
        k: f["peer"] for k, f in setup["features"].items() if f["presence"] != "missing"
    }
    if not h.config:
        # Preserve the original field spelling of the legacy receipt.
        from acp.schema import AgentCapabilities

        h.receipt_capabilities = safe(
            AgentCapabilities.model_validate(h.reported).model_dump(mode="json", exclude_none=True)
        )
    h._before_use()
    instructions = None
    if h.options.instructions:
        instructions = SystemPrompt(
            mode="append", content=[TextContentBlock(text=x) for x in h.options.instructions]
        )
    session = await h.conn.new_session(cwd=h.profile.cwd, mcp_servers=[], system_prompt=instructions)
    h.session_id = session.session_id
    h.evidence["session_id"] = h.session_id
    h._history("executor.session_created", session_id=h.session_id)
    h.record("executor.session_created", operation_id=operation_id)
    setup.update(session_created=True, instructions=h.options.declaration()["instructions"])
    if h.config and h.stream.raw_result.get("modes") is not None:
        h.mode = h.stream.raw_result["modes"].get("currentModeId")
        valid(label(h.mode), "mode_invalid")
    if h.config and (h.options.config or h.stream.raw_result.get("configOptions")):
        offered = _options(h.stream.raw_result.get("configOptions"))
        for key, value in h.options.config:
            valid(key in offered, "config_unavailable")
            kind, previous, values = offered[key]
            valid(
                type(value) is type(previous) and (kind == "boolean" or value in values),
                "config_unavailable",
            )
            h._before_use()
            await h.conn.set_config_option(config_id=key, session_id=h.session_id, value=value)
            actual = _options(h.stream.raw_result.get("configOptions"))
            valid(
                set(offered) <= set(actual) and all(actual[k][0] == offered[k][0] for k in offered),
                "config_incomplete",
            )
            valid(
                all(
                    type(actual[k][1]) is type(v) and actual[k][1] == v
                    for k, v in {**setup["config"], key: value}.items()
                ),
                "config_mismatch",
            )
            setup["config"][key] = value
            setup["config_accepted"].append(key)
            offered = actual
        h.option_snapshot = offered
        if h.options.config:
            h.reported_state["config"] = dict(setup["config"])
            h.reported_at["config"] = 1
            valid(len(encode(h.reported_state)) <= h.options.summary_bytes, "projection_loss")
    h.stream.raw_result = None
    h.setup = deepcopy(setup)


async def perform_prompt(h, text):
    from acp.schema import PromptRequest
    from ..outcomes import AgentReceipt

    if h.config:
        from ..communication import prepare_prompt

        blocks = prepare_prompt(text, h.config, h.binding)
        if h.options.observer and h.display is None:
            h.display = Display(h.options)
    else:
        blocks = [dict(type="text", text=text)]
    request = PromptRequest.model_validate(dict(sessionId=h.session_id, prompt=blocks))
    h.expected = blocks
    h.record("executor.prompt_entered")
    response = await h.conn.prompt(session_id=h.session_id, prompt=request.prompt)
    h.interrupted = False
    h._before_use()
    valid(
        not h.tainted and not h.closing and not h.fault and h.proc.returncode is None, "invalid_session"
    )
    valid(response.stop_reason == "end_turn", response.stop_reason)
    if h.config:
        raw = h.selector.finish()
        valid(len(h.message_ids) + len(h.selector.ids) <= h.options.identifiers, "identifier_limit")
        h.message_ids.update(h.selector.ids)
        h.evidence.update(
            selected=h.selector.summary(),
            reported=deepcopy(h.reported_state),
            reported_at=dict(h.reported_at),
        )
    else:
        valid(h.text_seen, "missing_answer")
        raw = "".join(h.parts)
    valid(
        not (h.key is not None or h.limits and h.limits.require_nonblank) or bool(raw.strip()),
        "empty_message",
    )
    if h.options.project:
        valid(
            all(
                k in h.reported_state and (k == "config" or h.reported_at[k] == h.ordinal + 1)
                for k in h.options.project
            ),
            "projection_missing",
        )
        raw = encode(
            dict(
                answer=json.loads(raw) if h.config.blocks else raw,
                peer_reported={k: h.reported_state[k] for k in h.options.project},
            )
        ).decode()
    h.ordinal += 1
    h.evidence.update(
        complete=True,
        reason="end_turn",
        wire=snapshot(h.wire_stats),
        result_sha256=sha256(raw.encode()).hexdigest(),
    )
    return raw, AgentReceipt(
        binding=h.binding,
        profile_id=h.profile.id,
        session_id=h.session_id,
        protocol_version=h.version,
        capabilities=deepcopy(h.receipt_capabilities),
        stop_reason=response.stop_reason,
        operation_id=h.operation_id,
        session_key=h.key,
        incarnation_id=h.incarnation_id,
        turn_ordinal=h.ordinal,
        evidence=deepcopy(h.evidence) if h.config else None,
    )


async def cancel_pending(h, limits):
    if (
        h.interrupted
        and h.conn
        and h.session_id
        and not h.cancel_sent
        and h.wire_stats["prompt_sent"]
        and not h.material_closed
    ):
        try:
            # Enter synchronously through the SDK before its queued request-ID
            # cancel task can race a terminal -32800 response on this loop.
            async with asyncio.timeout(limits.cancel_seconds):
                await h.conn.cancel(session_id=h.session_id)
        except Exception:
            pass


async def retirement(h, limits):
    if h.display:
        h.display.close()
    await cancel_pending(h, limits)
    if not h.session_id or not h.conn or h.tainted or h.interrupted or h.proc.returncode is not None:
        return "skipped"
    if not h.evidence["setup"]["features"].get("sessionCapabilities.close", {}).get("admitted"):
        return "unsupported"
    try:
        # Healthy retirement uses the signalling slot instead of session/cancel.
        # The independent connection-close/terminate/kill bounds remain intact.
        await asyncio.wait_for(
            h.conn.close_session(session_id=h.session_id),
            min(limits.cancel_seconds, limits.close_seconds, h.options.close_seconds),
        )
    except TimeoutError:
        return "timeout" if h.close_sent else "skipped"
    except Exception:
        pass
    return (h.stream.closing_response or "lost") if h.close_sent else "skipped"

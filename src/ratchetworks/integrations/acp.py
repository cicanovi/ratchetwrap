"""ACP v1 stdio: one child, one connection, one conversation per handle.

Delegate the protocol to the official SDK; local trust is not confinement.
"""

import asyncio
import os
import time
from copy import deepcopy
from contextlib import suppress
from pathlib import Path
from uuid import uuid4

from .._custody import Lease
from ..exceptions import OperationTimeout
from ..nodes.agent import TransportLimits
from ..budget import positive_seconds
from . import _acp_v1 as v1
from ._acp_options import WireOptions, audit_wire


class NegotiatedFeatureMissing(RuntimeError):
    pass


class CleanupUnconfirmed(RuntimeError):
    pass


_CLEANUP_SECONDS = 2.0


async def join_owned(task):
    """Join a bounded owned task despite cancellation of this waiter.

    Cancellation remains observable; never cancel the owned task or uncancel
    its caller. A task cancelled independently still propagates cancellation.
    """
    interrupted = None
    while not task.done():
        try:
            await asyncio.shield(task)
        except asyncio.CancelledError as exc:
            interrupted = interrupted or exc
        except BaseException:
            if interrupted is None:
                raise
            break
    if interrupted is not None:
        # Retrieve task failure too, without replacing caller cancellation.
        with suppress(BaseException):
            task.result()
        raise interrupted
    return task.result()


async def _cleanup(proc, conn, session_id, interrupted, limits=None):
    """Return observed cleanup facts; never substitute cleanup for failure."""
    limits = limits or TransportLimits()
    connection_closed = conn is None
    kill_sent = False
    if interrupted and conn is not None and session_id is not None:
        with suppress(Exception):
            await asyncio.wait_for(conn.cancel(session_id=session_id), limits.cancel_seconds)
    if conn is not None:
        try:
            await asyncio.wait_for(conn.close(), limits.close_seconds)
            connection_closed = True
        except Exception:
            pass
    if proc is not None:

        async def discard_tail():
            # An oversized stdout frame can pause StreamReader independently
            # of direct process exit. Resume it only after the RPC owner has
            # stopped. No retained bytes and no waiting for inherited writers.
            while await proc.stdout.read(8192):
                pass

        drain = (
            asyncio.create_task(discard_tail())
            if connection_closed and getattr(proc, "stdout", None) is not None
            else None
        )
        if proc.stdin is not None:
            with suppress(Exception):
                proc.stdin.close()
        if proc.returncode is None:
            with suppress(Exception):
                proc.terminate()
        try:
            await asyncio.wait_for(proc.wait(), limits.terminate_seconds)
        except Exception:
            if proc.returncode is None:
                try:
                    proc.kill()
                    kill_sent = True
                except Exception:
                    pass
            with suppress(Exception):
                await asyncio.wait_for(proc.wait(), limits.kill_seconds)
        finally:
            if drain is not None:
                drain.cancel()
                with suppress(Exception, asyncio.CancelledError):
                    await drain
    return {
        "direct_child_exited": proc is None or proc.returncode is not None,
        "connection_closed": connection_closed,
        "kill_sent": kill_sent,
    }


class SessionHandle:
    """Private, single-loop owned transport. No authority or implicit restart."""

    def __init__(self, binding, profile, incarnation_id, key=None, observe=None):
        self.binding, self.profile, self.incarnation_id, self.key = binding, profile, incarnation_id, key
        self.observe = observe
        self.history = None
        self.intent_recorded = False
        self.proc = self.conn = self.session_id = self.spawn_task = None
        self.reported = self.receipt_capabilities = {}
        self.version = None
        self.ordinal = 0
        self.operation_id = None
        self.parts, self.length = [], 0
        self.tainted = False
        self.interrupted = False
        self.close_task = None
        self.closing = False
        self.acquisition_uncertain = False
        self.text_seen, self.bytes_seen = False, 0
        self.limits = profile.transport
        self.lease = None
        self.live_bounds = ()
        self.diagnostic_task = None
        self.config = profile.communication
        self.options = self.config.wire if self.config else WireOptions()
        self.admit = self.display = self.stream = self.setup = self.selector = self.fault = None
        self.material_closed = self.cancel_needed = self.cancel_sent = self.request_cancel = False
        self.close_sent = self.busy = False
        self.cancel_scope = None
        self.reported_state = {}
        self.reported_at = {}
        self.message_ids = set()
        self.option_snapshot = self.mode = None
        self.evidence = {}
        self.wire_stats = v1.observations(self.options)

    async def _drain_stderr(self):
        # Count a bounded prefix, then continue draining without retaining
        # payloads, samples or value-derived hashes.
        budget = self.limits.diagnostic_bytes
        counted, overflow = 0, False
        while chunk := await self.proc.stderr.read(8192):
            remaining = budget - counted
            overflow |= len(chunk) > remaining
            counted += min(len(chunk), remaining)
        return dict(category="stderr", counted_bytes=counted, exceeded=overflow)

    def _supervise_stderr(self):
        if (
            self.diagnostic_task is None
            and self.proc is not None
            and self.limits
            and self.limits.diagnostic_bytes
        ):
            self.diagnostic_task = asyncio.create_task(self._drain_stderr())

    def _before_use(self):
        if self.lease is not None:
            self.lease.require(*self.live_bounds)
            now = asyncio.get_running_loop().time()
            if (
                now >= self.attempt_deadline
                or getattr(self, "startup_deadline", None) is not None
                and now >= self.startup_deadline
            ):
                raise OperationTimeout("ACP time budget expired")

    def record(self, kind, *, operation_id=..., **data):
        if self.observe is None:
            return
        op = self.operation_id if operation_id is ... else operation_id
        # Preserve the original compact active fresh permission event shape.
        if self.key is not None or kind != "permission.denied":
            data.update(binding=self.binding, session_key=self.key, incarnation_id=self.incarnation_id)
        self.observe(kind, operation_id=op, **data)

    def _history(self, kind, **data):
        if self.history is not None:
            self.history(
                kind,
                {
                    **data,
                    "binding": self.binding,
                    "session_key": self.key,
                    "incarnation_id": self.incarnation_id,
                },
            )

    def invalidate(self, reason, *, operation_id=...):
        if not self.tainted and not self.closing:
            self.tainted = True
            self.record("executor.session_tainted", operation_id=operation_id, reason=reason)

    @property
    def available(self):
        return (
            not self.tainted
            and not self.closing
            and self.session_id is not None
            and self.proc is not None
            and self.proc.returncode is None
        )

    async def open(self, requirements, operation_id):
        if self.profile.trusted_local is not True or not Path(self.profile.cwd).is_dir():
            raise ValueError("trusted local endpoint and existing workspace required")
        launch = {"limit": min(self.options.frame_bytes, self.options.turn_bytes)}
        stderr = asyncio.subprocess.DEVNULL
        if self.limits is not None:
            launch["env"] = {key: os.environ[key] for key in self.limits.environment_keys}
            if self.limits.diagnostic_bytes:
                stderr = asyncio.subprocess.PIPE
        self._before_use()
        if self.history is not None:
            from .._durable import process_identity

            record = {} if self.lease is None else {"lease": self.lease.declaration()}
            self._history(
                "executor.acquisition_intent",
                operation_id=operation_id,
                coordinator=process_identity(),
                **record,
            )
            self.intent_recorded = True
        self._before_use()

        async def acquire():
            # Admission lives in the owner task, not before its scheduling yield.
            self._before_use()
            if self.admit:
                self.admit("spawn")
            return await asyncio.create_subprocess_exec(
                *self.profile.command,
                cwd=self.profile.cwd,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.PIPE,
                stderr=stderr,
                **launch,
            )

        self.spawn_task = asyncio.create_task(acquire())
        # The handle owns acquisition even if its awaiting operation is cancelled.
        self.proc = await asyncio.shield(self.spawn_task)
        self._supervise_stderr()
        if self.history is not None:
            self._history("executor.spawned", child_identity=process_identity(self.proc.pid))
        self.record("executor.spawned", operation_id=operation_id, kind_name="acp")
        self._before_use()
        await v1.connect(self, requirements, operation_id)

    async def prompt(self, text, operation_id):
        if not self.available or self.operation_id is not None:
            raise RuntimeError("session unavailable")
        self.operation_id = operation_id
        self.parts, self.length = [], 0
        self.text_seen, self.bytes_seen = False, 0
        self.interrupted = True
        try:
            self._before_use()
            return await v1.perform_prompt(self, text)
        except asyncio.CancelledError:
            self.invalidate("prompt_interrupted_or_invalid")
            await v1.cancel_pending(self, self.limits or TransportLimits())
            self.material_closed = True
            raise
        except BaseException:
            self.invalidate("prompt_interrupted_or_invalid")
            raise
        finally:
            self.operation_id = self.expected = None
            self.parts = []

    async def turn(self, text, operation_id, timeout, requirements):
        from ..exceptions import EntryClosed
        from ..communication import ContentError

        if self.busy or self.closing or self.tainted:
            raise RuntimeError("session unavailable")
        self.busy = True
        try:
            v1.start_attempt(self, operation_id)
            v1.preflight(self, text, requirements)
            if self.session_id is not None:
                v1.feature_check(self, requirements)
            return await self._turn(text, operation_id, timeout, requirements)
        except BaseException as exc:
            # A lifecycle publication can fail inside the adapter. Preserve
            # the coordinator's original storage error and sealed state.
            from .._durable import DurableRunError
            if isinstance(exc, DurableRunError):
                raise
            reason = (
                exc.code
                if isinstance(exc, (v1.ProtocolFault, ContentError))
                else (
                    "local_cancelled"
                    if isinstance(exc, asyncio.CancelledError)
                    else (
                        "timeout"
                        if isinstance(exc, OperationTimeout)
                        else "entry_closed" if isinstance(exc, EntryClosed) else "transport_failure"
                    )
                )
            )
            if self.session_id is not None:
                self.invalidate("transport_failure", operation_id=operation_id)
            if self.stream and self.stream.awaiting == "callback":
                self.stream.awaiting = None
                v1.bump(self.wire_stats, "rejected")
                if reason == "timeout":
                    reason = "callback_missing"
            self.evidence.update(
                complete=False, reason=self.fault or reason, wire=v1.snapshot(self.wire_stats)
            )
            if self.selector:
                self.evidence.update(
                    selected=self.selector.summary(),
                    reported=deepcopy(self.reported_state),
                    reported_at=dict(self.reported_at),
                )
            if isinstance(
                exc,
                (
                    OperationTimeout,
                    EntryClosed,
                    NegotiatedFeatureMissing,
                    ContentError,
                    v1.ProtocolFault,
                    asyncio.CancelledError,
                ),
            ) or not isinstance(exc, Exception):
                raise
            raise v1.ProtocolFault(self.evidence["reason"]) from None
        finally:
            self.busy = False
            self.selector = None

    async def _turn(self, text, operation_id, timeout, requirements):
        timeout = positive_seconds(timeout)
        if self.limits is not None:
            if self.lease is None:
                self.lease = Lease(time.monotonic, self.limits)
            timeout = min(timeout, self.lease.require(*self.live_bounds))
            self.lease.idle = None
        started = asyncio.get_running_loop().time()
        self.attempt_deadline = started + timeout
        turn = asyncio.timeout_at(self.attempt_deadline)
        startup = None
        try:
            async with turn:
                if self.session_id is None:
                    if self.limits is None:
                        await self.open(requirements, operation_id)
                    else:
                        startup = asyncio.timeout_at(started + self.limits.startup_seconds)
                        self.startup_deadline = startup.when()
                        try:
                            async with startup:
                                await self.open(requirements, operation_id)
                                self._before_use()
                        finally:
                            self.startup_deadline = None
                reply = await self.prompt(text, operation_id)
                if self.lease is not None:
                    self.lease.start_idle()
                return reply
        except TimeoutError as exc:
            self.invalidate("transport_failure", operation_id=operation_id)
            if turn.expired() or (startup is not None and startup.expired()):
                raise OperationTimeout("ACP time budget expired") from exc
            raise
        except BaseException:
            self.invalidate("transport_failure", operation_id=operation_id)
            raise

    def emergency_stop(self):
        # Best-effort only if loop shutdown interrupts the owned finalizer.
        if self.proc is not None:
            if self.proc.stdin is not None:
                with suppress(Exception):
                    self.proc.stdin.close()
            if self.proc.returncode is None:
                with suppress(Exception):
                    self.proc.kill()

    async def _close(self, operation_id):
        self.closing = True
        self.operation_id = None
        acquired = self.spawn_task is not None
        if self.proc is None and self.spawn_task is not None:
            # A completed pre-launch lease check can itself raise TimeoutError.
            # Inspect completion separately from the bounded ownership join.
            done, _ = await asyncio.wait(
                {self.spawn_task},
                timeout=self.limits.spawn_join_seconds if self.limits else _CLEANUP_SECONDS,
            )
            if not done or self.spawn_task.cancelled():
                self.acquisition_uncertain = True
                self.spawn_task.cancel()
            else:
                try:
                    self.proc = self.spawn_task.result()
                except Exception:
                    # Observed launch failure, no acquired child.
                    acquired = False
        self._supervise_stderr()
        status = await v1.retirement(self, self.limits or TransportLimits())
        args = (self.proc, self.conn, self.session_id, False)
        facts = await _cleanup(*args, self.limits) if self.limits else await _cleanup(*args)
        if self.diagnostic_task:
            # Never wait on a descriptor inherited by another process.
            if not self.diagnostic_task.done():
                self.diagnostic_task.cancel()
            try:
                summary = await self.diagnostic_task
            except (Exception, asyncio.CancelledError):
                summary = dict(category="incomplete", counted_bytes=None, exceeded=None)
            self.record("executor.diagnostics", operation_id=operation_id, **summary)
        if self.limits is not None and not acquired:
            facts["not_acquired"] = True
        if self.acquisition_uncertain:
            facts["direct_child_exited"] = False
        if self.stream and self.stream.awaiting == "side":
            self.stream.awaiting = None
            v1.bump(self.stream.side, "rejected")
        self.evidence["closure"] = dict(
            session_close=status,
            session_cancel=self.cancel_sent,
            request_cancel=self.request_cancel,
            cancel_scope=self.cancel_scope,
            close_sent=self.close_sent,
            descendants="unknown",
            side=(
                dict(self.stream.side, frames=self.stream.side_frames, bytes=self.stream.side_bytes)
                if self.stream
                else {}
            ),
            **facts,
        )
        confirmed = facts["direct_child_exited"] and facts["connection_closed"]
        if self.limits and self.history is not None and self.intent_recorded:
            # Bind both independent observations to the same acknowledged
            # revision as the corresponding resource successor.
            self.record("executor.release_facts", operation_id=operation_id, **facts)
        self._history("executor.cleanup_observed", **facts)
        if acquired or self.acquisition_uncertain:
            self.record("executor.cleanup_observed", operation_id=operation_id, **facts)
        return acquired or self.acquisition_uncertain, confirmed

    async def close(self, operation_id=None):
        if self.close_task is None:
            self.close_task = asyncio.create_task(self._close(operation_id))
        return await join_owned(self.close_task)


async def exchange(binding, profile, prompt, timeout, *, requirements=(), observe=None):
    """Standalone fresh exchange; shares the managed transport implementation."""

    def report(kind, *, operation_id, **data):
        if observe is not None:
            observe(kind, **data)

    handle = SessionHandle(binding, profile, uuid4().hex, observe=report)
    primary = False
    try:
        raw, receipt = await handle.turn(prompt, uuid4().hex, timeout, requirements)
    except BaseException:
        primary = True
        raise
    finally:
        try:
            _, confirmed = await handle.close()
        except BaseException:
            if not primary:
                raise
        else:
            if not confirmed and not primary:
                raise CleanupUnconfirmed("direct-child or connection cleanup unconfirmed")
    if handle.config:
        receipt = receipt.model_copy(update={"evidence": deepcopy(handle.evidence)})
    return raw, receipt

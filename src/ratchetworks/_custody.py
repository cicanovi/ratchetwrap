"""Private live leases and the public, observation-only child fact.

A lease is never renewed or reconstructed on takeover. Persisted identity
describes a past obligation, not permission to act on the associated PID.
"""
from dataclasses import dataclass
import math
import os


@dataclass(frozen=True, slots=True)
class ChildObservation:
    """Observation of a direct child only. Connection release is independent."""
    run_id: str
    revision: int
    incarnation_id: str
    direct_child_exited: bool | None
    source: str


def _child_fact(coordinator, child):
    from ._durable import process_identity
    here = process_identity()
    if not here or not coordinator or not child:
        return None, "missing_identity"
    for expected in (coordinator, child):
        if (expected.get("machine_boot") != here["machine_boot"]
                or expected.get("pid_namespace") != here["pid_namespace"]):
            return None, "different_domain"
        if any(type(expected.get(k)) is not int or expected[k] < 0 for k in ("pid", "start_ticks")):
            return None, "invalid_identity"
    # A missing procfs entry alone is insufficient. Observe the same
    # incarnation without reaping, signalling, opening or joining a session.
    pid = child["pid"]
    if pid <= 0 or process_identity(pid) != child:
        return None, "unverified_incarnation"
    if here != coordinator:
        return None, "different_coordinator"
    try:
        status = os.waitid(os.P_PID, pid, os.WEXITED | os.WNOHANG | os.WNOWAIT)
    except (OSError, OverflowError, AttributeError):
        return None, "no_wait_witness"
    if process_identity(pid) != child:
        return None, "changed_incarnation"
    if status is not None and status.si_pid == pid:
        return True, "waitid_wnowait"
    return None, "exit_unobserved"


def observe_child(store, run_id, incarnation_id):
    """Read authenticated history and return a direct-exit observation.

    A positive live observation is possible on Linux in the original parent
    for a waitable child. Identity gaps, foreign hosts and gone processes
    confer no authority. This never changes the run or closes an obligation.
    """
    from ._durable import SQLiteStore
    if not isinstance(store, SQLiteStore):
        raise ValueError("an admitted local store is required")
    checkpoint, data = store._read(run_id)
    fact = data["resources"].get(incarnation_id)
    if fact is None:
        raise ValueError("no such resource incarnation")
    if fact.get("not_acquired") is True:
        exited, source = None, "not_acquired"
    elif fact["direct_child_exited"] is True:
        exited, source = True, "acknowledged_cleanup"
    else:
        exited, source = _child_fact(fact["identity"].get("coordinator"), fact.get("child"))
    return ChildObservation(run_id, checkpoint.revision, incarnation_id, exited, source)


class Lease:
    """Lower at birth, upper at check. Even a witnessed delay before spawn counts."""

    def __init__(self, clock, limits, revision=None):
        self.clock = clock
        self.limits = limits
        self.revision = revision
        self.origin = self._lower()
        self.expires = self.origin + limits.lease_seconds
        if not math.isfinite(self.expires) or self.expires <= self.origin:
            raise ValueError("lease deadline is not representable")
        self.idle = None

    def _lower(self):
        return self.clock.interval()[0] if hasattr(self.clock, "interval") else self.clock()

    def declaration(self):
        return dict(origin=self.origin, expires=self.expires, seconds=self.limits.lease_seconds,
                    domain=self.clock.domain, revision=self.revision)

    def remaining(self, *additional):
        deadline = min(t for t in (self.expires, self.idle, *additional) if t is not None)
        if hasattr(self.clock, "interval"):
            # Classification and remaining credit must use a single observation.
            lo, hi = self.clock.interval()
            if lo < deadline and (self.clock.unknown or deadline <= hi):
                return None
            return deadline - hi
        return deadline - self.clock()

    def require(self, *additional):
        from .exceptions import OperationTimeout
        seconds = self.remaining(*additional)
        if seconds is None:
            raise RuntimeError("resource clock uncertain")
        if seconds <= 0:
            raise OperationTimeout("resource lease expired")
        return seconds

    def start_idle(self):
        if self.limits.idle_seconds is not None:
            self.idle = self._lower() + self.limits.idle_seconds

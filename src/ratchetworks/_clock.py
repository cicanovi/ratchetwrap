"""Private durable Linux clock: upper/lower elapsed interval, not UTC expiry."""
import math
import os
from pathlib import Path
import sys
import time
import zlib


_PROOF_BYTES = 4 * 1024 * 1024


def _proof_bound(limit):
    if type(limit) is not int or not 0 < limit < sys.maxsize:
        raise ValueError("invalid kernel proof byte cap")
    return limit


def _boot_namespace(proof_bytes=_PROOF_BYTES):
    """Identify the real Linux boot-time domain, including single-domain kernels.

    A missing namespace link alone is never proof. Require the running
    kernel's own procfs configuration to positively rule out time namespaces.
    In that case the immutable configuration inode names the kernel-wide
    domain. Machine and boot identities are always checked separately.
    """
    _proof_bound(proof_bytes)
    try:
        ns = os.stat("/proc/self/ns/time")
    except FileNotFoundError:
        import gzip
        with open("/proc/config.gz", "rb", opener=_no_follow) as raw:
            config = os.fstat(raw.fileno())
            if config.st_dev != os.stat("/proc/self/ns").st_dev:
                raise ValueError("clock configuration is not on the current procfs")
            with gzip.GzipFile(fileobj=raw) as stream:
                data = stream.read(proof_bytes + 1)
            if (len(data) > proof_bytes
                    or b"# CONFIG_TIME_NS is not set" not in data.splitlines()
                    or b"CONFIG_TIME_NS=" in data):
                raise ValueError("kernel-wide clock domain not established")
            # Negative device tag keeps these identities disjoint from nsfs.
            return -config.st_dev, config.st_ino
    return ns.st_dev, ns.st_ino


def _no_follow(path, flags):
    return os.open(path, flags | os.O_NOFOLLOW)


def domain(proof_bytes=_PROOF_BYTES):
    try:
        machine = Path("/etc/machine-id").read_text(encoding="ascii").strip()
        boot = Path("/proc/sys/kernel/random/boot_id").read_text(encoding="ascii").strip()
        namespace = _boot_namespace(proof_bytes)
    except (OSError, UnicodeError, EOFError, zlib.error) as exc:
        raise ValueError("durable clock identity unavailable") from exc
    if not machine or not boot:
        raise ValueError("missing clock identity")
    return [machine, boot, *namespace]


def utc_bound(value):
    if value is not None and (type(value) not in (int, float)
                              or not 0 <= value <= sys.float_info.max):
        raise ValueError("UTC error bound must be finite and nonnegative")
    return None if value is None else float(value)


def _sample():
    before = time.clock_gettime(time.CLOCK_BOOTTIME)
    wall = time.time()
    after = time.clock_gettime(time.CLOCK_BOOTTIME)
    if not all(math.isfinite(v) for v in (before, wall, after)) or after < before:
        raise ValueError("invalid clock sample")
    return after, wall, after - before


class _DurableClock:
    """Logical run time with a conservative interval.

    Same-domain boot time measures elapsed including suspend. Across domains
    only explicit bounded UTC trust can advance a time-sensitive interval.
    Unknown history is never reset by taking another checkpoint.
    """
    def __init__(self, bound, saved=None, *, bounded=False, prefix=None, proof_bytes=_PROOF_BYTES):
        self.bound = utc_bound(bound)
        self.domain = domain() if proof_bytes == _PROOF_BYTES else domain(proof_bytes)
        self.boot_anchor, self.wall_anchor, self.wall_slack = _sample()
        self.last_boot = self.boot_anchor
        self.lo = self.hi = 0.0
        self.unknown = False
        self._held = False
        self._bridge = self._staged = None
        self._protected_crossing = bounded and saved is not None and saved["domain"] != self.domain
        if saved is not None:
            self.lo, self.hi = saved["lower"], saved["upper"]
            self.unknown = saved["unknown"]
            if saved["domain"] == self.domain:
                # A raw sample can lag time already charged. Only a verified
                # chain can recover a peak observed between acknowledgments.
                peak = prefix[4] if prefix else (None if saved["unknown"] else saved["boottime"])
                self._held = peak is None and bounded
                delta = self.boot_anchor - (peak if peak is not None else self.boot_anchor)
                if delta < 0 or peak is None:
                    self.unknown = True
                    if bounded and peak is not None:
                        self.last_boot = self.boot_anchor = peak
                else:
                    self.lo += delta
                    self.hi += delta
            elif (saved["domain"][0] == self.domain[0] and self.bound is not None
                  and saved["utc_bound"] is not None):
                delta = self.wall_anchor - saved["wall"]
                error = self.bound + saved["utc_bound"]
                lower = delta - error - saved["wall_slack"]
                upper = delta + error + self.wall_slack
                if upper < 0:
                    self.unknown = True
                else:
                    self.lo += max(0.0, lower)
                    self.hi += max(0.0, upper)
                # Only this restore paired two trusted UTC samples. The
                # predecessor, not a later regression, determines reset rights.
                self._bridge = (saved, error, self.unknown and not bounded)
            else:
                self.unknown = True
            if self.unknown and not bounded:
                # No historical time authority remains. A later request can use
                # a new relative interval. Preserve uncertainty for inspection.
                self.lo = self.hi
        self.history_unknown = self.unknown or bool(saved and saved.get("history_unknown"))
        if not bounded:
            self.unknown = False

    def _elapsed(self, now):
        if not math.isfinite(now):
            raise ValueError('invalid boot sample')
        if now < self.last_boot:
            # Keep the established interval. Do not count a second time
            # while a regressed sample catches up to the high-water mark.
            self.unknown = self.history_unknown = True
        else:
            self.last_boot = now
        return 0.0 if self._held else self.last_boot - self.boot_anchor

    def interval(self):
        if self._staged is not None:
            return self._staged["lower"], self._staged["upper"]
        delta = self._elapsed(time.clock_gettime(time.CLOCK_BOOTTIME))
        return self.lo + delta, self.hi + delta

    def __call__(self):
        return self.interval()[1]

    def uncertain(self, bound):
        if bound is None:
            return False
        lo, hi = self.interval()
        # A known lower bound can establish expiry even with an unknown upper.
        return lo < bound and (self.unknown or bound <= hi)

    def stage_takeover(self):
        # Finalize once, before deriving holds. A failed publication seals
        # this private handle, including its unacknowledged sample.
        if self._staged is None:
            self._staged = self._checkpoint()

    def acknowledge_takeover(self):
        if self._staged is not None:
            # A protected unknown crossing has no recoverable peak in
            # this domain. Neither this handle nor a cold reader may
            # count later boot progress from the last raw reading.
            if self._protected_crossing and self.unknown:
                self.lo, self.hi = self.interval()
                self._held = True
            self._staged = self._bridge = None

    def release(self, acknowledged):
        """Start a new relative interval after the last protection was cleared.

        Never change the acknowledged sample. Only a future checkpoint can
        record this transition, and historical uncertainty is irreversible.
        """
        if self.unknown and self._staged is None:
            self.lo = self.hi = acknowledged['upper']
            self.last_boot = self.boot_anchor = acknowledged['boottime']
            self.unknown = self._held = self._protected_crossing = False

    def snapshot(self):
        if self._staged is not None:
            return self._staged.copy()
        # A standalone writer emits consecutive samples. Durable takeover
        # instead keeps the staged value until the store acknowledges it.
        sample = self._checkpoint()
        self._bridge = None
        return sample

    def _checkpoint(self):
        now, wall, slack = _sample()
        delta = self._elapsed(now)
        lower, upper = self.lo + delta, self.hi + delta
        if self._bridge is not None:
            old, error, reset = self._bridge
            displacement = wall - old["wall"]
            precision = 4 * max(math.ulp(x) for x in (
                old["boottime"], old["lower"], old["upper"], now, lower, upper,
                old["wall"], wall))
            if upper - old["upper"] + precision < displacement:
                # Even a positive boot tail can conceal lost progress.
                # Cover the full predecessor-to-save UTC envelope once.
                # No additional lower credit across a protected boundary.
                upper = old["upper"] + max(0., displacement + error + slack)
                if reset:
                    lower = upper
                self.lo, self.hi, self.boot_anchor = lower, upper, self.last_boot
                self.unknown = self.history_unknown = True
        return {"domain": self.domain, "boottime": now, "wall": wall, "wall_slack": slack,
                "utc_bound": self.bound, "lower": lower, "upper": upper,
                "unknown": self.unknown, "history_unknown": self.history_unknown}


_SAMPLE = frozenset('domain boottime wall wall_slack utc_bound lower upper unknown history_unknown'.split())


def check_sample(root):
    """Only contradictions visible in this compact checkpoint."""
    c = root['clock']
    def number(x):
        return type(x) is float and math.isfinite(x) and x >= 0
    if type(c) is not dict or c.keys() != _SAMPLE:
        raise ValueError('clock sample shape')
    d = c['domain']
    if (type(d) is not list or len(d) != 4 or any(type(x) is not str or not x.strip() for x in d[:2])
            or any(type(x) is not int for x in d[2:]) or d[3] <= 0
            or any(not number(c[k]) for k in ('lower', 'upper', 'boottime', 'wall_slack'))
            or type(c['wall']) is not float or not math.isfinite(c['wall'])
            or c['wall_slack'] > c['boottime']
            or (c['utc_bound'] is not None and not number(c['utc_bound']))
            or type(c['unknown']) is not bool or type(c['history_unknown']) is not bool
            or (c['unknown'] and not c['history_unknown']) or c['lower'] > c['upper']
            or not number(root['start']) or root['start'] > c['upper']
            or (root['deadline'] is not None and (not number(root['deadline']) or root['deadline'] < root['start']))):
        raise ValueError('invalid durable clock sample')


def _bridge(old, current, low, high, tol):
    """Eliminate the unrecorded restore sample and nonnegative boot tail.

    With x = restore wall displacement + tail, y = x + restore slack,
    the writer adds max(tail, x-error-old_slack) and y+error. The
    restore and checkpoint UTC windows must admit the same end instant.
    A raw regression can conceal an earlier peak. A known end sample
    also bounds restore slack + tail by its boot reading.
    """
    error = old['utc_bound'] + current['utc_bound']
    wall = current['wall'] - old['wall']
    precision = max(tol, 4 * math.ulp(max(abs(old['wall']), abs(current['wall']))))
    y = high - error
    if current['unknown'] and wall < low and abs(high - low) <= tol:
        # Negative wall step held at restore, followed by a boot tail.
        return True
    if y + precision < wall - error or low > wall + error + current['wall_slack'] + precision:
        return False
    ceiling = wall + current['wall_slack'] + error
    # Only a non-regressed end sample bounds the restore boot and
    # subsequent peak. In a held interval its raw value is a lower
    # bound on the (unrecorded) peak. Still require both UTC windows,
    # the exact width relation and a nonnegative tail on either face.
    boot = math.inf if current['unknown'] else current['boottime']
    # Lower contribution clipped to zero. At tail=low we may choose
    # any x in the intersection. Include a negative held wall step.
    x_max = min(y, low + error + old['wall_slack'], ceiling)
    if low <= boot + tol and y - x_max <= boot - low + precision:
        return True
    # With a positive lower contribution x is fixed. A zero tail
    # maximizes the available slack. Width cannot be forged by using
    # clock precision as a tolerance for elapsed arithmetic.
    x = low + error + old['wall_slack']
    return x <= ceiling + precision and -tol <= y - x <= boot + tol


def _reset_bridge(old, current, high, tol):
    """Can a free UTC restore reach this exact upper endpoint?

    A negative restore step adds nothing. Otherwise only an already
    uncertain predecessor permits collapse. In that case the lower
    contribution is lost, but the upper still has to fit both UTC windows
    and the combined restore slack and boot tail.
    """
    wall = current['wall'] - old['wall']
    boot = math.inf if current['unknown'] else current['boottime']
    if wall < high and high <= boot + tol:
        return True
    error = old['utc_bound'] + current['utc_bound']
    precision = max(tol, 4 * math.ulp(max(abs(old['wall']), abs(current['wall']))))
    return (old['unknown'] and wall <= high + precision
            and high <= wall + 2 * error + current['wall_slack'] + boot + precision)


def clock_prefix(prior, root, definition, limits, *, custody=False):
    """Validate one acknowledged boundary, retaining O(1) previous state."""
    check_sample(root)
    start, deadline, c = root['start'], root['deadline'], root['clock']
    turns, dispatches, named, duration = definition['budget']
    expected = dict(turns=turns, dispatches=dispatches, named=named, deadline_seconds=duration)
    if prior is None:
        from ._codec import ordered_bytes
        if (type(limits) is not dict or limits.keys() != expected.keys()
                or any(ordered_bytes(limits[k]) != ordered_bytes(v) for k, v in expected.items())
                or duration is not None and (type(duration) not in (float, int)
                    or not math.isfinite(duration) or duration <= 0)):
            raise ValueError('clock declaration differs from run.started')
    if (deadline != (None if duration is None else start + duration)
            or c['utc_bound'] != definition['utc_bound']
            or prior is not None and (start, deadline) != prior[:2]):
        raise ValueError('clock contract changed')
    peak = None if c['unknown'] else c['boottime']
    if prior is not None:
        old, pending, watermark = prior[2:]
        bounded = deadline is not None or pending
        if (c['lower'] < old['lower'] or c['upper'] < old['upper']
                or old['history_unknown'] and not c['history_unknown']
                or old['unknown'] and bounded and not c['unknown']):
            raise ValueError('lost clock evidence')
        low, high = (c[k] - old[k] for k in ('lower', 'upper'))
        tol = 4 * max(math.ulp(x[k]) for x in (old, c) for k in ('boottime', 'lower', 'upper'))
        # Protection applies at restore. A regression *after* a lawful
        # reset can set unknown again before the first acknowledgment.
        exact = not bounded and c['history_unknown'] and c['lower'] == c['upper']
        # Without a later regression the entire boot tail must fit
        # between a nonnegative anchor and the recorded end reading.
        tail_fits = c['unknown'] or high <= c['boottime'] + tol
        if old['domain'] == c['domain']:
            if watermark is None:
                if abs(low - high) > tol and not exact:
                    raise ValueError('clock held width')
                if not c['unknown'] and not (exact and tail_fits):
                    raise ValueError('unproved clock reset')
            else:
                progress = c['boottime'] - watermark
                # A new origin must be below the prior peak, unless the
                # predecessor was already uncertain. A hidden peak can
                # exceed the raw reading, never fall below it.
                free = exact and tail_fits
                if free and old['unknown']:
                    free = high + tol >= progress
                elif free:
                    # Replay the nearest regressed origin. Subtracting
                    # rounded endpoints can lose a real one-ULP step.
                    latest = math.nextafter(watermark, 0.)
                    minimum = max(0., c['boottime'] - latest)
                    free = watermark > 0 and old['upper'] + minimum <= c['upper']
                if c['unknown']:
                    if abs(low - high) <= tol and low + tol >= progress:
                        # Keep the high-water mark when ordinary continuity
                        # is possible. After a width collapse there is no
                        # unique peak to infer from the lower endpoint.
                        peak = max(c['boottime'], watermark + low if low > progress + tol else watermark)
                    elif not free:
                        raise ValueError('clock displaced interval')
                elif not free and (progress < 0 or abs(low - progress) > tol or abs(high - progress) > tol):
                    raise ValueError('clock elapsed continuity')
        elif old['domain'][0] != c['domain'][0] or None in (old['utc_bound'], c['utc_bound']):
            if not c['history_unknown'] or bounded and not c['unknown']:
                raise ValueError('untrusted clock transition')
            if (bounded and abs(low - high) > tol) or (not bounded and not exact):
                raise ValueError('untrusted clock width')
            # This writer branch adds only one boot displacement.
            # Compare the rounded maximum directly. The old machine's
            # boot precision has no bearing on this limit.
            if not c['unknown'] and c['upper'] > old['upper'] + c['boottime']:
                raise ValueError('untrusted clock tail')
        elif not (exact and _reset_bridge(old, c, high, tol)):
            if high + tol < low:
                raise ValueError('trusted clock narrowed')
            if (not bounded and old['unknown']) or not _bridge(old, c, low, high, tol):
                raise ValueError('infeasible trusted clock bridge')
    pending = root['request'] is not None
    if definition.get('format') == 3:
        pending = custody or root['attempt'] is not None or (pending and root['request']['expires_at'] is not None)
    return start, deadline, c, pending, peak

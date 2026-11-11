"""
JitteredScheduler: moves each holder to a new item at last + I + J, with J
drawn from DEAD, renews the lane lease, withdraws holders whose items can no
longer be shown safe, and redraws every deadline on restore (S4c).
"""

import logging
import threading
import time
from typing import Callable, Dict, List, Optional, Tuple

from dead.coord.params import DEFAULT_JITTER_FRACTION, MAX_POLL_GAP_S, POLL_BUDGET_S, WAKE_CAP_S, max_gap_s
from dead.coord.pool import CoordinatedPool, Holder

logger = logging.getLogger(__name__)


class JitteredScheduler:
    """Fires each holder at its own jittered deadline and keeps the member safe between draws."""

    def __init__(
        self,
        pool: CoordinatedPool,
        holders: List[Holder],
        health=None,
        lease=None,
        startup_timeout_s: float = 10.0,
        withdraw_unsafe: bool = True,
        poll_gap_s: float = MAX_POLL_GAP_S,
        restore_jump_s: float = 2.0,
        jitter_s: Optional[float] = None,
        draw: Optional[Callable[[Holder, Optional[float]], object]] = None,
    ):
        self.pool = pool
        self.holders = holders
        # What firing does: move the holder to a new item. Defaults to
        # pool.draw; wrap it to act on the new item (rebind a listener, say).
        self.draw = draw if draw is not None else pool.draw
        self.running = False
        self.thread: Optional[threading.Thread] = None
        # DEAD v2.0 fail-loud design (dead/client/health.py): health records
        # failures and withdrawals; lease is a LaneLease when lanes are
        # leased; startup waits this long for DEAD before refusing to start.
        self.health = health
        self.lease = lease
        self.startup_timeout_s = startup_timeout_s
        # Withdraw holders whose items can no longer be shown safe (lanes).
        # Disabling it exists only to measure what withdrawal prevents.
        self.withdraw_unsafe = withdraw_unsafe
        # Longest gap between polls; withdrawal happens this far ahead of the
        # deadline. Simulations in scaled time set it accordingly.
        self.poll_gap_s = poll_gap_s
        # Restore detection (S4c). A VM restore resumes this process with no
        # event, so start() alone never sees it. Triggers: a jump between the
        # wall clock and the monotonic clock larger than restore_jump_s (a
        # heuristic: hypervisors differ in how they correct guest time), an
        # explicit hook (request_restore: SIGUSR1 or POST /restore, say), and
        # lease fork detection (LaneLease.on_fork), the slow backstop.
        self.restore_jump_s = restore_jump_s
        self._last_clocks: Optional[Tuple[float, float]] = None
        self.pending_restore: Optional[str] = None
        self.restores: List[Tuple[float, str]] = []
        # Firing times (S3). 0: the legacy shared poll, every due holder
        # fires at the first poll after last + I. All holders of a member then
        # share one poll process, and since each deadline restarts from the
        # poll it fired at, holders that once fire together stay together: the
        # schedules collapse into a few clusters, and
        # watching one holder shows when the others move. With jitter_s = R,
        # each holder fires at its own last + I + J, J ~ U[0, R] drawn from
        # DEAD per draw, and _loop sleeps until the next such time (at most
        # WAKE_CAP_S, so leases and withdrawal keep their cadence). The
        # longest gap between draws is then I + R plus one wake, which the
        # lane quarantine must cover (dead.coord.params.max_gap_s). None
        # picks R = DEFAULT_JITTER_FRACTION of the longest interval.
        if jitter_s is None:
            jitter_s = DEFAULT_JITTER_FRACTION * max((h.interval_s for h in holders), default=0.0)
        self.jitter_s = jitter_s
        self._check_quarantine()
        # A fork or loss of the lease means this member may be a clone, so redraw
        # its deadlines (S4c), unless the caller set on_fork. One a scheduler set
        # is replaced, so a rebuilt scheduler (or a copied lease) gets it.
        if lease is not None:
            current = getattr(lease, "on_fork", False)
            if current is None or isinstance(getattr(current, "__self__", None), JitteredScheduler):
                lease.on_fork = self._lease_forked
        self.holder_jitter: Dict[str, float] = {}
        self._resume_holder = 0
        # Wall clock while the scheduler runs for real, so _guard can check
        # lane safety after a DEAD call; None in simulations.
        self._guard_clock: Optional[Callable[[], float]] = None

    def _context(self, purpose: str) -> dict:
        """
        DEAD context for a scheduler draw: its purpose, plus the lease's
        instance tag. With DEAD cloned alongside the member (and the kernel
        generator too), two copies get equal outputs for requests with equal
        context. Separating purposes means a restore redraw on one copy
        cannot coincide with an ordinary request on the other and put them
        back in step; the tag separates them for good once each has a lease.
        """
        tag = getattr(self.pool, "instance_tag", "")
        return {"context": f"{purpose}|{tag}" if tag else purpose}

    def _start_offset(self, holder: Holder, timeout_s: Optional[float] = None) -> float:
        """
        Random offset in [0, interval_s] for the S4c fix.

        This runs on restore, exactly when a clone may share the kernel
        generator's state with its original, so a provider that could fall
        over to the OS CSPRNG (DEAD) is not allowed to: it retries DEAD for
        timeout_s (startup_timeout_s by default) and then raises.
        """
        provider = self.pool.provider
        interval = holder.interval_s
        if timeout_s is None:
            timeout_s = self.startup_timeout_s
        if not getattr(provider, "remote", False):
            # Local providers have no remote source to lose.
            return provider.get_jitter(interval, jitter_fraction=1.0, **self._context("restore")) - interval
        deadline = time.time() + timeout_s
        while True:
            try:
                offset = (
                    provider.get_jitter(interval, jitter_fraction=1.0, allow_fallback=False, **self._context("restore"))
                    - interval
                )
            except Exception as e:
                if self.health is not None:
                    self.health.failure("start_offset", e, time.time())
                if time.time() >= deadline:
                    raise RuntimeError(
                        f"DEAD unreachable for {self.startup_timeout_s:.0f} s at startup; refusing to "
                        f"start with possibly cloned local entropy (S4c): {e}"
                    ) from e
                time.sleep(0.5)
                continue
            if self.health is not None:
                self.health.success("start_offset", time.time())
            return offset

    def _fire_jitter(self, holder: Holder) -> float:
        """This holder's J for its current deadline (0 in shared-poll mode)."""
        if not self.jitter_s:
            return 0.0
        j = self.holder_jitter.get(holder.id)
        if j is None:
            R = self.jitter_s
            # Falls over to the OS CSPRNG with a recorded signal, as poll jitter does.
            j = self.pool.provider.get_jitter(R, jitter_fraction=1.0, **self._context(f"fire:{holder.id}")) - R
            self.holder_jitter[holder.id] = j
            self._guard()
        return j

    def next_due(self) -> Optional[float]:
        """Earliest time a holder falls due (per-holder mode), or None."""
        times = [
            h.history[-1][1] + h.interval_s + self._fire_jitter(h)
            for h in self.holders
            if h.history and h.item is not None
        ]
        return min(times) if times else None

    def on_restore(self, now: float, reason: str, timeout_s: Optional[float] = None):
        """
        S4c fix: invalidate inherited snapshot deadlines. Without this, two
        clones restored from the same snapshot share every holder's last draw
        time and fire their first draw after resume at the same moment. An
        independent random offset per holder per clone makes them diverge at
        once. Raises if DEAD stays unreachable for timeout_s.
        """
        for holder in self.holders:
            if holder.history:
                offset = self._start_offset(holder, timeout_s)
                # back-date the last draw, so the next one falls at a random point of the interval
                last_item, _ = holder.history[-1]
                holder.history[-1] = (last_item, now - offset)
                self._guard()
            self.holder_jitter.pop(holder.id, None)
        self.restores.append((now, reason))
        if reason != "start":
            logger.warning(f"Restore detected ({reason}): deadlines redrawn")

    def request_restore(self, reason: str = "hook"):
        """Ask for on_restore at the next poll. Safe from a signal handler."""
        self.pending_restore = reason

    def _check_restore(self, now: float, mono: Optional[float] = None):
        reason = None
        if mono is not None:
            if self._last_clocks is not None:
                wall0, mono0 = self._last_clocks
                if abs((now - wall0) - (mono - mono0)) > self.restore_jump_s:
                    reason = "clock_jump"
            self._last_clocks = (now, mono)
        if self.pending_restore:
            reason, self.pending_restore = self.pending_restore, None
        if reason is None:
            return
        try:
            # One attempt: blocking the poll loop would stall lease renewals.
            self.on_restore(now, reason, timeout_s=0)
        except RuntimeError as e:
            # Deadlines stay as they were, which a clone may share; say so.
            if self.health is not None:
                self.health.failure("restore", e, now)
            else:
                logger.critical(f"Restore ({reason}) could not redraw deadlines: {e}")

    def _check_quarantine(self):
        if getattr(self.pool, "lanes", None) is None or not self.holders:
            return  # an unconfigured pool has no lanes to protect; start() checks again
        gap = max_gap_s(max(h.interval_s for h in self.holders), self.jitter_s, self.poll_gap_s)
        if self.pool.quarantine_s < gap:
            raise ValueError(
                f"pool quarantine_s {self.pool.quarantine_s} is below the longest gap between draws {gap:.2f} "
                f"(interval, jitter_s {self.jitter_s}, one poll): an item could reach a new lane while its "
                "old holder still has it"
            )

    def _lease_forked(self, now: float, reason: str):
        self.request_restore(reason)

    def start(self):
        self._check_quarantine()
        # Raises if DEAD stays unreachable; the scheduler then never
        # starts (fail loud), rather than drawing a clone-shared offset.
        self.on_restore(time.time(), "start")
        self.running = True
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()
        logger.info("Scheduler started")

    def stop(self):
        self.running = False
        if self.thread:
            self.thread.join()
        logger.info("Scheduler stopped")

    def _due(self, holder: Holder, now: float) -> bool:
        if holder.item is None and getattr(self.pool, "lanes", None) is not None:
            return True  # withdrawn or never placed: retry every poll
        last = holder.history[-1][1] if holder.history else 0.0
        if self.jitter_s:
            # Same expression as next_due, so a wake at that time fires.
            return now >= last + holder.interval_s + self._fire_jitter(holder)
        return now - last >= holder.interval_s

    def poll_once(self, now: float, fire: Optional[Callable[[Holder], None]] = None, mono: Optional[float] = None):
        """
        One scheduler poll: apply any restore trigger, renew the lane lease,
        fire every holder that is due, then withdraw any holder whose item
        can no longer be shown safe. `fire` defaults to self.fire (wall
        clock); simulations pass a function that fires at their own `now`.
        `mono` is the monotonic clock read alongside `now`, for the
        clock-jump restore check.
        """
        # On the wall clock, safety is also checked between blocking steps:
        # with DEAD dropping packets every attempt blocks, and one check per
        # poll let another member take an item this one still held.
        # Simulated time does not pass inside a poll, so simulations keep the
        # single check at the end and their results are unchanged.
        wall = fire is None
        if fire is None:
            fire = self.fire
            started = time.monotonic()

            def clock() -> float:
                return now + (time.monotonic() - started)

        else:

            def clock() -> float:
                return now

        outer, self._guard_clock = self._guard_clock, clock if wall else None
        try:
            self._guard()
            self._check_restore(now, mono)
            if self.lease is not None:
                self.lease.tick(now, self.holders)
                self._guard()
            # A pass cut short resumes where it stopped, so a holder that always
            # fails cannot starve the ones after it.
            first = self._resume_holder if self._resume_holder < len(self.holders) else 0
            self._resume_holder = 0
            for holder in self.holders[first:] + self.holders[:first]:
                if clock() - now >= POLL_BUDGET_S:  # _due can block too (fire jitter)
                    self._resume_holder = self.holders.index(holder)
                    break
                if not self._due(holder, now):
                    continue
                fire(holder)
                self._guard()
            self.enforce_lane_safety(clock())
        finally:
            self._guard_clock = outer

    def _guard(self):
        """After a step that may have blocked on DEAD: check lane safety (wall clock only)."""
        if self._guard_clock is not None:
            self.enforce_lane_safety(self._guard_clock())

    def enforce_lane_safety(self, now: float):
        """
        Under lane coordination, a holder may only keep an item while no
        other member can take it (CoordinatedPool.safe_until). If this member
        cannot move the holder in time (DEAD unreachable, lane exhausted),
        withdraw it one poll before that deadline: a withdrawn holder is a
        visible availability loss, a duplicate item is a silent S2 failure.
        """
        if not self.withdraw_unsafe or getattr(self.pool, "lanes", None) is None:
            return
        for holder in self.holders:
            if holder.item and now + self.poll_gap_s >= self.pool.safe_until(holder):
                self.pool.withdraw(holder, now)
                if self.health is not None:
                    self.health.withdrawn(holder.id, now, "item cannot be shown safe from other members")
                else:
                    logger.critical(f"Holder {holder.id} withdrawn: item cannot be shown safe")

    def _loop(self):
        while self.running:
            self.poll_once(time.time(), mono=time.monotonic())

            if self.jitter_s:
                # Per-holder firing: wake when the next holder is due, and in
                # any case after U[0.5, 1.0] s drawn from DEAD. That draw is
                # what keeps a DEAD outage visible within a wake: without
                # it, DEAD would be called only at draws, up to I + R apart.
                # Wakes that fire nothing are not observable.
                self._guard_clock = time.time
                try:
                    cap = time.time() + self.pool.provider.get_jitter(
                        WAKE_CAP_S / 2, jitter_fraction=1.0, **self._context("poll")
                    )
                    self._guard()
                    due = self.next_due()
                finally:
                    self._guard_clock = None
                now = time.time()
                # A holder still due after poll_once failed to draw: it retries at
                # the next wake, as a withdrawn holder does. Sleeping until a due
                # time already past spun against DEAD whenever DEAD failed fast.
                wake = cap if due is None or due <= now else min(due, cap)
                time.sleep(max(0.0, wake - now))
                continue
            # Shared poll every U[1.0, 1.5] s (S3). A DEAD provider falls over
            # to the OS CSPRNG if DEAD is unreachable, and records it.
            sleep_time = self.pool.provider.get_jitter(1.0, jitter_fraction=0.5, **self._context("poll"))
            time.sleep(sleep_time)

    def fire(self, holder: Holder):
        self.fire_at(holder, None)

    def fire_at(self, holder: Holder, now: Optional[float] = None):
        stamp = time.time() if now is None else now
        try:
            old = holder.item
            new = self.draw(holder, now)
            logger.info(f"Holder {holder.id}: {old} -> {new}")
        except Exception as e:
            logger.error(f"Draw failed for holder {holder.id}: {e}")
            if self.health is not None:
                self.health.failure("allocation", e, stamp)
            return
        self.holder_jitter.pop(holder.id, None)  # fresh J for the next deadline
        if self.health is not None:
            self.health.success("allocation", stamp)
            self.health.restored(holder.id, stamp)

import logging
import threading
import time
from typing import Callable, Dict, List, Optional, Tuple

from dead.coord.pool import HostRecord, VIPPool

logger = logging.getLogger("mutation_scheduler")

# Longest gap between two polls: _loop sleeps get_jitter(1.0, 0.5), at most
# 1.5 s, plus a margin for DEAD round trips during a poll. (Per-host mode
# wakes at least every WAKE_CAP_S, so the same bound holds.)
MAX_POLL_GAP_S = 1.5 + 1.0
WAKE_CAP_S = 1.0


class MutationScheduler:
    def __init__(
        self,
        vip_pool: VIPPool,
        hosts: List[HostRecord],
        health=None,
        lease=None,
        startup_timeout_s: float = 10.0,
        withdraw_unsafe: bool = True,
        poll_gap_s: float = MAX_POLL_GAP_S,
        restore_jump_s: float = 2.0,
        mutation_jitter_s: Optional[float] = None,
    ):
        self.vip_pool = vip_pool
        self.hosts = hosts
        self.running = False
        self.thread = None
        # DEAD v2.0 fail-loud design (dead/client/health.py): health records
        # failures and withdrawals; lease is a membership.LaneLease when lanes
        # are leased; startup waits this long for DEAD before refusing to start.
        self.health = health
        self.lease = lease
        self.startup_timeout_s = startup_timeout_s
        # Withdraw hosts whose addresses can no longer be shown safe (lanes).
        # Disabling it exists only to measure what withdrawal prevents.
        self.withdraw_unsafe = withdraw_unsafe
        # Longest gap between polls; withdrawal happens this far ahead of the
        # deadline. Simulations in scaled time set it accordingly.
        self.poll_gap_s = poll_gap_s
        # Restore detection (S4c). A VM restore resumes this process with no
        # event, so start() alone never sees it. Triggers: a jump between the
        # wall clock and the monotonic clock larger than restore_jump_s (a
        # heuristic: hypervisors differ in how they correct guest time), an
        # explicit hook (request_restore: SIGUSR1 or POST /restore), and lease
        # fork detection (membership.LaneLease.on_fork), the slow backstop.
        self.restore_jump_s = restore_jump_s
        self._last_clocks: Optional[Tuple[float, float]] = None
        self.pending_restore: Optional[str] = None
        self.restores: List[Tuple[float, str]] = []
        # Firing times (S3). None: the legacy shared poll, every due host
        # fires at the first poll after last + I. All hosts on a replica then
        # share one poll process, and since each deadline restarts from the
        # poll it fired at, hosts that once fire together stay together: the
        # schedules collapse into a few clusters within an hour (E10), and
        # watching one host shows when the others mutate. With
        # mutation_jitter_s = R, each host fires at its own last + I + J,
        # J ~ U[0, R] drawn from DEAD per mutation, and _loop sleeps until the
        # next such time (at most WAKE_CAP_S, so leases and withdrawal keep
        # their cadence). The longest mutation gap is then I + R plus one wake,
        # which the lane quarantine must cover (app.default_quarantine_s).
        self.mutation_jitter_s = mutation_jitter_s
        self.host_jitter: Dict[str, float] = {}

    def _context(self, purpose: str) -> dict:
        """
        DEAD context for a scheduler draw: its purpose, plus the lease's
        instance tag. With DEAD cloned alongside the controller (and the
        kernel generator too), two copies get equal outputs for requests with
        equal context. Separating purposes means a restore redraw on one copy
        cannot coincide with an ordinary request on the other and put them
        back in step; the tag separates them for good once each has a lease.
        """
        tag = getattr(self.vip_pool, "instance_tag", "")
        return {"context": f"{purpose}|{tag}" if tag else purpose}

    def _start_offset(self, host: HostRecord, timeout_s: Optional[float] = None) -> float:
        """
        Random offset in [0, mutation_interval_s] for the S4c fix.

        This runs on restore, exactly when a clone may share the kernel
        generator's state with its original, so a provider that could fall
        over to the OS CSPRNG (DEAD) is not allowed to: it retries DEAD for
        timeout_s (startup_timeout_s by default) and then raises.
        """
        provider = self.vip_pool.entropy_provider
        interval = host.mutation_interval_s
        if timeout_s is None:
            timeout_s = self.startup_timeout_s
        if not hasattr(provider, "lease_acquire"):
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

    def _fire_jitter(self, host: HostRecord) -> float:
        """This host's J for its current deadline (0 in shared-poll mode)."""
        if not self.mutation_jitter_s:
            return 0.0
        j = self.host_jitter.get(host.host_id)
        if j is None:
            R = self.mutation_jitter_s
            # Falls over to the OS CSPRNG with a recorded signal, as poll jitter does.
            j = (
                self.vip_pool.entropy_provider.get_jitter(
                    R, jitter_fraction=1.0, **self._context(f"fire:{host.host_id}")
                )
                - R
            )
            self.host_jitter[host.host_id] = j
        return j

    def next_due(self) -> Optional[float]:
        """Earliest time a host falls due (per-host mode), or None."""
        times = [
            h.history[-1][1] + h.mutation_interval_s + self._fire_jitter(h)
            for h in self.hosts
            if h.history and h.current_vip is not None
        ]
        return min(times) if times else None

    def on_restore(self, now: float, reason: str, timeout_s: Optional[float] = None):
        """
        S4c fix: invalidate inherited snapshot deadlines.
        Without this, two clones restored from the same snapshot
        share an identical host.history[-1][1] timestamp and fire
        their first post-resume mutation at the exact same moment.
        Drawing an independent random offset per host per clone
        ensures divergence immediately after resume.
        Raises if DEAD stays unreachable for timeout_s.
        """
        for host in self.hosts:
            if host.history:
                offset = self._start_offset(host, timeout_s)

                # Back-date last mutation timestamp by offset.
                # _loop() computes: elapsed = now - last_mutation_ts
                # Independent offsets → independent elapsed values
                # → first mutations fire at different times.
                last_vip, _ = host.history[-1]
                host.history[-1] = (last_vip, now - offset)
            self.host_jitter.pop(host.host_id, None)
        self.restores.append((now, reason))
        if reason != "start":
            logger.warning(f"Restore detected ({reason}): mutation deadlines redrawn")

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

    def start(self):
        # Raises if DEAD stays unreachable; the scheduler then never
        # starts (fail loud), rather than drawing a clone-shared offset.
        self.on_restore(time.time(), "start")
        self.running = True
        self.thread = threading.Thread(target=self._loop, daemon=True)
        self.thread.start()
        logger.info("Mutation scheduler started")

    def stop(self):
        self.running = False
        if self.thread:
            self.thread.join()
        logger.info("Mutation scheduler stopped")

    def _due(self, host: HostRecord, now: float) -> bool:
        if host.current_vip is None and getattr(self.vip_pool, "lanes", None) is not None:
            return True  # withdrawn or never placed: retry every poll
        last_mutation = host.history[-1][1] if host.history else 0.0
        if self.mutation_jitter_s:
            # Same expression as next_due, so a wake at that time fires.
            return now >= last_mutation + host.mutation_interval_s + self._fire_jitter(host)
        return now - last_mutation >= host.mutation_interval_s

    def poll_once(
        self, now: float, mutate: Optional[Callable[[HostRecord], None]] = None, mono: Optional[float] = None
    ):
        """
        One scheduler poll: apply any restore trigger, renew the lane lease,
        mutate every host that is due, then withdraw any host whose address
        can no longer be shown safe. `mutate` defaults to self.mutate_host
        (wall clock); simulations pass a function that mutates at their own
        `now`. `mono` is the monotonic clock read alongside `now`, for the
        clock-jump restore check.
        """
        if mutate is None:
            mutate = self.mutate_host
        self._check_restore(now, mono)
        if self.lease is not None:
            self.lease.tick(now, self.hosts)
        for host in self.hosts:
            if self._due(host, now):
                mutate(host)
        self.enforce_lane_safety(now)

    def enforce_lane_safety(self, now: float):
        """
        Under lane coordination, a host may only keep an address while no
        other replica can take it (VIPPool.safe_until). If this replica cannot
        mutate the host in time (DEAD unreachable, lane exhausted), withdraw it
        one poll before that deadline: an unreachable host is a visible
        availability loss, a duplicate address is a silent S2 failure.
        """
        if not self.withdraw_unsafe or getattr(self.vip_pool, "lanes", None) is None:
            return
        for host in self.hosts:
            if host.current_vip and now + self.poll_gap_s >= self.vip_pool.safe_until(host):
                self.vip_pool.withdraw_host(host, now)
                if self.health is not None:
                    self.health.host_withdrawn(host.host_id, now, "address cannot be shown safe from other replicas")
                else:
                    logger.critical(f"Host {host.name} withdrawn: address cannot be shown safe")

    def _loop(self):
        # In a real system, we might use a priority queue or individual timers.
        # For this logical sim, a simple loop checking all hosts is fine.
        while self.running:
            self.poll_once(time.time(), mono=time.monotonic())

            if self.mutation_jitter_s:
                # Per-host firing: wake when the next host is due, and in any
                # case after U[0.5, 1.0] s drawn from DEAD. That draw is what
                # keeps a DEAD outage visible within a wake (E8): without it,
                # DEAD would be called only at mutations, up to I + R apart.
                # Wakes that mutate nothing are not observable.
                cap = time.time() + self.vip_pool.entropy_provider.get_jitter(
                    WAKE_CAP_S / 2, jitter_fraction=1.0, **self._context("poll")
                )
                due = self.next_due()
                time.sleep(max(0.0, min(cap if due is None else due, cap) - time.time()))
                continue
            # Use Jittered Sleep from Entropy Provider (Fixes S3). Base=1.0s,
            # Jitter=50% (0.0s to 0.5s additional delay). A DEAD provider falls
            # over to the OS CSPRNG if DEAD is unreachable, and records it.
            sleep_time = self.vip_pool.entropy_provider.get_jitter(1.0, jitter_fraction=0.5, **self._context("poll"))
            time.sleep(sleep_time)

    def mutate_host(self, host: HostRecord):
        self.mutate_host_at(host, None)

    def mutate_host_at(self, host: HostRecord, now: Optional[float] = None):
        stamp = time.time() if now is None else now
        try:
            old_vip = host.current_vip
            new_vip = self.vip_pool.choose_new_vip(host, now)
            logger.info(f"Mutated host {host.name}: {old_vip} -> {new_vip}")
        except Exception as e:
            logger.error(f"Failed to mutate host {host.name}: {e}")
            if self.health is not None:
                self.health.failure("allocation", e, stamp)
            return
        self.host_jitter.pop(host.host_id, None)  # fresh J for the next deadline
        if self.health is not None:
            self.health.success("allocation", stamp)
            self.health.host_restored(host.host_id, stamp)

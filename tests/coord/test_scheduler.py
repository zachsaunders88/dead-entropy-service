"""
Scheduler fail-loud behaviour: jitter fail-over, startup waits for DEAD, withdrawal before an
item can be taken, and restore (clock jump, hook, lease fork) redrawing deadlines (S4c).
"""

import copy
import random
import threading
import time

import pytest
from helpers import SECRET, UNREACHABLE, _Clock, _fleet, _host, _KeyProvider, _leased_pool, _wait_for

from dead.client.health import Health
from dead.client.lease import LaneLease
from dead.client.providers import DeadEntropyProvider, SecretsProvider
from dead.client.transport import LocalDead
from dead.coord.params import MAX_POLL_GAP_S
from dead.coord.pool import CoordinatedPool, Holder
from dead.coord.scheduler import JitteredScheduler
from dead.service.epochs import HMACKeySchedule
from dead.service.leases import LaneLeaseTable
from examples.ofrhm.pool import HostRecord, VIPPool


class _FlakyDead(DeadEntropyProvider):
    """DEAD that fails the first `failures` strict jitter calls."""

    def __init__(self, failures):
        super().__init__(UNREACHABLE)
        self.failures = failures

    def get_jitter(self, base_seconds, jitter_fraction=0.5, allow_fallback=True, **kwargs):
        if not allow_fallback and self.failures > 0:
            self.failures -= 1
            raise RuntimeError("DEAD down")
        return base_seconds

    def choice(self, seq, **kwargs):
        return seq[0]


def _restored_host():
    host = HostRecord("h1", "host-1", "10.0.0.1", "s1", 30)
    host.history.append(("10.0.1.7", time.time() - 5))
    return host


def test_startup_refuses_to_run_without_dead():
    from examples.ofrhm.pool import VIPPool

    health = Health()
    pool = VIPPool("10.0.1.0/28", entropy_provider=DeadEntropyProvider(UNREACHABLE))
    scheduler = JitteredScheduler(pool, [_restored_host()], health=health, startup_timeout_s=0.6)
    with pytest.raises(RuntimeError, match="refusing to start"):
        scheduler.start()
    assert scheduler.thread is None and not scheduler.running
    assert health.failures["start_offset"] >= 1


def test_startup_waits_for_dead_then_starts():
    from examples.ofrhm.pool import VIPPool

    health = Health()
    pool = VIPPool("10.0.1.0/28", entropy_provider=_FlakyDead(failures=2))
    scheduler = JitteredScheduler(pool, [_restored_host()], health=health, startup_timeout_s=5)
    scheduler.start()
    try:
        assert scheduler.running
        assert health.failures["start_offset"] == 2
        assert "start_offset" not in health.failing_since
    finally:
        scheduler.stop()


def test_host_is_withdrawn_before_its_address_can_be_taken_and_restored_after():
    # Controller time scale: 30 s epochs and interval, default quarantine.
    pool = _fleet(3, epoch_length_s=30.0, quarantine_s=33.5)[0]
    provider = pool.entropy_provider
    get_keys = provider.get_epoch_keys
    health = Health()
    host = HostRecord("h1", "host-1", "10.0.0.1", "s1", 30)
    scheduler = JitteredScheduler(pool, [host], health=health, jitter_s=0)
    poll = lambda t: scheduler.poll_once(t, fire=lambda h: scheduler.fire_at(h, t))

    poll(3_000.0)  # epoch 100
    held = host.current_vip
    assert held and health.status == "healthy"

    def down(scope, start, end):
        raise RuntimeError("DEAD epoch keys unavailable")

    provider.get_epoch_keys = down
    deadline = 101 * 30.0 + 33.5  # earliest another replica could take it
    for t in (3_010.0, 3_030.0, 3_050.0, deadline - 2.6):
        poll(t)
        assert host.current_vip == held, t  # mutation fails, address still safe
    poll(deadline - 2.0)  # within one poll of the deadline
    assert host.current_vip is None and held not in pool.in_use_map
    assert health.status == "withdrawn"

    provider.get_epoch_keys = get_keys
    poll(deadline + 5.0)
    assert host.current_vip is not None
    assert health.status == "healthy"


def _running_scheduler(seed=0):
    pool = VIPPool("10.0.1.0/28", entropy_provider=_KeyProvider(HMACKeySchedule(SECRET), seed))
    host = HostRecord("h1", "host-1", "10.0.0.1", "s1", 30)
    pool._allocate_vip(host, "10.0.1.3", 1_000.0)
    return JitteredScheduler(pool, [host], jitter_s=0)


def _first_fire(scheduler, start):
    """First poll time (0.1 s grid) at which the host is due."""
    t = start
    while not scheduler._due(scheduler.holders[0], t):
        t += 0.1
    return round(t, 1)


def test_on_restore_redraws_deadlines():
    original = _running_scheduler()
    clone = copy.deepcopy(original)
    # Restored copies are identical: same deadline.
    assert _first_fire(original, 1_005.0) == _first_fire(clone, 1_005.0)
    clone.pool.provider.rng = random.Random(99)  # a DEAD draw the original did not make
    for s in (original, clone):
        s.on_restore(1_010.0, "hook")
    assert _first_fire(original, 1_010.0) != _first_fire(clone, 1_010.0)
    assert clone.restores == [(1_010.0, "hook")]


def test_clock_jump_triggers_restore():
    scheduler = _running_scheduler()
    scheduler.poll_once(1_001.0, fire=lambda h: None, mono=50.0)
    scheduler.poll_once(1_002.0, fire=lambda h: None, mono=51.0)  # steady
    assert scheduler.restores == []
    scheduler.poll_once(1_012.0, fire=lambda h: None, mono=52.0)  # wall +10 s, mono +1 s
    assert [r for _, r in scheduler.restores] == ["clock_jump"]
    scheduler.poll_once(1_013.0, fire=lambda h: None, mono=53.0)
    assert len(scheduler.restores) == 1
    scheduler.request_restore("hook")  # SIGUSR1, POST /restore
    scheduler.poll_once(1_014.0, fire=lambda h: None, mono=54.0)
    assert [r for _, r in scheduler.restores] == ["clock_jump", "hook"]


def test_restore_failure_is_signalled_not_blocking():
    from examples.ofrhm.pool import VIPPool as Pool

    health = Health()
    pool = Pool("10.0.1.0/28", entropy_provider=DeadEntropyProvider(UNREACHABLE))
    scheduler = JitteredScheduler(pool, [_restored_host()], health=health, startup_timeout_s=10)
    scheduler.request_restore("hook")
    started = time.monotonic()
    scheduler._check_restore(time.time())
    assert time.monotonic() - started < 2.0  # one attempt, not startup_timeout_s
    assert health.failures["restore"] == 1 and scheduler.restores == []


class _BlockingDead:
    """Draws against a DEAD that drops packets: each attempt blocks, then fails."""

    def __init__(self, block_s):
        self.block_s = block_s
        self.attempts = []

    def __call__(self, holder, now=None):
        self.attempts.append(holder.id)
        time.sleep(self.block_s)
        raise RuntimeError("DEAD entropy unavailable: timed out")


def _overdue_fleet(at):
    pool = _fleet(3, epoch_length_s=30.0, quarantine_s=41.0)[0]  # covers jitter_s 7.5
    hosts = [HostRecord(f"h{j}", f"host-{j}", f"10.0.0.{j + 1}", "s1", 30) for j in range(6)]
    for j, h in enumerate(hosts):
        pool._allocate_vip(h, f"10.0.1.{j + 1}", at)
    victim = hosts[-1]
    deadline = time.time() + MAX_POLL_GAP_S + 0.5
    pool.safe_until = lambda h: deadline if h is victim else float("inf")
    withdrawn_at = []
    real_withdraw = pool.withdraw
    pool.withdraw = lambda h, now: (withdrawn_at.append(time.time()), real_withdraw(h, now))
    return pool, hosts, victim, deadline, withdrawn_at


def test_withdrawal_is_not_starved_by_blocking_dead_calls():
    # With DEAD dropping packets, one pass over every due holder blocked on
    # each draw, and the lane-safety check ran only at its end.
    t0 = time.time()
    pool, hosts, victim, deadline, withdrawn_at = _overdue_fleet(t0 - 100)  # all overdue
    dead = _BlockingDead(block_s=0.8)
    scheduler = JitteredScheduler(pool, hosts, health=Health(), draw=dead, jitter_s=0)

    scheduler.poll_once(t0)
    took = time.time() - t0
    assert withdrawn_at and withdrawn_at[0] < deadline  # one pass used to be 4.8 s
    assert victim.item is None
    assert took < 2.5  # the pass yields after its budget
    first = list(dead.attempts)
    scheduler.poll_once(time.time())
    # The next poll resumes after the holders the first one reached.
    assert dead.attempts[len(first)] == hosts[len(first)].id


def test_withdrawal_is_not_starved_by_blocking_fire_jitter():
    # Per-holder mode draws each holder's J from DEAD inside _due; those calls
    # block as well, with no draw to follow them.
    t0 = time.time()
    pool, hosts, victim, deadline, withdrawn_at = _overdue_fleet(t0)  # none due

    def slow_jitter(base, jitter_fraction=0.5, **kw):
        time.sleep(0.8)
        return base

    pool.provider.get_jitter = slow_jitter
    scheduler = JitteredScheduler(pool, hosts, jitter_s=7.5)
    scheduler.poll_once(t0)
    assert withdrawn_at and withdrawn_at[0] < deadline  # one check per poll: 4.8 s
    assert time.time() - t0 < 2.5


def test_lease_fork_triggers_restore():
    clock = _Clock(0.0)
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    fired = []
    pool = _leased_pool(1)
    lease = LaneLease(LocalDead(table, clock), pool, on_fork=lambda now, reason: fired.append(("original", reason)))
    hosts = [_host(0)]
    lease.tick(0.0, hosts)
    twin = copy.copy(lease)
    twin.pool, twin.transport = copy.deepcopy(pool), LocalDead(table, clock)
    twin.on_fork = lambda now, reason: fired.append(("clone", reason))
    for t in (31.0, 31.5, 61.0, 61.5):
        clock.t = t
        lease.tick(t, hosts)
        twin.tick(t, copy.deepcopy(hosts))
    assert {who for who, _ in fired} == {"original", "clone"}
    assert sorted(r for _, r in fired) == ["lease_forked", "lease_lost"]


def test_per_host_scheduler_still_reports_a_lost_dead_within_a_wake():
    # Per-host mode calls DEAD for the wake delay; otherwise an outage would
    # show only at the next mutation, up to I + R later.
    from examples.ofrhm.pool import VIPPool as Pool

    health = Health()
    provider = DeadEntropyProvider(UNREACHABLE, health=health)
    pool = Pool("10.0.1.0/28", entropy_provider=SecretsProvider())
    host = HostRecord("h1", "host-1", "10.0.0.1", "s1", 30)
    pool._allocate_vip(host, "10.0.1.3", time.time())  # next due in about 30 s
    scheduler = JitteredScheduler(pool, [host], health=health, jitter_s=7.5)
    scheduler.holder_jitter[host.host_id] = 0.0
    pool.entropy_provider = provider  # DEAD lost after placement
    scheduler.running = True
    thread = threading.Thread(target=scheduler._loop, daemon=True)
    thread.start()
    try:
        assert _wait_for(lambda: health.status != "healthy", 2.5)
        assert health.fallbacks["jitter"] >= 1
    finally:
        scheduler.running = False
        thread.join(timeout=3)


def test_per_host_scheduler_retries_a_failed_host_once_per_wake():
    # A failed draw leaves the holder's deadline in the past. The loop used to
    # sleep until that deadline, that is not at all, and spun against a
    # fast-failing DEAD.
    from examples.ofrhm.pool import VIPPool as Pool

    pool = Pool("10.0.1.0/28", entropy_provider=SecretsProvider())
    host = HostRecord("h1", "host-1", "10.0.0.1", "s1", 30)
    pool._allocate_vip(host, "10.0.1.3", time.time() - 100)  # overdue
    attempts = []

    def failing(holder, now=None):
        attempts.append(time.time())
        raise RuntimeError("DEAD unreachable")

    scheduler = JitteredScheduler(pool, [host], jitter_s=7.5, draw=failing)
    scheduler.holder_jitter[host.host_id] = 0.0
    scheduler.running = True
    thread = threading.Thread(target=scheduler._loop, daemon=True)
    thread.start()
    try:
        time.sleep(2.0)
    finally:
        scheduler.running = False
        thread.join(timeout=3)
    # One attempt per wake, each wake U[0.5, 1.0] s: at most five in 2 s.
    assert 2 <= len(attempts) <= 5
    gaps = [b - a for a, b in zip(attempts, attempts[1:], strict=False)]
    assert min(gaps) >= 0.45


def test_draw_callback_acts_on_each_new_item():
    pool = CoordinatedPool([f"port-{p}" for p in range(9000, 9010)], reuse_window_s=0, provider=SecretsProvider())
    rebound = []

    def draw(holder, now):
        item = pool.draw(holder, now)
        rebound.append((holder.id, item))  # stands for rebinding a listener
        return item

    holders = [Holder("listener-a", 5), Holder("listener-b", 5)]
    scheduler = JitteredScheduler(pool, holders, draw=draw, jitter_s=0)
    scheduler.poll_once(100.0, fire=lambda h: scheduler.fire_at(h, 100.0))
    assert [h for h, _ in rebound] == ["listener-a", "listener-b"]
    scheduler.poll_once(103.0, fire=lambda h: scheduler.fire_at(h, 103.0))  # not due yet
    assert len(rebound) == 2
    scheduler.poll_once(105.0, fire=lambda h: scheduler.fire_at(h, 105.0))
    assert len(rebound) == 4 and all(h.item == item for h, (_, item) in zip(holders, rebound[2:], strict=True))


def test_scheduler_redraws_deadlines_on_a_lease_fork_by_default():
    pool = _leased_pool(1)
    lease = LaneLease(LocalDead(LaneLeaseTable(), _Clock(0.0)), pool)
    scheduler = JitteredScheduler(pool, [_host(0)], lease=lease, jitter_s=0)
    lease.on_fork(5.0, "lease_forked")
    assert scheduler.pending_restore == "lease_forked"


def test_scheduler_keeps_an_on_fork_the_caller_set():
    pool = _leased_pool(1)

    def mine(now, reason):
        pass

    lease = LaneLease(LocalDead(LaneLeaseTable(), _Clock(0.0)), pool, on_fork=mine)
    JitteredScheduler(pool, [_host(0)], lease=lease, jitter_s=0)
    assert lease.on_fork is mine


def test_default_jitter_is_a_quarter_of_the_longest_interval():
    pool = CoordinatedPool(["a", "b", "c"])
    assert JitteredScheduler(pool, [Holder("x", 20), Holder("y", 40)]).jitter_s == 10.0
    assert JitteredScheduler(pool, [Holder("x", 20)], jitter_s=0).jitter_s == 0


def test_quarantine_below_the_longest_gap_is_refused():
    pool = _fleet(3, epoch_length_s=30.0, quarantine_s=33.5)[0]
    host = HostRecord("h1", "host-1", "10.0.0.1", "s1", 30)
    with pytest.raises(ValueError, match="below the longest gap"):
        JitteredScheduler(pool, [host])  # default jitter 7.5: 30 + 7.5 + one poll
    JitteredScheduler(pool, [host], jitter_s=0)  # shared poll: 30 + one poll fits


def test_a_rebuilt_scheduler_takes_over_the_fork_trigger():
    pool = _leased_pool(1)
    lease = LaneLease(LocalDead(LaneLeaseTable(), _Clock(0.0)), pool)
    old = JitteredScheduler(pool, [_host(0)], lease=lease, jitter_s=0)
    new = JitteredScheduler(pool, [_host(0)], lease=lease, jitter_s=0)
    lease.on_fork(5.0, "lease_forked")
    assert new.pending_restore == "lease_forked" and old.pending_restore is None


def test_quarantine_check_covers_leased_pools_and_pools_configured_late():
    from dead.coord.params import CoordinationParams

    host = HostRecord("h1", "host-1", "10.0.0.1", "s1", 30)
    with pytest.raises(ValueError, match="below the longest gap"):
        JitteredScheduler(_leased_pool(1), [host])  # leased, quarantine 33.5 against 40
    pool = CoordinatedPool([f"unit-{i}" for i in range(12)], provider=_KeyProvider(HMACKeySchedule(SECRET), 0))
    pool.scope = "late"
    scheduler = JitteredScheduler(pool, [Holder("x", 30)])  # no lanes yet: nothing to check
    pool.configure(CoordinationParams(lane_count=1, epoch_length_s=30.0, quarantine_s=33.5), leased=True)
    with pytest.raises(ValueError, match="below the longest gap"):
        scheduler.start()

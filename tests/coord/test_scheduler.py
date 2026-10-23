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

from dead.client.health import DeadHealth
from dead.client.lease import LaneLease, LocalLeaseTransport
from dead.client.providers import DeadEntropyProvider
from dead.coord.scheduler import MutationScheduler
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

    health = DeadHealth()
    pool = VIPPool("10.0.1.0/28", entropy_provider=DeadEntropyProvider(UNREACHABLE))
    scheduler = MutationScheduler(pool, [_restored_host()], health=health, startup_timeout_s=0.6)
    with pytest.raises(RuntimeError, match="refusing to start"):
        scheduler.start()
    assert scheduler.thread is None and not scheduler.running
    assert health.failures["start_offset"] >= 1


def test_startup_waits_for_dead_then_starts():
    from examples.ofrhm.pool import VIPPool

    health = DeadHealth()
    pool = VIPPool("10.0.1.0/28", entropy_provider=_FlakyDead(failures=2))
    scheduler = MutationScheduler(pool, [_restored_host()], health=health, startup_timeout_s=5)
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
    health = DeadHealth()
    host = HostRecord("h1", "host-1", "10.0.0.1", "s1", 30)
    scheduler = MutationScheduler(pool, [host], health=health)
    poll = lambda t: scheduler.poll_once(t, mutate=lambda h: scheduler.mutate_host_at(h, t))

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
    return MutationScheduler(pool, [host])


def _first_fire(scheduler, start):
    """First poll time (0.1 s grid) at which the host is due."""
    t = start
    while not scheduler._due(scheduler.hosts[0], t):
        t += 0.1
    return round(t, 1)


def test_on_restore_redraws_deadlines():
    original = _running_scheduler()
    clone = copy.deepcopy(original)
    # Restored copies are identical: same deadline.
    assert _first_fire(original, 1_005.0) == _first_fire(clone, 1_005.0)
    clone.vip_pool.entropy_provider.rng = random.Random(99)  # a DEAD draw the original did not make
    for s in (original, clone):
        s.on_restore(1_010.0, "hook")
    assert _first_fire(original, 1_010.0) != _first_fire(clone, 1_010.0)
    assert clone.restores == [(1_010.0, "hook")]


def test_clock_jump_triggers_restore():
    scheduler = _running_scheduler()
    scheduler.poll_once(1_001.0, mutate=lambda h: None, mono=50.0)
    scheduler.poll_once(1_002.0, mutate=lambda h: None, mono=51.0)  # steady
    assert scheduler.restores == []
    scheduler.poll_once(1_012.0, mutate=lambda h: None, mono=52.0)  # wall +10 s, mono +1 s
    assert [r for _, r in scheduler.restores] == ["clock_jump"]
    scheduler.poll_once(1_013.0, mutate=lambda h: None, mono=53.0)
    assert len(scheduler.restores) == 1
    scheduler.request_restore("hook")  # SIGUSR1, POST /restore
    scheduler.poll_once(1_014.0, mutate=lambda h: None, mono=54.0)
    assert [r for _, r in scheduler.restores] == ["clock_jump", "hook"]


def test_restore_failure_is_signalled_not_blocking():
    from examples.ofrhm.pool import VIPPool as Pool

    health = DeadHealth()
    pool = Pool("10.0.1.0/28", entropy_provider=DeadEntropyProvider(UNREACHABLE))
    scheduler = MutationScheduler(pool, [_restored_host()], health=health, startup_timeout_s=10)
    scheduler.request_restore("hook")
    started = time.monotonic()
    scheduler._check_restore(time.time())
    assert time.monotonic() - started < 2.0  # one attempt, not startup_timeout_s
    assert health.failures["restore"] == 1 and scheduler.restores == []


def test_lease_fork_triggers_restore():
    clock = _Clock(0.0)
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    fired = []
    pool = _leased_pool(1)
    lease = LaneLease(
        LocalLeaseTransport(table, clock), pool, on_fork=lambda now, reason: fired.append(("original", reason))
    )
    hosts = [_host(0)]
    lease.tick(0.0, hosts)
    twin = copy.copy(lease)
    twin.pool, twin.transport = copy.deepcopy(pool), LocalLeaseTransport(table, clock)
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

    health = DeadHealth()
    provider = DeadEntropyProvider(UNREACHABLE, health=health)
    pool = Pool("10.0.1.0/28", entropy_provider=SecretsProvider_for_test())
    host = HostRecord("h1", "host-1", "10.0.0.1", "s1", 30)
    pool._allocate_vip(host, "10.0.1.3", time.time())  # next due in about 30 s
    scheduler = MutationScheduler(pool, [host], health=health, mutation_jitter_s=7.5)
    scheduler.host_jitter[host.host_id] = 0.0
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


def SecretsProvider_for_test():
    from dead.client.providers import SecretsProvider

    return SecretsProvider()

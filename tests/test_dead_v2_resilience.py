"""
DEAD v2.0 fail-loud design and lane leasing.

  Fail-over   Scheduler jitter falls over to the OS CSPRNG (never `random`)
              when DEAD is unreachable, and the fall-over is recorded.
  Startup     The S4c start offset never falls over: startup waits for DEAD
              and refuses to start without it.
  Withdrawal  Under lanes, a host whose address can no longer be shown safe
              from other replicas is withdrawn before another replica could
              take it, and restored once allocation works again.
  Leases      DEAD's lease table hands out distinct lanes, detects snapshot
              clones by counter replay, and holds lapsed lanes back for
              stale_s; the controller's LaneLease drives a pool through join,
              crash takeover, clone and outage without collisions.
  Hygiene     The EMN never writes its state out, and a reseed from the
              Reseeder thread is never lost to a concurrent request.
  Liveness    A reseeder that dies is reported at DEAD's /health within its
              staleness bound, and at the controller's /health on its next
              DEAD call.
  Clones      Two EMNs with the same state, freshness input and context give
              the same output, which is the position of a clone whose DEAD was
              cloned with it; the lease's instance tag separates them once
              fork detection has re-leased each copy.
  Restore     A restore (clock jump, hook, lease fork) redraws mutation
              deadlines while running, not only at process start (S4c).
  Splits      Replicas that would compute different lanes (different epoch
              secrets, different lane parameters) are caught: a secret change
              fails closed, a pinned secret id is checked at startup, and the
              lease authority refuses a mismatched coordination fingerprint.
"""

import copy
import logging
import os
import random
import re
import subprocess
import sys
import threading
import time

import pytest
import requests
from s2_fleet_sim import FleetSim
from test_dead_v2_lanes import SECRET, _fleet, _host, _KeyProvider, _vip_cfg

from dead.client.health import DeadHealth
from dead.client.lease import LaneLease, LeaseConflict, LocalLeaseTransport
from dead.client.providers import CoordinationSplit, DeadEntropyProvider
from dead.coord.pool import HostRecord, VIPPool
from dead.coord.scheduler import MutationScheduler
from dead.service.emn import EntropyMixingNetwork
from dead.service.epochs import EpochKeyService, HMACKeySchedule, secret_id
from dead.service.leases import LaneLeaseTable, LeaseError
from dead.service.reseeder import Reseeder
from examples.ofrhm.app import build_vip_pool

UNREACHABLE = "http://127.0.0.1:9"  # discard port: connection refused


# ---------------------------------------------------------------------------
# Fail-over and startup gate
# ---------------------------------------------------------------------------


def test_jitter_falls_over_to_the_os_csprng_and_records_it(monkeypatch):
    health = DeadHealth()
    provider = DeadEntropyProvider(UNREACHABLE, health=health)

    def forbidden():
        raise AssertionError("stdlib random used for jitter")

    monkeypatch.setattr(random, "random", forbidden)
    for _ in range(5):
        assert 1.0 <= provider.get_jitter(1.0, 0.5) <= 1.5
    assert health.fallbacks["jitter"] == 5
    assert health.status == "degraded"
    with pytest.raises(RuntimeError):
        provider.get_jitter(1.0, 0.5, allow_fallback=False)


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
    from dead.coord.pool import VIPPool

    health = DeadHealth()
    pool = VIPPool("10.0.1.0/28", entropy_provider=DeadEntropyProvider(UNREACHABLE))
    scheduler = MutationScheduler(pool, [_restored_host()], health=health, startup_timeout_s=0.6)
    with pytest.raises(RuntimeError, match="refusing to start"):
        scheduler.start()
    assert scheduler.thread is None and not scheduler.running
    assert health.failures["start_offset"] >= 1


def test_startup_waits_for_dead_then_starts():
    from dead.coord.pool import VIPPool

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


# ---------------------------------------------------------------------------
# Withdrawal under lanes
# ---------------------------------------------------------------------------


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


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_outage_with_withdrawal_never_collides(seed):
    sim = FleetSim(n=30, lanes=5, m=2, T=2, seed=seed)
    replicas = [sim.join(f"r{i}", lane_index=i) for i in range(5)]
    cut = replicas[0]
    sim.run(20)
    out = sim.run(80, events=[(40, lambda: cut.set_reachable(False)), (60, lambda: cut.set_reachable(True))])
    assert out["collided"] == 0.0
    assert cut.health.withdrawals >= 1
    assert all(h.current_vip for r in replicas for h in r.hosts)


def test_outage_without_withdrawal_collides():
    """Characterisation: the withdrawal is what prevents the collisions above."""
    sim = FleetSim(n=30, lanes=5, m=2, T=2, seed=1, withdraw=False)
    replicas = [sim.join(f"r{i}", lane_index=i) for i in range(5)]
    sim.run(20)
    out = sim.run(
        80, events=[(40, lambda: replicas[0].set_reachable(False)), (60, lambda: replicas[0].set_reachable(True))]
    )
    assert out["collided"] > 0.0


# ---------------------------------------------------------------------------
# DEAD lease table
# ---------------------------------------------------------------------------


def test_lease_table_hands_out_distinct_lanes_until_full():
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    lanes = {table.acquire("s", 3, 0.0)["lane"] for _ in range(3)}
    assert lanes == {0, 1, 2}
    with pytest.raises(LeaseError) as e:
        table.acquire("s", 3, 1.0)
    assert e.value.reason == "full"
    with pytest.raises(ValueError):
        table.acquire("s", 4, 1.0)  # lane count is fixed per scope


def test_counter_replay_revokes_the_lease_for_both_holders():
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    grant = table.acquire("s", 2, 0.0)
    lane, token = grant["lane"], grant["token"]
    table.renew("s", lane, token, 1, 30.0)  # original
    with pytest.raises(LeaseError) as e:
        table.renew("s", lane, token, 1, 31.0)  # clone, same counter
    assert e.value.reason == "forked"
    with pytest.raises(LeaseError) as e:
        table.renew("s", lane, token, 2, 60.0)  # original's next renewal
    assert e.value.reason == "lost"
    # The forked lane is offered last, and only as safe once both copies'
    # leases would have lapsed.
    first = table.acquire("s", 2, 61.0)
    second = table.acquire("s", 2, 61.0)
    assert first["lane"] != lane and second["lane"] == lane
    assert second["usable_from"] == 31.0 + 90 + 10


def test_counter_gaps_from_lost_responses_are_accepted():
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    grant = table.acquire("s", 1, 0.0)
    table.renew("s", 0, grant["token"], 3, 30.0)  # attempts 1 and 2 never arrived
    table.renew("s", 0, grant["token"], 4, 60.0)


def test_lapsed_lane_is_held_back_and_clean_release_is_not():
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    a = table.acquire("s", 2, 0.0)
    b = table.acquire("s", 2, 0.0)
    table.release("s", b["lane"], b["token"], 1, 5.0)
    again = table.acquire("s", 2, 6.0)
    assert again["lane"] == b["lane"] and again["usable_from"] == 6.0
    table.release("s", again["lane"], again["token"], 1, 7.0)
    # a lapses at 90 (crash); its lane is safe only from 100.
    late = [table.acquire("s", 2, 95.0) for _ in range(2)]
    by_lane = {g["lane"]: g["usable_from"] for g in late}
    assert by_lane[a["lane"]] == 100.0


# ---------------------------------------------------------------------------
# Controller lease client
# ---------------------------------------------------------------------------


class _Clock:
    def __init__(self, t=0.0):
        self.t = t

    def __call__(self):
        return self.t


def _leased_pool(seed, cidr="10.0.9.0/26", lanes=4):
    from dead.coord.pool import VIPPool

    pool = VIPPool(
        cidr,
        reuse_timeout_s=2,
        entropy_provider=_KeyProvider(HMACKeySchedule(SECRET), seed),
        coordination_scope="lease-test",
    )
    pool.configure_lanes(lanes, epoch_length_s=30.0, quarantine_s=33.5, leased=True)
    return pool


def test_joiner_waits_for_a_crashed_holders_addresses_to_go_stale():
    clock = _Clock(1_000.0)
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    crashed = LaneLease(LocalLeaseTransport(table, clock), _leased_pool(1, lanes=1))
    crashed.tick(clock.t, [])
    assert crashed.lane == 0
    # The holder crashes: no renewals. Its lease lapses at 1090.
    clock.t = 1_095.0
    pool = _leased_pool(2, lanes=1)
    joiner = LaneLease(LocalLeaseTransport(table, clock), pool)
    host = _host(0)
    joiner.tick(clock.t, [host])
    assert joiner.lane == 0 and pool.lane_usable_from == pytest.approx(1_100.0)
    with pytest.raises(RuntimeError, match="unusable"):
        pool.choose_new_vip(host, 1_099.0)
    assert pool.choose_new_vip(host, 1_100.5)


def test_snapshot_clone_is_detected_and_both_copies_move_to_new_lanes():
    clock = _Clock(0.0)
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    pool = _leased_pool(1)
    lease = LaneLease(LocalLeaseTransport(table, clock), pool)
    hosts = [_host(0, j) for j in range(2)]
    lease.tick(0.0, hosts)
    for h in hosts:
        pool.choose_new_vip(h, 1.0)

    # Snapshot clone: same pool state, hosts, token and counter.
    twin_pool = copy.deepcopy(pool)
    twin_hosts = copy.deepcopy(hosts)
    twin = copy.copy(lease)
    twin.pool, twin.transport = twin_pool, LocalLeaseTransport(table, clock)
    original_lane = lease.lane

    for t in (31.0, 31.5, 61.0, 61.5):
        clock.t = t
        lease.tick(t, hosts)
        twin.tick(t, twin_hosts)
    assert lease.losses == 1 and twin.losses == 1
    assert len({lease.lane, twin.lane, original_lane}) == 3
    # Both withdrew everything from the forked lane before re-leasing.
    assert not pool.in_use_map and not twin_pool.in_use_map
    picks = [pool.choose_new_vip(h, 70.0) for h in hosts] + [twin_pool.choose_new_vip(h, 70.0) for h in twin_hosts]
    assert len(set(picks)) == 4


def test_lease_is_given_up_before_expiry_when_dead_is_unreachable():
    clock = _Clock(0.0)
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    transport = LocalLeaseTransport(table, clock)
    pool = _leased_pool(1)
    health = DeadHealth()
    lease = LaneLease(transport, pool, poll_gap_s=2.5, health=health)
    host = _host(0)
    lease.tick(0.0, [host])
    pool.choose_new_vip(host, 1.0)
    transport.reachable = False
    for t in range(30, 88):
        lease.tick(float(t), [host])
        assert host.current_vip, t  # still before expiry - poll gap
    lease.tick(88.0, [host])
    assert host.current_vip is None and lease.lane is None
    assert health.status == "withdrawn"


def test_fleet_survives_join_leave_crash_and_clone():
    sim = FleetSim(n=64, lanes=8, m=1, T=2, seed=3)
    for i in range(4):
        sim.join(f"r{i}")
    sim.run(20)
    out = sim.run(
        59,
        events=[
            (30, lambda: sim.join("r4")),
            (40, lambda: sim.leave("r1")),
            (50, lambda: sim.crash("r2")),
            (55, lambda: sim.join("r5")),
        ],
    )
    assert out["collided"] == 0.0
    sim.run(65.0, events=[(60.0, lambda: sim.clone("r3", "r3c"))])  # detection window
    out = sim.run(120)
    assert out["collided"] == 0.0
    assert sim.replicas["r3"].lease.losses == 1 and sim.replicas["r3c"].lease.losses == 1


def test_controller_wiring_for_leased_lanes():
    provider = _KeyProvider(HMACKeySchedule(SECRET), 0)
    pool = build_vip_pool(_vip_cfg(lane_assignment="lease", fleet_size=8), provider)
    assert pool.lanes is not None and pool.lane_index is None and pool.lane_count == 8
    with pytest.raises(ValueError):
        build_vip_pool(_vip_cfg(lane_assignment="lease", fleet_size=8, coordination_mode="slot"), provider)
    with pytest.raises(ValueError):
        build_vip_pool(_vip_cfg(lane_assignment="dynamic", fleet_size=8), provider)


# ---------------------------------------------------------------------------
# Clone separation (S4a/b)
# ---------------------------------------------------------------------------


def _cloned_emns():
    """Two EMNs as a snapshot leaves them: same state, same (cloned) kernel stream."""
    seed = bytes(range(32))
    a, b = EntropyMixingNetwork(initial_seed=seed), EntropyMixingNetwork(initial_seed=seed)
    a.prng, b.prng = random.Random(42), random.Random(42)
    return a, b


def test_identical_emn_state_and_context_gives_identical_output():
    # Clones manage the same hosts, so context=host_id does not separate them.
    a, b = _cloned_emns()
    for _ in range(20):
        assert a.next(context=b"h1") == b.next(context=b"h1")


def test_distinct_instance_tag_separates_cloned_emns():
    a, b = _cloned_emns()
    outputs = [(a.next(context=b"h1|tagA"), b.next(context=b"h1|tagB")) for _ in range(100)]
    assert all(x != y for x, y in outputs)
    assert a.get_state_bytes() != b.get_state_bytes()


def test_lease_reacquire_changes_instance_tag():
    clock = _Clock(0.0)
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    pool = _leased_pool(1)
    lease = LaneLease(LocalLeaseTransport(table, clock), pool)
    hosts = [_host(0)]
    lease.tick(0.0, hosts)
    original_tag = pool.instance_tag
    assert original_tag and pool._context(hosts[0]) == f"{hosts[0].host_id}|{original_tag}"
    twin_pool = copy.deepcopy(pool)
    twin = copy.copy(lease)
    twin.pool, twin.transport = twin_pool, LocalLeaseTransport(table, clock)
    assert twin_pool.instance_tag == original_tag  # the clone starts identical
    for t in (31.0, 31.5, 61.0, 61.5):
        clock.t = t
        lease.tick(t, hosts)
        twin.tick(t, copy.deepcopy(hosts))
    tags = {original_tag, pool.instance_tag, twin_pool.instance_tag}
    assert len(tags) == 3 and "" not in tags
    lease.release(70.0, hosts)
    assert pool.instance_tag == ""


# ---------------------------------------------------------------------------
# Restore triggers (S4c)
# ---------------------------------------------------------------------------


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
    from dead.coord.pool import VIPPool as Pool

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


# ---------------------------------------------------------------------------
# Coordination splits (secret or parameter disagreement)
# ---------------------------------------------------------------------------


class _InProcessDead(DeadEntropyProvider):
    """DeadEntropyProvider over an in-process EpochKeyService, no HTTP."""

    def __init__(self, service, seed):
        super().__init__(UNREACHABLE)
        self.service = service
        self.rng = random.Random(seed)

    def _get_json(self, path, params, timeout):
        if path == "/epoch_keys":
            return self.service.keys_body(params["scope"], params["start"], params["end"], time.time())
        return self.service.key(params["scope"], None, time.time())

    def choice(self, seq, **kwargs):
        return self.rng.choice(seq)


def _service(secret, epoch_length_s=30.0):
    return EpochKeyService(HMACKeySchedule(secret), epoch_length_s=epoch_length_s)


OTHER_SECRET = bytes(range(32, 64))


def test_secret_change_fails_closed():
    provider = _InProcessDead(_service(SECRET), seed=0)
    pool = VIPPool(
        "10.0.9.0/26", reuse_timeout_s=2, entropy_provider=provider, replica_id="0", coordination_scope="split"
    )
    pool.configure_lanes(3, epoch_length_s=30.0, quarantine_s=33.5)
    health = DeadHealth()
    host = HostRecord("h1", "host-1", "10.0.0.1", "s1", 30)
    scheduler = MutationScheduler(pool, [host], health=health)
    poll = lambda t: scheduler.poll_once(t, mutate=lambda h: scheduler.mutate_host_at(h, t))
    poll(3_000.0)
    assert host.current_vip and pool.coordination_fp

    provider.service = _service(OTHER_SECRET)  # DEAD restarted with another secret
    poll(3_031.0)  # next epoch: new key, different source
    assert pool.coordination_split and "secret changed" in pool.coordination_split
    assert host.current_vip is None  # withdrawn in the same poll
    assert health.status == "withdrawn"
    with pytest.raises(CoordinationSplit):
        pool.choose_new_vip(host, 3_032.0)
    provider.service = _service(SECRET)  # and it stays closed until restart
    poll(3_062.0)
    assert host.current_vip is None


def test_epoch_length_disagreeing_with_dead_fails_closed():
    provider = _InProcessDead(_service(SECRET, epoch_length_s=20.0), seed=0)
    pool = VIPPool("10.0.9.0/26", entropy_provider=provider, replica_id="0", coordination_scope="split")
    pool.configure_lanes(3, epoch_length_s=30.0, quarantine_s=33.5)
    with pytest.raises(CoordinationSplit, match="epoch_length_s"):
        pool.choose_new_vip(_host(0), 3_000.0)


def test_pinned_secret_id_mismatch_refuses_startup():
    provider = _InProcessDead(_service(SECRET), seed=0)
    cfg = dict(replica_id="0", fleet_size=3, epoch_length_s=30.0)
    pool = build_vip_pool(_vip_cfg(expected_secret_id=secret_id(SECRET), **cfg), provider)
    assert pool.key_source() == f"hmac:{secret_id(SECRET)}"
    with pytest.raises(ValueError, match="pins"):
        build_vip_pool(
            _vip_cfg(expected_secret_id=secret_id(OTHER_SECRET), **cfg), _InProcessDead(_service(SECRET), seed=0)
        )
    with pytest.raises(RuntimeError, match="expected_secret_id"):
        build_vip_pool(_vip_cfg(expected_secret_id=secret_id(SECRET), **cfg), DeadEntropyProvider(UNREACHABLE))


def _split_pool(provider, swaps=None, cidr="10.0.9.0/28", lanes=2):
    pool = VIPPool(cidr, reuse_timeout_s=0, entropy_provider=provider, coordination_scope="split")
    pool.configure_lanes(lanes, epoch_length_s=1.0, quarantine_s=1.5, swaps_per_epoch=swaps, leased=True)
    return pool


def test_lease_authority_refuses_mismatched_fingerprint():
    clock = _Clock(1_000.0)
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    a_pool = _split_pool(_KeyProvider(HMACKeySchedule(SECRET), 1), swaps=1.0)
    b_pool = _split_pool(_KeyProvider(HMACKeySchedule(SECRET), 2), swaps=2.0)
    health = DeadHealth()
    a = LaneLease(LocalLeaseTransport(table, clock), a_pool)
    b = LaneLease(LocalLeaseTransport(table, clock), b_pool, health=health)
    a.tick(clock.t, [])
    host = _host(1)
    b.tick(clock.t, [host])
    assert a.lane is not None and b.lane is None
    assert health.failures["lease"] == 1
    with pytest.raises(RuntimeError, match="No lane leased"):
        b_pool.choose_new_vip(host, clock.t)
    # Same parameters are accepted.
    c = LaneLease(LocalLeaseTransport(table, clock), _split_pool(_KeyProvider(HMACKeySchedule(SECRET), 3), swaps=1.0))
    c.tick(clock.t, [])
    assert c.lane is not None


def _sidecar_fleet(send_fingerprint):
    """Two replicas, each with its own DEAD sidecar on its own random secret."""
    clock = _Clock(1_000.0)
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    replicas = []
    for r, secret in enumerate((SECRET, OTHER_SECRET)):
        pool = _split_pool(_InProcessDead(_service(secret, epoch_length_s=1.0), seed=r))
        lease = LaneLease(LocalLeaseTransport(table, clock), pool, send_fingerprint=send_fingerprint)
        hosts = [_host(r, j) for j in range(2)]
        lease.tick(clock.t, hosts)
        replicas.append((pool, lease, hosts))
    return clock, replicas


def test_sidecar_split_is_detected():
    _, replicas = _sidecar_fleet(send_fingerprint=True)
    assert replicas[0][1].lane is not None and replicas[1][1].lane is None


def test_sidecar_split_collides_without_the_fingerprint():
    """Characterisation: what the check above prevents."""
    clock, replicas = _sidecar_fleet(send_fingerprint=False)
    assert {lease.lane for _, lease, _ in replicas} == {0, 1}
    collided = 0
    for step in range(300):
        clock.t = 1_000.0 + step * 0.4
        for pool, _, hosts in replicas:
            for h in hosts:
                try:
                    pool.choose_new_vip(h, clock.t)
                except RuntimeError:
                    pass
        collided += bool(set(replicas[0][0].in_use_map) & set(replicas[1][0].in_use_map))
    assert collided > 0


# ---------------------------------------------------------------------------
# EMN hygiene
# ---------------------------------------------------------------------------


def test_emn_never_writes_state_to_output(capsys, caplog):
    caplog.set_level(logging.DEBUG)
    emn = EntropyMixingNetwork()
    reseeder = Reseeder(emn)
    for _ in range(10):
        reseeder.reseed_event("test")
        emn.next(context=b"h1")
    out = capsys.readouterr()
    text = out.out + out.err + caplog.text
    assert not re.search(r"[0-9a-fA-F]{64}", text)
    assert not re.search(r"\d{70,}", text)


def test_emn_reseeds_are_not_lost_under_concurrency():
    """Every state a reseed installs must be the base of a later update."""
    emn = EntropyMixingNetwork()
    derive = emn._hkdf_derive
    mixed, salts = [], set()
    record = threading.Lock()

    def traced(ikm, salt=None, info=b"EMN"):
        new = derive(ikm, salt=salt, info=info)
        time.sleep(0)  # yield, so an unlocked read-modify-write can interleave
        with record:
            if salt is not None:
                salts.add(bytes(salt))
            if info == b"EMN-mix":
                mixed.append(new)
        return new

    emn._hkdf_derive = traced

    zero = bytes(emn.STATE_LEN)
    seen_zero = []
    stop = threading.Event()

    def draw():
        while not stop.is_set():
            emn.next(context=b"h1")
            if emn.get_state_bytes() == zero:
                seen_zero.append(1)

    reseeder = Reseeder(emn, periodic_seconds=0.001, min_interval_seconds=0.0)
    threads = [threading.Thread(target=draw) for _ in range(8)]
    for t in threads:
        t.start()
    reseeder.start_periodic()
    time.sleep(1.5)
    reseeder.stop_periodic()
    stop.set()
    for t in threads:
        t.join()
    emn.next()  # one more update after the last reseed

    assert len(mixed) > 20
    assert not seen_zero
    lost = [m for m in mixed if m not in salts]
    assert not lost, f"{len(lost)} of {len(mixed)} reseeds overwritten"


# ---------------------------------------------------------------------------
# Reseeder liveness
# ---------------------------------------------------------------------------


def _failing_reseeder(fail_from, period=0.01):
    reseeder = Reseeder(EntropyMixingNetwork(), periodic_seconds=period, jitter_frac=0.2, min_interval_seconds=0.0)
    real = reseeder.reseed_event

    def reseed(event_name, entropy=None):
        if reseeder.reseed_count >= fail_from:
            raise RuntimeError("injected reseed failure")
        real(event_name, entropy)

    reseeder.reseed_event = reseed
    return reseeder


def _wait_for(predicate, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return time.monotonic()
        time.sleep(0.002)
    return None


def test_reseed_without_any_entropy_is_refused():
    reseeder = Reseeder(EntropyMixingNetwork(), use_os_entropy=False)
    with pytest.raises(ValueError, match="no entropy"):
        reseeder.reseed_event("manual")
    assert reseeder.reseed_count == 0
    reseeder.reseed_event("manual", b"\x01" * 32)
    assert reseeder.reseed_count == 1


def test_reseeder_death_is_reported():
    from dead.service.app import dead_health

    reseeder = _failing_reseeder(fail_from=4)
    reseeder.start_periodic()
    try:
        assert _wait_for(lambda: reseeder.reseed_count == 4, 2.0)
        last = reseeder.last_reseed_ts
        # Stale within its bound, while the single restart is still pending.
        seen = _wait_for(lambda: dead_health(reseeder, None, time.time())["status"] == "degraded", 2.0)
        assert seen is not None
        assert time.time() - last <= reseeder.stale_after_s + 0.05
        assert "reseed_stale" in dead_health(reseeder, None, time.time())["reasons"]
        # The restart fails too, and the thread ends.
        assert _wait_for(lambda: not reseeder.alive, 2.0)
        health = dead_health(reseeder, None, time.time())
        assert health["reasons"] == ["reseeder_dead", "reseed_stale"]
        assert health["reseeder_restarts"] == 1 and "injected" in health["last_error"]
    finally:
        reseeder.stop_periodic()


def test_reseeder_logs_not_prints(capsys, caplog):
    caplog.set_level(logging.CRITICAL, logger="dead.reseeder")
    reseeder = _failing_reseeder(fail_from=0)
    reseeder.max_restarts = 0
    reseeder.start_periodic()
    assert _wait_for(lambda: not reseeder.alive, 2.0)
    out = capsys.readouterr()
    assert out.out == "" and out.err == ""
    assert any(r.levelno == logging.CRITICAL and "Reseeder" in r.getMessage() for r in caplog.records)


# ---------------------------------------------------------------------------
# Live daemon
# ---------------------------------------------------------------------------

DEAD_PORT = 8014


@pytest.fixture
def live_dead():
    env = dict(os.environ, PYTHONPATH=os.getcwd(), DEAD_LEASE_TTL_S="3", DEAD_LEASE_STALE_S="1")
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "--factory",
            "dead.service.app:create_app",
            "--port",
            str(DEAD_PORT),
            "--host",
            "127.0.0.1",
        ],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    url = f"http://127.0.0.1:{DEAD_PORT}"
    try:
        for _ in range(50):
            try:
                requests.get(f"{url}/status", timeout=0.2)
                break
            except requests.RequestException:
                time.sleep(0.1)
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=5)


@pytest.fixture
def live_dead_failing_reseeder():
    env = dict(os.environ, PYTHONPATH=os.getcwd(), DEAD_TEST_KILL_RESEEDER_AFTER="3")
    proc = subprocess.Popen(
        [
            sys.executable,
            "-m",
            "uvicorn",
            "--factory",
            "dead.service.app:create_app",
            "--port",
            str(DEAD_PORT + 1),
            "--host",
            "127.0.0.1",
        ],
        env=env,
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    url = f"http://127.0.0.1:{DEAD_PORT + 1}"
    try:
        for _ in range(50):
            try:
                requests.get(f"{url}/status", timeout=0.2)
                break
            except requests.RequestException:
                time.sleep(0.1)
        yield url
    finally:
        proc.terminate()
        proc.wait(timeout=5)


def test_controller_sees_dead_degraded(live_dead_failing_reseeder):
    url = live_dead_failing_reseeder
    # Three reseeds at 100-120 ms, then failures; stale after 0.6 s.
    assert _wait_for(lambda: requests.get(f"{url}/health").status_code == 503, 5.0)
    body = requests.get(f"{url}/health").json()
    assert body["status"] == "degraded" and "reseed_stale" in body["reasons"]
    assert "secret_ephemeral" in body["warnings"]
    health = DeadHealth()
    provider = DeadEntropyProvider(url, health=health)
    assert health.status == "healthy"
    provider.get_jitter(1.0, 0.5)  # one ordinary scheduler call
    assert health.status == "degraded" and health.failures["dead_reseed"] == 1
    assert health.fallbacks["jitter"] == 0  # still served, not failed over


def test_live_daemon_leases(live_dead):
    provider = DeadEntropyProvider(live_dead)
    a = provider.lease_acquire("live", 2)
    b = provider.lease_acquire("live", 2)
    assert {a["lane"], b["lane"]} == {0, 1}
    with pytest.raises(LeaseConflict) as e:
        provider.lease_acquire("live", 2)
    assert e.value.reason == "full"
    provider.lease_renew("live", a["lane"], a["token"], 1)
    with pytest.raises(LeaseConflict) as e:
        provider.lease_renew("live", a["lane"], a["token"], 1)
    assert e.value.reason == "forked"
    provider.lease_release("live", b["lane"], b["token"], 1)
    again = provider.lease_acquire("live", 2)
    assert again["lane"] == b["lane"]
    with pytest.raises(RuntimeError):
        DeadEntropyProvider(UNREACHABLE).lease_acquire("live", 2)


@pytest.mark.parametrize("seed", [5, 6, 9])
def test_restore_redraw_desynchronises_a_co_located_clone(seed):
    # Sidecar DEAD and kernel cloned with the controller. Without purpose
    # contexts these seeds put the pair back in step: the clone's redraw and
    # the original's next request had equal context, so equal EMN state.
    from s2_membership_experiment import clone_restore

    logging.disable(logging.CRITICAL)
    try:
        locked = clone_restore(64, seed, leased=False, placement="sidecar", signal="none")
        hooked = clone_restore(64, seed, leased=False, placement="sidecar", signal="hook")
    finally:
        logging.disable(logging.NOTSET)
    assert locked["collided_after"] == pytest.approx(1.0)
    assert hooked["collided_after"] < 0.25


def test_per_host_scheduler_still_reports_a_lost_dead_within_a_wake():
    # Per-host mode calls DEAD for the wake delay; otherwise an outage would
    # show only at the next mutation, up to I + R later.
    from dead.coord.pool import VIPPool as Pool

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

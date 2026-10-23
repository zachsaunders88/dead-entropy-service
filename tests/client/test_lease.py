"""
LaneLease against an in-process lease table: joining after a crash, clone detection, giving a
lease up before expiry, instance tags and the fingerprint check.
"""

import copy

import pytest
from helpers import SECRET, _Clock, _host, _KeyProvider, _leased_pool, _split_pool

from dead.client.health import DeadHealth
from dead.client.lease import LaneLease, LocalLeaseTransport
from dead.service.epochs import HMACKeySchedule
from dead.service.leases import LaneLeaseTable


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

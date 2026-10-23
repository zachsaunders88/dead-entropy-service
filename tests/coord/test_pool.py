"""
Lane allocation in the pool. The central property v1.1 lacks: replicas never select the same
item, whatever their local state and whenever they draw, provided the quarantine covers the
longest gap between two draws of a holder.
"""

import heapq
import random
from collections import Counter

import pytest
from helpers import POOL_CIDR, SCOPE, SECRET, _fleet, _host, _KeyProvider

from dead.client.providers import StandardRandomProvider
from dead.service.epochs import HMACKeySchedule
from examples.ofrhm.pool import VIPPool


def test_picks_are_disjoint_under_adversarial_local_state():
    rng = random.Random(7)
    for trial in range(60):
        k = rng.randint(2, 7)
        pools = _fleet(k, reuse_timeout_s=1_000)
        now = 10_000.0 + trial * 3.7
        all_addresses = pools[0].available_vips
        picks = []
        for r, pool in enumerate(pools):
            host = _host(r)
            excluded = rng.sample(all_addresses, rng.randint(0, len(all_addresses) // 2))
            pool.history_by_host[host.host_id] = [(a, now) for a in excluded]
            try:
                picks.append(pool.choose_new_vip(host, now))
            except RuntimeError:
                pass
        assert len(picks) == len(set(picks)), (trial, picks)


def test_quarantined_addresses_are_never_picked():
    pools = _fleet(5, quarantine_s=1.5, swaps_per_epoch=20)
    pool = pools[0]
    hosts = [_host(0, j) for j in range(3)]
    for step in range(400):
        now = 2_000.0 + step * 0.37
        lane, quarantined = pool._lane_candidates(now)
        assert quarantined, "expected transfers at this drift rate"
        vip = pool.choose_new_vip(hosts[step % 3], now)
        assert vip in lane and vip not in quarantined


def test_failed_mutation_keeps_the_current_address():
    # DEAD becomes unreachable when a new epoch's key is needed: the mutation
    # must fail loudly and leave the host where it was.
    pool = _fleet(3)[0]
    provider = pool.entropy_provider
    host = _host(0)
    pool.choose_new_vip(host, 50.0)
    held = host.current_vip

    def unavailable(scope, start, end):
        raise RuntimeError("DEAD epoch keys unavailable")

    provider.get_epoch_keys = unavailable
    with pytest.raises(RuntimeError):
        pool.choose_new_vip(host, 50.0 + 120.0)
    assert host.current_vip == held
    assert pool.in_use_map[held] == host.host_id
    assert pool.history_by_host.get(host.host_id, []) == []


def test_reuse_window_is_relaxed_before_any_hard_constraint():
    pools = _fleet(3, cidr="10.0.9.0/29", reuse_timeout_s=100, quarantine_s=0.0)
    pool = pools[0]
    host = _host(0)
    for step in range(5):
        pool.choose_new_vip(host, 50.0 + step * 0.01)
    assert pool.reuse_relaxations > 0
    assert pool.in_use_map[host.current_vip] == host.host_id


def test_configure_lanes_rejects_unsafe_settings():
    provider = _KeyProvider(HMACKeySchedule(SECRET), 0)

    def pool(replica_id="0", scope=SCOPE, prov=provider):
        return VIPPool(POOL_CIDR, entropy_provider=prov, replica_id=replica_id, coordination_scope=scope)

    with pytest.raises(ValueError):
        pool("5").configure_lanes(5, 30, 33)
    with pytest.raises(ValueError):
        pool("a").configure_lanes(5, 30, 33)
    with pytest.raises(ValueError):
        pool(scope=None).configure_lanes(5, 30, 33)
    with pytest.raises(ValueError):
        pool(prov=StandardRandomProvider()).configure_lanes(5, 30, 33)
    with pytest.raises(ValueError):
        pool().configure_lanes(5, 30, quarantine_s=30 * 65)
    with pytest.raises(ValueError):
        pool().configure_lanes(5, 30, 33, window_epochs=1000)
    with pytest.raises(ValueError):
        pool().configure_lanes(5, 30, 33, swaps_per_epoch=1, window_epochs=120)  # does not mix /24


def _async_fleet_duplicates(k, m, T, cidr, intervals, seed):
    """
    Asynchronous fleet as in s2_local_state_divergence.run_async: each host
    mutates at t + I + U[0, I/2], one epoch per interval, persistent local
    state. Returns the number of events after which an address was held twice.
    """
    pools = _fleet(k, cidr=cidr, reuse_timeout_s=T, quarantine_s=1.5)
    hosts = [[_host(r, j) for j in range(m)] for r in range(k)]
    rng = random.Random(seed)
    queue = []
    for r in range(k):
        for j in range(m):
            pools[r].choose_new_vip(hosts[r][j], 100.0)
            heapq.heappush(queue, (100.0 + rng.uniform(0, 1), r, j))
    duplicates = 0
    while queue[0][0] < 100.0 + intervals:
        t, r, j = heapq.heappop(queue)
        pools[r].choose_new_vip(hosts[r][j], t)
        held = Counter(h.current_vip for row in hosts for h in row)
        duplicates += any(c > 1 for c in held.values())
        heapq.heappush(queue, (t + 1 + rng.uniform(0, 0.5), r, j))
    return duplicates


@pytest.mark.parametrize("cidr,m,T", [("10.0.9.0/27", 1, 2), ("10.0.9.0/24", 2, 2), ("10.0.9.0/24", 1, 10)])
def test_asynchronous_fleet_never_collides(cidr, m, T):
    assert _async_fleet_duplicates(5, m, T, cidr, intervals=300, seed=hash(cidr) & 0xFFFF) == 0

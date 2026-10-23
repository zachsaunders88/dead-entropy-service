"""
Replicas that would compute different lanes are caught: a secret change or an epoch length
that disagrees with DEAD fails closed.
"""

import pytest
from helpers import OTHER_SECRET, SECRET, _host, _InProcessDead, _service

from dead.client.health import DeadHealth
from dead.client.providers import CoordinationSplit
from dead.coord.scheduler import MutationScheduler
from examples.ofrhm.pool import HostRecord, VIPPool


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

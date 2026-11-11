"""
Replicas that would compute different lanes are caught: a secret change or an epoch length
that disagrees with DEAD fails closed.
"""

import pytest
from helpers import OTHER_SECRET, SECRET, _host, _InProcessDead, _service

from dead.client.health import Health
from dead.client.providers import CoordinationSplit
from dead.coord.scheduler import JitteredScheduler
from examples.ofrhm.pool import HostRecord, VIPPool


def test_secret_change_fails_closed():
    provider = _InProcessDead(_service(SECRET), seed=0)
    pool = VIPPool(
        "10.0.9.0/26", reuse_timeout_s=2, entropy_provider=provider, replica_id="0", coordination_scope="split"
    )
    pool.configure_lanes(3, epoch_length_s=30.0, quarantine_s=33.5)
    health = Health()
    host = HostRecord("h1", "host-1", "10.0.0.1", "s1", 30)
    scheduler = JitteredScheduler(pool, [host], health=health, jitter_s=0)
    poll = lambda t: scheduler.poll_once(t, fire=lambda h: scheduler.fire_at(h, t))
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


def _pinned_pool(pin):
    from dead.coord.params import CoordinationParams
    from dead.coord.pool import CoordinatedPool

    provider = _InProcessDead(_service(SECRET), seed=0)
    pool = CoordinatedPool([f"unit-{i:02}" for i in range(30)], provider=provider, member_id="0", scope="pin")
    pool.configure(CoordinationParams(lane_count=3, epoch_length_s=30.0, quarantine_s=33.5, secret_id=pin))
    return pool


def test_pinned_secret_id_refuses_keys_from_another_secret():
    from dead.coord.pool import Holder
    from dead.service.epochs import secret_id

    pool = _pinned_pool(secret_id(OTHER_SECRET))
    with pytest.raises(CoordinationSplit, match="pinned"):
        pool.draw(Holder("h", 30), 3_000.0)
    assert pool.coordination_split  # and it stays closed
    assert _pinned_pool(secret_id(SECRET)).draw(Holder("h", 30), 3_000.0)


def test_secret_id_must_be_an_id():
    with pytest.raises(ValueError, match="16 hex digits"):
        _pinned_pool("not-an-id")


def test_pinned_secret_needs_a_provider_that_reports_its_key_source():
    from helpers import _KeyProvider

    from dead.coord.params import CoordinationParams
    from dead.coord.pool import CoordinatedPool, Holder
    from dead.service.epochs import HMACKeySchedule, secret_id

    pool = CoordinatedPool(
        [f"unit-{i:02}" for i in range(30)],
        provider=_KeyProvider(HMACKeySchedule(SECRET), 0),
        member_id="0",
        scope="pin",
    )
    pool.configure(
        CoordinationParams(lane_count=3, epoch_length_s=30.0, quarantine_s=33.5, secret_id=secret_id(SECRET))
    )
    with pytest.raises(CoordinationSplit, match="no key source"):
        pool.draw(Holder("h", 30), 3_000.0)


def test_secret_id_pin_ignores_case():
    from dead.coord.pool import Holder
    from dead.service.epochs import secret_id

    assert _pinned_pool(secret_id(SECRET).upper()).draw(Holder("h", 30), 3_000.0)

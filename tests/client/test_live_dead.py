"""
The client against a live DEAD daemon (uvicorn subprocess).
"""

import time

import pytest
import requests
from helpers import POOL_CIDR, SCOPE, SECRET, UNREACHABLE, _host, _wait_for

from dead.client.health import DeadHealth
from dead.client.lease import LeaseConflict
from dead.client.providers import DeadEntropyProvider
from dead.service.epochs import (
    HMACKeySchedule,
    epoch_index,
)
from examples.ofrhm.pool import VIPPool


def test_live_daemon_serves_aligned_keys_and_coordinates_replicas(live_dead_keys):
    now = time.time()
    epoch = epoch_index(now, 2)
    current = requests.get(f"{live_dead_keys}/epoch_key", params={"scope": SCOPE}).json()
    assert current["epoch"] in (epoch, epoch + 1) and current["epoch_length_s"] == 2
    future = requests.get(f"{live_dead_keys}/epoch_key", params={"scope": SCOPE, "epoch": epoch + 5})
    assert future.status_code == 400
    batch = requests.get(
        f"{live_dead_keys}/epoch_keys", params={"scope": SCOPE, "start": epoch - 3, "end": epoch}
    ).json()["keys"]
    # Same secret, default (hmac) schedule: a local schedule reproduces the daemon's keys.
    assert batch == [HMACKeySchedule(SECRET).key(SCOPE, e) for e in range(epoch - 3, epoch + 1)]

    pools = []
    for r in range(4):
        pool = VIPPool(
            POOL_CIDR,
            reuse_timeout_s=4,
            entropy_provider=DeadEntropyProvider(live_dead_keys),
            replica_id=str(r),
            coordination_scope=SCOPE,
        )
        pool.configure_lanes(fleet_size=4, epoch_length_s=2, quarantine_s=3.0)
        pools.append(pool)
    hosts = [_host(r) for r in range(4)]
    for _ in range(3):
        picks = [pool.choose_new_vip(h, time.time()) for pool, h in zip(pools, hosts, strict=True)]
        assert len(set(picks)) == len(picks)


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


def test_live_daemon_leases(live_dead_leases):
    provider = DeadEntropyProvider(live_dead_leases)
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

"""DeadClient against a live daemon, LocalDead in-process, and the provider over either."""

import base64

import pytest
from helpers import SCOPE, SECRET, UNREACHABLE

from dead.client.providers import DeadEntropyProvider
from dead.client.transport import DeadClient, DeadUnavailable, LeaseConflict, LocalDead
from dead.service.emn import EntropyMixingNetwork
from dead.service.epochs import EpochKeyService, HMACKeySchedule
from dead.service.leases import LaneLeaseTable


def test_client_covers_every_endpoint(live_dead_keys):
    client = DeadClient(live_dead_keys)
    assert client.health()["status"] in ("healthy", "degraded")
    assert client.status()["status"] == "ok"
    assert len(base64.b64decode(client.entropy(16)["data"])) == 16
    assert 0 <= int(client.entropy_int(8, context="x")["value"]) < 256
    current = client.epoch_key(SCOPE)
    batch = client.epoch_keys(SCOPE, current["epoch"] - 2, current["epoch"])
    assert batch["keys"][-1] == current["key"]
    assert client.epoch_key(SCOPE, current["epoch"] - 1)["key"] == batch["keys"][-2]
    grant = client.lease_acquire("t", 1)
    with pytest.raises(LeaseConflict) as e:
        client.lease_acquire("t", 1)
    assert e.value.reason == "full"
    client.lease_release("t", grant["lane"], grant["token"], 1)


def test_client_says_when_dead_is_unreachable():
    client = DeadClient(UNREACHABLE)
    for call in (client.status, lambda: client.epoch_keys(SCOPE, 0, 1), lambda: client.lease_acquire("t", 1)):
        with pytest.raises(DeadUnavailable):
            call()
    assert issubclass(DeadUnavailable, RuntimeError)


def test_local_dead_serves_keys_leases_and_entropy():
    keys = EpochKeyService(HMACKeySchedule(SECRET), epoch_length_s=30.0)
    clock = lambda: 3_000.0  # noqa: E731
    dead = LocalDead(LaneLeaseTable(ttl_s=90, stale_s=10), clock, keys=keys, emn=EntropyMixingNetwork())
    assert dead.epoch_keys(SCOPE, 98, 100)["keys"] == keys.keys(SCOPE, 98, 100, 3_000.0)
    assert dead.epoch_key(SCOPE)["epoch"] == 100
    for bits in (1, 8, 33, 64):
        assert 0 <= int(dead.entropy_int(bits)["value"]) < 1 << bits
    grant = dead.lease_acquire("t", 1)
    with pytest.raises(LeaseConflict):
        dead.lease_renew("t", grant["lane"], grant["token"], 0)  # counter replay
    dead.reachable = False
    with pytest.raises(DeadUnavailable):
        dead.epoch_key(SCOPE)
    with pytest.raises(DeadUnavailable, match="no EMN"):
        LocalDead().entropy_int(8)


def test_provider_runs_on_local_dead():
    keys = EpochKeyService(HMACKeySchedule(SECRET), epoch_length_s=30.0)
    provider = DeadEntropyProvider(client=LocalDead(keys=keys, emn=EntropyMixingNetwork(), clock=lambda: 3_000.0))
    assert provider.remote
    assert provider.choice(["a", "b", "c"]) in ("a", "b", "c")
    assert 1.0 <= provider.get_jitter(1.0, 0.5) <= 1.5
    assert provider.get_epoch_keys(SCOPE, 99, 100) == keys.keys(SCOPE, 99, 100, 3_000.0)
    assert provider.key_sources[SCOPE].endswith(keys.secret_id)

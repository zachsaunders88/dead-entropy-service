"""Shared test helpers: epoch keys from a local schedule, small fleets of pools, hosts and config."""

import random
import time
from types import SimpleNamespace

from dead.client.providers import DeadEntropyProvider, EntropyProvider
from dead.client.transport import LocalDead
from dead.service.epochs import (
    EpochKeyService,
    HMACKeySchedule,
)
from examples.ofrhm.pool import HostRecord, VIPPool

SECRET = bytes(range(32))
SCOPE = "test-v2"
TOKEN = "live-token"  # bearer token for scope "live" on the live_dead_tokens daemon
POOL_CIDR = "10.0.2.0/24"  # 254 addresses


class _KeyProvider(EntropyProvider):
    """Epoch keys from a local schedule, local draws from a seeded PRNG; no HTTP."""

    def __init__(self, schedule, seed):
        self.schedule = schedule
        self.rng = random.Random(seed)

    def get_epoch_keys(self, scope, start, end):
        return [self.schedule.key(scope, e) for e in range(start, end + 1)]

    def choice(self, seq, **kwargs):
        return self.rng.choice(seq)


def _fleet(
    k,
    *,
    cidr=POOL_CIDR,
    reuse_timeout_s=2,
    epoch_length_s=1.0,
    quarantine_s=1.5,
    swaps_per_epoch=None,
    window_epochs=120,
    schedule=None,
):
    schedule = schedule or HMACKeySchedule(SECRET)
    pools = []
    for r in range(k):
        pool = VIPPool(
            cidr,
            reuse_timeout_s=reuse_timeout_s,
            entropy_provider=_KeyProvider(schedule, seed=r),
            replica_id=str(r),
            coordination_scope=SCOPE,
        )
        pool.configure_lanes(
            fleet_size=k,
            epoch_length_s=epoch_length_s,
            quarantine_s=quarantine_s,
            swaps_per_epoch=swaps_per_epoch,
            window_epochs=window_epochs,
        )
        pools.append(pool)
    return pools


def _host(r, j=0):
    return HostRecord(f"r{r}h{j}", f"host-{r}-{j}", f"10.0.0.{r * 10 + j + 1}", "s1", 1)


def _vip_cfg(**overrides):
    base = dict(
        pool_cidr=POOL_CIDR,
        mutation_interval=30,
        reuse_timeout_s=60,
        coordination_scope=SCOPE,
        replica_id=None,
        coordination_mode="lanes",
        fleet_size=None,
        epoch_length_s=30.0,
        swaps_per_epoch=None,
        drift_window_epochs=120,
        max_clock_skew_s=0.5,
        quarantine_s=None,
        lane_assignment="static",
    )
    base.update(overrides)
    return SimpleNamespace(**base)


UNREACHABLE = "http://127.0.0.1:9"  # discard port: connection refused


class _Clock:
    def __init__(self, t=0.0):
        self.t = t

    def __call__(self):
        return self.t


def _leased_pool(seed, cidr="10.0.9.0/26", lanes=4):
    from examples.ofrhm.pool import VIPPool

    pool = VIPPool(
        cidr,
        reuse_timeout_s=2,
        entropy_provider=_KeyProvider(HMACKeySchedule(SECRET), seed),
        coordination_scope="lease-test",
    )
    pool.configure_lanes(lanes, epoch_length_s=30.0, quarantine_s=33.5, leased=True)
    return pool


class _InProcessDead(DeadEntropyProvider):
    """DeadEntropyProvider over an in-process EpochKeyService, no HTTP."""

    def __init__(self, service, seed):
        super().__init__(client=LocalDead(keys=service))
        self.rng = random.Random(seed)

    @property
    def service(self):
        return self.client.keys

    @service.setter
    def service(self, value):  # swapping it stands for a DEAD restart
        self.client.keys = value

    def choice(self, seq, **kwargs):
        return self.rng.choice(seq)


def _service(secret, epoch_length_s=30.0):
    return EpochKeyService(HMACKeySchedule(secret), epoch_length_s=epoch_length_s)


OTHER_SECRET = bytes(range(32, 64))


def _split_pool(provider, swaps=None, cidr="10.0.9.0/28", lanes=2):
    pool = VIPPool(cidr, reuse_timeout_s=0, entropy_provider=provider, coordination_scope="split")
    pool.configure_lanes(lanes, epoch_length_s=1.0, quarantine_s=1.5, swaps_per_epoch=swaps, leased=True)
    return pool


def _wait_for(predicate, timeout):
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return time.monotonic()
        time.sleep(0.002)
    return None

"""
DEAD v2.0: clock-aligned epoch keys (dead/service/epochs.py) and drifting-lane
allocation (dead/coord/partition.py, VIPPool.configure_lanes).

The central property is the one v1.1 lacks: replicas never select the same
address, whatever their local in_use_map and history_by_host contain and
whenever they mutate, provided the quarantine covers the longest gap between
two mutations of a host.
"""

import heapq
import os
import random
import subprocess
import sys
import time
from collections import Counter
from types import SimpleNamespace

import pytest
import requests

from dead.client.providers import DeadEntropyProvider, EntropyProvider, StandardRandomProvider
from dead.coord.partition import DriftingLanePartition
from dead.coord.pool import HostRecord, VIPPool
from dead.coord.stream import KeyedStream
from dead.service.epochs import (
    EpochKeyService,
    HashChainKeySchedule,
    HMACKeySchedule,
    chain_step,
    epoch_index,
)
from examples.ofrhm.app import build_vip_pool, default_quarantine_s

SECRET = bytes(range(32))
SCOPE = "test-v2"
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


# ---------------------------------------------------------------------------
# Epoch keys
# ---------------------------------------------------------------------------


@pytest.mark.parametrize("schedule_cls", [HMACKeySchedule, HashChainKeySchedule])
def test_instances_sharing_a_secret_serve_identical_keys(schedule_cls):
    a = EpochKeyService(schedule_cls(SECRET), epoch_length_s=30)
    b = EpochKeyService(schedule_cls(SECRET), epoch_length_s=30)
    other = EpochKeyService(schedule_cls(bytes(32)), epoch_length_s=30)
    now = 1_760_000_000.0
    assert a.key(SCOPE, None, now) == b.key(SCOPE, None, now)
    assert a.key(SCOPE, None, now)["key"] != other.key(SCOPE, None, now)["key"]
    assert a.key(SCOPE, None, now)["key"] != a.key("other-scope", None, now)["key"]
    assert a.keys(SCOPE, 100, 140, now) == b.keys(SCOPE, 100, 140, now)


def test_epochs_are_clock_aligned():
    service = EpochKeyService(HMACKeySchedule(SECRET), epoch_length_s=30)
    assert service.current_epoch(59.999) == 1
    assert service.current_epoch(60.0) == 2
    assert epoch_index(1_760_000_015.0, 30) == 58_666_667
    info = service.key(SCOPE, None, 75.0)
    assert (info["epoch"], info["epoch_start"]) == (2, 60.0)


def test_future_epochs_are_refused_beyond_the_skew_allowance():
    service = EpochKeyService(HMACKeySchedule(SECRET), epoch_length_s=30, max_future_skew_s=1.0)
    service.key(SCOPE, 3, 89.5)  # epoch 3 starts at 90; within 1 s
    with pytest.raises(ValueError):
        service.key(SCOPE, 3, 88.5)
    with pytest.raises(ValueError):
        service.keys(SCOPE, 0, 4, 100.0)
    with pytest.raises(ValueError):
        service.keys(SCOPE, 0, EpochKeyService.MAX_BATCH, 1e9)


def test_hash_chain_reveals_past_keys_but_not_future_ones():
    schedule = HashChainKeySchedule(SECRET, length=500, checkpoint_every=32)
    for e in (1, 31, 32, 33, 250, 499, 501, 999):
        assert chain_step(schedule.key(SCOPE, e)) == schedule.key(SCOPE, e - 1)
    # Chains restart at block boundaries.
    assert chain_step(schedule.key(SCOPE, 500)) != schedule.key(SCOPE, 499)


def test_default_schedule_is_hmac(monkeypatch):
    from dead.service.app import _build_epoch_service

    monkeypatch.delenv("DEAD_EPOCH_SCHEDULE", raising=False)
    monkeypatch.setenv("DEAD_EPOCH_SECRET", SECRET.hex())
    assert isinstance(_build_epoch_service().schedule, HMACKeySchedule)


def test_hmac_key_reveals_no_other_epoch():
    # Guards against HMAC keys being "optimised" into a chain: neighbouring keys
    # differ and neither follows from the other by chain_step.
    schedule = HMACKeySchedule(SECRET)
    for e in (1, 2, 500, 65_536):
        a, b = schedule.key(SCOPE, e - 1), schedule.key(SCOPE, e)
        assert a != b
        assert chain_step(b) != a and chain_step(a) != b


# ---------------------------------------------------------------------------
# Partition
# ---------------------------------------------------------------------------


def _partition(pool, k, swaps, window, schedule, calls=None):
    def keys_for(start, end):
        if calls is not None:
            calls.append((start, end))
        return [schedule.key(SCOPE, x) for x in range(start, end + 1)]

    return DriftingLanePartition(pool, k, swaps, window, keys_for=keys_for)


SHARED = [f"10.0.2.{i}" for i in range(6, 255)]


def test_partition_depends_only_on_the_window_of_keys():
    schedule = HMACKeySchedule(SECRET)
    running = _partition(SHARED, 5, 8, 40, schedule)
    rng = random.Random(1)
    epoch = 1_000
    for _ in range(40):
        epoch += rng.choice((1, 1, 1, 2, 5, 90))
        cold = _partition(SHARED, 5, 8, 40, schedule)
        assert running.lane_of(epoch) == cold.lane_of(epoch), epoch

    # A key outside the window has no effect; a key inside it does.
    class _Tampered:
        def __init__(self, bad_epoch):
            self.bad = bad_epoch

        def key(self, scope, e):
            return "tampered" if e == self.bad else schedule.key(scope, e)

    base = running.lane_of(5_000)
    assert _partition(SHARED, 5, 8, 40, _Tampered(5_000 - 40)).lane_of(5_000) == base
    assert _partition(SHARED, 5, 8, 40, _Tampered(5_000 - 39)).lane_of(5_000) != base


def test_lanes_stay_balanced_and_drift_boundedly():
    schedule = HMACKeySchedule(SECRET)
    swaps, k = 6, 7
    partition = _partition(SHARED, k, swaps, 120, schedule)
    expected = sorted(Counter(p % k for p in range(len(SHARED))).values())
    previous = None
    for epoch in range(500, 560):
        lane_of = partition.lane_of(epoch)
        assert sorted(lane_of) == sorted(SHARED)
        assert sorted(Counter(lane_of.values()).values()) == expected
        if previous is not None:
            moved = sum(lane_of[a] != previous[a] for a in SHARED)
            assert moved <= 4 * (swaps + 1)  # one transposition set added, one dropped
        previous = lane_of


def test_window_mixes_the_public_layout():
    # With W * S at the mixing floor, a lane should share no more with the
    # public sorted deal than a random lane would (about n / k^2 addresses).
    schedule = HMACKeySchedule(SECRET)
    k, window = 5, 120
    swaps = DriftingLanePartition.mixing_floor(len(SHARED)) / window
    partition = _partition(SHARED, k, swaps, window, schedule)
    layout_lane = {a: p % k for p, a in enumerate(sorted(SHARED))}
    overlap = [sum(partition.lane_of(e)[a] == layout_lane[a] for a in SHARED) for e in range(100, 140)]
    assert sum(overlap) / len(overlap) < 1.3 * len(SHARED) / k


def test_lane_derivation_does_not_use_stdlib_random(monkeypatch):
    def forbidden(*args, **kwargs):
        raise AssertionError("stdlib random used for lane derivation")

    monkeypatch.setattr(random, "Random", forbidden)
    schedule = HMACKeySchedule(SECRET)
    partition = _partition(SHARED, 5, 3.5, 40, schedule)
    partition.lane_of(2_000)
    partition.recent_arrivals(0, 2_000, 1_990)


GOLDEN_POOL = [f"10.0.9.{i}" for i in range(1, 15)]  # 10.0.9.0/28


def test_lane_derivation_golden_vector():
    # Pinned output of the specification. If this fails, replicas running the
    # old and new code (or two platforms) would compute different lanes.
    schedule = HMACKeySchedule(b"\x01" * 32)
    assert schedule.key("golden", 7) == "ee2038146abaffbcbee546742a5a4b0f"
    partition = DriftingLanePartition(
        GOLDEN_POOL, 3, 2.5, 8, keys_for=lambda s, e: [schedule.key("golden", x) for x in range(s, e + 1)]
    )
    lane_of = partition.lane_of(7)
    assert [len(partition._transpositions(e)) for e in range(8)] == [3, 3, 2, 2, 2, 3, 2, 2]
    assert partition._transpositions(7) == [(8, 1), (12, 0)]
    assert [lane_of[a] for a in GOLDEN_POOL] == [0, 2, 1, 1, 0, 1, 1, 0, 1, 0, 2, 0, 2, 2]


def test_short_key_batch_fails_at_once():
    sched = HMACKeySchedule(SECRET)
    part = DriftingLanePartition(
        [f"10.0.9.{i}" for i in range(1, 21)],
        fleet_size=3,
        swaps_per_epoch=2.5,
        window_epochs=8,
        keys_for=lambda a, b: [sched.key(SCOPE, e) for e in range(a, b)],  # one short
    )
    with pytest.raises(ValueError):
        part.lane(0, 100)


def test_keyed_stream_is_unbiased():
    stream = KeyedStream("unbiased", b"test|")
    draws = Counter(stream.randbelow(9) for _ in range(90_000))
    chi2 = sum((c - 10_000) ** 2 / 10_000 for c in draws.values())
    assert len(draws) == 9
    assert chi2 < 26.12  # chi-square, 8 d.o.f., p = 0.001
    assert all(0.0 <= stream.uniform() < 1.0 for _ in range(1_000))


# ---------------------------------------------------------------------------
# Allocation
# ---------------------------------------------------------------------------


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


def test_controller_wiring_activates_coordination_or_fails_at_startup():
    provider = _KeyProvider(HMACKeySchedule(SECRET), 0)
    assert build_vip_pool(_vip_cfg(), provider).lanes is None  # no replica_id: uncoordinated
    pool = build_vip_pool(_vip_cfg(replica_id="2", fleet_size=5), provider)
    assert pool.lanes is not None and pool.lane_index == 2
    # Default R = I/4 = 7.5 s: quarantine 30 + 7.5 + 2.5 + 2 x 0.5.
    assert pool.quarantine_s == default_quarantine_s(_vip_cfg()) == 41.0
    assert default_quarantine_s(_vip_cfg(mutation_jitter_s=0)) == 33.5
    with pytest.raises(ValueError):
        build_vip_pool(_vip_cfg(replica_id="2"), provider)  # lanes without fleet_size
    with pytest.raises(ValueError):
        build_vip_pool(_vip_cfg(replica_id="2", fleet_size=5), StandardRandomProvider())
    with pytest.raises(ValueError):
        build_vip_pool(_vip_cfg(replica_id="2", coordination_mode="slot"), StandardRandomProvider())


def test_controller_wiring_builds_the_given_pool_class():
    class HookedPool(VIPPool):
        pass

    provider = _KeyProvider(HMACKeySchedule(SECRET), 0)
    pool = build_vip_pool(_vip_cfg(replica_id="2", fleet_size=5), provider, pool_cls=HookedPool)
    assert type(pool) is HookedPool and pool.lanes is not None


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


# ---------------------------------------------------------------------------
# Live daemon
# ---------------------------------------------------------------------------

DEAD_PORT = 8013


@pytest.fixture
def live_dead():
    env = dict(os.environ, PYTHONPATH=os.getcwd(), DEAD_EPOCH_SECRET=SECRET.hex(), DEAD_EPOCH_LENGTH_S="2")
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


def test_live_daemon_serves_aligned_keys_and_coordinates_replicas(live_dead):
    now = time.time()
    epoch = epoch_index(now, 2)
    current = requests.get(f"{live_dead}/epoch_key", params={"scope": SCOPE}).json()
    assert current["epoch"] in (epoch, epoch + 1) and current["epoch_length_s"] == 2
    future = requests.get(f"{live_dead}/epoch_key", params={"scope": SCOPE, "epoch": epoch + 5})
    assert future.status_code == 400
    batch = requests.get(f"{live_dead}/epoch_keys", params={"scope": SCOPE, "start": epoch - 3, "end": epoch}).json()[
        "keys"
    ]
    # Same secret, default (hmac) schedule: a local schedule reproduces the daemon's keys.
    assert batch == [HMACKeySchedule(SECRET).key(SCOPE, e) for e in range(epoch - 3, epoch + 1)]

    pools = []
    for r in range(4):
        pool = VIPPool(
            POOL_CIDR,
            reuse_timeout_s=4,
            entropy_provider=DeadEntropyProvider(live_dead),
            replica_id=str(r),
            coordination_scope=SCOPE,
        )
        pool.configure_lanes(fleet_size=4, epoch_length_s=2, quarantine_s=3.0)
        pools.append(pool)
    hosts = [_host(r) for r in range(4)]
    for _ in range(3):
        picks = [pool.choose_new_vip(h, time.time()) for pool, h in zip(pools, hosts, strict=True)]
        assert len(set(picks)) == len(picks)

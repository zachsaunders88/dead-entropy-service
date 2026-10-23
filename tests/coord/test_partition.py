"""
Drifting-lane partition and the keyed stream it reads (dead/coord/partition.py, stream.py).
"""

import random
from collections import Counter

import pytest
from helpers import SCOPE, SECRET

from dead.coord.partition import DriftingLanePartition
from dead.coord.stream import KeyedStream
from dead.service.epochs import HMACKeySchedule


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

"""CoordinationParams: the checks, the swaps default and the fingerprint members compare."""

import math
from dataclasses import replace

import pytest

from dead.coord.params import MAX_POLL_GAP_S, CoordinationParams, max_gap_s, quarantine_s

ITEMS = [f"job-{i:03}" for i in range(100)]
BASE = CoordinationParams(lane_count=4, epoch_length_s=30.0, quarantine_s=41.0)


def test_swaps_default_is_the_mixing_floor_over_the_window():
    p = BASE.resolve(len(ITEMS))
    assert p.swaps_per_epoch == pytest.approx(100 * math.log(100) / 120)
    assert BASE.swaps_per_epoch is None  # resolve returns a copy


@pytest.mark.parametrize(
    "change",
    [
        dict(epoch_length_s=0),
        dict(quarantine_s=-1),
        dict(quarantine_s=30.0 * 65),
        dict(max_gap_s=42.0),  # quarantine below the longest gap between draws
        dict(window_epochs=0),
        dict(window_epochs=1000),
        dict(swaps_per_epoch=1, window_epochs=120),  # 120 swaps don't mix 100 items
        dict(lane_count=0),
        dict(lane_count=101),
    ],
)
def test_unsafe_params_are_refused(change):
    with pytest.raises(ValueError):
        replace(BASE, **change).resolve(len(ITEMS))


def test_edges_are_accepted():
    replace(BASE, quarantine_s=30.0 * 64, max_gap_s=30.0 * 64, window_epochs=958, lane_count=100).resolve(100)


def test_fingerprint_known_answer():
    # members on different versions compare this, so it must not drift
    p = BASE.resolve(len(ITEMS))
    assert p.fingerprint("hmac:abcd", ITEMS) == "efe198e92c3948dc"
    assert p.fingerprint("hmac:abcd", reversed(ITEMS)) == "efe198e92c3948dc"


def test_fingerprint_covers_every_shared_input_and_nothing_else():
    p = BASE.resolve(len(ITEMS))
    fp = p.fingerprint("hmac:abcd", ITEMS)
    assert p.fingerprint("hmac:other", ITEMS) != fp
    assert p.fingerprint("hmac:abcd", ITEMS[:-1]) != fp
    for change in [
        dict(lane_count=5),
        dict(epoch_length_s=31.0),
        dict(quarantine_s=42.0),
        dict(window_epochs=121),
        dict(swaps_per_epoch=5.0),
    ]:
        assert replace(p, **change).fingerprint("hmac:abcd", ITEMS) != fp, change
    assert replace(p, max_gap_s=40.0).fingerprint("hmac:abcd", ITEMS) == fp


def test_fingerprint_needs_resolved_params():
    with pytest.raises(ValueError):
        BASE.fingerprint("hmac:abcd", ITEMS)


def test_schedule_maths():
    # interval 30 s, jitter 7.5 s, skew 0.5 s: the OF-RHM defaults
    assert MAX_POLL_GAP_S == 2.5
    assert max_gap_s(30, 7.5) == 40.0
    assert quarantine_s(30, 7.5, 0.5) == 41.0
    assert quarantine_s(30, 0, 0.5) == 33.5
    assert quarantine_s(1, 0.25, 0, poll_gap_s=0.1) == pytest.approx(1.35)
    replace(BASE, max_gap_s=max_gap_s(30, 7.5)).resolve(len(ITEMS))  # 41 covers it

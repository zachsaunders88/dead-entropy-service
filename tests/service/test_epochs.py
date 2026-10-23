"""
Clock-aligned epoch keys (dead/service/epochs.py).
"""

import pytest
from helpers import SCOPE, SECRET

from dead.service.epochs import (
    EpochKeyService,
    HashChainKeySchedule,
    HMACKeySchedule,
    chain_step,
    epoch_index,
)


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

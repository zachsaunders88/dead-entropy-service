"""
OF-RHM example wiring: coordination is configured from config or refused at startup.
"""

import pytest
from helpers import OTHER_SECRET, SECRET, UNREACHABLE, _InProcessDead, _KeyProvider, _service, _vip_cfg

from dead.client.providers import DeadEntropyProvider, StandardRandomProvider
from dead.service.epochs import (
    HMACKeySchedule,
    secret_id,
)
from examples.ofrhm.app import build_vip_pool, default_quarantine_s
from examples.ofrhm.pool import VIPPool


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


def test_controller_wiring_for_leased_lanes():
    provider = _KeyProvider(HMACKeySchedule(SECRET), 0)
    pool = build_vip_pool(_vip_cfg(lane_assignment="lease", fleet_size=8), provider)
    assert pool.lanes is not None and pool.lane_index is None and pool.lane_count == 8
    with pytest.raises(ValueError):
        build_vip_pool(_vip_cfg(lane_assignment="lease", fleet_size=8, coordination_mode="slot"), provider)
    with pytest.raises(ValueError):
        build_vip_pool(_vip_cfg(lane_assignment="dynamic", fleet_size=8), provider)


def test_pinned_secret_id_mismatch_refuses_startup():
    provider = _InProcessDead(_service(SECRET), seed=0)
    cfg = dict(replica_id="0", fleet_size=3, epoch_length_s=30.0)
    pool = build_vip_pool(_vip_cfg(expected_secret_id=secret_id(SECRET), **cfg), provider)
    assert pool.key_source() == f"hmac:{secret_id(SECRET)}"
    with pytest.raises(ValueError, match="pins"):
        build_vip_pool(
            _vip_cfg(expected_secret_id=secret_id(OTHER_SECRET), **cfg), _InProcessDead(_service(SECRET), seed=0)
        )
    with pytest.raises(RuntimeError, match="expected_secret_id"):
        build_vip_pool(_vip_cfg(expected_secret_id=secret_id(SECRET), **cfg), DeadEntropyProvider(UNREACHABLE))

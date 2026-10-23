"""
Controller wiring for DEAD v2.0: scheduler timing defaults and the pool
builder. Kept apart from app.py (Flask), same split as the research repo.
"""

import logging
import time

from dead.coord.pool import VIPPool
from dead.coord.scheduler import MAX_POLL_GAP_S

logger = logging.getLogger("controller_wiring")


# Default per-host firing jitter as a fraction of the interval. E10b: at
# R = I/4 the S3 hit rate at +-100 ms is 2.7% (I = 30 s) against 16% on the
# shared poll, with no measurable S2 cost above the capacity bound.
DEFAULT_JITTER_FRACTION = 0.25


def mutation_jitter_s(vip_cfg) -> float:
    """Per-host firing jitter R; 0 means the legacy shared poll."""
    configured = getattr(vip_cfg, "mutation_jitter_s", None)
    if configured is None:
        return DEFAULT_JITTER_FRACTION * vip_cfg.mutation_interval
    return configured


def max_mutation_gap_s(vip_cfg) -> float:
    """Longest gap between two mutations of one host: I, plus R, plus one poll."""
    return vip_cfg.mutation_interval + mutation_jitter_s(vip_cfg) + MAX_POLL_GAP_S


def default_quarantine_s(vip_cfg) -> float:
    """
    Quarantine for addresses entering a lane: the longest gap between two
    mutations of one host plus twice the clock skew between replicas.
    """
    return max_mutation_gap_s(vip_cfg) + 2 * vip_cfg.max_clock_skew_s


def build_vip_pool(vip_cfg, entropy_provider, pool_cls=VIPPool) -> VIPPool:
    """
    Build the pool, with S2 coordination when replica_id is configured or
    lanes are leased. Misconfigured coordination fails at startup rather than
    running uncoordinated, which would silently reintroduce S2. pool_cls lets
    the network controller hook withdrawals (it must subclass VIPPool).
    """
    leased = vip_cfg.lane_assignment == "lease"
    if vip_cfg.lane_assignment not in ("static", "lease"):
        raise ValueError(f"Unknown lane_assignment {vip_cfg.lane_assignment!r}")
    if leased and vip_cfg.coordination_mode != "lanes":
        raise ValueError("lane_assignment 'lease' requires coordination_mode 'lanes'")
    coordinated = vip_cfg.replica_id is not None or leased
    pool = pool_cls(
        pool_cidr=vip_cfg.pool_cidr,
        reuse_timeout_s=vip_cfg.reuse_timeout_s,
        entropy_provider=entropy_provider,
        replica_id=vip_cfg.replica_id if coordinated else None,
        coordination_scope=vip_cfg.coordination_scope if coordinated else None,
    )
    if not coordinated:
        return pool
    if not vip_cfg.coordination_scope:
        raise ValueError("replica_id is set but coordination_scope is not")
    if vip_cfg.coordination_mode == "lanes":
        if vip_cfg.fleet_size is None:
            raise ValueError("coordination_mode 'lanes' requires fleet_size")
        quarantine = vip_cfg.quarantine_s
        if quarantine is None:
            quarantine = default_quarantine_s(vip_cfg)
        pool.configure_lanes(
            fleet_size=vip_cfg.fleet_size,
            epoch_length_s=vip_cfg.epoch_length_s,
            quarantine_s=quarantine,
            swaps_per_epoch=vip_cfg.swaps_per_epoch,
            window_epochs=vip_cfg.drift_window_epochs,
            leased=leased,
            max_mutation_gap_s=max_mutation_gap_s(vip_cfg),
        )
        who = "leased lane" if leased else f"replica {vip_cfg.replica_id}"
        logger.info(f"S2 coordination: drifting lanes, {who} of {vip_cfg.fleet_size}, quarantine {quarantine:.1f} s")
        check_secret_pin(pool, vip_cfg)
    elif vip_cfg.coordination_mode == "slot":
        if not hasattr(entropy_provider, "get_epoch_key"):
            raise ValueError("coordination_mode 'slot' requires the DEAD entropy provider")
        logger.info(f"S2 coordination: DEAD v1.1 shuffled slot, replica {vip_cfg.replica_id}")
    else:
        raise ValueError(f"Unknown coordination_mode {vip_cfg.coordination_mode!r}")
    return pool


def check_secret_pin(pool: VIPPool, vip_cfg):
    """
    Static lanes have no lease authority to compare replicas, and a replica
    whose DEAD has another secret (a sidecar left on its own random secret)
    computes different lanes with every local check passing. Pinning the
    fleet secret's id in config catches that at startup.
    """
    expected = getattr(vip_cfg, "expected_secret_id", None)
    if expected is None:
        if vip_cfg.lane_assignment == "static":
            logger.warning(
                "expected_secret_id unset: nothing checks that every replica's DEAD serves keys from the same secret"
            )
        return
    try:
        pool.coordination_fingerprint(time.time())
    except Exception as e:
        raise RuntimeError(f"Cannot check expected_secret_id, DEAD epoch keys unavailable: {e}") from e
    source = pool.key_source()
    actual = source.split(":", 1)[1] if source else None
    if actual != expected:
        raise ValueError(
            f"DEAD serves epoch keys from secret {actual}, config pins {expected}: "
            f"refusing to start with lanes the fleet does not share"
        )

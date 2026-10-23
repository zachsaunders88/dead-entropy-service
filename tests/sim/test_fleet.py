"""
Fleet simulations: outages, membership changes, clones and sidecar splits on simulated time.
"""

import logging

import pytest
from helpers import OTHER_SECRET, SECRET, _Clock, _host, _InProcessDead, _service, _split_pool
from s2_fleet_sim import FleetSim

from dead.client.lease import LaneLease
from dead.client.transport import LocalDead
from dead.service.leases import LaneLeaseTable


@pytest.mark.parametrize("seed", [1, 2, 3])
def test_outage_with_withdrawal_never_collides(seed):
    sim = FleetSim(n=30, lanes=5, m=2, T=2, seed=seed)
    replicas = [sim.join(f"r{i}", lane_index=i) for i in range(5)]
    cut = replicas[0]
    sim.run(20)
    out = sim.run(80, events=[(40, lambda: cut.set_reachable(False)), (60, lambda: cut.set_reachable(True))])
    assert out["collided"] == 0.0
    assert cut.health.withdrawals >= 1
    assert all(h.item for r in replicas for h in r.hosts)


def test_outage_without_withdrawal_collides():
    """Characterisation: the withdrawal is what prevents the collisions above."""
    sim = FleetSim(n=30, lanes=5, m=2, T=2, seed=1, withdraw=False)
    replicas = [sim.join(f"r{i}", lane_index=i) for i in range(5)]
    sim.run(20)
    out = sim.run(
        80, events=[(40, lambda: replicas[0].set_reachable(False)), (60, lambda: replicas[0].set_reachable(True))]
    )
    assert out["collided"] > 0.0


def test_fleet_survives_join_leave_crash_and_clone():
    sim = FleetSim(n=64, lanes=8, m=1, T=2, seed=3)
    for i in range(4):
        sim.join(f"r{i}")
    sim.run(20)
    out = sim.run(
        59,
        events=[
            (30, lambda: sim.join("r4")),
            (40, lambda: sim.leave("r1")),
            (50, lambda: sim.crash("r2")),
            (55, lambda: sim.join("r5")),
        ],
    )
    assert out["collided"] == 0.0
    sim.run(65.0, events=[(60.0, lambda: sim.clone("r3", "r3c"))])  # detection window
    out = sim.run(120)
    assert out["collided"] == 0.0
    assert sim.replicas["r3"].lease.losses == 1 and sim.replicas["r3c"].lease.losses == 1


def _sidecar_fleet(send_fingerprint):
    """Two replicas, each with its own DEAD sidecar on its own random secret."""
    clock = _Clock(1_000.0)
    table = LaneLeaseTable(ttl_s=90, stale_s=10)
    replicas = []
    for r, secret in enumerate((SECRET, OTHER_SECRET)):
        pool = _split_pool(_InProcessDead(_service(secret, epoch_length_s=1.0), seed=r))
        lease = LaneLease(LocalDead(table, clock), pool, send_fingerprint=send_fingerprint)
        hosts = [_host(r, j) for j in range(2)]
        lease.tick(clock.t, hosts)
        replicas.append((pool, lease, hosts))
    return clock, replicas


def test_sidecar_split_is_detected():
    _, replicas = _sidecar_fleet(send_fingerprint=True)
    assert replicas[0][1].lane is not None and replicas[1][1].lane is None


def test_sidecar_split_collides_without_the_fingerprint():
    """Characterisation: what the check above prevents."""
    clock, replicas = _sidecar_fleet(send_fingerprint=False)
    assert {lease.lane for _, lease, _ in replicas} == {0, 1}
    collided = 0
    for step in range(300):
        clock.t = 1_000.0 + step * 0.4
        for pool, _, hosts in replicas:
            for h in hosts:
                try:
                    pool.choose_new_vip(h, clock.t)
                except RuntimeError:
                    pass
        collided += bool(set(replicas[0][0].in_use_map) & set(replicas[1][0].in_use_map))
    assert collided > 0


@pytest.mark.parametrize("seed", [5, 6, 9])
def test_restore_redraw_desynchronises_a_co_located_clone(seed):
    # Sidecar DEAD and kernel cloned with the controller. Without purpose
    # contexts these seeds put the pair back in step: the clone's redraw and
    # the original's next request had equal context, so equal EMN state.
    from s2_membership_experiment import clone_restore

    logging.disable(logging.CRITICAL)
    try:
        locked = clone_restore(64, seed, leased=False, placement="sidecar", signal="none")
        hooked = clone_restore(64, seed, leased=False, placement="sidecar", signal="hook")
    finally:
        logging.disable(logging.NOTSET)
    assert locked["collided_after"] == pytest.approx(1.0)
    assert hooked["collided_after"] < 0.25

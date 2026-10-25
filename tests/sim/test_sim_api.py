from dataclasses import replace

from dead.sim import FleetSim, SimConfig


def test_default_config_is_the_v2_scaled_time_model():
    # same floats as the v2 sim's module constants, which the golden test depends on
    s = 1 / 30
    c = SimConfig()
    assert (c.poll_min, c.poll_max, c.poll_gap) == (1.0 * s, 1.5 * s, 2.5 * s)
    assert (c.wake_cap, c.lease_stale, c.restore_jump) == (1.0 * s, 10 * s, 2 * s)
    assert c.quarantine == (1.0 + 2.5 * s + 2 * (0.5 * s)) + 0.25
    assert replace(c, interval_s=60.0).poll_gap == 2.5 / 60


def test_any_item_pool_runs():
    sim = FleetSim(40, lanes=4, holders=3, seed=2)
    assert sim.items[:2] == ["item-000", "item-001"]
    for i in range(4):
        sim.join(f"m{i}", lane_index=i)
    out = sim.run(30)
    assert out["collided"] == 0.0
    assert all(h.item and h.item.startswith("item-") for m in sim.members.values() for h in m.holders)
    assert set(out) == {"collided", "unserved", "live_holder_time"}

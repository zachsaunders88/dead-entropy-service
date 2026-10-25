import json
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


def _outage_sim(withdraw=True):
    sim = FleetSim(30, lanes=5, holders=2, seed=1, withdraw=withdraw)
    members = [sim.join(f"m{i}", lane_index=i) for i in range(5)]
    sim.run(20)
    sim.run(80, events=[(40, lambda: members[0].set_reachable(False)), (60, lambda: members[0].set_reachable(True))])
    return sim.report()


def test_report_shows_an_outage_and_who_signalled_it():
    report = _outage_sim()
    json.dumps(report)  # plain data
    assert report["span"] == 80 and report["collided_fraction"] == 0.0
    cut, rest = report["members"]["m0"], [report["members"][f"m{i}"] for i in range(1, 5)]
    assert cut["outages"] == [[40, 60]]
    (latency,) = cut["signal_latency"]
    assert 0 <= latency < 1.5  # within the next due draw, I + R
    assert cut["withdrawals"] >= 1 and cut["status"] == "healthy"  # back after the outage
    assert all(m["outages"] == [] and m["withdrawals"] == 0 for m in rest)
    assert 0 < report["unserved_fraction"] < 0.1


def test_report_without_withdrawal_shows_the_collision():
    assert _outage_sim(withdraw=False)["collided_fraction"] > 0


def test_clean_run_reports_nothing_wrong():
    sim = FleetSim(40, lanes=4, seed=3)
    for i in range(3):
        sim.join(f"m{i}")  # leased
    sim.run(20)
    report = sim.report()
    assert report["collided_fraction"] == 0.0
    for m in report["members"].values():
        assert m["withdrawals"] == 0 and m["lease_losses"] == 0 and m["signal_latency"] == []
        assert m["join_latency"] is not None and m["join_latency"] < 1
        assert m["lane"] in range(4)


def test_report_counts_a_clone_detection():
    sim = FleetSim(64, lanes=8, seed=3, restore_signal="lease")
    for i in range(4):
        sim.join(f"m{i}")
    sim.run(20)
    sim.run(60, events=[(30, lambda: sim.clone("m3", "m3c"))])
    report = sim.report()
    assert report["members"]["m3"]["lease_losses"] == 1 and report["members"]["m3c"]["lease_losses"] == 1
    assert report["members"]["m3c"]["restores"] in (["lease_forked"], ["lease_lost"])

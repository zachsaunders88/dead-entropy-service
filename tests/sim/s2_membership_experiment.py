"""
E7: DEAD v2.0 under membership change and DEAD outages.

Runs the controller's scheduler, lane allocator and lease client on simulated
time (tests/s2_fleet_sim.py). Time is in mutation intervals (1 = 30 s). Lease
TTL 3 intervals (90 s), stale_s 1/3 interval (10 s), m = 1 host per replica
unless stated, T = 2.

Scenarios
  membership     Leased lanes (8). Four replicas; one joins at 100, one leaves
                 cleanly at 150, one crashes at 200, one joins at 210, and one
                 is snapshot-cloned at 300. Collisions are reported outside and
                 inside the clone window (clone until both copies have dropped
                 the forked lease).
  takeover       Leased lanes (4), all held. A replica crashes at 100 and a new
                 one joins at 101, so the only free lane is the crashed one's.
                 crash_hold is how long the crashed replica's hosts keep
                 answering. The lane is handed out as safe from lease expiry
                 plus stale_s, between 2.3 and 3.3 intervals after the crash
                 (renewals every interval, TTL 3), so holds beyond that break
                 DEAD's staleness assumption.
  clone_static   Static lanes (5): the clone keeps its original's lane for good.
  clone_lease    Leased lanes (8), five replicas: the clone is detected.
  outage_static  Static lanes (5), m = 2: one replica cannot reach DEAD from 100
                 to 120. With and without withdrawal.
  outage_lease   Leased lanes (8), five replicas, same outage: the lease lapses
                 (TTL 3) and is re-acquired after.
  restore        Clone at 100 under each DEAD placement (external, sidecar) and
                 S4c restore trigger (none, clock_jump, hook, lease), static
                 lanes (5) and leased (8). Reports the clone pair's collision
                 time before and after fork detection (static lanes never
                 detect: 'before' is the first 20 intervals), whether the
                 pair's first post-restore mutations land within 1 ms, and the
                 time until their mutation times first differ by more than
                 1 ms (nan if they never do within the horizon).

Usage: python3 tests/s2_membership_experiment.py [--runs 10] [--workers N] [--only PREFIX]
"""

import argparse
import json
import logging
import math
import os
import sys
import time
from concurrent.futures import ProcessPoolExecutor

sys.path.insert(0, os.path.abspath(os.path.join(os.path.dirname(__file__), "..")))
sys.path.insert(0, os.path.abspath(os.path.dirname(__file__)))

from s2_fleet_sim import LEASE_STALE, LEASE_TTL, FleetSim

RESULTS_PATH = os.path.join(os.path.dirname(__file__), "..", "documentation", "results",
                            "s2_membership.json")
T_CRIT = {9: 2.262}
HORIZON = 400.0


def _join_latency(sim, name, joined_at):
    first = sim.replicas[name].first_allocation
    return float("nan") if first is None else first - joined_at


def membership(n, seed):
    sim = FleetSim(n=n, lanes=8, seed=seed)
    for i in range(4):
        sim.join(f"r{i}")
    sim.run(20)
    before = sim.run(299.99, events=[(100, lambda: sim.join("r4")), (150, lambda: sim.leave("r1")),
                                     (200, lambda: sim.crash("r2")), (210, lambda: sim.join("r5"))])
    # Clone window: step until both copies have dropped the forked lease.
    window = sim.run(300.0, events=[(300.0, lambda: sim.clone("r3", "r3c"))])
    detected = None
    while sim.now < 320:
        part = sim.run(sim.now + 0.05)
        for k in window:
            window[k] += part[k]
        if sim.replicas["r3"].lease.losses and sim.replicas["r3c"].lease.losses:
            detected = sim.now - 300.0
            break
    after = sim.run(HORIZON)
    outside = before["collided"] + after["collided"]
    span = (299.99 - 20) + (HORIZON - sim.now if detected is None else HORIZON - 300 - detected)
    return dict(
        collision_outside_clone=outside / span,
        clone_window_collided=window["collided"],
        clone_detection=float("nan") if detected is None else detected,
        join_latency=_join_latency(sim, "r4", 100.0),
        unserved=(before["unserved"] + after["unserved"]) / (before["live_host_time"] + after["live_host_time"]),
    )


def takeover(n, seed, crash_hold):
    sim = FleetSim(n=n, lanes=4, seed=seed, crash_hold=crash_hold)
    for i in range(4):
        sim.join(f"r{i}")
    sim.run(20)
    out = sim.run(HORIZON, events=[(100, lambda: sim.crash("r0")), (101, lambda: sim.join("r4"))])
    return dict(collision=out["collided"] / (HORIZON - 20),
                join_latency=_join_latency(sim, "r4", 101.0))


def clone(n, seed, leased):
    sim = FleetSim(n=n, lanes=8 if leased else 5, seed=seed)
    for i in range(5):
        sim.join(f"r{i}", lane_index=None if leased else i)
    sim.run(20)
    sim.run(99.99)
    first = sim.run(105.0, events=[(100.0, lambda: sim.clone("r3", "r3c"))])
    rest = sim.run(HORIZON)
    return dict(collision_first_5=first["collided"] / 5.01,
                collision_after=rest["collided"] / (HORIZON - 105.0))


MS = 1 / 30_000                     # 1 ms in interval units


def clone_restore(n, seed, leased, placement, signal):
    sim = FleetSim(n=n, lanes=8 if leased else 5, seed=seed, dead_placement=placement,
                   restore_signal=signal)
    for i in range(5):
        sim.join(f"r{i}", lane_index=None if leased else i)
    sim.run(99.99)
    t0 = 100.0
    window = sim.run(t0, events=[(t0, lambda: sim.clone("r3", "r3c"))])
    detected = None
    while sim.now < t0 + 20:
        part = sim.run(sim.now + 0.05)
        for k in window:
            window[k] += part[k]
        if leased and sim.replicas["r3"].lease.losses and sim.replicas["r3c"].lease.losses:
            detected = sim.now - t0
            break
    span_before = sim.now - t0
    t_end = sim.now
    after = sim.run(HORIZON)
    a = [t for t in sim.replicas["r3"].mutation_times[0] if t >= t0]
    b = sim.replicas["r3c"].mutation_times[0]
    simultaneous = bool(a and b and abs(a[0] - b[0]) < MS)
    divergence = float("nan")
    for x, y in zip(a, b):
        if abs(x - y) >= MS:
            divergence = min(x, y) - t0
            break
    return dict(collided_before=window["collided"] / span_before,
                collided_after=after["collided"] / (HORIZON - t_end),
                detection=float("nan") if detected is None else detected,
                first_mutation_simultaneous=float(simultaneous),
                divergence=divergence)


def outage(n, seed, leased, withdraw, m=2):
    sim = FleetSim(n=n, lanes=8 if leased else 5, m=m, seed=seed, withdraw=withdraw)
    replicas = [sim.join(f"r{i}", lane_index=None if leased else i) for i in range(5)]
    cut = replicas[0]
    sim.run(20)
    out = sim.run(HORIZON, events=[(100, lambda: cut.set_reachable(False)),
                                   (120, lambda: cut.set_reachable(True))])
    return dict(collision=out["collided"] / (HORIZON - 20),
                unserved=out["unserved"] / out["live_host_time"],
                withdrawals=cut.health.withdrawals,
                lease_losses=cut.lease.losses if cut.lease else 0)


SCENARIOS = {
    "membership n=64":                 (membership, dict(n=64)),
    "membership n=249":                (membership, dict(n=249)),
    "takeover hold=1":                 (takeover, dict(n=64, crash_hold=1.0)),
    "takeover hold=2":                 (takeover, dict(n=64, crash_hold=2.0)),
    "takeover hold=6":                 (takeover, dict(n=64, crash_hold=6.0)),
    "takeover hold=15":                (takeover, dict(n=64, crash_hold=15.0)),
    "clone static n=64":               (clone, dict(n=64, leased=False)),
    "clone lease n=64":                (clone, dict(n=64, leased=True)),
    "outage static n=30 withdraw":     (outage, dict(n=30, leased=False, withdraw=True)),
    "outage static n=30 no-withdraw":  (outage, dict(n=30, leased=False, withdraw=False)),
    "outage static n=64 withdraw":     (outage, dict(n=64, leased=False, withdraw=True)),
    "outage static n=64 no-withdraw":  (outage, dict(n=64, leased=False, withdraw=False)),
    "outage lease n=64 withdraw":      (outage, dict(n=64, leased=True, withdraw=True)),
}
for _leased in (False, True):
    for _placement in ("external", "sidecar"):
        for _signal in ("none", "clock_jump", "hook") + (("lease",) if _leased else ()):
            SCENARIOS[f"restore {'lease' if _leased else 'static'} {_placement} {_signal}"] = (
                clone_restore, dict(n=64, leased=_leased, placement=_placement, signal=_signal))


def _run(args):
    name, seed = args
    logging.disable(logging.CRITICAL)
    fn, kwargs = SCENARIOS[name]
    return name, fn(seed=seed, **kwargs)


def _summary(values):
    values = [v for v in values if not (isinstance(v, float) and math.isnan(v))]
    if not values:
        return dict(mean=float("nan"), lo=float("nan"), hi=float("nan"), max=float("nan"), n=0)
    n = len(values)
    mean = sum(values) / n
    sd = math.sqrt(sum((v - mean) ** 2 for v in values) / (n - 1)) if n > 1 else 0.0
    half = T_CRIT.get(n - 1, 1.96) * sd / math.sqrt(n) if n > 1 else 0.0
    return dict(mean=mean, lo=max(0.0, mean - half), hi=mean + half, max=max(values), n=n)


def main():
    parser = argparse.ArgumentParser(description="E7: DEAD v2.0 membership and outage scenarios")
    parser.add_argument("--runs", type=int, default=10)
    parser.add_argument("--workers", type=int, default=max(1, (os.cpu_count() or 2) - 1))
    parser.add_argument("--out", default=RESULTS_PATH)
    parser.add_argument("--only", default="", help="run only scenarios whose name starts with this")
    args = parser.parse_args()

    started = time.time()
    names = [name for name in SCENARIOS if name.startswith(args.only)]
    jobs = [(name, seed) for name in names for seed in range(args.runs)]
    per = {name: [] for name in names}
    with ProcessPoolExecutor(max_workers=args.workers) as ex:
        for name, result in ex.map(_run, jobs):
            per[name].append(result)

    results = {}
    for name, runs in per.items():
        results[name] = {metric: _summary([r[metric] for r in runs]) for metric in runs[0]}
        cells = "  ".join(f"{metric}={s['mean']:.4g} (max {s['max']:.4g})" for metric, s in results[name].items())
        print(f"{name:34} {cells}")

    meta = dict(runs=args.runs, horizon_intervals=HORIZON, lease_ttl=LEASE_TTL, lease_stale=LEASE_STALE,
                elapsed_s=round(time.time() - started, 1))
    os.makedirs(os.path.dirname(args.out), exist_ok=True)
    with open(args.out, "w") as f:
        json.dump(dict(meta=meta, results=results), f, indent=1)
    print(f"\nResults written to {os.path.relpath(args.out)}  ({meta['elapsed_s']} s)")


if __name__ == "__main__":
    main()

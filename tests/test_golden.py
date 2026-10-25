"""
Golden behaviour for v2.0 as imported (v2.0-import). Refactors must keep this
identical, anything that changes it is a behaviour change and needs a reason.

Regenerate on purpose only: DEAD_UPDATE_GOLDEN=1 pytest tests/test_golden.py
"""

import json
import os
import random
from pathlib import Path

from dead.client.providers import EntropyProvider
from dead.coord.partition import DriftingLanePartition
from dead.service.epochs import EpochKeyService, HashChainKeySchedule, HMACKeySchedule, secret_id
from dead.service.leases import LaneLeaseTable, LeaseError
from dead.sim import FleetSim
from examples.ofrhm.pool import HostRecord, VIPPool

GOLDEN = Path(__file__).parent / "golden" / "v2_behaviour.json"
SECRET = bytes(range(32))
SCOPE = "golden"
# the pool the v2 sim used, n=24
SIM_ITEMS = [f"10.0.4.{i}" for i in range(6, 30)]


class _Provider(EntropyProvider):
    # keys from a local schedule, draws from a seeded PRNG
    def __init__(self, schedule, seed):
        self.schedule = schedule
        self.rng = random.Random(seed)

    def get_epoch_keys(self, scope, start, end):
        return [self.schedule.key(scope, e) for e in range(start, end + 1)]

    def choice(self, seq, **kwargs):
        return self.rng.choice(seq)


def _keys():
    hmac_s = HMACKeySchedule(SECRET)
    chain = HashChainKeySchedule(SECRET, length=64, checkpoint_every=8)
    svc = EpochKeyService(hmac_s, epoch_length_s=30.0)
    return dict(
        secret_id=secret_id(SECRET),
        hmac=[hmac_s.key(SCOPE, e) for e in [0, 1, 2, 3, 10**6]],
        chain=[chain.key(SCOPE, e) for e in [0, 1, 7, 8, 63, 64, 130]],
        service=svc.key(SCOPE, None, 1_000_000.0),
        batch=svc.keys_body(SCOPE, 33_300, 33_303, 1_000_000.0),
    )


def _partition():
    sched = HMACKeySchedule(SECRET)
    pool = [f"10.0.9.{i}" for i in range(1, 21)]
    part = DriftingLanePartition(
        pool,
        fleet_size=3,
        swaps_per_epoch=2.5,
        window_epochs=8,
        keys_for=lambda a, b: [sched.key(SCOPE, e) for e in range(a, b + 1)],
    )
    return dict(
        lanes={e: [part.lane(i, e) for i in range(3)] for e in range(100, 104)},
        arrivals=part.recent_arrivals(0, 103, 100),
    )


def _pool():
    sched = HMACKeySchedule(SECRET)
    out = {}
    for r in range(3):
        pool = VIPPool(
            "10.0.2.0/26",
            reuse_timeout_s=2,
            entropy_provider=_Provider(sched, r),
            replica_id=str(r),
            coordination_scope=SCOPE,
        )
        pool.configure_lanes(fleet_size=3, epoch_length_s=1.0, quarantine_s=1.5, window_epochs=40)
        hosts = [HostRecord(f"r{r}h{j}", f"host-{r}-{j}", f"10.0.0.{r * 10 + j + 1}", "s1", 1) for j in range(2)]
        now = 1_000.0
        picks = []
        for h in hosts:
            # not assign_initial_vip, that one reads the wall clock
            picks.append(pool.choose_new_vip(h, now))
        for _ in range(6):
            now += 1.3
            for h in hosts:
                picks.append(pool.choose_new_vip(h, now))
        out[r] = dict(
            picks=picks, safe_until=[pool.safe_until(h) for h in hosts], fingerprint=pool.coordination_fingerprint(now)
        )
    return out


def _leases():
    tokens = random.Random("golden-tokens")
    table = LaneLeaseTable(ttl_s=3.0, stale_s=1.0, token_source=lambda: tokens.randbytes(16).hex())
    log = []

    def call(fn, *args, **kw):
        try:
            log.append(fn(*args, **kw))
        except LeaseError as e:
            log.append(dict(error=e.reason))

    call(table.acquire, SCOPE, 3, 0.0, fp="fp1")
    call(table.acquire, SCOPE, 3, 0.1, fp="fp1")
    call(table.acquire, SCOPE, 3, 0.2, fp="other")  # mismatch
    a = log[0]
    call(table.renew, SCOPE, a["lane"], a["token"], 1, 1.0, fp="fp1")
    call(table.renew, SCOPE, a["lane"], a["token"], 2, 2.0, fp="fp1")
    call(table.renew, SCOPE, a["lane"], a["token"], 2, 2.1, fp="fp1")  # replayed counter, clone
    b = log[1]
    call(table.release, SCOPE, b["lane"], b["token"], 1, 2.5)
    call(table.acquire, SCOPE, 3, 2.6, fp="fp1")
    log.append(table.snapshot(SCOPE, 8.0))
    return log


def _sim():
    out = {}
    for placement, signal in [
        ("external", "none"),
        ("sidecar", "lease"),
        ("sidecar", "hook"),
        ("external", "clock_jump"),
    ]:
        sim = FleetSim(SIM_ITEMS, lanes=4, holders=2, seed=7, dead_placement=placement, restore_signal=signal)
        for r in ("a", "b", "c"):
            sim.join(r)
        acc = sim.run(
            6.0,
            events=[
                (2.0, lambda s=sim: s.clone("a", "a2")),
                (3.0, lambda s=sim: s.leave("b")),
                (3.5, lambda s=sim: s.crash("c")),
                (4.0, lambda s=sim: s.join("d")),
            ],
        )
        out[f"{placement}/{signal}"] = dict(
            acc=acc,
            replicas={
                n: dict(times=r.draw_times, vips=[h.item for h in r.holders], health=r.health.snapshot())
                for n, r in sorted(sim.members.items())
            },
            lease_table=sim.table.snapshot("fleet-sim", sim.now),
        )
    return out


def snapshot():
    # json round trip so tuples/int keys compare the same as the stored file
    raw = dict(keys=_keys(), partition=_partition(), pool=_pool(), leases=_leases(), sim=_sim())
    return json.loads(json.dumps(raw, sort_keys=True))


def test_behaviour_matches_v2_import():
    got = snapshot()
    if os.environ.get("DEAD_UPDATE_GOLDEN"):
        GOLDEN.parent.mkdir(exist_ok=True)
        GOLDEN.write_text(json.dumps(got, sort_keys=True, indent=1) + "\n")
    want = json.loads(GOLDEN.read_text())
    for part in want:
        assert got[part] == want[part], f"golden mismatch in {part}"

"""
The whole library on work units instead of addresses: members draw units for their
workers on a simulated clock, through JitteredScheduler, with static or leased lanes.
No unit is ever held by two workers, and a member that loses DEAD withdraws its
workers rather than risk a collision.
"""

import random
from collections import Counter

from helpers import SECRET

from dead import (
    CoordinatedPool,
    CoordinationParams,
    EntropyProvider,
    Health,
    Holder,
    JitteredScheduler,
    LaneLease,
    LocalDead,
)
from dead.service.epochs import HMACKeySchedule
from dead.service.leases import LaneLeaseTable

SCOPE = "work-units"
UNITS = [f"unit-{i:03}" for i in range(24)]  # 6 per lane, half of them busy
STEP = 0.05  # poll every 1/20 of a draw interval
# interval 1 + jitter 0.25 + a poll fits in the quarantine; fast drift so an outage matters
PARAMS = CoordinationParams(4, epoch_length_s=1.0, quarantine_s=1.5, swaps_per_epoch=2.0)


class _Dead(EntropyProvider):
    """Shared epoch keys, private seeded draws; can lose DEAD."""

    def __init__(self, seed):
        self.schedule = HMACKeySchedule(SECRET)
        self.rng = random.Random(seed)
        self.reachable = True

    def get_epoch_keys(self, scope, start, end):
        if not self.reachable:
            raise RuntimeError("DEAD unreachable")
        return [self.schedule.key(scope, e) for e in range(start, end + 1)]

    def choice(self, seq, **kwargs):
        return self.rng.choice(seq)

    def get_jitter(self, base_seconds, jitter_fraction=0.5, allow_fallback=True, context=None):
        return base_seconds + self.rng.random() * base_seconds * jitter_fraction


class _Member:
    def __init__(self, name, seed, lane=None, transport=None, withdraw=True):
        self.provider = _Dead(seed)
        self.pool = CoordinatedPool(UNITS, reuse_window_s=2, provider=self.provider, member_id=lane, scope=SCOPE)
        self.pool.configure(PARAMS, leased=transport is not None)
        self.health = Health()
        self.lease = LaneLease(transport, self.pool, poll_gap_s=2 * STEP, health=self.health) if transport else None
        self.workers = [Holder(f"{name}-worker-{j}", 1.0) for j in range(3)]
        self.scheduler = JitteredScheduler(
            self.pool,
            self.workers,
            health=self.health,
            lease=self.lease,
            poll_gap_s=2 * STEP,
            jitter_s=0.25,
            withdraw_unsafe=withdraw,
        )
        self.live = True


def _run(members, until, events=(), clock=None):
    """Poll every live member each STEP in random order; return the most workers seen on one unit."""
    events = sorted(events, key=lambda e: e[0])
    order = random.Random(0)
    worst, t = 0, 0.0
    while t < until:
        while events and events[0][0] <= t:
            events.pop(0)[1]()
        if clock is not None:
            clock[0] = t
        for m in order.sample(members, len(members)):
            if m.live:
                m.scheduler.poll_once(t, fire=lambda h, m=m, t=t: m.scheduler.fire_at(h, t))
        held = Counter(w.item for m in members if m.live for w in m.workers if w.item)
        worst = max(worst, max(held.values(), default=0))
        t += STEP
    return worst


def _outage(withdraw, seed):
    members = [_Member(f"m{i}", seed=10 * seed + i, lane=str(i), withdraw=withdraw or i > 0) for i in range(4)]
    cut = members[0]
    down = lambda reachable: lambda: setattr(cut.provider, "reachable", reachable)  # noqa: E731
    worst = _run(members, until=45, events=[(15, down(False)), (35, down(True))])
    return worst, members


def test_static_lanes_never_share_a_unit_through_an_outage():
    for seed in range(3):
        worst, members = _outage(withdraw=True, seed=seed)
        assert worst == 1
        assert members[0].health.withdrawals >= 1  # withdrew rather than keep units it couldn't vouch for
        assert all(w.item for m in members for w in m.workers)  # and came back
        assert sum(len(w.history) for w in members[1].workers) > 3 * 35  # the others kept drawing


def test_without_withdrawal_the_same_outage_collides():
    # the control for the test above: this setup is tight enough to show a collision
    assert _outage(withdraw=False, seed=0)[0] > 1


def test_leased_lanes_through_join_and_leave():
    clock = [0.0]
    dead = LocalDead(LaneLeaseTable(ttl_s=3.0, stale_s=0.5), lambda: clock[0])
    members = [_Member(f"m{i}", seed=20 + i, transport=dead) for i in range(3)]
    first, second, late = members
    late.live = False

    def leave():
        first.lease.release(clock[0], first.workers)
        first.live = False

    worst = _run(members, until=30, events=[(5, lambda: setattr(late, "live", True)), (15, leave)], clock=clock)
    assert worst == 1
    assert None not in (second.lease.lane, late.lease.lane) and second.lease.lane != late.lease.lane
    assert all(w.item for m in (second, late) for w in m.workers)
    assert sum(len(w.history) for w in late.workers) > 3 * 15  # joined late, then drew all along

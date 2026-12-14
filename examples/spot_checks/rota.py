"""
A spot-check rota on DEAD. Inspection teams (holders) move between sites
(items) at jittered times. The rota service runs as several members, each
with a lane of the sites, so no two teams are ever at one site, and a site
can't tell from past visits when the next one comes.

Uses nothing but the public `dead` API.
"""

import json
import sys
import time
from dataclasses import dataclass
from typing import Callable, List, Optional, Sequence, TextIO

from dead import (
    MAX_POLL_GAP_S,
    CoordinatedPool,
    CoordinationParams,
    EntropyProvider,
    Health,
    Holder,
    JitteredScheduler,
    LaneLease,
    max_gap_s,
    quarantine_s,
)


class _Pool(CoordinatedPool):
    """Announces withdrawals too, so the printed rota says when a team stops holding a site."""

    announce: Optional[Callable[[Holder, float], None]] = None

    def withdraw(self, holder: Holder, now: float):
        had = holder.item
        super().withdraw(holder, now)
        if had and self.announce is not None:
            self.announce(holder, now)


@dataclass
class RotaMember:
    name: str
    pool: CoordinatedPool
    teams: List[Holder]
    health: Health
    lease: Optional[LaneLease]
    scheduler: JitteredScheduler
    announce: Callable[[Holder, float], None]


def build_member(
    name: str,
    provider: EntropyProvider,
    sites: Sequence[str],
    teams: int,
    lanes: int,
    member_index: Optional[int] = None,
    transport=None,
    scope: str = "spot-checks",
    interval_s: float = 30.0,
    jitter: float = 0.25,
    epoch_length_s: float = 30.0,
    max_skew_s: float = 0.5,
    reuse_intervals: float = 2.0,
    health: Optional[Health] = None,
    out: TextIO = sys.stdout,
    clock: Callable[[], float] = time.time,
) -> RotaMember:
    """
    One member of the rota. member_index takes a static lane of `lanes`;
    without one, the member leases a lane through `transport` (DeadClient or
    LocalDead). Every member of the scope must use the same sites, lanes,
    interval, jitter, epoch length and skew, or their lanes differ (the
    lease's fingerprint check refuses that).
    """
    jitter_s = jitter * interval_s
    params = CoordinationParams(
        lane_count=lanes,
        epoch_length_s=epoch_length_s,
        quarantine_s=quarantine_s(interval_s, jitter_s, max_skew_s),
        max_gap_s=max_gap_s(interval_s, jitter_s),
        max_skew_s=max_skew_s,
    )
    leased = member_index is None
    pool = _Pool(
        sites,
        reuse_window_s=reuse_intervals * interval_s,
        provider=provider,
        member_id=None if leased else str(member_index),
        scope=scope,
    )
    pool.configure(params, leased=leased)
    health = health if health is not None else Health()
    holders = [Holder(f"{name}-team-{j}", interval_s) for j in range(teams)]
    lease = LaneLease(transport, pool, poll_gap_s=MAX_POLL_GAP_S, health=health) if leased else None

    def announce(team: Holder, t: float):
        # site null: the team was withdrawn and holds no site
        out.write(json.dumps(dict(t=round(t, 3), member=name, team=team.id, site=team.item)) + "\n")
        out.flush()

    def draw(team: Holder, now: Optional[float]) -> str:
        site = pool.draw(team, now)
        announce(team, clock() if now is None else now)
        return site

    pool.announce = announce
    scheduler = JitteredScheduler(pool, holders, health=health, lease=lease, jitter_s=jitter_s, draw=draw)
    return RotaMember(name, pool, holders, health, lease, scheduler, announce)


def start(member: RotaMember, clock: Callable[[], float] = time.time):
    """Lease a lane if leasing, send every team to a first site, then run the scheduler in its thread."""
    now = clock()
    if member.lease is not None:
        member.lease.tick(now, member.teams)
    for team in member.teams:
        try:
            member.pool.place(team)
            member.announce(team, now)
        except Exception as e:
            # a new lane can be unusable for a while; the scheduler retries every poll
            member.health.failure("allocation", e, now)
    member.scheduler.start()


def stop(member: RotaMember, clock: Callable[[], float] = time.time):
    """Stop the scheduler and give the lane back, withdrawing every team first."""
    member.scheduler.stop()
    if member.lease is not None:
        member.lease.release(clock(), member.teams)

"""
Event-driven fleet simulator: run a DEAD configuration on simulated time
before deploying it.

Every member runs the library's own code on a simulated clock:
JitteredScheduler.poll_once (lease renewal, due draws, withdrawal),
CoordinatedPool lane allocation, and LaneLease over a LocalDead to a shared
LaneLeaseTable. Only time, DEAD reachability and the epoch-key source are
simulated.

Time is in draw intervals (I = 1, standing for SimConfig.interval_s seconds).
By default the scheduler runs as deployed: each holder fires at its own
last + I + U[0, R] with R = config.jitter, and a member wakes at its next due
holder or after U[0.5, 1.0] s (scaled), as JitteredScheduler does. jitter=0
gives the legacy shared poll every U[1.0, 1.5] s. The quarantine covers I + R
plus one poll and twice the skew.

Membership events: join, leave (clean release), crash (stop polling; the
crashed member's holders keep using their items for crash_hold), clone (a
snapshot copy that shares pool, holders, lease token and counter), and outage
(one member cannot reach DEAD for epoch keys or leases).

What separates a clone's draws from its original's depends on where DEAD runs
(dead_placement). Clones have the same holders, so the holder id context does
not separate them.
  external  One DEAD outside the cloned unit. Every request advances its
            single EMN, so the copies never receive the same output: the
            clone gets an independent draw stream.
  sidecar   DEAD inside the cloned unit, so its EMN state is cloned too. The
            worst case is modelled: the kernel generator is cloned as well (no
            vmgenid reseed), so the clone repeats its original's draws until
            a lease gives each copy its own instance tag (CoordinatedPool._context),
            after which draws differ. Any request one copy makes and the other
            does not (a restore redraw, say) also desynchronises them, as it
            ratchets one EMN and not the other.

A clone resumes the original's sleeping scheduler, so its first poll falls at
the original's next poll time, and poll gaps are drawn from each member's
own provider (with its instance tag), as JitteredScheduler._loop draws them.
restore_signal picks which S4c restore trigger reaches the clone:
  none        no trigger
  clock_jump  the clone's wall clock jumps against its monotonic clock
              (JitteredScheduler restore_jump_s heuristic)
  hook        a platform restore hook (SIGUSR1 / POST /restore)
  lease       only lease fork detection (on_fork), on both copies

Collisions are measured as the fraction of time any item is held by two
live holders.
"""

import copy
import hashlib
import heapq
import random
from collections import Counter
from dataclasses import dataclass
from typing import Dict, List, Optional, Sequence, Union

from dead.client.health import Health
from dead.client.lease import LaneLease
from dead.client.providers import EntropyProvider
from dead.client.transport import LocalDead
from dead.coord.params import MAX_POLL_GAP_S, WAKE_CAP_S, CoordinationParams
from dead.coord.pool import CoordinatedPool, Holder
from dead.coord.scheduler import JitteredScheduler
from dead.service.epochs import HMACKeySchedule
from dead.service.leases import LaneLeaseTable

SCOPE = "fleet-sim"


@dataclass(frozen=True)
class SimConfig:
    """
    The deployment being simulated. Fields ending in _s are real seconds and
    are scaled by interval_s; the rest are in draw intervals.
    """

    interval_s: float = 30.0
    jitter: float = 0.25  # R, the per-holder firing jitter
    poll_min_s: float = 1.0  # shared poll every U[poll_min_s, poll_max_s]
    poll_max_s: float = 1.5
    poll_gap_s: float = MAX_POLL_GAP_S
    wake_cap_s: float = WAKE_CAP_S
    max_skew_s: float = 0.5
    lease_ttl: float = 3.0
    lease_stale_s: float = 10.0
    restore_jump_s: float = 2.0
    restore_pause: float = 2.0  # wall-clock jump a restored clone sees

    @property
    def second(self) -> float:
        return 1 / self.interval_s

    @property
    def poll_min(self) -> float:
        return self.poll_min_s * self.second

    @property
    def poll_max(self) -> float:
        return self.poll_max_s * self.second

    @property
    def poll_gap(self) -> float:
        return self.poll_gap_s * self.second

    @property
    def wake_cap(self) -> float:
        return self.wake_cap_s * self.second

    @property
    def lease_stale(self) -> float:
        return self.lease_stale_s * self.second

    @property
    def restore_jump(self) -> float:
        return self.restore_jump_s * self.second

    @property
    def quarantine(self) -> float:
        # interval, one poll and twice the skew, then the jitter
        return (1.0 + self.poll_gap + 2 * (self.max_skew_s * self.second)) + self.jitter


class SimProvider(EntropyProvider):
    """Shared epoch keys, private draws; DEAD reachability can be switched off."""

    def __init__(self, schedule, seed, tagged=False):
        self.schedule = schedule
        self.rng = random.Random(seed)
        self.reachable = True
        # Sidecar model of the EMN: rng stands for the kernel stream R (cloned
        # with the VM), state for the EMN state. Each draw is H(state, R,
        # context) and ratchets the state, so two copies agree exactly while
        # they make requests with equal context, and drift apart for good after
        # the first that differs (unless a later pair of requests happens to
        # line up again, which purpose-separated contexts prevent).
        self.tagged = tagged
        self.state = str(seed)

    def get_epoch_keys(self, scope, start, end):
        if not self.reachable:
            raise RuntimeError("DEAD epoch keys unavailable (simulated outage)")
        return [self.schedule.key(scope, e) for e in range(start, end + 1)]

    def _u(self, context):
        if not self.tagged:
            return self.rng.random()
        h = hashlib.sha256(f"{self.state}|{self.rng.getrandbits(64)}|{context or ''}".encode()).digest()
        self.state = h[:16].hex()
        return int.from_bytes(h[16:24], "big") / 2**64

    def choice(self, seq, **kwargs):
        if not self.tagged:
            return self.rng.choice(seq)
        # Real clones share holder ids; the sim suffixes the clone's with "c"
        # for bookkeeping, so strip it to keep the contexts equal.
        holder, sep, tag = (kwargs.get("context") or "").partition("|")
        return seq[int(self._u(holder.rstrip("c") + sep + tag) * len(seq))]

    def get_jitter(self, base_seconds, jitter_fraction=0.5, allow_fallback=True, context=None):
        if context:
            # "fire:<holder id>|tag": undo the clone's bookkeeping suffix here too.
            head, sep, tag = context.partition("|")
            context = head.rstrip("c") + sep + tag
        return base_seconds + self._u(context) * base_seconds * jitter_fraction


class SimMember:
    def __init__(self, sim: "FleetSim", name: str, seed: int, lane_index: Optional[int]):
        self.sim, self.name = sim, name
        cfg = sim.config
        self.provider = SimProvider(sim.schedule, f"{seed}|{name}", tagged=sim.dead_placement == "sidecar")
        self.pool = CoordinatedPool(
            sim.items,
            reuse_window_s=sim.reuse_window,
            provider=self.provider,
            member_id=None if lane_index is None else str(lane_index),
            scope=SCOPE,
        )
        self.pool.configure(
            CoordinationParams(lane_count=sim.lanes, epoch_length_s=1.0, quarantine_s=sim.quarantine),
            leased=lane_index is None,
        )
        self.health = Health()
        self.transport = LocalDead(sim.table, clock=lambda: sim.now)
        self.lease = (
            LaneLease(self.transport, self.pool, poll_gap_s=cfg.poll_gap, health=self.health)
            if lane_index is None
            else None
        )
        self.holders = [Holder(f"{name}h{j}", 1) for j in range(sim.holders)]
        self.mono_offset = 0.0
        self.draw_times: List[List[float]] = [[] for _ in self.holders]
        self._make_scheduler()
        self.alive = True
        self.first_allocation: Optional[float] = None
        self.started_at = sim.now
        # [start, end] of each DEAD outage, and how long after each start its
        # health first showed it (None until it does)
        self.outages: List[List[Optional[float]]] = []
        self.signals: List[Optional[float]] = []

    def _make_scheduler(self):
        cfg = self.sim.config
        self.scheduler = JitteredScheduler(
            self.pool,
            self.holders,
            health=self.health,
            lease=self.lease,
            withdraw_unsafe=self.sim.withdraw,
            poll_gap_s=cfg.poll_gap,
            jitter_s=cfg.jitter,
            restore_jump_s=cfg.restore_jump,
        )
        if self.lease is not None:
            # the scheduler wires on_fork by default; each restore_signal isolates one trigger
            self.lease.on_fork = None
            if self.sim.restore_signal == "lease":
                self.lease.on_fork = lambda now, reason: self.scheduler.request_restore(reason)

    def next_poll_gap(self) -> float:
        cfg = self.sim.config
        if cfg.jitter:
            # As JitteredScheduler._loop: next due holder, or U[0.5, 1.0] s from DEAD.
            cap = self.provider.get_jitter(cfg.wake_cap / 2, 1.0, **self.scheduler._context("poll"))
            due = self.scheduler.next_due()
            now = self.sim.now
            return cap if due is None or due <= now else min(cap, due - now)
        return self.provider.get_jitter(cfg.poll_min, 0.5, **self.scheduler._context("poll"))

    def _fire(self, holder, now):
        placed = holder.item is not None
        before = holder.item
        self.scheduler.fire_at(holder, now)
        if holder.item is not None and holder.item != before:
            self.draw_times[self.holders.index(holder)].append(now)
        if not placed and holder.item is not None:
            if self.first_allocation is None:
                self.first_allocation = now
            # S4c-style spread: the holder's next draw falls at a random
            # point of its interval, not in step with its siblings.
            item, t = holder.history[-1]
            holder.history[-1] = (item, t - self.sim.rng.random())

    def poll(self, now):
        self.scheduler.poll_once(now, fire=lambda h: self._fire(h, now), mono=now + self.mono_offset)

    def set_reachable(self, reachable: bool):
        if not reachable and self.provider.reachable:
            self.outages.append([self.sim.now, None])
            self.signals.append(None)
        elif reachable and self.outages and self.outages[-1][1] is None:
            self.outages[-1][1] = self.sim.now
        self.provider.reachable = reachable
        self.transport.reachable = reachable

    def _observe(self, now: float):
        # what a monitor polling this member's /health would see; draws nothing
        if self.signals and self.signals[-1] is None and self.health.status != "healthy":
            start = self.outages[-1][0]
            assert start is not None
            self.signals[-1] = now - start

    def report(self) -> dict:
        return dict(
            alive=self.alive,
            lane=self.pool.lane_index,
            withdrawals=self.health.withdrawals,
            lease_losses=self.lease.losses if self.lease is not None else 0,
            join_latency=None if self.first_allocation is None else self.first_allocation - self.started_at,
            outages=[list(o) for o in self.outages],
            signal_latency=list(self.signals),
            restores=[reason for _, reason in self.scheduler.restores],
            status=self.health.status,
        )

    def clone(self, name: str, seed: int) -> "SimMember":
        twin = copy.copy(self)
        twin.name = name
        twin.pool = copy.deepcopy(self.pool, memo={id(self.provider): None})
        if self.sim.dead_placement == "sidecar":
            twin.provider = copy.deepcopy(self.provider)  # cloned EMN and kernel state
        else:
            twin.provider = SimProvider(self.sim.schedule, f"{seed}|{name}")
        twin.provider.reachable = self.provider.reachable
        twin.pool.provider = twin.provider
        assert twin.pool.lanes is not None
        twin.pool.lanes.keys_for = twin.pool._fetch_epoch_keys
        twin.holders = copy.deepcopy(self.holders)
        for holder in twin.holders:
            holder.id += "c"
        twin.pool.in_use = {item: hid + "c" for item, hid in twin.pool.in_use.items()}
        twin.pool.released = {hid + "c": list(h) for hid, h in twin.pool.released.items()}
        twin.health = Health()
        twin.transport = LocalDead(self.sim.table, clock=lambda: self.sim.now)
        if self.lease is not None:
            twin.lease = copy.copy(self.lease)
            twin.lease.transport, twin.lease.pool, twin.lease.health = twin.transport, twin.pool, twin.health
        twin.draw_times = [[] for _ in twin.holders]
        twin.started_at, twin.outages, twin.signals = self.sim.now, [], []
        twin._make_scheduler()
        # The clone resumes the snapshot's scheduler state.
        twin.scheduler._last_clocks = self.scheduler._last_clocks
        twin.scheduler.holder_jitter = {hid + "c": j for hid, j in self.scheduler.holder_jitter.items()}
        twin.mono_offset = self.mono_offset
        if self.sim.restore_signal == "clock_jump":
            twin.mono_offset -= self.sim.config.restore_pause
        elif self.sim.restore_signal == "hook":
            twin.scheduler.request_restore("hook")
        return twin


class FleetSim:
    """
    items: the pool, or a count for item-000, item-001, ...
    lanes: lane count; members join with a static lane_index or lease one.
    holders: holders per member. reuse_window: in intervals.
    crash_hold: how long a crashed member's holders keep their items
    (default: the lease staleness bound).
    """

    def __init__(
        self,
        items: Union[int, Sequence[str]],
        lanes: int,
        holders: int = 1,
        reuse_window: float = 2,
        seed: int = 0,
        withdraw: bool = True,
        crash_hold: Optional[float] = None,
        dead_placement: str = "external",
        restore_signal: str = "none",
        config: Optional[SimConfig] = None,
    ):
        if dead_placement not in ("external", "sidecar"):
            raise ValueError(f"Unknown dead_placement {dead_placement!r}")
        if restore_signal not in ("none", "clock_jump", "hook", "lease"):
            raise ValueError(f"Unknown restore_signal {restore_signal!r}")
        config = config or SimConfig()
        self.config = config
        self.dead_placement = dead_placement
        self.restore_signal = restore_signal
        self.quarantine = config.quarantine
        self.items = [f"item-{i:03}" for i in range(items)] if isinstance(items, int) else list(items)
        self.lanes, self.holders, self.reuse_window = lanes, holders, reuse_window
        self.rng = random.Random(f"fleet|{seed}")
        self.seed = seed
        self.schedule = HMACKeySchedule(random.Random(f"secret|{seed}").randbytes(32))
        tokens = random.Random(f"tokens|{seed}")
        self.table = LaneLeaseTable(
            ttl_s=config.lease_ttl, stale_s=config.lease_stale, token_source=lambda: tokens.randbytes(16).hex()
        )
        self.withdraw = withdraw
        self.crash_hold = config.lease_stale if crash_hold is None else crash_hold
        self.now = 0.0
        self.members: Dict[str, SimMember] = {}
        self.crashed: Dict[str, float] = {}
        self._queue: List = []
        self._seq = 0
        self.totals = dict(collided=0.0, unserved=0.0, live_holder_time=0.0)

    # -- membership --------------------------------------------------------

    def _schedule_poll(self, name, t):
        self._seq += 1
        heapq.heappush(self._queue, (t, self._seq, name))

    def join(self, name: str, lane_index: Optional[int] = None) -> SimMember:
        member = SimMember(self, name, self.seed, lane_index)
        self.members[name] = member
        self._schedule_poll(name, self.now + self.rng.uniform(0, self.config.poll_max))
        return member

    def leave(self, name: str):
        member = self.members[name]
        if member.lease is not None:
            member.lease.release(self.now, member.holders)
        else:
            for holder in member.holders:
                member.pool.withdraw(holder, self.now)
        member.alive = False

    def crash(self, name: str):
        self.members[name].alive = False
        self.crashed[name] = self.now

    def clone(self, name: str, twin_name: str) -> SimMember:
        twin = self.members[name].clone(twin_name, self.seed)
        self.members[twin_name] = twin
        # Same sleeping scheduler: the clone's next poll is the original's.
        pending = [t for t, _, n in self._queue if n == name]
        self._schedule_poll(twin_name, min(pending) if pending else self.now)
        return twin

    # -- measurement -------------------------------------------------------

    def holdings(self) -> Counter:
        held: Counter = Counter()
        for name, member in self.members.items():
            if not member.alive and not (name in self.crashed and self.now < self.crashed[name] + self.crash_hold):
                continue
            for holder in member.holders:
                if holder.item:
                    held[holder.item] += 1
        return held

    def run(self, until: float, events=()):
        """
        Advance to `until`, applying (time, callable) events in order.
        Returns time accumulators: time with any item held twice, holder-time
        without an item (withdrawn or waiting for a lane), live holder-time.
        """
        if until < self.now:
            raise ValueError(f"Cannot run back from {self.now} to {until}")
        events = sorted(events, key=lambda e: e[0])
        if events and events[0][0] < self.now:
            raise ValueError("Event scheduled in the past")
        collided = unserved = live_holder_time = 0.0
        last = self.now
        while True:
            next_event = events[0][0] if events else float("inf")
            next_poll = self._queue[0][0] if self._queue else float("inf")
            t = min(next_event, next_poll, until)
            # Account the interval [last, t) with the state as it stood.
            span = t - last
            if span > 0:
                if any(c > 1 for c in self.holdings().values()):
                    collided += span
                for member in self.members.values():
                    if member.alive:
                        live_holder_time += span * len(member.holders)
                        unserved += span * sum(1 for h in member.holders if h.item is None)
            last = self.now = t
            if next_event <= t:
                events.pop(0)[1]()  # includes events at exactly `until`
                continue
            if t >= until:
                break
            _, _, name = heapq.heappop(self._queue)
            member = self.members[name]
            if member.alive:
                member.poll(t)
                member._observe(t)
                self._schedule_poll(name, t + member.next_poll_gap())
        out = dict(collided=collided, unserved=unserved, live_holder_time=live_holder_time)
        for k, v in out.items():
            self.totals[k] += v
        return out

    def report(self) -> dict:
        """
        Everything run so far: the fraction of time any item was held twice,
        the fraction of live holder-time without an item, and per member its
        withdrawals, lease losses, join latency, outages with the delay until
        its health showed each one, restores and current status. Times in
        intervals; JSON-serialisable.
        """
        live = self.totals["live_holder_time"]
        return dict(
            span=self.now,
            items=len(self.items),
            lanes=self.lanes,
            collided_fraction=self.totals["collided"] / self.now if self.now else 0.0,
            unserved_fraction=self.totals["unserved"] / live if live else 0.0,
            members={name: m.report() for name, m in self.members.items()},
        )

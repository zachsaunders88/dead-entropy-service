"""
Event-driven fleet simulator for DEAD v2.0 membership and fail-loud behaviour.

Every replica runs the controller's own code on a simulated clock:
MutationScheduler.poll_once (lease renewal, due mutations, withdrawal),
VIPPool lane allocation, and membership.LaneLease over a LocalLeaseTransport
to a shared LaneLeaseTable. Only time, DEAD reachability and the epoch-key
source are simulated.

Time is in mutation intervals (I = 1, standing for the controller's 30 s).
By default the scheduler runs as deployed: each host fires at its own
last + I + U[0, R] with R = I/4 (mutation_jitter), and a replica wakes at its
next due host or after U[0.5, 1.0] s (scaled), as the controller does. mutation_jitter=0 gives the
legacy shared poll every U[1.0, 1.5] s. The quarantine covers I + R plus one
poll and twice the skew.

Membership events: join, leave (clean release), crash (stop polling; the
crashed replica's hosts keep answering on their addresses for crash_hold),
clone (a snapshot copy that shares pool, hosts, lease token and counter), and
outage (one replica cannot reach DEAD for epoch keys or leases).

What separates a clone's draws from its original's depends on where DEAD runs
(dead_placement). Clones manage the same hosts, so the host_id context does
not separate them.
  external  One DEAD outside the cloned unit. Every request advances its
            single EMN, so the copies never receive the same output: the
            clone gets an independent draw stream.
  sidecar   DEAD inside the cloned unit, so its EMN state is cloned too. The
            worst case is modelled: the kernel generator is cloned as well (no
            vmgenid reseed), so the clone repeats its original's draws until
            a lease gives each copy its own instance tag (VIPPool._context),
            after which draws differ. Any request one copy makes and the other
            does not (a restore redraw, say) also desynchronises them, as it
            ratchets one EMN and not the other.

A clone resumes the original's sleeping scheduler, so its first poll falls at
the original's next poll time, and poll gaps are drawn from each replica's
own provider (with its instance tag), as MutationScheduler._loop draws them.
restore_signal picks which S4c restore trigger reaches the clone:
  none        no trigger
  clock_jump  the clone's wall clock jumps against its monotonic clock
              (MutationScheduler restore_jump_s heuristic)
  hook        a platform restore hook (SIGUSR1 / POST /restore)
  lease       only lease fork detection (on_fork), on both copies

Collisions are measured as the fraction of time any address is held by two
live hosts.
"""

import copy
import hashlib
import heapq
import random
from collections import Counter
from typing import Dict, List, Optional

from dead.service.epochs import HMACKeySchedule
from dead.service.leases import LaneLeaseTable
from controller.health import DeadHealth
from controller.membership import LaneLease, LocalLeaseTransport
from controller.mutation import WAKE_CAP_S, MutationScheduler
from dead.client.providers import EntropyProvider
from dead.coord.pool import HostRecord, VIPPool

SCOPE = "fleet-sim"
SECONDS = 1 / 30                     # one controller second in interval units
POLL_MIN, POLL_MAX = 1.0 * SECONDS, 1.5 * SECONDS
POLL_GAP = 2.5 * SECONDS             # MAX_POLL_GAP_S, scaled
SKEW = 0.5 * SECONDS
QUARANTINE = 1.0 + POLL_GAP + 2 * SKEW         # shared poll (mutation_jitter=0)
MUTATION_JITTER = 0.25               # R = I/4, the controller default
WAKE_CAP = WAKE_CAP_S * SECONDS
LEASE_TTL = 3.0                      # 90 s
LEASE_STALE = 10 * SECONDS           # 10 s
RESTORE_JUMP = 2 * SECONDS           # MutationScheduler restore_jump_s
RESTORE_PAUSE = 2.0                  # wall-clock jump seen by a restored clone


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
        return int.from_bytes(h[16:24], "big") / 2 ** 64

    def choice(self, seq, **kwargs):
        if not self.tagged:
            return self.rng.choice(seq)
        # Real clones share host ids; the sim suffixes the clone's with "c"
        # for bookkeeping, so strip it to keep the contexts equal.
        host, sep, tag = (kwargs.get("context") or "").partition("|")
        return seq[int(self._u(host.rstrip("c") + sep + tag) * len(seq))]

    def get_jitter(self, base_seconds, jitter_fraction=0.5, allow_fallback=True, context=None):
        if context:
            # "fire:<host_id>|tag": undo the clone's bookkeeping suffix here too.
            head, sep, tag = context.partition("|")
            context = head.rstrip("c") + sep + tag
        return base_seconds + self._u(context) * base_seconds * jitter_fraction


class SimReplica:
    def __init__(self, sim, name: str, seed: int, lane_index: Optional[int]):
        self.sim, self.name = sim, name
        self.provider = SimProvider(sim.schedule, f"{seed}|{name}",
                                    tagged=sim.dead_placement == "sidecar")
        self.pool = VIPPool.from_candidates(
            sim.pool, reuse_timeout_s=sim.T, entropy_provider=self.provider,
            replica_id=None if lane_index is None else str(lane_index), coordination_scope=SCOPE)
        self.pool.configure_lanes(sim.lanes, epoch_length_s=1.0, quarantine_s=sim.quarantine,
                                  leased=lane_index is None)
        self.health = DeadHealth()
        self.transport = LocalLeaseTransport(sim.table, clock=lambda: sim.now)
        self.lease = (LaneLease(self.transport, self.pool, poll_gap_s=POLL_GAP, health=self.health)
                      if lane_index is None else None)
        self.hosts = [HostRecord(f"{name}h{j}", f"{name}-host-{j}", f"10.0.0.{j}", "s1", 1)
                      for j in range(sim.m)]
        self.mono_offset = 0.0
        self.mutation_times: List[List[float]] = [[] for _ in self.hosts]
        self._make_scheduler()
        self.alive = True
        self.first_allocation: Optional[float] = None
        self.started_at = sim.now

    def _make_scheduler(self):
        self.scheduler = MutationScheduler(self.pool, self.hosts, health=self.health, lease=self.lease,
                                           withdraw_unsafe=self.sim.withdraw, poll_gap_s=POLL_GAP,
                                           mutation_jitter_s=self.sim.mutation_jitter or None,
                                           restore_jump_s=RESTORE_JUMP)
        if self.lease is not None and self.sim.restore_signal == "lease":
            self.lease.on_fork = lambda now, reason: self.scheduler.request_restore(reason)

    def next_poll_gap(self) -> float:
        if self.sim.mutation_jitter:
            # As MutationScheduler._loop: next due host, or U[0.5, 1.0] s from DEAD.
            cap = self.provider.get_jitter(WAKE_CAP / 2, 1.0, **self.scheduler._context("poll"))
            due = self.scheduler.next_due()
            now = self.sim.now
            return cap if due is None or due <= now else min(cap, due - now)
        return self.provider.get_jitter(POLL_MIN, 0.5, **self.scheduler._context("poll"))

    def _mutate(self, host, now):
        placed = host.current_vip is not None
        before = host.current_vip
        self.scheduler.mutate_host_at(host, now)
        if host.current_vip is not None and host.current_vip != before:
            self.mutation_times[self.hosts.index(host)].append(now)
        if not placed and host.current_vip is not None:
            if self.first_allocation is None:
                self.first_allocation = now
            # S4c-style spread: the host's next mutation falls at a random
            # point of its interval, not in step with its siblings.
            vip, t = host.history[-1]
            host.history[-1] = (vip, t - self.sim.rng.random())

    def poll(self, now):
        self.scheduler.poll_once(now, mutate=lambda h: self._mutate(h, now),
                                 mono=now + self.mono_offset)

    def set_reachable(self, reachable: bool):
        self.provider.reachable = reachable
        self.transport.reachable = reachable

    def clone(self, name: str, seed: int) -> "SimReplica":
        twin = copy.copy(self)
        twin.name = name
        twin.pool = copy.deepcopy(self.pool, memo={id(self.provider): None})
        if self.sim.dead_placement == "sidecar":
            twin.provider = copy.deepcopy(self.provider)     # cloned EMN and kernel state
        else:
            twin.provider = SimProvider(self.sim.schedule, f"{seed}|{name}")
        twin.provider.reachable = self.provider.reachable
        twin.pool.entropy_provider = twin.provider
        twin.pool.lanes.keys_for = twin.pool._fetch_epoch_keys
        twin.hosts = copy.deepcopy(self.hosts)
        for host in twin.hosts:
            host.host_id += "c"
        twin.pool.in_use_map = {vip: hid + "c" for vip, hid in twin.pool.in_use_map.items()}
        twin.pool.history_by_host = {hid + "c": list(h) for hid, h in twin.pool.history_by_host.items()}
        twin.health = DeadHealth()
        twin.transport = LocalLeaseTransport(self.sim.table, clock=lambda: self.sim.now)
        if self.lease is not None:
            twin.lease = copy.copy(self.lease)
            twin.lease.transport, twin.lease.pool, twin.lease.health = twin.transport, twin.pool, twin.health
        twin.mutation_times = [[] for _ in twin.hosts]
        twin._make_scheduler()
        # The clone resumes the snapshot's scheduler state.
        twin.scheduler._last_clocks = self.scheduler._last_clocks
        twin.scheduler.host_jitter = {hid + "c": j for hid, j in self.scheduler.host_jitter.items()}
        twin.mono_offset = self.mono_offset
        if self.sim.restore_signal == "clock_jump":
            twin.mono_offset -= RESTORE_PAUSE
        elif self.sim.restore_signal == "hook":
            twin.scheduler.request_restore("hook")
        return twin


class FleetSim:
    def __init__(self, n: int, lanes: int, m: int = 1, T: float = 2, seed: int = 0,
                 withdraw: bool = True, crash_hold: float = LEASE_STALE,
                 dead_placement: str = "external", restore_signal: str = "none",
                 mutation_jitter: float = MUTATION_JITTER):
        if not 1 <= n <= 249:
            raise ValueError("pool size must fit a /24 with five reservations")
        if dead_placement not in ("external", "sidecar"):
            raise ValueError(f"Unknown dead_placement {dead_placement!r}")
        self.dead_placement = dead_placement
        self.mutation_jitter = mutation_jitter
        self.quarantine = QUARANTINE + mutation_jitter
        if restore_signal not in ("none", "clock_jump", "hook", "lease"):
            raise ValueError(f"Unknown restore_signal {restore_signal!r}")
        self.restore_signal = restore_signal
        self.pool = [f"10.0.4.{i}" for i in range(6, 6 + n)]
        self.lanes, self.m, self.T = lanes, m, T
        self.rng = random.Random(f"fleet|{seed}")
        self.seed = seed
        self.schedule = HMACKeySchedule(random.Random(f"secret|{seed}").randbytes(32))
        tokens = random.Random(f"tokens|{seed}")
        self.table = LaneLeaseTable(ttl_s=LEASE_TTL, stale_s=LEASE_STALE,
                                    token_source=lambda: tokens.randbytes(16).hex())
        self.withdraw = withdraw
        self.crash_hold = crash_hold
        self.now = 0.0
        self.replicas: Dict[str, SimReplica] = {}
        self.crashed: Dict[str, float] = {}
        self._queue: List = []
        self._seq = 0

    # -- membership --------------------------------------------------------

    def _schedule_poll(self, name, t):
        self._seq += 1
        heapq.heappush(self._queue, (t, self._seq, name))

    def join(self, name: str, lane_index: Optional[int] = None) -> SimReplica:
        replica = SimReplica(self, name, self.seed, lane_index)
        self.replicas[name] = replica
        self._schedule_poll(name, self.now + self.rng.uniform(0, POLL_MAX))
        return replica

    def leave(self, name: str):
        replica = self.replicas[name]
        if replica.lease is not None:
            replica.lease.release(self.now, replica.hosts)
        else:
            for host in replica.hosts:
                replica.pool.withdraw_host(host, self.now)
        replica.alive = False

    def crash(self, name: str):
        self.replicas[name].alive = False
        self.crashed[name] = self.now

    def clone(self, name: str, twin_name: str) -> SimReplica:
        twin = self.replicas[name].clone(twin_name, self.seed)
        self.replicas[twin_name] = twin
        # Same sleeping scheduler: the clone's next poll is the original's.
        pending = [t for t, _, n in self._queue if n == name]
        self._schedule_poll(twin_name, min(pending) if pending else self.now)
        return twin

    # -- measurement -------------------------------------------------------

    def holdings(self) -> Counter:
        held = Counter()
        for name, replica in self.replicas.items():
            if not replica.alive and not (name in self.crashed and self.now < self.crashed[name] + self.crash_hold):
                continue
            for host in replica.hosts:
                if host.current_vip:
                    held[host.current_vip] += 1
        return held

    def run(self, until: float, events=()):
        """
        Advance to `until`, applying (time, callable) events in order.
        Returns time accumulators: time with any address held twice, host-time
        without an address (withdrawn or waiting for a lane), live host-time.
        """
        if until < self.now:
            raise ValueError(f"Cannot run back from {self.now} to {until}")
        events = sorted(events, key=lambda e: e[0])
        if events and events[0][0] < self.now:
            raise ValueError("Event scheduled in the past")
        collided = unserved = live_host_time = 0.0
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
                for replica in self.replicas.values():
                    if replica.alive:
                        live_host_time += span * len(replica.hosts)
                        unserved += span * sum(1 for h in replica.hosts if h.current_vip is None)
            last = self.now = t
            if next_event <= t:
                events.pop(0)[1]()         # includes events at exactly `until`
                continue
            if t >= until:
                break
            _, _, name = heapq.heappop(self._queue)
            replica = self.replicas[name]
            if replica.alive:
                replica.poll(t)
                self._schedule_poll(name, t + replica.next_poll_gap())
        return dict(collided=collided, unserved=unserved, live_host_time=live_host_time)

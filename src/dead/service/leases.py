"""
DEAD v2.0 lane leases.

Static lane assignment needs a fixed fleet with sequential replica IDs (R3-3),
and two clones restored from one snapshot share a replica ID and so a lane
(S4d). Leasing replaces the configured ID with a lane leased from DEAD:

  acquire   A replica asks for any free lane of a scope's fixed lane count. DEAD
            returns the lane, a fresh holder token, the lease expiry, and the
            time from which the lane is safe to use.
  renew     The holder renews before expiry with a counter it increments on
            every attempt, and DEAD accepts any counter above the last one it
            saw, so a retry after a lost response is not mistaken for a clone.
            A snapshot clone carries the original's token and counter; as the
            two renew, one of them eventually presents a counter DEAD has
            already seen (usually at the second renewal after the fork). DEAD
            then revokes the lease, and both replicas learn they have lost it,
            one at once and the other at its next renewal. Both withdraw their
            holders and lease again, and end up in different lanes.
  release   A replica leaving cleanly withdraws its holders first, so its lane is
            free at once.
  expiry    A lease not renewed in time lapses. The holder may have crashed with
            holders still using their last items (for addresses: cached DNS,
            open flows), or may be cut off from DEAD and about to withdraw them, so
            the lane is not handed out as safe until stale_s after expiry.
  fork      After a revoked fork, either clone may hold addresses in the lane
            until its own lease would have lapsed, so the lane is safe from
            now + ttl_s + stale_s.

  mismatch  A replica's coordination fingerprint (secret id, pool and lane
            parameters, dead/coord/pool.py) differs from the one the
            scope's current holders presented. It would compute different
            lanes and collide, so it is refused a lane. The scope's
            fingerprint resets once no lane is held.

  restart   A restarted authority has an empty table, but members leased
            before the restart may still hold their lanes for up to ttl_s.
            Unless told the scope is fresh (fresh=True; DEAD_LEASE_FRESH=1 on
            a first start only), for ttl_s after the start a renewal for a
            lane nobody holds re-adopts it (token and counter as presented),
            so live holders keep their lanes, and new leases are refused
            ('restarting'): one would take a lane whose holder had not
            renewed yet, which then takes another's. Lanes left over are safe
            from start + ttl_s + stale_s, which a joiner would have had to
            wait for anyway. A store that keeps its state across restarts
            has nothing to recover, so it can run with fresh=True.

The table keeps its state in a LeaseStore, in memory by default, so one DEAD
instance is a scope's lease authority. Key serving (epochs.py) can be
replicated because it is deterministic; leasing needs that single authority,
or an external store behind the same interface, which is the deployment's one
centralised component.
"""

import secrets
import threading
from dataclasses import dataclass, field
from typing import Callable, Dict, Optional, Protocol, Set, Tuple, TypeVar

T = TypeVar("T")


class LeaseError(Exception):
    """A lease request that DEAD refuses; `reason` is machine-readable."""

    def __init__(self, reason: str, message: str):
        super().__init__(message)
        self.reason = reason


@dataclass
class Lease:
    token: str
    counter: int
    expires_at: float


@dataclass
class ScopeState:
    """Everything the table knows about one scope. Plain data, so a store can serialise it."""

    lanes: int
    leases: Dict[int, Lease] = field(default_factory=dict)
    safe_from: Dict[int, float] = field(default_factory=dict)
    fp: Optional[str] = None
    adopted: Set[int] = field(default_factory=set)  # lanes re-adopted after a restart


class LeaseStore(Protocol):
    """
    Where lease state lives. update() runs fn on the scope's state (None if
    the scope is new) and stores the state it returns, atomically per scope.
    fn may run more than once, when an external store retries after a
    conflicting write, so it must not act outside the state it is given. If
    fn raises, nothing is stored.
    """

    def update(self, scope: str, fn: Callable[[Optional[ScopeState]], Tuple[Optional[ScopeState], T]]) -> T: ...


class MemoryLeaseStore:
    """The default store: a dict in this process, so one DEAD instance is the scope's lease authority."""

    def __init__(self) -> None:
        self._scopes: Dict[str, ScopeState] = {}
        self._lock = threading.Lock()

    def update(self, scope: str, fn: Callable[[Optional[ScopeState]], Tuple[Optional[ScopeState], T]]) -> T:
        with self._lock:
            state, result = fn(self._scopes.get(scope))
            if state is not None:
                self._scopes[scope] = state
            return result


class LaneLeaseTable:
    def __init__(
        self,
        ttl_s: float = 90.0,
        stale_s: float = 10.0,
        token_source=None,
        store: Optional[LeaseStore] = None,
        fresh: bool = True,
        started_at: Optional[float] = None,
    ):
        if ttl_s <= 0 or stale_s < 0:
            raise ValueError("ttl_s must be positive and stale_s non-negative")
        self.ttl_s = ttl_s
        self.stale_s = stale_s
        # Holder tokens. Simulations pass a seeded source so runs reproduce.
        self.token_source = token_source or (lambda: secrets.token_hex(16))
        self.store: LeaseStore = store if store is not None else MemoryLeaseStore()
        # fresh=False: this may be a restart (see the module docstring). The
        # start defaults to the first request's time, which is no earlier.
        self.fresh = fresh
        self.started_at = started_at

    def _in_grace(self, now: float) -> bool:
        if self.started_at is None:
            self.started_at = now
        return not self.fresh and now < self.started_at + self.ttl_s

    def _apply(self, scope: str, lanes: Optional[int], now: float, op: Callable[[ScopeState], dict]) -> dict:
        """Run op on the scope's state through the store. A refusal is stored before it is raised (a fork revokes)."""
        if self.started_at is None:
            self.started_at = now
        started_at = self.started_at

        def fn(state: Optional[ScopeState]) -> Tuple[Optional[ScopeState], object]:
            if state is None:
                if lanes is None:
                    return None, LeaseError("unknown_scope", f"No leases in scope {scope!r}")
                if lanes < 1:
                    raise ValueError("lanes must be positive")
                state = ScopeState(lanes)
                if not self.fresh:
                    for lane in range(lanes):
                        state.safe_from[lane] = started_at + self.ttl_s + self.stale_s
            elif lanes is not None and lanes != state.lanes:
                raise ValueError(f"Scope {scope!r} has {state.lanes} lanes, not {lanes}")
            self._expire(state, now)
            try:
                return state, op(state)
            except LeaseError as e:
                return state, e

        result = self.store.update(scope, fn)
        if isinstance(result, LeaseError):
            raise result
        return result  # type: ignore[return-value]

    def _expire(self, state: ScopeState, now: float):
        for lane, lease in list(state.leases.items()):
            if lease.expires_at <= now:
                del state.leases[lane]
                state.safe_from[lane] = lease.expires_at + self.stale_s

    def _held(self, state: ScopeState, lane: int, token: str) -> Lease:
        lease = state.leases.get(lane)
        if lease is None or lease.token != token:
            raise LeaseError("lost", f"Lane {lane} is not held by this token")
        return lease

    def _check_counter(self, state: ScopeState, lane: int, lease: Lease, counter: int, now: float):
        if counter <= lease.counter:
            del state.leases[lane]
            state.safe_from[lane] = now + self.ttl_s + self.stale_s
            raise LeaseError(
                "forked",
                f"Lane {lane}: counter {counter} after {lease.counter}; two holders share this lease (snapshot clone)",
            )

    def _check_fp(self, scope: str, state: ScopeState, fp: Optional[str]):
        if fp is None:
            return
        if not state.leases:
            state.fp = None
        if state.fp is None:
            state.fp = fp
        elif fp != state.fp:
            raise LeaseError(
                "mismatch",
                f"Coordination fingerprint {fp} differs from {state.fp} "
                f"held in {scope!r}: this replica would compute different lanes",
            )

    def acquire(self, scope: str, lanes: int, now: float, fp: Optional[str] = None) -> dict:
        if self._in_grace(now):
            assert self.started_at is not None
            raise LeaseError(
                "restarting", f"Lease authority restarted; new leases from {self.started_at + self.ttl_s:.0f}"
            )

        def op(state: ScopeState) -> dict:
            self._check_fp(scope, state, fp)
            free = [lane for lane in range(state.lanes) if lane not in state.leases]
            if not free:
                raise LeaseError("full", f"All {state.lanes} lanes of {scope!r} are leased")
            # Prefer the lane that becomes safe soonest.
            lane = min(free, key=lambda l: (state.safe_from.get(l, float("-inf")), l))
            lease = Lease(self.token_source(), 0, now + self.ttl_s)
            state.leases[lane] = lease
            return dict(
                scope=scope,
                lane=lane,
                token=lease.token,
                counter=0,
                now=now,
                expires_at=lease.expires_at,
                ttl_s=self.ttl_s,
                usable_from=max(now, state.safe_from.get(lane, now)),
            )

        return self._apply(scope, lanes, now, op)

    def renew(
        self,
        scope: str,
        lane: int,
        token: str,
        counter: int,
        now: float,
        fp: Optional[str] = None,
        lanes: Optional[int] = None,
    ) -> dict:
        """`lanes` lets a holder from before a restart re-create its scope."""
        grace = self._in_grace(now)

        def op(state: ScopeState) -> dict:
            adopt = grace and 0 <= lane < state.lanes and lane not in state.leases and lane not in state.adopted
            if adopt:
                self._check_fp(scope, state, fp)
                # Once per lane, so a second stale token for it is refused.
                state.adopted.add(lane)
                state.leases[lane] = Lease(token, counter - 1, now + self.ttl_s)
            lease = self._held(state, lane, token)
            if not adopt:
                self._check_fp(scope, state, fp)
            self._check_counter(state, lane, lease, counter, now)
            lease.counter = counter
            lease.expires_at = now + self.ttl_s
            return dict(scope=scope, lane=lane, counter=counter, now=now, expires_at=lease.expires_at, ttl_s=self.ttl_s)

        return self._apply(scope, lanes if grace else None, now, op)

    def release(self, scope: str, lane: int, token: str, counter: int, now: float) -> dict:
        def op(state: ScopeState) -> dict:
            lease = self._held(state, lane, token)
            self._check_counter(state, lane, lease, counter, now)
            del state.leases[lane]
            state.safe_from[lane] = now
            return dict(scope=scope, lane=lane, released=True, now=now)

        return self._apply(scope, None, now, op)

    def snapshot(self, scope: str, now: float) -> dict:
        def op(state: ScopeState) -> dict:
            return dict(
                scope=scope, lanes=state.lanes, leased={lane: lease.expires_at for lane, lease in state.leases.items()}
            )

        return self._apply(scope, None, now, op)

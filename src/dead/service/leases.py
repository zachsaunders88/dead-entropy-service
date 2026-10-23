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

The table is per-instance state. Key serving (epoch.py) can be replicated
because it is deterministic; leasing needs a single authority, or an external
lease store, which is the deployment's one centralised component.
"""

import secrets
import threading
from dataclasses import dataclass
from typing import Dict, Optional


class LeaseError(Exception):
    """A lease request that DEAD refuses; `reason` is machine-readable."""

    def __init__(self, reason: str, message: str):
        super().__init__(message)
        self.reason = reason


@dataclass
class _Lease:
    token: str
    counter: int
    expires_at: float


class _Scope:
    def __init__(self, lanes: int):
        self.lanes = lanes
        self.leases: Dict[int, _Lease] = {}
        self.safe_from: Dict[int, float] = {}
        self.fp: Optional[str] = None


class LaneLeaseTable:
    def __init__(self, ttl_s: float = 90.0, stale_s: float = 10.0, token_source=None):
        if ttl_s <= 0 or stale_s < 0:
            raise ValueError("ttl_s must be positive and stale_s non-negative")
        self.ttl_s = ttl_s
        self.stale_s = stale_s
        # Holder tokens. Simulations pass a seeded source so runs reproduce.
        self.token_source = token_source or (lambda: secrets.token_hex(16))
        self._scopes: Dict[str, _Scope] = {}
        self._lock = threading.Lock()

    def _scope(self, scope: str, lanes: Optional[int] = None) -> _Scope:
        state = self._scopes.get(scope)
        if state is None:
            if lanes is None:
                raise LeaseError("unknown_scope", f"No leases in scope {scope!r}")
            if lanes < 1:
                raise ValueError("lanes must be positive")
            state = self._scopes[scope] = _Scope(lanes)
        elif lanes is not None and lanes != state.lanes:
            raise ValueError(f"Scope {scope!r} has {state.lanes} lanes, not {lanes}")
        return state

    def _expire(self, state: _Scope, now: float):
        for lane, lease in list(state.leases.items()):
            if lease.expires_at <= now:
                del state.leases[lane]
                state.safe_from[lane] = lease.expires_at + self.stale_s

    def _held(self, state: _Scope, lane: int, token: str) -> _Lease:
        lease = state.leases.get(lane)
        if lease is None or lease.token != token:
            raise LeaseError("lost", f"Lane {lane} is not held by this token")
        return lease

    def _check_counter(self, state: _Scope, lane: int, lease: _Lease, counter: int, now: float):
        if counter <= lease.counter:
            del state.leases[lane]
            state.safe_from[lane] = now + self.ttl_s + self.stale_s
            raise LeaseError(
                "forked",
                f"Lane {lane}: counter {counter} after {lease.counter}; two holders share this lease (snapshot clone)",
            )

    def _check_fp(self, scope: str, state: _Scope, fp: Optional[str]):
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
        with self._lock:
            state = self._scope(scope, lanes)
            self._expire(state, now)
            self._check_fp(scope, state, fp)
            free = [lane for lane in range(state.lanes) if lane not in state.leases]
            if not free:
                raise LeaseError("full", f"All {state.lanes} lanes of {scope!r} are leased")
            # Prefer the lane that becomes safe soonest.
            lane = min(free, key=lambda l: (state.safe_from.get(l, float("-inf")), l))
            lease = _Lease(self.token_source(), 0, now + self.ttl_s)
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

    def renew(self, scope: str, lane: int, token: str, counter: int, now: float, fp: Optional[str] = None) -> dict:
        with self._lock:
            state = self._scope(scope)
            self._expire(state, now)
            lease = self._held(state, lane, token)
            self._check_fp(scope, state, fp)
            self._check_counter(state, lane, lease, counter, now)
            lease.counter = counter
            lease.expires_at = now + self.ttl_s
            return dict(scope=scope, lane=lane, counter=counter, now=now, expires_at=lease.expires_at, ttl_s=self.ttl_s)

    def release(self, scope: str, lane: int, token: str, counter: int, now: float) -> dict:
        with self._lock:
            state = self._scope(scope)
            self._expire(state, now)
            lease = self._held(state, lane, token)
            self._check_counter(state, lane, lease, counter, now)
            del state.leases[lane]
            state.safe_from[lane] = now
            return dict(scope=scope, lane=lane, released=True, now=now)

    def snapshot(self, scope: str, now: float) -> dict:
        with self._lock:
            state = self._scope(scope)
            self._expire(state, now)
            return dict(
                scope=scope, lanes=state.lanes, leased={lane: lease.expires_at for lane, lease in state.leases.items()}
            )

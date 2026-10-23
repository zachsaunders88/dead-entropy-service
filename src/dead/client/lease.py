"""
Member side of DEAD v2.0 lane leases (DEAD side: dead/service/leases.py).

With leasing, a member has no configured lane index. It leases a lane of a
fixed lane count from DEAD, renews it on every scheduler poll that falls due,
and gives it up when it leaves. A member that cannot keep its lease withdraws
every holder before the lease can pass to anyone else:

  lost or forked   DEAD says the lease is no longer this member's (it lapsed,
                   or a snapshot clone was detected): withdraw at once, then
                   lease again.
  unreachable      DEAD cannot be reached to renew: keep serving until one
                   poll before the local expiry, then withdraw. DEAD does not
                   hand the lane out as safe until its own expiry plus stale_s.
  mismatch         This member's coordination fingerprint (key source, pool,
                   lane parameters) differs from the lane holders': it would
                   compute different lanes, so it gets none and its holders
                   stay withdrawn. Recorded as a lease failure.

Each lease also sets the pool's instance tag, a hash of the lease token, which
DEAD mixes into every draw's context. Snapshot clones share holder ids and,
with DEAD in the same image, the EMN state too; once fork detection makes each
lease again, their draws differ even if the kernel generator was cloned.
(The hash keeps the bearer token out of entropy requests and logs.)

A newly leased lane can carry a previous holder's items, so draws in it wait
until the `usable_from` time DEAD returns, converted to this member's clock.

Transports: DeadEntropyProvider (HTTP) and LocalLeaseTransport (in-process,
for tests and simulation).
"""

import hashlib
import logging
from typing import Callable, Optional, Protocol, Sequence

from dead.coord.pool import Holder

logger = logging.getLogger(__name__)


class LaneMember(Protocol):
    """What LaneLease needs from a pool; CoordinatedPool has all of it."""

    scope: Optional[str]
    lanes: object
    lane_count: int
    lane_index: Optional[int]
    instance_tag: str

    def coordination_fingerprint(self, now: float) -> str: ...

    def set_lane(self, index: Optional[int], usable_from: float = ...) -> None: ...

    def withdraw(self, holder: Holder, now: float) -> None: ...


class LeaseConflict(Exception):
    """DEAD refused a lease request; reason is 'lost', 'forked', 'full', 'mismatch' or 'unknown_scope'."""

    def __init__(self, reason: str, message: str = ""):
        super().__init__(message or reason)
        self.reason = reason


class LocalLeaseTransport:
    """In-process transport over a LaneLeaseTable, with an injectable clock."""

    def __init__(self, table, clock: Callable[[], float]):
        self.table = table
        self.clock = clock
        self.reachable = True

    def _call(self, fn, *args, **kwargs):
        from dead.service.leases import LeaseError

        if not self.reachable:
            raise RuntimeError("DEAD lease service unavailable (simulated)")
        try:
            return fn(*args, self.clock(), **kwargs)
        except LeaseError as e:
            raise LeaseConflict(e.reason, str(e)) from e

    def lease_acquire(self, scope, lanes, fp=None):
        return self._call(self.table.acquire, scope, lanes, fp=fp)

    def lease_renew(self, scope, lane, token, counter, fp=None):
        return self._call(self.table.renew, scope, lane, token, counter, fp=fp)

    def lease_release(self, scope, lane, token, counter):
        return self._call(self.table.release, scope, lane, token, counter)


class LaneLease:
    def __init__(
        self,
        transport,
        pool: LaneMember,
        renew_fraction: float = 1 / 3,
        poll_gap_s: float = 2.5,
        health=None,
        send_fingerprint: bool = True,
        on_fork: Optional[Callable[[float, str], None]] = None,
    ):
        if pool.lanes is None or pool.lane_index is not None:
            raise ValueError("LaneLease needs a pool configured with configure(params, leased=True)")
        self.transport = transport
        self.pool = pool
        self.scope = pool.scope
        self.lanes = pool.lane_count
        self.renew_fraction = renew_fraction
        self.poll_gap_s = poll_gap_s
        self.health = health
        self.lane: Optional[int] = None
        self.token: Optional[str] = None
        self.counter = 0
        self.local_expiry = float("-inf")
        self.next_renewal = float("-inf")
        self.losses = 0
        # Off only to measure what the fingerprint check prevents.
        self.send_fingerprint = send_fingerprint
        # Called with (now, reason) when DEAD says the lease is forked or
        # lost, before leasing again. One copy of a clone pair hears 'forked'
        # and the other 'lost', so both count as a restore signal (S4c).
        self.on_fork = on_fork

    # -- bookkeeping -------------------------------------------------------

    def _ok(self, now):
        if self.health is not None:
            self.health.success("lease", now)

    def _unavailable(self, error, now):
        if self.health is not None:
            self.health.failure("lease", error, now)
        else:
            logger.critical("DEAD lease service unavailable: %s", error)

    def _withdraw_all(self, holders, now, reason):
        for holder in holders:
            if holder.item:
                self.pool.withdraw(holder, now)
                if self.health is not None:
                    self.health.withdrawn(holder.id, now, reason)

    def _drop(self, holders, now, reason):
        self._withdraw_all(holders, now, reason)
        self.pool.set_lane(None)
        self.pool.instance_tag = ""
        self.lane = self.token = None
        self.losses += 1
        logger.critical("Lane lease dropped: %s", reason)

    def _schedule(self, sent_at, ttl_s):
        # Expiry measured from when the request was sent, so it can only be
        # earlier than DEAD's.
        self.local_expiry = sent_at + ttl_s
        self.next_renewal = sent_at + ttl_s * self.renew_fraction

    # -- protocol ----------------------------------------------------------

    def _fp(self, now):
        return self.pool.coordination_fingerprint(now) if self.send_fingerprint else None

    def acquire(self, now: float, holders: Sequence[Holder]) -> bool:
        try:
            grant = self.transport.lease_acquire(self.scope, self.lanes, fp=self._fp(now))
        except LeaseConflict as e:
            if e.reason == "mismatch" and self.health is not None:
                self.health.failure("lease", e, now)
            logger.error("No lane available: %s", e)
            return False
        except Exception as e:
            self._unavailable(e, now)
            return False
        self._ok(now)
        self._withdraw_all(holders, now, "joining a new lane")
        self.lane, self.token, self.counter = grant["lane"], grant["token"], grant["counter"]
        usable_from = now + (grant["usable_from"] - grant["now"])
        self.pool.set_lane(self.lane, usable_from)
        self.pool.instance_tag = hashlib.sha256(self.token.encode()).digest()[:16].hex()
        self._schedule(now, grant["ttl_s"])
        logger.info("Leased lane %d (usable in %.1f s)", self.lane, max(0.0, usable_from - now))
        return True

    def tick(self, now: float, holders: Sequence[Holder]):
        """Called on every scheduler poll."""
        if self.lane is None:
            self.acquire(now, holders)
            return
        if now < self.next_renewal:
            return
        self.counter += 1  # every attempt, so a lost response is never re-sent
        try:
            grant = self.transport.lease_renew(self.scope, self.lane, self.token, self.counter, fp=self._fp(now))
        except LeaseConflict as e:
            self._drop(holders, now, f"lease {e.reason}")
            if self.on_fork is not None and e.reason in ("forked", "lost"):
                self.on_fork(now, f"lease_{e.reason}")
            self.acquire(now, holders)
            return
        except Exception as e:
            self._unavailable(e, now)
            if now + self.poll_gap_s >= self.local_expiry:
                self._drop(holders, now, "lease expiring while DEAD is unreachable")
            return
        self._ok(now)
        self._schedule(now, grant["ttl_s"])

    def release(self, now: float, holders: Sequence[Holder]):
        """Leave cleanly: withdraw every holder, then return the lane."""
        if self.lane is None:
            return
        self._withdraw_all(holders, now, "member leaving")
        self.counter += 1
        try:
            self.transport.lease_release(self.scope, self.lane, self.token, self.counter)
        except Exception as e:
            # The lease will lapse instead; DEAD then waits stale_s before reuse.
            logger.error("Lane release failed, lease will lapse: %s", e)
        self.pool.set_lane(None)
        self.pool.instance_tag = ""
        self.lane = self.token = None

    def snapshot(self) -> dict:
        return dict(lane=self.lane, counter=self.counter, local_expiry=self.local_expiry, losses=self.losses)

"""
Member-side record of DEAD availability (DEAD v2.0 fail-loud design).

S5 is a *silent* fall back to a *weak* generator. The v2.0 policy, per use of
DEAD:

  coordination   Epoch keys and lane leases have no local substitute, because
                 they must be shared. When DEAD is unreachable, draws stop,
                 and holders whose items can no longer be shown safe are
                 withdrawn (dead/coord/scheduler.py).
  local entropy  Scheduler jitter has an equal-quality local substitute, the OS
                 CSPRNG, so it fails over to `secrets`, never to `random`.
  restore        The S4c start offset runs when a clone may share the kernel
                 generator's state, so startup waits for DEAD and refuses to
                 start without it.

Sources are free-form names. The library uses allocation, jitter,
start_offset, restore, lease, and dead_reseed (DEAD's own /health turned
degraded, e.g. its reseeder stopped; reported on every DEAD response, so the
member sees it on its next call).

Every failure, fail-over and withdrawal is recorded here, logged at CRITICAL
on the transition into a degraded state, and can be served at a /health
endpoint so monitoring sees it within one scheduler poll.
"""

import logging
import threading
from collections import Counter
from typing import Dict, Optional

logger = logging.getLogger(__name__)


class Health:
    """Fail-loud record of failures, fail-overs and withdrawals, for a /health endpoint."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self.failures: Counter = Counter()
        self.fallbacks: Counter = Counter()
        self.failing_since: Dict[str, float] = {}
        self.last_error: Dict[str, str] = {}
        # holder id -> when it was withdrawn, while it stays withdrawn
        self.withdrawn_at: Dict[str, float] = {}
        self.withdrawals = 0

    def failure(self, source: str, error: Exception, now: float, fallback: bool = False):
        with self._lock:
            self.failures[source] += 1
            if fallback:
                self.fallbacks[source] += 1
            self.last_error[source] = str(error)
            new = source not in self.failing_since
            if new:
                self.failing_since[source] = now
        if new:
            action = "falling over to the OS CSPRNG" if fallback else "operation refused"
            logger.critical("Governed operation %s failing (%s): %s", source, action, error)

    def success(self, source: str, now: float):
        with self._lock:
            since = self.failing_since.pop(source, None)
        if since is not None:
            logger.warning("Governed operation %s recovered after %.1f s", source, now - since)

    def withdrawn(self, holder_id: str, now: float, reason: str):
        with self._lock:
            self.withdrawals += 1
            self.withdrawn_at[holder_id] = now
        logger.critical("Holder %s withdrawn: %s", holder_id, reason)

    def restored(self, holder_id: str, now: float):
        with self._lock:
            since = self.withdrawn_at.pop(holder_id, None)
        if since is not None:
            logger.warning("Holder %s restored after %.1f s withdrawn", holder_id, now - since)

    @property
    def status(self) -> str:
        with self._lock:
            if self.withdrawn_at:
                return "withdrawn"
            if self.failing_since:
                return "degraded"
            return "healthy"

    def snapshot(self, extra: Optional[dict] = None) -> dict:
        status = self.status
        with self._lock:
            out = dict(
                status=status,
                failing_since=dict(self.failing_since),
                last_error=dict(self.last_error),
                failures=dict(self.failures),
                fallbacks=dict(self.fallbacks),
                withdrawn=dict(self.withdrawn_at),
                withdrawals=self.withdrawals,
            )
        if extra:
            out.update(extra)
        return out

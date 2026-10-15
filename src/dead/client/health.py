"""
Controller-side record of DEAD availability (DEAD v2.0 fail-loud design).

S5 is a *silent* fall back to a *weak* generator. The v2.0 policy, per use of
DEAD:

  coordination   Epoch keys and lane leases have no local substitute, because
                 they must be shared. When DEAD is unreachable, allocation
                 stops, and hosts whose addresses can no longer be shown safe
                 are withdrawn (dead/coord/scheduler.py).
  local entropy  Scheduler jitter has an equal-quality local substitute, the OS
                 CSPRNG, so it fails over to `secrets`, never to `random`.
  restore        The S4c start offset runs when a clone may share the kernel
                 generator's state, so startup waits for DEAD and refuses to
                 start without it.

Sources: allocation, jitter, start_offset, lease, and dead_reseed (DEAD's own
/health turned degraded, e.g. its reseeder stopped; reported on every DEAD
response, so the controller sees it on its next call).

Every failure, fail-over and withdrawal is recorded here, logged at CRITICAL
on the transition into a degraded state, and served at /health so monitoring
sees it within one scheduler poll.
"""

import logging
import threading
from collections import Counter
from typing import Dict, Optional, Set

logger = logging.getLogger("dead_health")


class DeadHealth:
    def __init__(self):
        self._lock = threading.Lock()
        self.failures: Counter = Counter()
        self.fallbacks: Counter = Counter()
        self.failing_since: Dict[str, float] = {}
        self.last_error: Dict[str, str] = {}
        self.withdrawn: Dict[str, float] = {}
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

    def host_withdrawn(self, host_id: str, now: float, reason: str):
        with self._lock:
            self.withdrawals += 1
            self.withdrawn[host_id] = now
        logger.critical("Host %s withdrawn: %s", host_id, reason)

    def host_restored(self, host_id: str, now: float):
        with self._lock:
            since = self.withdrawn.pop(host_id, None)
        if since is not None:
            logger.warning("Host %s restored after %.1f s withdrawn", host_id, now - since)

    @property
    def status(self) -> str:
        with self._lock:
            if self.withdrawn:
                return "withdrawn"
            if self.failing_since:
                return "degraded"
            return "healthy"

    def snapshot(self, extra: Optional[dict] = None) -> dict:
        status = self.status
        with self._lock:
            out = dict(status=status,
                       failing_since=dict(self.failing_since),
                       last_error=dict(self.last_error),
                       failures=dict(self.failures),
                       fallbacks=dict(self.fallbacks),
                       withdrawn_hosts=dict(self.withdrawn),
                       withdrawals=self.withdrawals)
        if extra:
            out.update(extra)
        return out

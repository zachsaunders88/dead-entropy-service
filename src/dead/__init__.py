"""
DEAD (Dedicated Entropy Assurance Daemon): coordinated, unpredictable randomness
for replicated systems.

Members of a scope draw items from a shared pool without colliding, without
being predictable from outside, and without failing silently. The DEAD service
(dead.service, needs the [service] extra) serves epoch keys, entropy and lane
leases; everything here runs in the members.
"""

from dead.client.health import Health
from dead.client.lease import LaneLease, LaneMember
from dead.client.providers import CoordinationSplit, DeadEntropyProvider, EntropyProvider, SecretsProvider
from dead.client.transport import DeadAuthError, DeadClient, DeadUnavailable, LeaseConflict, LocalDead
from dead.coord.params import CoordinationParams, max_gap_s, quarantine_s
from dead.coord.partition import DriftingLanePartition
from dead.coord.pool import CoordinatedPool, Holder
from dead.coord.scheduler import MAX_POLL_GAP_S, JitteredScheduler
from dead.coord.stream import KeyedStream

__all__ = [
    "CoordinatedPool",
    "CoordinationParams",
    "CoordinationSplit",
    "DeadAuthError",
    "DeadClient",
    "DeadEntropyProvider",
    "DeadUnavailable",
    "DriftingLanePartition",
    "EntropyProvider",
    "Health",
    "Holder",
    "JitteredScheduler",
    "KeyedStream",
    "LaneLease",
    "LaneMember",
    "LeaseConflict",
    "LocalDead",
    "MAX_POLL_GAP_S",
    "SecretsProvider",
    "max_gap_s",
    "quarantine_s",
]

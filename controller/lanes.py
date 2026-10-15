"""
Drifting-lane partition for DEAD v2.0 coordinated allocation (S2).

v1.1 shuffled each replica's *filtered* candidate list with the epoch key and
took the slot at replica_id. The filtering uses replica-local state
(in_use_map, history_by_host), so replicas with different histories shuffle
different lists and the guarantee fails (S2 local-state investigation,
documentation/results/S2_local_state_divergence_results.md).

v2.0 partitions the *shared* pool into one lane per replica, using only shared
inputs (the pool, the fleet size and the epoch keys), so every replica computes
the same partition. Each replica then filters and draws locally inside its own
lane, and local state can no longer cause cross-replica collisions.

Construction (sliding-window drift)
  The sorted pool is laid out at positions 0..n-1 and position p belongs to
  lane p mod k, so lanes differ in size by at most one. Each epoch key k_j
  defines a set of transpositions of positions, S on average: floor(S), plus
  one more with probability frac(S) decided by k_j, so small pools can drift
  by less than one transposition per epoch. The arrangement at epoch e applies the
  transpositions of the last W epochs, e-W+1..e, in order, to the sorted
  layout:

      A_e = tau_e o tau_{e-1} o ... o tau_{e-W+1}

  so it depends on W keys and nothing older. Moving from e to e+1 adds
  tau_{e+1} on one side and drops tau_{e-W+1} on the other, which is at most
  2S further transpositions of the current arrangement. The partition drifts by
  a bounded amount every epoch and never jumps, lanes stay balanced, and a
  replica that starts cold computes the same partition as one that has been
  running, from the same W keys, with no replay of history.

  W * S transpositions must mix the layout, or lanes stay close to the public
  sorted deal; configure_lanes enforces W * S >= n ln n.

  Transpositions are read from a keyed stream, HMAC-SHA256(k_j, domain |
  counter), with rejection sampling for indices. The partition is fixed by the
  key bytes and this specification alone, so replicas on different
  interpreters or platforms compute the same lanes. (An earlier version used
  random.Random(key).randrange, which Python does not promise to keep stable
  across versions; replicas that disagreed would have collided with every
  check passing.)

Transfers and quarantine
  An address transfers into lane j at epoch t when it is in lane j at t and was
  not at t-1. The allocator keeps it unusable by lane j until
  epoch_start(t) + quarantine. Any replica that held it before t lost it from
  its lane by t, so its host has mutated off it by epoch_start(t) plus the
  longest mutation gap, which the quarantine covers.

An earlier prototype (tests/s2_coordination_strategies.py, DriftingPartition)
accumulated swaps from a keyed deal without limit. It needed every key since
the start, and periodic re-dealing to bound that moved most of each lane at
once, emptying small lanes for a quarantine period. This construction has
neither problem.
"""

import hashlib
import hmac
import math
from collections import OrderedDict
from typing import Callable, Dict, List, Tuple

MAX_KEY_SPAN = 1024        # DEAD's /epoch_keys batch limit
DRIFT_DOMAIN = b"dead-v2-drift|"


class KeyedStream:
    """Deterministic words from HMAC-SHA256(key, domain | counter)."""

    def __init__(self, key: str, domain: bytes):
        self._key = key.encode()       # keys are hex strings; any string works
        self._domain = domain
        self._block = 0
        self._buf = b""

    def word64(self) -> int:
        if len(self._buf) < 8:
            self._buf += hmac.new(self._key, self._domain + self._block.to_bytes(8, "big"),
                                  hashlib.sha256).digest()
            self._block += 1
        w, self._buf = self._buf[:8], self._buf[8:]
        return int.from_bytes(w, "big")

    def randbelow(self, n: int) -> int:
        if n < 1:
            raise ValueError("n must be positive")
        limit = (1 << 64) - (1 << 64) % n      # rejection sampling, no modulo bias
        while True:
            w = self.word64()
            if w < limit:
                return w % n

    def uniform(self) -> float:
        return (self.word64() >> 11) / (1 << 53)


class DriftingLanePartition:
    """
    Partition state for one coordination scope, held by each replica.

    `keys_for(start, end)` returns the epoch keys for start..end inclusive.
    """

    def __init__(self, shared_pool: List[str], fleet_size: int, swaps_per_epoch: float,
                 window_epochs: int, keys_for: Callable[[int, int], List[str]]):
        if not 1 <= fleet_size <= len(shared_pool):
            raise ValueError(f"fleet_size must be in 1..{len(shared_pool)}")
        if window_epochs < 1 or swaps_per_epoch < 0:
            raise ValueError("window_epochs must be positive and swaps_per_epoch non-negative")
        self.layout = sorted(shared_pool)
        self.n = len(self.layout)
        self.fleet_size = fleet_size
        self.swaps_per_epoch = swaps_per_epoch
        self.window_epochs = window_epochs
        self.keys_for = keys_for
        self._keys: Dict[int, str] = {}
        self._swaps: Dict[int, List[Tuple[int, int]]] = {}
        self._lane_of: "OrderedDict[int, Dict[str, int]]" = OrderedDict()

    @staticmethod
    def mixing_floor(n: int) -> float:
        """Total transpositions needed for the window to mix an n-address layout."""
        return n * math.log(max(n, 2))

    def latest_epoch(self):
        """Latest epoch whose key this replica holds, or None."""
        return max(self._keys) if self._keys else None

    def _ensure_keys(self, start: int, end: int, fetch: bool = True):
        missing = [e for e in range(start, end + 1) if e not in self._keys]
        if not missing:
            return
        if not fetch:
            raise KeyError(f"Keys for epochs {missing[0]}..{missing[-1]} not held")
        lo, hi = missing[0], missing[-1]
        if hi - lo + 1 > MAX_KEY_SPAN:
            raise ValueError(f"Key span {lo}..{hi} exceeds {MAX_KEY_SPAN} epochs")
        for e, key in zip(range(lo, hi + 1), self.keys_for(lo, hi)):
            self._keys[e] = key
        # Keys older than any window still in use are never needed again.
        floor = end - self.window_epochs - MAX_KEY_SPAN
        for e in [e for e in self._keys if e < floor]:
            del self._keys[e]
            self._swaps.pop(e, None)

    def _transpositions(self, epoch: int) -> List[Tuple[int, int]]:
        # Cached because recent_arrivals can need up to 64 windows of them.
        swaps = self._swaps.get(epoch)
        if swaps is None:
            stream = KeyedStream(self._keys[epoch], DRIFT_DOMAIN)
            whole = int(self.swaps_per_epoch)
            count = whole + (stream.uniform() < self.swaps_per_epoch - whole)
            swaps = []
            for _ in range(count):
                p = stream.randbelow(self.n)
                q = stream.randbelow(self.n - 1)
                swaps.append((p, q + (q >= p)))
            self._swaps[epoch] = swaps
        return swaps

    def lane_of(self, epoch: int, fetch: bool = True) -> Dict[str, int]:
        """Address -> lane index at `epoch`. With fetch=False, uses held keys only (KeyError otherwise)."""
        cached = self._lane_of.get(epoch)
        if cached is not None:
            self._lane_of.move_to_end(epoch)
            return cached
        first = epoch - self.window_epochs + 1
        self._ensure_keys(first, epoch, fetch)
        arrangement = list(self.layout)
        for e in range(first, epoch + 1):
            for p, q in self._transpositions(e):
                arrangement[p], arrangement[q] = arrangement[q], arrangement[p]
        lane_of = {addr: pos % self.fleet_size for pos, addr in enumerate(arrangement)}
        self._lane_of[epoch] = lane_of
        while len(self._lane_of) > 16:
            self._lane_of.popitem(last=False)
        return lane_of

    def lane(self, index: int, epoch: int) -> List[str]:
        return sorted(a for a, i in self.lane_of(epoch).items() if i == index)

    def recent_arrivals(self, index: int, epoch: int, since_epoch: int) -> Dict[str, int]:
        """
        Addresses in lane `index` at `epoch` that most recently entered it at an
        epoch t with since_epoch <= t <= epoch, mapped to t.
        """
        if epoch - since_epoch > 64:
            raise ValueError("Quarantine spans more than 64 epochs; lengthen the epoch")
        self._ensure_keys(since_epoch - self.window_epochs, epoch)
        arrivals: Dict[str, int] = {}
        for a in self.lane(index, epoch):
            for t in range(epoch, since_epoch - 1, -1):
                if self.lane_of(t - 1)[a] != index:
                    arrivals[a] = t
                    break
        return arrivals

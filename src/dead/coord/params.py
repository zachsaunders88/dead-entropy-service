"""Lane parameters every member of a scope must share, and their checks."""

import hashlib
import json
import math
import re
from dataclasses import dataclass, replace
from typing import Iterable, Optional

from .partition import MAX_KEY_SPAN, DriftingLanePartition

# Longest gap between two lane-safety checks: JitteredScheduler._loop sleeps
# get_jitter(1.0, 0.5), at most 1.5 s, plus a margin for DEAD round trips.
# (Per-holder mode wakes at least every WAKE_CAP_S, so the same bound holds.)
# On the wall clock a check also follows every DEAD call the scheduler makes,
# so the longest single step must fit too: a draw, at most /epoch_keys (1.5 s
# timeout) then /entropy_int (1.0 s), or a lease call (2.0 s). It also feeds
# the lane quarantine (max_gap_s), so raising it changes the lanes.
MAX_POLL_GAP_S = 1.5 + 1.0
WAKE_CAP_S = 1.0
# Wall time one poll may spend drawing before it yields to the next wake.
# With DEAD dropping packets each failed attempt blocks for its timeout, so a
# pass over every due holder could take many seconds and delay lease renewal
# and restore checks. Lease ticks are then at most about 5 s apart, which the
# lease's stale_s (10 s by default) covers.
POLL_BUDGET_S = 1.0

# JitteredScheduler's default firing jitter R, as a fraction of the interval.
DEFAULT_JITTER_FRACTION = 0.25

MAX_QUARANTINE_EPOCHS = 64
MAX_WINDOW_EPOCHS = MAX_KEY_SPAN - 66  # leaves room for the quarantine lookback in one key batch


@dataclass(frozen=True)
class CoordinationParams:
    """
    lane_count       lanes in the scope (static: the fleet size; leased: the most members)
    epoch_length_s   must match DEAD's DEAD_EPOCH_LENGTH_S
    quarantine_s     hold-off for items entering a lane; must cover the longest gap
                     between two draws of a holder plus twice the clock skew
    window_epochs    epoch keys that fix the partition
    swaps_per_epoch  mean transpositions per epoch, may be fractional; None picks the
                     smallest value that mixes the pool within the window. More drift
                     costs lane capacity to quarantine without lowering exposure much
    max_gap_s        longest gap between two draws of a holder, if known; a quarantine
                     below it is refused. Not part of the fingerprint.
    max_skew_s       largest offset of any member's clock from true time; safe_until
                     comes forward by twice it. Not part of the fingerprint.
    secret_id        id of the epoch secret every member should use, if pinned
                     (python -m dead.service.epochs --secret-id <hex>). Keys from
                     another secret are a coordination split. Not part of the
                     fingerprint, which already has the key source.
    """

    lane_count: int
    epoch_length_s: float
    quarantine_s: float
    window_epochs: int = 120
    swaps_per_epoch: Optional[float] = None
    max_gap_s: Optional[float] = None
    secret_id: Optional[str] = None
    max_skew_s: float = 0.0

    @staticmethod
    def mixing_floor(pool_size: int) -> float:
        """Total transpositions the window needs to mix a pool of this size (n ln n)."""
        return DriftingLanePartition.mixing_floor(pool_size)

    def resolve(self, pool_size: int) -> "CoordinationParams":
        """Check against a pool of pool_size items; returns a copy with swaps_per_epoch filled in."""
        if self.epoch_length_s <= 0:
            raise ValueError("epoch_length_s must be positive")
        if self.quarantine_s < 0 or self.quarantine_s > MAX_QUARANTINE_EPOCHS * self.epoch_length_s:
            raise ValueError("quarantine_s must be in 0..64 epochs")
        if self.max_gap_s is not None and self.quarantine_s < self.max_gap_s + 2 * self.max_skew_s:
            raise ValueError(
                f"quarantine_s {self.quarantine_s} is below the longest gap between draws "
                f"{self.max_gap_s} plus twice the skew: an item could reach a new lane "
                "while its old holder still has it"
            )
        if self.max_skew_s < 0:
            raise ValueError("max_skew_s must be >= 0")
        if not 1 <= self.window_epochs <= MAX_WINDOW_EPOCHS:
            raise ValueError(f"window_epochs must be in 1..{MAX_WINDOW_EPOCHS}")
        floor = self.mixing_floor(pool_size)
        swaps = self.swaps_per_epoch
        if swaps is None:
            swaps = floor / self.window_epochs
        elif swaps * self.window_epochs < floor:
            raise ValueError(
                f"swaps_per_epoch * window_epochs = {swaps * self.window_epochs:.0f} does not mix "
                f"a pool of {pool_size} (needs at least {math.ceil(floor)})"
            )
        secret = self.secret_id
        if secret is not None:
            secret = secret.strip().lower()
            if not re.fullmatch("[0-9a-f]{16}", secret):
                raise ValueError(f"secret_id must be 16 hex digits, got {self.secret_id!r}")
        if not 1 <= self.lane_count <= pool_size:
            raise ValueError(f"lane_count must be in 1..{pool_size}")
        return replace(self, swaps_per_epoch=swaps, secret_id=secret)

    def fingerprint(self, key_source: Optional[str], items: Iterable[str]) -> str:
        """
        Hash of every input members must share for their lanes to agree: the
        epoch-key source, the pool and the lane parameters. Members with equal
        fingerprints compute equal lanes.
        """
        if self.swaps_per_epoch is None:
            raise ValueError("fingerprint needs resolved params")
        inputs = dict(
            key_source=key_source,
            pool=sorted(items),
            lanes=self.lane_count,
            epoch_length_s=self.epoch_length_s,
            swaps_per_epoch=self.swaps_per_epoch,
            window_epochs=self.window_epochs,
            quarantine_s=self.quarantine_s,
        )
        return hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()[:16]


def max_gap_s(interval_s: float, jitter_s: float, poll_gap_s: float = MAX_POLL_GAP_S) -> float:
    """Longest gap between two draws of a holder under JitteredScheduler: I + R + one poll."""
    return interval_s + jitter_s + poll_gap_s


def quarantine_s(interval_s: float, jitter_s: float, max_skew_s: float, poll_gap_s: float = MAX_POLL_GAP_S) -> float:
    """
    Smallest safe quarantine for that schedule: the longest gap between draws
    plus twice the clock skew between members. Below it, an item can reach its
    new lane while its old holder still has it.
    """
    return max_gap_s(interval_s, jitter_s, poll_gap_s) + 2 * max_skew_s

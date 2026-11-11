"""
DEAD v2.0 epoch keys.

v1.1 started a new key window whenever the first request arrived after the
previous window expired, so window boundaries depended on request timing and no
replica could name an epoch. v2.0 aligns epochs to the clock: epoch e covers
[e * L, (e + 1) * L) for epoch length L, so every replica computes the current
epoch locally and can ask for the key of any past epoch by index. Drifting-lane
allocation needs both: replicas replay the partition from a base epoch, which
needs every key since that base.

Two key schedules are provided. Both are deterministic in (scope, epoch), so
several DEAD instances configured with the same secret serve identical keys and
no single instance has to stay up for coordination to continue.

  hmac   k_e = HMAC-SHA256(secret, scope | e). The default. Stateless, and by
         PRF security k_e reveals nothing about any other epoch's key, past or
         future.
  chain  One-way hash chains, as in TESLA: k_e = H(k_{e+1}) within each block
         of 65,536 epochs. Holding k_e lets a replica derive every earlier key
         in its block but no later one.

The chain is not more secret than hmac. Both hide future keys; a leaked k_e
exposes only k_e under hmac but every earlier key of its block under chain;
and each chain anchor is HMAC(secret, scope | block), so secret compromise
exposes every key under either schedule. What the chain adds is local
derivation (or authentication, by hashing back to a trusted key) of earlier
keys within a block. Nothing on the member side uses that, and it stops at
block boundaries, so the chain is kept as an option only.

Neither schedule serves a key for an epoch that has not started yet.

Every key response also carries a secret id, HMAC(secret, "dead-v2-secret-id")
truncated to 8 bytes, and the schedule name. Together they identify the key
source without revealing it, so replicas can tell when they are not drawing
keys from the same secret (two sidecar DEADs with their own random secrets,
say), which otherwise splits the fleet with every check passing. Operators can
compute the id to pin in member config with

    python -m dead.service.epochs --secret-id <hex secret>
"""

import hashlib
import hmac
import math
import threading
from typing import Dict, List, Optional

KEY_BYTES = 16
CHAIN_DOMAIN = b"dead-v2-epoch-chain|"
CHAIN_ANCHOR_DOMAIN = b"dead-v2-epoch-anchor|"
SECRET_ID_DOMAIN = b"dead-v2-secret-id"


def secret_id(secret: bytes) -> str:
    """Public identifier of an epoch secret."""
    return hmac.new(secret, SECRET_ID_DOMAIN, hashlib.sha256).digest()[:8].hex()


def epoch_index(now: float, epoch_length_s: float) -> int:
    """Epoch containing time `now` (seconds since the Unix epoch)."""
    return math.floor(now / epoch_length_s)


def epoch_start(epoch: int, epoch_length_s: float) -> float:
    return epoch * epoch_length_s


def chain_step(key_hex: str) -> str:
    """One step back along the hash chain: k_{e-1} = H(k_e)."""
    digest = hashlib.sha256(CHAIN_DOMAIN + bytes.fromhex(key_hex)).digest()
    return digest[:KEY_BYTES].hex()


class KeySchedule:
    """Maps (scope, epoch) to a key. Subclasses must be deterministic."""

    name = "?"
    secret: bytes

    def key(self, scope: str, epoch: int) -> str:
        raise NotImplementedError


class HMACKeySchedule(KeySchedule):
    name = "hmac"

    def __init__(self, secret: bytes):
        if len(secret) < 16:
            raise ValueError("Epoch-key secret must be at least 16 bytes")
        self.secret = secret

    def key(self, scope: str, epoch: int) -> str:
        msg = f"{scope}|{epoch}".encode()
        return hmac.new(self.secret, msg, hashlib.sha256).digest()[:KEY_BYTES].hex()


class HashChainKeySchedule(KeySchedule):
    """
    One-way hash chains in blocks of `length` epochs.

    Block b covers epochs b * length .. (b + 1) * length - 1. Its last key (the
    anchor) is derived from the secret, the scope and b, so instances sharing
    the secret build identical chains and no genesis epoch has to be agreed.
    Within a block k_e = H(k_{e+1}); across a block boundary the chain restarts,
    so a replica can derive earlier keys locally only back to its block start.
    Building a block costs `length` hashes, once per (scope, block); checkpoints
    every `checkpoint_every` positions bound each lookup to that many hashes.
    """

    name = "chain"

    def __init__(self, secret: bytes, length: int = 1 << 16, checkpoint_every: int = 256):
        if len(secret) < 16:
            raise ValueError("Epoch-key secret must be at least 16 bytes")
        if length < 1 or checkpoint_every < 1:
            raise ValueError("Chain length and checkpoint spacing must be positive")
        self.secret = secret
        self.length = length
        self.checkpoint_every = checkpoint_every
        # (scope, block) -> {position: key}; position p holds the key of epoch block * length + p
        self._checkpoints: Dict[tuple, Dict[int, str]] = {}
        self._lock = threading.Lock()

    def _build(self, scope: str, block: int) -> Dict[int, str]:
        msg = CHAIN_ANCHOR_DOMAIN + f"{scope}|{block}".encode()
        key = hmac.new(self.secret, msg, hashlib.sha256).digest()[:KEY_BYTES].hex()
        checkpoints = {}
        for pos in range(self.length - 1, -1, -1):
            if pos % self.checkpoint_every == 0 or pos == self.length - 1:
                checkpoints[pos] = key
            key = chain_step(key)
        return checkpoints

    def key(self, scope: str, epoch: int) -> str:
        block, pos = divmod(epoch, self.length)
        with self._lock:
            checkpoints = self._checkpoints.get((scope, block))
            if checkpoints is None:
                checkpoints = self._checkpoints[(scope, block)] = self._build(scope, block)
        # Walk back from the nearest checkpoint at or above pos.
        above = min(self.length - 1, -(-pos // self.checkpoint_every) * self.checkpoint_every)
        key = checkpoints[above]
        for _ in range(above - pos):
            key = chain_step(key)
        return key


class EpochKeyService:
    """
    Clock-aligned epoch keys for the /epoch_key endpoints.

    `max_future_skew_s` tolerates replicas whose clocks run slightly ahead of
    this instance: a request for epoch e is honoured once e has started on a
    clock that far ahead, and refused otherwise.
    """

    MAX_BATCH = 1024

    def __init__(
        self,
        schedule: KeySchedule,
        epoch_length_s: float = 30.0,
        max_future_skew_s: float = 1.0,
        secret_source: str = "configured",
    ):
        if epoch_length_s <= 0:
            raise ValueError("epoch_length_s must be positive")
        self.schedule = schedule
        self.secret_id = secret_id(schedule.secret)
        # 'configured' (shared secret from the environment) or 'ephemeral'
        # (drawn at startup: right for one instance, a fleet split for several).
        self.secret_source = secret_source
        self.epoch_length_s = epoch_length_s
        self.max_future_skew_s = max_future_skew_s

    def current_epoch(self, now: float) -> int:
        return epoch_index(now, self.epoch_length_s)

    def _check_started(self, epoch: int, now: float):
        latest = epoch_index(now + self.max_future_skew_s, self.epoch_length_s)
        if epoch > latest:
            raise ValueError(f"Epoch {epoch} has not started (latest servable epoch is {latest})")

    def key(self, scope: str, epoch: Optional[int], now: float) -> dict:
        if epoch is None:
            epoch = self.current_epoch(now)
        self._check_started(epoch, now)
        return dict(
            scope=scope,
            epoch=epoch,
            key=self.schedule.key(scope, epoch),
            epoch_length_s=self.epoch_length_s,
            epoch_start=epoch_start(epoch, self.epoch_length_s),
            secret_id=self.secret_id,
            schedule=self.schedule.name,
        )

    def keys(self, scope: str, start: int, end: int, now: float) -> List[str]:
        """Keys for epochs start..end inclusive."""
        if end < start:
            raise ValueError("end must not precede start")
        if end - start + 1 > self.MAX_BATCH:
            raise ValueError(f"At most {self.MAX_BATCH} epochs per request")
        self._check_started(end, now)
        return [self.schedule.key(scope, e) for e in range(start, end + 1)]

    def keys_body(self, scope: str, start: int, end: int, now: float) -> dict:
        """The /epoch_keys response."""
        return dict(
            scope=scope,
            start=start,
            end=end,
            keys=self.keys(scope, start, end, now),
            epoch_length_s=self.epoch_length_s,
            secret_id=self.secret_id,
            schedule=self.schedule.name,
        )


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser(description="DEAD epoch-key utilities")
    parser.add_argument(
        "--secret-id",
        metavar="HEX",
        required=True,
        help="print the public id of this epoch secret (for CoordinationParams.secret_id)",
    )
    print(secret_id(bytes.fromhex(parser.parse_args().secret_id)))

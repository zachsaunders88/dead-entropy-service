import abc
import logging
import random
import secrets
import time
from typing import Dict, List, Optional

from dead.client.transport import DeadClient

logger = logging.getLogger(__name__)


class EntropyProvider(abc.ABC):
    """Where draws come from: choice() picks an item, get_jitter() a delay."""

    @abc.abstractmethod
    def choice(self, seq, **kwargs):
        pass

    def get_jitter(
        self,
        base_seconds: float,
        jitter_fraction: float = 0.5,
        allow_fallback: bool = True,
        context: Optional[str] = None,
    ) -> float:
        """
        Returns a sleep time = base_seconds + jitter.
        Jitter should be random in [0, base_seconds * jitter_fraction].
        Default implementation uses standard random (can be overridden).
        allow_fallback=False forbids a provider that depends on a remote
        source from substituting a local one (see DeadEntropyProvider).
        """
        jitter_max = base_seconds * jitter_fraction
        return base_seconds + (random.random() * jitter_max)


class StandardRandomProvider(EntropyProvider):
    """Python's random: predictable, kept only to demonstrate the S5 failure."""

    def choice(self, seq, **kwargs):
        return random.choice(seq)


class SecretsProvider(EntropyProvider):
    """The OS CSPRNG, for members that don't coordinate."""

    def choice(self, seq, **kwargs):
        return secrets.choice(seq)

    def get_jitter(
        self,
        base_seconds: float,
        jitter_fraction: float = 0.5,
        allow_fallback: bool = True,
        context: Optional[str] = None,
    ) -> float:
        jitter_max = base_seconds * jitter_fraction
        # Secrets doesn't have a simple 'random float' method, so we improvise
        # Randbelow returns int [0, n). We use microseconds for precision.
        if jitter_max <= 0:
            return base_seconds

        micros = int(jitter_max * 1_000_000)
        rand_micros = secrets.randbelow(micros + 1)
        return base_seconds + (rand_micros / 1_000_000.0)


class WeakBootProvider(EntropyProvider):
    """
    Simulates Failure Mode S1: Boot-time Entropy Starvation.
    Uses a standard PRNG seeded with a low-entropy value (e.g., time).
    """

    def __init__(self, seed=None):
        # specific seed or default to weak source (time)
        if seed is None:
            seed = int(time.time())
        self.rng = random.Random(seed)

    def choice(self, seq, **kwargs):
        return self.rng.choice(seq)

    def get_jitter(
        self,
        base_seconds: float,
        jitter_fraction: float = 0.5,
        allow_fallback: bool = True,
        context: Optional[str] = None,
    ) -> float:
        jitter_max = base_seconds * jitter_fraction
        return base_seconds + (self.rng.random() * jitter_max)


class CoordinationSplit(RuntimeError):
    """This member can no longer be shown to share the scope's lane inputs."""


class DeadEntropyProvider(EntropyProvider):
    """
    Entropy from DEAD (Dedicated Entropy Assurance Daemon), through a
    DeadClient (HTTP, the default) or a LocalDead. Also serves the epoch keys
    that lane coordination needs, and keeps track of which secret they come from.
    """

    # draws come from a remote source that can be lost (see JitteredScheduler._start_offset)
    remote = True

    def __init__(self, server_url: str = "http://127.0.0.1:8000", health=None, client=None):
        self.client = client if client is not None else DeadClient(server_url)
        # dead.client.health.Health; records fail-overs (S5 must be observable).
        self.health = health
        # scope -> "schedule:secret_id" of the first epoch key seen, and DEAD's
        # epoch length. A later different source means DEAD's secret changed
        # under us (restart with an ephemeral secret, failover to a DEAD with
        # another secret): the lanes already computed are not the fleet's.
        self.key_sources: Dict[str, str] = {}
        self.epoch_lengths: Dict[str, float] = {}

    def _note_health(self, body: dict):
        """DEAD reports its own health on every response (e.g. a dead reseeder)."""
        state = body.get("dead_health")
        if state is None or self.health is None:
            return
        now = time.time()
        if state == "healthy":
            self.health.success("dead_reseed", now)
        else:
            self.health.failure("dead_reseed", RuntimeError(f"DEAD reports {state}"), now)

    def _note_key_source(self, scope: str, body: dict):
        if "secret_id" not in body:
            return
        source = f"{body.get('schedule', '?')}:{body['secret_id']}"
        first = self.key_sources.setdefault(scope, source)
        if source != first:
            raise CoordinationSplit(
                f"DEAD epoch secret changed for scope {scope!r} ({first} -> {source}); lanes are no longer shared"
            )
        if "epoch_length_s" in body:
            self.epoch_lengths[scope] = float(body["epoch_length_s"])

    def choice(self, seq, **kwargs):
        if not seq:
            raise IndexError("Cannot choose from an empty sequence")
        try:
            body = self.client.entropy_int(64, kwargs.get("context"), timeout=1.0)
            self._note_health(body)
            # 64 bits against a pool of at most a few thousand: the modulo bias is negligible
            return seq[int(body["value"]) % len(seq)]
        except Exception as e:
            # never a silent local fallback (S5)
            raise RuntimeError(f"DEAD Service Unavailable: {e}") from e

    def get_epoch_key(self, scope: str) -> str:
        """The current epoch key for the scope."""
        try:
            body = self.client.epoch_key(scope)
            self._note_health(body)
        except Exception as e:
            raise RuntimeError(f"DEAD epoch key unavailable: {e}") from e
        self._note_key_source(scope, body)
        return body["key"]

    def get_epoch_keys(self, scope: str, start: int, end: int) -> List[str]:
        """Keys for clock-aligned epochs start..end inclusive (DEAD v2.0)."""
        try:
            body = self.client.epoch_keys(scope, start, end)
            self._note_health(body)
            keys = body["keys"]
        except Exception as e:
            raise RuntimeError(f"DEAD epoch keys unavailable: {e}") from e
        self._note_key_source(scope, body)
        if len(keys) != end - start + 1:
            raise RuntimeError(f"DEAD returned {len(keys)} keys for epochs {start}..{end}")
        return keys

    def get_jitter(
        self,
        base_seconds: float,
        jitter_fraction: float = 0.5,
        allow_fallback: bool = True,
        context: Optional[str] = None,
    ) -> float:
        """
        Calculates jitter using entropy from DEAD.

        If DEAD is unreachable, the jitter falls over to the OS CSPRNG, which
        is as unpredictable for a local delay; the fail-over is recorded in
        `health` and logged. It never falls back to `random`, which is the
        silent weak fallback S5 describes. With allow_fallback=False the
        failure is raised instead (used where a cloned kernel generator could
        make the OS CSPRNG unsafe, see JitteredScheduler.start). `context`
        is mixed into DEAD's derivation (the lease instance tag, so cloned
        members draw different delays).
        """
        jitter_max = base_seconds * jitter_fraction
        if jitter_max <= 0:
            return base_seconds

        try:
            body = self.client.entropy_int(32, context, timeout=0.5)
            self._note_health(body)
            rand_float = int(body["value"]) / ((1 << 32) - 1)
        except Exception as e:
            if not allow_fallback:
                raise RuntimeError(f"DEAD jitter unavailable: {e}") from e
            if self.health is not None:
                self.health.failure("jitter", e, time.time(), fallback=True)
            else:
                logger.critical("DEAD jitter unavailable, falling over to the OS CSPRNG: %s", e)
            return SecretsProvider().get_jitter(base_seconds, jitter_fraction)
        if self.health is not None:
            self.health.success("jitter", time.time())
        return base_seconds + (rand_float * jitter_max)

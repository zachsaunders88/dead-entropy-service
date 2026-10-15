import logging
import random
import time
import secrets
import abc
from typing import Dict, List, Optional

logger = logging.getLogger("vip_allocator")

class EntropyProvider(abc.ABC):
    @abc.abstractmethod
    def choice(self, seq, **kwargs):
        pass

    def get_jitter(self, base_seconds: float, jitter_fraction: float = 0.5,
                   allow_fallback: bool = True, context: Optional[str] = None) -> float:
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
    def choice(self, seq, **kwargs):
        return random.choice(seq)

class SecretsProvider(EntropyProvider):
    def choice(self, seq, **kwargs):
        return secrets.choice(seq)
    
    def get_jitter(self, base_seconds: float, jitter_fraction: float = 0.5,
                   allow_fallback: bool = True, context: Optional[str] = None) -> float:
        jitter_max = base_seconds * jitter_fraction
        # Secrets doesn't have a simple 'random float' method, so we improvise
        # Randbelow returns int [0, n). We use microseconds for precision.
        if jitter_max <= 0: return base_seconds
        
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
        
    def get_jitter(self, base_seconds: float, jitter_fraction: float = 0.5,
                   allow_fallback: bool = True, context: Optional[str] = None) -> float:
        jitter_max = base_seconds * jitter_fraction
        return base_seconds + (self.rng.random() * jitter_max)

class CoordinationSplit(RuntimeError):
    """This replica can no longer be shown to share the fleet's lane inputs."""


class DeadEntropyProvider(EntropyProvider):
    """
    Uses the DEAD (Dedicated Entropy Assurance Daemon) sidecar service.
    Fetches cryptographically secure random integers from the daemon via HTTP.
    """
    def __init__(self, server_url: str = "http://127.0.0.1:8000", health=None):
        self.server_url = server_url.rstrip("/")
        import requests
        self.session = requests.Session()
        # controller.health.DeadHealth; records fail-overs (S5 must be observable).
        self.health = health
        # scope -> "schedule:secret_id" of the first epoch key seen, and DEAD's
        # epoch length. A later different source means DEAD's secret changed
        # under us (restart with an ephemeral secret, failover to a DEAD with
        # another secret): the lanes already computed are not the fleet's.
        self.key_sources: Dict[str, str] = {}
        self.epoch_lengths: Dict[str, float] = {}

    def _get_json(self, path: str, params: dict, timeout: float) -> dict:
        resp = self.session.get(f"{self.server_url}{path}", params=params, timeout=timeout)
        resp.raise_for_status()
        body = resp.json()
        self._note_health(body)
        return body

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
            raise CoordinationSplit(f"DEAD epoch secret changed for scope {scope!r} "
                                    f"({first} -> {source}); lanes are no longer shared")
        if "epoch_length_s" in body:
            self.epoch_lengths[scope] = float(body["epoch_length_s"])

    def choice(self, seq, **kwargs):
        if not seq:
            raise IndexError("Cannot choose from an empty sequence")
        
        # Check for context in kwargs
        context = kwargs.get("context")
        
        # We need an index from 0 to len(seq) - 1
        # We ask DEAD for enough bits to cover this range.
        # But DEAD's API provides 'bits' or 'n bytes'. 
        # Simpler approach: Ask for a 64-bit integer (usually enough for any list)
        # and use modulo.
        # Ideally: Rejection sampling or scaled float, but modulo is fine for POC 
        # if the random space is much larger than len(seq).
        
        try:
            params = {"bits": 64}
            if context:
                params["context"] = context
                
            data = self._get_json("/entropy_int", params, 1.0)
            rand_val = int(data["value"])
            
            # Use modulo to pick index
            idx = rand_val % len(seq)
            return seq[idx]
            
        except Exception as e:
            # In a real DEAD setup, we might want to FAIL CLOSED or retry.
            # For now, raise to demonstrate it's not silent fallback (S5)
            raise RuntimeError(f"DEAD Service Unavailable: {e}") from e

    def get_epoch_key(self, scope: str) -> str:
        """Fetches the current epoch key for the given scope."""
        try:
            body = self._get_json("/epoch_key", {"scope": scope}, 1.0)
        except Exception as e:
            raise RuntimeError(f"DEAD epoch key unavailable: {e}") from e
        self._note_key_source(scope, body)
        return body["key"]

    def get_epoch_keys(self, scope: str, start: int, end: int) -> List[str]:
        """Keys for clock-aligned epochs start..end inclusive (DEAD v2.0)."""
        try:
            body = self._get_json("/epoch_keys", {"scope": scope, "start": start, "end": end}, 2.0)
            keys = body["keys"]
        except Exception as e:
            raise RuntimeError(f"DEAD epoch keys unavailable: {e}") from e
        self._note_key_source(scope, body)
        if len(keys) != end - start + 1:
            raise RuntimeError(f"DEAD returned {len(keys)} keys for epochs {start}..{end}")
        return keys

    def get_jitter(self, base_seconds: float, jitter_fraction: float = 0.5,
                   allow_fallback: bool = True, context: Optional[str] = None) -> float:
        """
        Calculates jitter using entropy from DEAD.

        If DEAD is unreachable, the jitter falls over to the OS CSPRNG, which
        is as unpredictable for a local delay; the fail-over is recorded in
        `health` and logged. It never falls back to `random`, which is the
        silent weak fallback S5 describes. With allow_fallback=False the
        failure is raised instead (used where a cloned kernel generator could
        make the OS CSPRNG unsafe, see MutationScheduler.start). `context`
        is mixed into DEAD's derivation (the lease instance tag, so cloned
        controllers draw different delays).
        """
        jitter_max = base_seconds * jitter_fraction
        if jitter_max <= 0: 
            return base_seconds
            
        try:
            # We fetch a random integer (e.g., 32 bits) and normalize it
            params = {"bits": 32}
            if context:
                params["context"] = context
            rand_val = int(self._get_json("/entropy_int", params, 0.5)["value"])
            max_val = (1 << 32) - 1
            
            # Normalize to [0, 1]
            rand_float = rand_val / max_val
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

    # Lane leases (DEAD v2.0). LeaseConflict for refusals, RuntimeError when
    # DEAD cannot be reached.
    def _lease_post(self, path: str, params: dict) -> dict:
        from controller.membership import LeaseConflict
        try:
            resp = self.session.post(f"{self.server_url}{path}", params=params, timeout=2.0)
        except Exception as e:
            raise RuntimeError(f"DEAD lease service unavailable: {e}") from e
        if resp.status_code == 409:
            body = resp.json()
            raise LeaseConflict(body.get("reason", "conflict"), body.get("error", ""))
        try:
            resp.raise_for_status()
            return resp.json()
        except Exception as e:
            raise RuntimeError(f"DEAD lease request failed: {e}") from e

    def lease_acquire(self, scope: str, lanes: int, fp: Optional[str] = None) -> dict:
        params = dict(scope=scope, lanes=lanes)
        if fp is not None:
            params["fp"] = fp
        return self._lease_post("/lane_lease", params)

    def lease_renew(self, scope: str, lane: int, token: str, counter: int,
                    fp: Optional[str] = None) -> dict:
        params = dict(scope=scope, lane=lane, token=token, counter=counter)
        if fp is not None:
            params["fp"] = fp
        return self._lease_post("/lane_lease/renew", params)

    def lease_release(self, scope: str, lane: int, token: str, counter: int) -> dict:
        return self._lease_post("/lane_lease/release", dict(scope=scope, lane=lane, token=token, counter=counter))

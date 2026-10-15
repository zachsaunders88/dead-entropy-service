import ipaddress
import logging
import math
import random
import time
import secrets
import abc
import hashlib
import json
from dataclasses import dataclass, field
from typing import Dict, List, Optional, Set, Tuple

from dead.coord.partition import MAX_KEY_SPAN, DriftingLanePartition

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

@dataclass
class HostRecord:
    host_id: str
    name: str
    real_ip: str
    subnet_id: str
    mutation_interval_s: int
    current_vip: Optional[str] = None
    # History of (vip, timestamp_assigned)
    history: List[Tuple[str, float]] = field(default_factory=list)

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


class VIPPool:
    def __init__(self, pool_cidr: str, reuse_timeout_s: int = 60, entropy_provider: EntropyProvider = None, 
                 max_history_len: int = 1000, replica_id: str = None, coordination_scope: str = None):
        self.network = ipaddress.ip_network(pool_cidr)
        # Exclude network and broadcast addresses
        self.available_vips = [str(ip) for ip in self.network.hosts()]
        self._init_common(reuse_timeout_s, entropy_provider, max_history_len,
                          replica_id, coordination_scope)

    @classmethod
    def from_candidates(cls, candidates: List[str], reuse_timeout_s: int = 60,
                        entropy_provider: EntropyProvider = None, max_history_len: int = 1000,
                        replica_id: str = None, coordination_scope: str = None):
        """
        Build a pool from an explicit candidate list rather than a CIDR.

        Used for non-IP mutation axes (e.g. ports). All selection and coordination
        logic is inherited unchanged, so a port-axis run exercises literally the same
        code path as the IP axis.
        """
        # Coerce to str: choose_new_vip sorts the candidate list, and ints would
        # sort numerically rather than lexicographically, silently changing the
        # shuffle input relative to the IP axis.
        slots = [str(c) for c in candidates]
        if not slots:
            raise ValueError("Candidate list is empty")
        if len(set(slots)) != len(slots):
            raise ValueError("Candidate list contains duplicates")

        pool = cls.__new__(cls)          # bypass the CIDR-requiring __init__
        # No CIDR backs this pool. Callers reading .network (e.g. attacker_metrics)
        # must stay on the __init__ path.
        pool.network = None
        pool.available_vips = slots
        pool._init_common(reuse_timeout_s, entropy_provider, max_history_len,
                          replica_id, coordination_scope)
        return pool

    def _init_common(self, reuse_timeout_s: int, entropy_provider: EntropyProvider,
                     max_history_len: int, replica_id: str, coordination_scope: str):
        """Setup shared by both construction paths, once available_vips is populated."""
        self.reuse_timeout_s = reuse_timeout_s
        self.entropy_provider = entropy_provider if entropy_provider else StandardRandomProvider()

        self.replica_id = replica_id
        self.coordination_scope = coordination_scope
        self.max_history = max_history_len

        # Map of vip -> host_id (currently in use)
        self.in_use_map: Dict[str, str] = {}

        # Map of host_id -> List[(vip, timestamp_released)]
        self.history_by_host: Dict[str, List[Tuple[str, float]]] = {}

        # DEAD v2.0 drifting-lane coordination; None until configure_lanes().
        self.lanes: Optional[DriftingLanePartition] = None
        # Draws that took an address the reuse window excludes because the
        # lane had no other eligible address.
        self.reuse_relaxations = 0
        # Coordination fingerprint (see coordination_fingerprint) and, once
        # set, why this replica's lanes can no longer be trusted. A split is
        # permanent until restart: no address in any lane is safe after it.
        self.coordination_fp: Optional[str] = None
        self.coordination_split: Optional[str] = None
        # Mixed into every draw's context, so two copies of one controller
        # (snapshot clones manage the same hosts, so host_id can't tell them
        # apart) draw differently once each holds its own lease. Set by
        # membership.LaneLease; empty under static lanes.
        self.instance_tag = ""

    def configure_lanes(self, fleet_size: int, epoch_length_s: float, quarantine_s: float,
                        swaps_per_epoch: Optional[float] = None, window_epochs: int = 120,
                        leased: bool = False, max_mutation_gap_s: Optional[float] = None):
        """
        Switch this pool to DEAD v2.0 drifting-lane coordination.

        Requires a coordination_scope, an entropy provider exposing
        get_epoch_keys(scope, start, end), and either replica_id in
        0..fleet_size-1 (static lanes) or leased=True, in which case
        fleet_size is the scope's lane count and the lane is assigned later
        by set_lane (controller/membership.py). Every replica in the fleet
        must use the same pool, fleet_size, epoch length, swaps_per_epoch and
        window_epochs, or their partitions will differ.
        swaps_per_epoch (mean transpositions per epoch, may be fractional)
        defaults to the smallest value that mixes the layout within the window;
        more drift costs lane capacity to quarantine without lowering exposure
        much further.

        quarantine_s must cover the longest gap between two mutations of one
        host plus twice the clock skew between replicas; below that, an
        address can reach its new owner while the old owner still holds it.
        Given max_mutation_gap_s (interval + firing jitter + one poll), a
        quarantine below it is refused.
        """
        if not self.coordination_scope:
            raise ValueError("Lane coordination requires a coordination_scope")
        if not hasattr(self.entropy_provider, "get_epoch_keys"):
            raise ValueError("Lane coordination requires an entropy provider with get_epoch_keys")
        if leased:
            index = None
        else:
            try:
                index = int(self.replica_id)
            except (TypeError, ValueError):
                raise ValueError(f"replica_id must be an integer, got {self.replica_id!r}")
            if not 0 <= index < fleet_size:
                raise ValueError(f"replica_id {index} outside 0..{fleet_size - 1}")
        if quarantine_s < 0 or quarantine_s > 64 * epoch_length_s:
            raise ValueError("quarantine_s must be in 0..64 epochs")
        if max_mutation_gap_s is not None and quarantine_s < max_mutation_gap_s:
            raise ValueError(f"quarantine_s {quarantine_s} is below the longest mutation gap "
                             f"{max_mutation_gap_s} (interval + jitter + poll): an address could "
                             f"reach a new lane while its old holder still has it")
        if not 1 <= window_epochs <= MAX_KEY_SPAN - 66:
            raise ValueError(f"window_epochs must be in 1..{MAX_KEY_SPAN - 66}")
        floor = DriftingLanePartition.mixing_floor(len(self.available_vips))
        if swaps_per_epoch is None:
            swaps_per_epoch = floor / window_epochs
        elif swaps_per_epoch * window_epochs < floor:
            raise ValueError(
                f"swaps_per_epoch * window_epochs = {swaps_per_epoch * window_epochs:.0f} does not mix "
                f"a pool of {len(self.available_vips)} (needs at least {math.ceil(floor)})")

        self.lane_count = fleet_size
        self.lane_index = index
        self.lane_usable_from = float("-inf")
        self.epoch_length_s = epoch_length_s
        self.quarantine_s = quarantine_s
        self.swaps_per_epoch = swaps_per_epoch
        self.window_epochs = window_epochs
        self.coordination_fp = None
        self.coordination_split = None
        self.lanes = DriftingLanePartition(
            self.available_vips, fleet_size, swaps_per_epoch, window_epochs,
            keys_for=self._fetch_epoch_keys,
        )

    def _context(self, host: HostRecord) -> str:
        return f"{host.host_id}|{self.instance_tag}" if self.instance_tag else host.host_id

    def _fetch_epoch_keys(self, start: int, end: int) -> List[str]:
        scope, provider = self.coordination_scope, self.entropy_provider
        if self.coordination_split:
            raise CoordinationSplit(self.coordination_split)
        try:
            keys = provider.get_epoch_keys(scope, start, end)
            dead_length = getattr(provider, "epoch_lengths", {}).get(scope)
            if dead_length is not None and abs(dead_length - self.epoch_length_s) > 1e-9:
                raise CoordinationSplit(f"epoch_length_s {self.epoch_length_s} differs from DEAD's "
                                        f"{dead_length}; epochs would not line up")
        except CoordinationSplit as e:
            self.coordination_split = str(e)
            logger.critical("Lane coordination split, refusing allocation: %s", e)
            raise
        if self.coordination_fp is None:
            self.coordination_fp = self._fingerprint()
        return keys

    def key_source(self) -> Optional[str]:
        """'schedule:secret_id' of the epoch keys this replica uses, once known."""
        return getattr(self.entropy_provider, "key_sources", {}).get(self.coordination_scope)

    def _fingerprint(self) -> str:
        inputs = dict(key_source=self.key_source(), pool=sorted(self.available_vips),
                      lanes=self.lane_count, epoch_length_s=self.epoch_length_s,
                      swaps_per_epoch=self.swaps_per_epoch, window_epochs=self.window_epochs,
                      quarantine_s=self.quarantine_s)
        return hashlib.sha256(json.dumps(inputs, sort_keys=True).encode()).hexdigest()[:16]

    def coordination_fingerprint(self, now: float) -> str:
        """
        Hash of every input replicas must share for their lanes to agree:
        the epoch-key source (secret id and schedule), the pool, the lane
        count, epoch length, drift parameters and quarantine. Fetches the
        current epoch key if none has been fetched yet.
        """
        if self.coordination_fp is None:
            epoch = math.floor(now / self.epoch_length_s)
            self.lanes._ensure_keys(epoch, epoch)
        if self.coordination_fp is None:          # keys were already cached
            self.coordination_fp = self._fingerprint()
        return self.coordination_fp

    def _lane_candidates(self, now: float) -> Tuple[List[str], Set[str]]:
        """This replica's lane at time `now`, and the addresses in it still in quarantine."""
        epoch = math.floor(now / self.epoch_length_s)
        since = math.floor((now - self.quarantine_s) / self.epoch_length_s)
        lane = self.lanes.lane(self.lane_index, epoch)
        arrivals = self.lanes.recent_arrivals(self.lane_index, epoch, since)
        quarantined = {a for a, t in arrivals.items()
                       if now < t * self.epoch_length_s + self.quarantine_s}
        return lane, quarantined

    def _pick_in_lane(self, host: HostRecord, now: float) -> str:
        """
        Local filtering inside this replica's lane. Hard constraints
        (quarantine, this replica's other hosts) are never relaxed. The reuse
        window is relaxed only when it would leave no candidate, trading a
        reuse violation for collision safety, and the relaxation is counted.
        """
        if self.coordination_split:
            raise CoordinationSplit(self.coordination_split)
        if self.lane_index is None:
            raise RuntimeError("No lane leased")
        if now < self.lane_usable_from:
            raise RuntimeError(f"Lane {self.lane_index} unusable until its previous holder's "
                               f"addresses are stale ({self.lane_usable_from - now:.1f} s)")
        lane, quarantined = self._lane_candidates(now)
        hard = [a for a in lane if a not in self.in_use_map and a not in quarantined]
        soft = [a for a in hard if not self._is_recently_used(host.host_id, a, now)]
        if soft:
            return self.entropy_provider.choice(soft, context=self._context(host))
        if hard:
            self.reuse_relaxations += 1
            logger.warning("Reuse window relaxed for host %s: no other address in lane", host.host_id)
            return self.entropy_provider.choice(hard, context=self._context(host))
        raise RuntimeError(f"No eligible address in lane {self.lane_index} for host {host.host_id}")

    def _choose_in_lane(self, host: HostRecord, now: float) -> str:
        old = host.current_vip
        if old:
            self._release_vip(host, now)
        try:
            vip = self._pick_in_lane(host, now)
        except Exception:
            # Fail loud, but keep the host on its current address rather than
            # leaving it unaddressed.
            if old:
                self.in_use_map[old] = host.host_id
                host.current_vip = old
                history = self.history_by_host.get(host.host_id)
                if history and history[-1] == (old, now):
                    history.pop()
            raise
        self._allocate_vip(host, vip, now)
        return vip

    def set_lane(self, index: Optional[int], usable_from: float = float("-inf")):
        """
        Assign this replica's lane (leased lanes). The caller must have
        withdrawn every host first: addresses in a previous lane are no longer
        this replica's to hold. usable_from is when the lane's previous
        holder's addresses are known to be stale.
        """
        if index is not None and not 0 <= index < self.lane_count:
            raise ValueError(f"Lane {index} outside 0..{self.lane_count - 1}")
        if self.in_use_map:
            raise RuntimeError("Withdraw every host before changing lane")
        self.lane_index = index
        self.lane_usable_from = usable_from

    def safe_until(self, host: HostRecord) -> float:
        """
        Time until which no other replica can take host.current_vip, judged
        only from epoch keys this replica already holds (no DEAD call, so it
        works during an outage).

        If the address is in this lane at the latest epoch with a known key,
        e_k, it can leave the lane at e_k + 1 at the earliest, and its new
        owner then waits out the quarantine. If it has already left, at epoch
        d, the deadline is d's start plus the quarantine. Anything that cannot
        be established from cached keys is treated as already unsafe.
        """
        vip = host.current_vip
        if self.lanes is None or vip is None:
            return float("inf")
        if self.lane_index is None or self.coordination_split:
            return float("-inf")
        known = self.lanes.latest_epoch()
        if known is None:
            return float("-inf")
        L, Q = self.epoch_length_s, self.quarantine_s
        try:
            if self.lanes.lane_of(known, fetch=False)[vip] == self.lane_index:
                return (known + 1) * L + Q
            departed = known
            while self.lanes.lane_of(departed - 1, fetch=False)[vip] != self.lane_index:
                departed -= 1
                if known - departed > 64:
                    return float("-inf")
        except KeyError:
            return float("-inf")
        return departed * L + Q

    def withdraw_host(self, host: HostRecord, now: float):
        """
        Stop serving the host on its address: it leaves in_use_map (so the
        controller no longer resolves or translates it) and keeps the address
        in its reuse history. The next successful allocation restores it.
        """
        if host.current_vip:
            self._release_vip(host, now)

    def assign_initial_vip(self, host: HostRecord) -> str:
        """Assigns a random vIP to a host for the first time."""
        if self.lanes is not None:
            now = time.time()
            vip = self._pick_in_lane(host, now)
            self._allocate_vip(host, vip, now)
            return vip
        candidates = [vip for vip in self.available_vips if vip not in self.in_use_map]
        
        if not candidates:
            raise RuntimeError("No available vIPs in the pool")
            
        vip = self.entropy_provider.choice(candidates, context=self._context(host))
        self._allocate_vip(host, vip)
        return vip

    def choose_new_vip(self, host: HostRecord, now: float = None) -> str:
        """
        Chooses a new vIP for a host, enforcing:
        1. No collision (not currently in use)
        2. No reuse within reuse_timeout_s for this host
        """
        if now is None:
            now = time.time()
        if self.lanes is not None:
            return self._choose_in_lane(host, now)

        # Release current vIP if exists
        if host.current_vip:
            self._release_vip(host, now)

        # Filter candidates
        candidates = []
        for vip in self.available_vips:
            if vip in self.in_use_map:
                continue
            
            # Check reuse history for this host
            if self._is_recently_used(host.host_id, vip, now):
                continue
                
            candidates.append(vip)
            
        if not candidates:
            raise RuntimeError(f"No valid vIPs available for host {host.host_id}")

        # Coordinated Permutation Logic (Fixes S2)
        if self.coordination_scope and self.replica_id and hasattr(self.entropy_provider, "get_epoch_key"):
            try:
                epoch_key = self.entropy_provider.get_epoch_key(self.coordination_scope)
                
                # Seed a PRNG with the epoch Key to get a deterministic shuffle for this window.
                # random.Random(str) seeds from SHA-512 of the string, so the seed is stable,
                # but shuffle() isn't promised stable across Python versions. Kept as is only
                # so published v1.1 results reproduce; lanes use dead.coord.stream.KeyedStream.
                r_perm = random.Random(epoch_key)
                
                # Shuffle the candidate list deterministically for this epoch
                # We sort first to ensure stability before shuffle
                candidates = sorted(candidates)
                r_perm.shuffle(candidates)
                
                # Select index based on Replica ID
                # Effectively partitions the shuffled pool
                try:
                    # If replica_id is numeric (explicit rank), use it directly
                    # This guarantees non-collision if configured correctly (0, 1, 2...)
                    slot_idx = int(self.replica_id) % len(candidates)
                    
                except (ValueError, TypeError):
                    # Fallback to hash, which suffers from Birthday Paradox in small pools
                    slot_idx = hash(self.replica_id) % len(candidates)
                    
                vip = candidates[slot_idx]
                
                self._allocate_vip(host, vip, now)
                return vip
                
            except Exception as e:
                # Fail-loud: a coordination failure must abort the allocation
                # rather than revert to an uncoordinated draw, which would
                # silently reintroduce S2 Birthday collisions.
                raise RuntimeError(f"Epoch-key coordination failed: {e}") from e

        vip = self.entropy_provider.choice(candidates, context=self._context(host))
        self._allocate_vip(host, vip, now)
        return vip

    def _allocate_vip(self, host: HostRecord, vip: str, now: float = None):
        self.in_use_map[vip] = host.host_id
        host.current_vip = vip
        host.history.append((vip, time.time() if now is None else now))

    def _release_vip(self, host: HostRecord, timestamp: float):
        vip = host.current_vip
        if vip:
            del self.in_use_map[vip]
            if host.host_id not in self.history_by_host:
                self.history_by_host[host.host_id] = []
            history = self.history_by_host[host.host_id]
            history.append((vip, timestamp))
            # Entries older than the reuse window can never affect
            # _is_recently_used, so dropping them changes nothing but memory.
            horizon = timestamp - self.reuse_timeout_s
            if history[0][1] <= horizon or len(history) > self.max_history:
                self.history_by_host[host.host_id] = [e for e in history if e[1] > horizon][-self.max_history:]
            host.current_vip = None

    def _is_recently_used(self, host_id: str, vip: str, now: float) -> bool:
        if host_id not in self.history_by_host:
            return False
            
        for used_vip, released_at in self.history_by_host[host_id]:
            if used_vip == vip:
                if now - released_at < self.reuse_timeout_s:
                    return True
        return False

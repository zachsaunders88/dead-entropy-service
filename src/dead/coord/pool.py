"""
A pool of items shared by the members of one scope, and the holders that draw from it.

Without coordination a member draws from the whole pool. With configure(),
it draws only inside its lane of the drifting-lane partition (partition.py),
so members never draw the same item whatever their local state, as long as
the quarantine covers the longest gap between two draws of a holder.
"""

import ipaddress
import logging
import math
import time
from dataclasses import dataclass, field
from typing import Dict, Iterable, List, Optional, Set, Tuple

from dead.client.providers import CoordinationSplit, EntropyProvider, StandardRandomProvider
from dead.coord.params import CoordinationParams
from dead.coord.partition import DriftingLanePartition

logger = logging.getLogger(__name__)


@dataclass
class Holder:
    """One thing that holds at most one item at a time: a host, a listener, a worker slot."""

    id: str
    interval_s: float
    item: Optional[str] = None
    # (item, time it was drawn)
    history: List[Tuple[str, float]] = field(default_factory=list)


class CoordinatedPool:
    def __init__(
        self,
        items: Iterable,
        reuse_window_s: float = 60,
        provider: Optional[EntropyProvider] = None,
        max_history: int = 1000,
        member_id: Optional[str] = None,
        scope: Optional[str] = None,
    ):
        # str so the layout sorts the same everywhere (ints would sort numerically)
        self.items = [str(i) for i in items]
        if not self.items:
            raise ValueError("Pool is empty")
        if len(set(self.items)) != len(self.items):
            raise ValueError("Pool contains duplicates")
        self.reuse_window_s = reuse_window_s
        self.provider: EntropyProvider = provider if provider else StandardRandomProvider()
        self.member_id = member_id
        self.scope = scope
        self.max_history = max_history

        # item -> holder id, for items currently held
        self.in_use: Dict[str, str] = {}
        # holder id -> [(item, time released)], for the reuse window
        self.released: Dict[str, List[Tuple[str, float]]] = {}

        # DEAD v2.0 drifting-lane coordination; None until configure().
        self.lanes: Optional[DriftingLanePartition] = None
        # Draws that took an item the reuse window excludes because the lane
        # had no other eligible item.
        self.relaxations = 0
        # Coordination fingerprint (see coordination_fingerprint) and, once
        # set, why this member's lanes can no longer be trusted. A split is
        # permanent until restart: no item in any lane is safe after it.
        self.coordination_fp: Optional[str] = None
        self.coordination_split: Optional[str] = None
        # Mixed into every draw's context, so two copies of one member
        # (snapshot clones have the same holders, so the holder id can't tell
        # them apart) draw differently once each holds its own lease. Set by
        # LaneLease; empty under static lanes.
        self.instance_tag = ""

    def configure(self, params: CoordinationParams, leased: bool = False):
        """
        Switch this pool to DEAD v2.0 drifting-lane coordination.

        Requires a scope, an entropy provider exposing
        get_epoch_keys(scope, start, end), and either member_id in
        0..lane_count-1 (static lanes) or leased=True, in which case the lane
        is assigned later by set_lane (dead/client/lease.py). Every member of
        the scope must use the same pool and params, or their partitions will
        differ (the coordination fingerprint catches that).
        """
        if not self.scope:
            raise ValueError("Lane coordination requires a coordination_scope")
        if not hasattr(self.provider, "get_epoch_keys"):
            raise ValueError("Lane coordination requires an entropy provider with get_epoch_keys")
        if leased:
            index = None
        else:
            try:
                index = int(self.member_id)  # type: ignore[arg-type]
            except (TypeError, ValueError):
                raise ValueError(f"replica_id must be an integer, got {self.member_id!r}") from None
            if not 0 <= index < params.lane_count:
                raise ValueError(f"replica_id {index} outside 0..{params.lane_count - 1}")
        params = params.resolve(len(self.items))
        assert params.swaps_per_epoch is not None

        self.params = params
        self.lane_count = params.lane_count
        self.lane_index = index
        self.lane_usable_from = float("-inf")
        self.epoch_length_s = params.epoch_length_s
        self.quarantine_s = params.quarantine_s
        self.swaps_per_epoch = params.swaps_per_epoch
        self.window_epochs = params.window_epochs
        self.coordination_fp = None
        self.coordination_split = None
        self.lanes = DriftingLanePartition(
            self.items,
            params.lane_count,
            params.swaps_per_epoch,
            params.window_epochs,
            keys_for=self._fetch_epoch_keys,
        )

    def _context(self, holder: Holder) -> str:
        return f"{holder.id}|{self.instance_tag}" if self.instance_tag else holder.id

    def _fetch_epoch_keys(self, start: int, end: int) -> List[str]:
        scope, provider = self.scope, self.provider
        if self.coordination_split:
            raise CoordinationSplit(self.coordination_split)
        try:
            keys = provider.get_epoch_keys(scope, start, end)  # type: ignore[attr-defined]
            dead_length = getattr(provider, "epoch_lengths", {}).get(scope)
            if dead_length is not None and abs(dead_length - self.epoch_length_s) > 1e-9:
                raise CoordinationSplit(
                    f"epoch_length_s {self.epoch_length_s} differs from DEAD's {dead_length}; epochs would not line up"
                )
        except CoordinationSplit as e:
            self.coordination_split = str(e)
            logger.critical("Lane coordination split, refusing allocation: %s", e)
            raise
        if self.coordination_fp is None:
            self.coordination_fp = self._fingerprint()
        return keys

    def key_source(self) -> Optional[str]:
        """'schedule:secret_id' of the epoch keys this member uses, once known."""
        return getattr(self.provider, "key_sources", {}).get(self.scope)

    def _fingerprint(self) -> str:
        return self.params.fingerprint(self.key_source(), self.items)

    def coordination_fingerprint(self, now: float) -> str:
        """
        Hash of every input members must share for their lanes to agree:
        the epoch-key source (secret id and schedule), the pool, the lane
        count, epoch length, drift parameters and quarantine. Fetches the
        current epoch key if none has been fetched yet.
        """
        if self.coordination_fp is None:
            epoch = math.floor(now / self.epoch_length_s)
            self.lanes._ensure_keys(epoch, epoch)  # type: ignore[union-attr]
        if self.coordination_fp is None:  # keys were already cached
            self.coordination_fp = self._fingerprint()
        return self.coordination_fp

    def lane_candidates(self, now: float) -> Tuple[List[str], Set[str]]:
        """This member's lane at time `now`, and the items in it still in quarantine."""
        assert self.lanes is not None and self.lane_index is not None
        epoch = math.floor(now / self.epoch_length_s)
        since = math.floor((now - self.quarantine_s) / self.epoch_length_s)
        lane = self.lanes.lane(self.lane_index, epoch)
        arrivals = self.lanes.recent_arrivals(self.lane_index, epoch, since)
        quarantined = {a for a, t in arrivals.items() if now < t * self.epoch_length_s + self.quarantine_s}
        return lane, quarantined

    def _pick_in_lane(self, holder: Holder, now: float) -> str:
        """
        Local filtering inside this member's lane. Hard constraints
        (quarantine, this member's other holders) are never relaxed. The reuse
        window is relaxed only when it would leave no candidate, trading a
        reuse violation for collision safety, and the relaxation is counted.
        """
        if self.coordination_split:
            raise CoordinationSplit(self.coordination_split)
        if self.lane_index is None:
            raise RuntimeError("No lane leased")
        if now < self.lane_usable_from:
            # golden pins this wording, it changes with the health rename
            raise RuntimeError(
                f"Lane {self.lane_index} unusable until its previous holder's "
                f"addresses are stale ({self.lane_usable_from - now:.1f} s)"
            )
        lane, quarantined = self.lane_candidates(now)
        hard = [a for a in lane if a not in self.in_use and a not in quarantined]
        soft = [a for a in hard if not self._recently_released(holder.id, a, now)]
        if soft:
            return self.provider.choice(soft, context=self._context(holder))
        if hard:
            self.relaxations += 1
            logger.warning("Reuse window relaxed for holder %s: no other item in lane", holder.id)
            return self.provider.choice(hard, context=self._context(holder))
        raise RuntimeError(f"No eligible item in lane {self.lane_index} for holder {holder.id}")

    def _draw_in_lane(self, holder: Holder, now: float) -> str:
        old = holder.item
        if old:
            self._release(holder, now)
        try:
            item = self._pick_in_lane(holder, now)
        except Exception:
            # Fail loud, but keep the holder on its current item rather than
            # leaving it with none.
            if old:
                self.in_use[old] = holder.id
                holder.item = old
                released = self.released.get(holder.id)
                if released and released[-1] == (old, now):
                    released.pop()
            raise
        self._hold(holder, item, now)
        return item

    def set_lane(self, index: Optional[int], usable_from: float = float("-inf")):
        """
        Assign this member's lane (leased lanes). The caller must have
        withdrawn every holder first: items in a previous lane are no longer
        this member's to hold. usable_from is when the lane's previous
        holder's items are known to be stale.
        """
        if index is not None and not 0 <= index < self.lane_count:
            raise ValueError(f"Lane {index} outside 0..{self.lane_count - 1}")
        if self.in_use:
            raise RuntimeError("Withdraw every holder before changing lane")
        self.lane_index = index
        self.lane_usable_from = usable_from

    def safe_until(self, holder: Holder) -> float:
        """
        Time until which no other member can take holder.item, judged only
        from epoch keys this member already holds (no DEAD call, so it works
        during an outage).

        If the item is in this lane at the latest epoch with a known key,
        e_k, it can leave the lane at e_k + 1 at the earliest, and its new
        owner then waits out the quarantine. If it has already left, at epoch
        d, the deadline is d's start plus the quarantine. Anything that cannot
        be established from cached keys is treated as already unsafe.
        """
        item = holder.item
        if self.lanes is None or item is None:
            return float("inf")
        if self.lane_index is None or self.coordination_split:
            return float("-inf")
        known = self.lanes.latest_epoch()
        if known is None:
            return float("-inf")
        L, Q = self.epoch_length_s, self.quarantine_s
        try:
            if self.lanes.lane_of(known, fetch=False)[item] == self.lane_index:
                return (known + 1) * L + Q
            departed = known
            while self.lanes.lane_of(departed - 1, fetch=False)[item] != self.lane_index:
                departed -= 1
                if known - departed > 64:
                    return float("-inf")
        except KeyError:
            return float("-inf")
        return departed * L + Q

    def withdraw(self, holder: Holder, now: float):
        """
        Stop the holder holding its item: the item leaves in_use (so nothing
        resolves to it any more) and goes into the reuse history. The next
        successful draw restores it.
        """
        if holder.item:
            self._release(holder, now)

    def place(self, holder: Holder) -> str:
        """First draw for a holder, at the wall clock."""
        if self.lanes is not None:
            now = time.time()
            item = self._pick_in_lane(holder, now)
            self._hold(holder, item, now)
            return item
        candidates = [item for item in self.items if item not in self.in_use]

        if not candidates:
            raise RuntimeError("No item available in the pool")

        item = self.provider.choice(candidates, context=self._context(holder))
        self._hold(holder, item)
        return item

    def draw(self, holder: Holder, now: Optional[float] = None) -> str:
        """
        Move the holder to a new item: never one in use, and not one it
        released within reuse_window_s (relaxed only under lanes, see
        _pick_in_lane). Under lanes a failed draw keeps the current item.
        """
        if now is None:
            now = time.time()
        if self.lanes is not None:
            return self._draw_in_lane(holder, now)

        if holder.item:
            self._release(holder, now)

        candidates = [
            item for item in self.items if item not in self.in_use and not self._recently_released(holder.id, item, now)
        ]
        if not candidates:
            raise RuntimeError(f"No item available for holder {holder.id}")

        item = self.provider.choice(candidates, context=self._context(holder))
        self._hold(holder, item, now)
        return item

    def _hold(self, holder: Holder, item: str, now: Optional[float] = None):
        self.in_use[item] = holder.id
        holder.item = item
        holder.history.append((item, time.time() if now is None else now))

    def _release(self, holder: Holder, timestamp: float):
        item = holder.item
        if item:
            del self.in_use[item]
            if holder.id not in self.released:
                self.released[holder.id] = []
            released = self.released[holder.id]
            released.append((item, timestamp))
            # Entries older than the reuse window can never affect
            # _recently_released, so dropping them changes nothing but memory.
            horizon = timestamp - self.reuse_window_s
            if released[0][1] <= horizon or len(released) > self.max_history:
                self.released[holder.id] = [e for e in released if e[1] > horizon][-self.max_history :]
            holder.item = None

    def _recently_released(self, holder_id: str, item: str, now: float) -> bool:
        for used, released_at in self.released.get(holder_id, ()):
            if used == item and now - released_at < self.reuse_window_s:
                return True
        return False


class HostRecord(Holder):
    """A host on the OF-RHM example: a holder whose item is its virtual IP."""

    def __init__(
        self,
        host_id: str,
        name: str,
        real_ip: str,
        subnet_id: str,
        mutation_interval_s: float,
        current_vip: Optional[str] = None,
        history: Optional[List[Tuple[str, float]]] = None,
    ):
        super().__init__(host_id, mutation_interval_s, current_vip, [] if history is None else history)
        self.name = name
        self.real_ip = real_ip
        self.subnet_id = subnet_id

    @property
    def host_id(self) -> str:
        return self.id

    @host_id.setter
    def host_id(self, value: str):
        self.id = value

    @property
    def current_vip(self) -> Optional[str]:
        return self.item

    @current_vip.setter
    def current_vip(self, value: Optional[str]):
        self.item = value

    @property
    def mutation_interval_s(self) -> float:
        return self.interval_s


class VIPPool(CoordinatedPool):
    """The OF-RHM pool: items are the host addresses of a CIDR block, under the v1 names."""

    def __init__(
        self,
        pool_cidr: str,
        reuse_timeout_s: float = 60,
        entropy_provider: Optional[EntropyProvider] = None,
        max_history_len: int = 1000,
        replica_id: Optional[str] = None,
        coordination_scope: Optional[str] = None,
    ):
        self.network: Optional[ipaddress.IPv4Network | ipaddress.IPv6Network] = ipaddress.ip_network(pool_cidr)
        # hosts() leaves out the network and broadcast addresses
        super().__init__(
            [str(ip) for ip in self.network.hosts()],
            reuse_timeout_s,
            entropy_provider,
            max_history_len,
            replica_id,
            coordination_scope,
        )

    @classmethod
    def from_candidates(
        cls,
        candidates: List[str],
        reuse_timeout_s: float = 60,
        entropy_provider: Optional[EntropyProvider] = None,
        max_history_len: int = 1000,
        replica_id: Optional[str] = None,
        coordination_scope: Optional[str] = None,
    ):
        """A pool over an explicit candidate list (ports, say) instead of a CIDR."""
        pool = cls.__new__(cls)
        pool.network = None
        CoordinatedPool.__init__(
            pool, candidates, reuse_timeout_s, entropy_provider, max_history_len, replica_id, coordination_scope
        )
        return pool

    def configure_lanes(
        self,
        fleet_size: int,
        epoch_length_s: float,
        quarantine_s: float,
        swaps_per_epoch: Optional[float] = None,
        window_epochs: int = 120,
        leased: bool = False,
        max_mutation_gap_s: Optional[float] = None,
    ):
        """configure() with the parameters spelled out; see CoordinationParams."""
        self.configure(
            CoordinationParams(
                lane_count=fleet_size,
                epoch_length_s=epoch_length_s,
                quarantine_s=quarantine_s,
                window_epochs=window_epochs,
                swaps_per_epoch=swaps_per_epoch,
                max_gap_s=max_mutation_gap_s,
            ),
            leased=leased,
        )

    def assign_initial_vip(self, host: Holder) -> str:
        return self.place(host)

    def choose_new_vip(self, host: Holder, now: Optional[float] = None) -> str:
        return self.draw(host, now)

    def withdraw_host(self, host: Holder, now: float):
        self.withdraw(host, now)

    def _allocate_vip(self, host: Holder, vip: str, now: Optional[float] = None):
        self._hold(host, vip, now)

    def _lane_candidates(self, now: float) -> Tuple[List[str], Set[str]]:
        return self.lane_candidates(now)

    @property
    def available_vips(self) -> List[str]:
        return self.items

    @property
    def in_use_map(self) -> Dict[str, str]:
        return self.in_use

    @in_use_map.setter
    def in_use_map(self, value: Dict[str, str]):
        self.in_use = value

    @property
    def history_by_host(self) -> Dict[str, List[Tuple[str, float]]]:
        return self.released

    @history_by_host.setter
    def history_by_host(self, value: Dict[str, List[Tuple[str, float]]]):
        self.released = value

    @property
    def entropy_provider(self) -> EntropyProvider:
        return self.provider

    @entropy_provider.setter
    def entropy_provider(self, value: EntropyProvider):
        self.provider = value

    @property
    def coordination_scope(self) -> Optional[str]:
        return self.scope

    @property
    def replica_id(self) -> Optional[str]:
        return self.member_id

    @property
    def reuse_timeout_s(self) -> float:
        return self.reuse_window_s

    @property
    def reuse_relaxations(self) -> int:
        return self.relaxations

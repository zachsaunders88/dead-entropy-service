"""The OF-RHM pool: hosts hold virtual IPs drawn from a CIDR block, under the v1 names."""

import ipaddress
from typing import Dict, List, Optional, Set, Tuple

from dead.client.providers import EntropyProvider
from dead.coord.params import CoordinationParams
from dead.coord.pool import CoordinatedPool, Holder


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

    def configure_lanes(
        self,
        fleet_size: int,
        epoch_length_s: float,
        quarantine_s: float,
        swaps_per_epoch: Optional[float] = None,
        window_epochs: int = 120,
        leased: bool = False,
        max_mutation_gap_s: Optional[float] = None,
        max_clock_skew_s: float = 0.0,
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
                max_skew_s=max_clock_skew_s,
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

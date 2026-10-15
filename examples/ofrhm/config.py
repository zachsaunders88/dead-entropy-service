from typing import Optional

import yaml
from pydantic import BaseModel, Field


class HostConfig(BaseModel):
    count: int = Field(..., description="Number of hosts to simulate")
    subnet: str = Field(..., description="Subnet for real IPs")


class VIPConfig(BaseModel):
    pool_cidr: str = Field(..., description="CIDR block for virtual IPs")
    mutation_interval: int = Field(..., description="Mutation interval in seconds")
    entropy_source: str = Field(
        "std_random", description="Entropy source for vIP generation: 'std_random', 'secrets' or 'dead'"
    )
    dead_server_url: str = Field("http://127.0.0.1:8000", description="URL for the DEAD entropy service")
    reuse_timeout_s: int = Field(60, description="A host may not return to an address it released within this window")

    # S2 coordination. Active when replica_id is set (static lanes) or
    # lane_assignment is 'lease'; then coordination_scope is required and
    # entropy_source must be 'dead'.
    coordination_scope: Optional[str] = Field(
        None, description="Scope ID shared by all replicas of one pool (fixes S2)"
    )
    replica_id: Optional[str] = Field(None, description="This replica's index, 0..fleet_size-1 (static lanes)")
    coordination_mode: str = Field(
        "lanes", description="'lanes' (DEAD v2.0 drifting lanes) or 'slot' (DEAD v1.1 shuffled slot)"
    )
    lane_assignment: str = Field(
        "static", description="'static' (lane = replica_id) or 'lease' (lane leased from DEAD)"
    )
    fleet_size: Optional[int] = Field(
        None, description="Lane count: replicas sharing the pool (static) or maximum fleet size (lease)"
    )
    epoch_length_s: float = Field(30.0, description="DEAD epoch length; must match DEAD_EPOCH_LENGTH_S")
    swaps_per_epoch: Optional[float] = Field(
        None,
        description="Mean lane transpositions per epoch (may be fractional); default is the smallest value that mixes the pool within the window",
    )
    drift_window_epochs: int = Field(120, description="Epoch keys that determine the lane partition")
    max_clock_skew_s: float = Field(0.5, description="Largest clock offset between replicas")
    quarantine_s: Optional[float] = Field(
        None, description="Hold-off for addresses entering a lane; default derived from the mutation interval"
    )
    startup_timeout_s: float = Field(10.0, description="How long startup waits for DEAD before refusing to start")
    mutation_jitter_s: Optional[float] = Field(
        None,
        description="Per-host firing jitter R: each host fires at last + I + U[0, R] (S3; see MutationScheduler). Default 0.25 x mutation_interval (E10b); 0 keeps the legacy shared poll",
    )
    expected_secret_id: Optional[str] = Field(
        None,
        description="Pinned id of the fleet's epoch secret (python -m dead.service.epochs --secret-id); startup fails if DEAD's differs",
    )


class ControllerConfig(BaseModel):
    port: int = 8080
    hosts: HostConfig
    vip: VIPConfig


class GatewayConfig(BaseModel):
    listen_port: int = 8081
    controller_url: str = "http://localhost:8080"


class AppConfig(BaseModel):
    controller: ControllerConfig
    gateway: GatewayConfig
    log_level: str = "INFO"


def load_config(path: str) -> AppConfig:
    with open(path, "r") as f:
        data = yaml.safe_load(f)
    return AppConfig(**data)

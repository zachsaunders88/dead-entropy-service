import signal
import threading
import time
from flask import Flask, request, jsonify
from typing import List

from examples.ofrhm.config import load_config, AppConfig
from examples.ofrhm.logger import setup_logger
from dead.coord.pool import HostRecord, VIPPool
from examples.ofrhm.logic import ControllerLogic
from dead.coord.scheduler import MAX_POLL_GAP_S, MutationScheduler
from dead.client.health import DeadHealth
from dead.client.lease import LaneLease

app = Flask(__name__)
logger = setup_logger("controller_app")
# library logs plainly now, keep the scheduler on json stdout like before
setup_logger("mutation_scheduler")

# Globals
logic: ControllerLogic = None
scheduler: MutationScheduler = None
config: AppConfig = None
health: DeadHealth = None
lease: LaneLease = None


# Default per-host firing jitter as a fraction of the interval. E10b: at
# R = I/4 the S3 hit rate at +-100 ms is 2.7% (I = 30 s) against 16% on the
# shared poll, with no measurable S2 cost above the capacity bound.
DEFAULT_JITTER_FRACTION = 0.25


def mutation_jitter_s(vip_cfg) -> float:
    """Per-host firing jitter R; 0 means the legacy shared poll."""
    configured = getattr(vip_cfg, "mutation_jitter_s", None)
    if configured is None:
        return DEFAULT_JITTER_FRACTION * vip_cfg.mutation_interval
    return configured


def max_mutation_gap_s(vip_cfg) -> float:
    """Longest gap between two mutations of one host: I, plus R, plus one poll."""
    return vip_cfg.mutation_interval + mutation_jitter_s(vip_cfg) + MAX_POLL_GAP_S


def default_quarantine_s(vip_cfg) -> float:
    """
    Quarantine for addresses entering a lane: the longest gap between two
    mutations of one host plus twice the clock skew between replicas.
    """
    return max_mutation_gap_s(vip_cfg) + 2 * vip_cfg.max_clock_skew_s


def build_vip_pool(vip_cfg, entropy_provider) -> VIPPool:
    """
    Build the pool, with S2 coordination when replica_id is configured or
    lanes are leased. Misconfigured coordination fails at startup rather than
    running uncoordinated, which would silently reintroduce S2.
    """
    leased = vip_cfg.lane_assignment == "lease"
    if vip_cfg.lane_assignment not in ("static", "lease"):
        raise ValueError(f"Unknown lane_assignment {vip_cfg.lane_assignment!r}")
    if leased and vip_cfg.coordination_mode != "lanes":
        raise ValueError("lane_assignment 'lease' requires coordination_mode 'lanes'")
    coordinated = vip_cfg.replica_id is not None or leased
    pool = VIPPool(
        pool_cidr=vip_cfg.pool_cidr,
        reuse_timeout_s=vip_cfg.reuse_timeout_s,
        entropy_provider=entropy_provider,
        replica_id=vip_cfg.replica_id if coordinated else None,
        coordination_scope=vip_cfg.coordination_scope if coordinated else None,
    )
    if not coordinated:
        return pool
    if not vip_cfg.coordination_scope:
        raise ValueError("replica_id is set but coordination_scope is not")
    if vip_cfg.coordination_mode == "lanes":
        if vip_cfg.fleet_size is None:
            raise ValueError("coordination_mode 'lanes' requires fleet_size")
        quarantine = vip_cfg.quarantine_s
        if quarantine is None:
            quarantine = default_quarantine_s(vip_cfg)
        pool.configure_lanes(
            fleet_size=vip_cfg.fleet_size,
            epoch_length_s=vip_cfg.epoch_length_s,
            quarantine_s=quarantine,
            swaps_per_epoch=vip_cfg.swaps_per_epoch,
            window_epochs=vip_cfg.drift_window_epochs,
            leased=leased,
            max_mutation_gap_s=max_mutation_gap_s(vip_cfg),
        )
        who = "leased lane" if leased else f"replica {vip_cfg.replica_id}"
        logger.info(f"S2 coordination: drifting lanes, {who} of {vip_cfg.fleet_size}, "
                    f"quarantine {quarantine:.1f} s")
        check_secret_pin(pool, vip_cfg)
    elif vip_cfg.coordination_mode == "slot":
        if not hasattr(entropy_provider, "get_epoch_key"):
            raise ValueError("coordination_mode 'slot' requires the DEAD entropy provider")
        logger.info(f"S2 coordination: DEAD v1.1 shuffled slot, replica {vip_cfg.replica_id}")
    else:
        raise ValueError(f"Unknown coordination_mode {vip_cfg.coordination_mode!r}")
    return pool


def check_secret_pin(pool: VIPPool, vip_cfg):
    """
    Static lanes have no lease authority to compare replicas, and a replica
    whose DEAD has another secret (a sidecar left on its own random secret)
    computes different lanes with every local check passing. Pinning the
    fleet secret's id in config catches that at startup.
    """
    expected = getattr(vip_cfg, "expected_secret_id", None)
    if expected is None:
        if vip_cfg.lane_assignment == "static":
            logger.warning("expected_secret_id unset: nothing checks that every replica's DEAD "
                           "serves keys from the same secret")
        return
    try:
        pool.coordination_fingerprint(time.time())
    except Exception as e:
        raise RuntimeError(f"Cannot check expected_secret_id, DEAD epoch keys unavailable: {e}") from e
    source = pool.key_source()
    actual = source.split(":", 1)[1] if source else None
    if actual != expected:
        raise ValueError(f"DEAD serves epoch keys from secret {actual}, config pins {expected}: "
                         f"refusing to start with lanes the fleet does not share")


def init_controller(cfg_path: str):
    global logic, scheduler, config, health, lease
    config = load_config(cfg_path)
    health = DeadHealth()
    
    # Initialize Hosts
    hosts = []
    for i in range(config.controller.hosts.count):
        # Generate IPs in the subnet
        # Assuming /24 for simplicity in generation
        # 10.0.0.1, .2, etc.
        base_ip = config.controller.hosts.subnet.split('/')[0]
        prefix = ".".join(base_ip.split('.')[:3])
        real_ip = f"{prefix}.{i+1}"
        
        host = HostRecord(
            host_id=f"h{i+1}",
            name=f"host-{i+1}",
            real_ip=real_ip,
            subnet_id="s1",
            mutation_interval_s=config.controller.vip.mutation_interval
        )
        hosts.append(host)
    
    # Initialize Entropy Provider
    entropy_source = config.controller.vip.entropy_source
    if entropy_source == "dead":
        from dead.client.providers import DeadEntropyProvider
        entropy_provider = DeadEntropyProvider(server_url=config.controller.vip.dead_server_url,
                                               health=health)
        logger.info(f"Using DEAD entropy provider at {config.controller.vip.dead_server_url}")
    elif entropy_source == "secrets":
        from dead.client.providers import SecretsProvider
        entropy_provider = SecretsProvider()
        logger.info("Using SECRETS entropy provider (secure)")
    else:
        from dead.client.providers import StandardRandomProvider
        entropy_provider = StandardRandomProvider()
        logger.info("Using STANDARD RANDOM entropy provider (insecure)")

    vip_pool = build_vip_pool(config.controller.vip, entropy_provider)
    if config.controller.vip.lane_assignment == "lease":
        lease = LaneLease(entropy_provider, vip_pool, poll_gap_s=MAX_POLL_GAP_S, health=health)
        lease.tick(time.time(), hosts)

    # Assign initial vIPs
    for host in hosts:
        try:
            vip_pool.assign_initial_vip(host)
            logger.info(f"Assigned initial vIP {host.current_vip} to {host.name}")
        except Exception as e:
            logger.error(f"Failed to assign initial vIP to {host.name}: {e}")

    # Initialize Logic and Scheduler
    logic = ControllerLogic(vip_pool, hosts)
    scheduler = MutationScheduler(vip_pool, hosts, health=health, lease=lease,
                                  startup_timeout_s=config.controller.vip.startup_timeout_s,
                                  mutation_jitter_s=mutation_jitter_s(config.controller.vip))
    # Restore triggers beyond the scheduler's own clock-jump check: lease fork
    # detection (backstop), SIGUSR1 and POST /restore for platform restore hooks.
    if lease is not None:
        lease.on_fork = lambda now, reason: scheduler.request_restore(reason)
    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGUSR1, lambda signum, frame: scheduler.request_restore("hook"))
    scheduler.start()

@app.route('/packet_in', methods=['POST'])
def packet_in():
    data = request.json
    src_ip = data.get('src_ip')
    dst_ip = data.get('dst_ip')
    
    if not src_ip or not dst_ip:
        return jsonify({"error": "Missing src_ip or dst_ip"}), 400
        
    actions = logic.handle_packet_in(src_ip, dst_ip)
    
    return jsonify({
        "allow": actions.allow,
        "inbound_dst_rewrite": actions.inbound_dst_rewrite,
        "outbound_src_rewrite": actions.outbound_src_rewrite
    })

@app.route('/dns_resolve', methods=['GET'])
def dns_resolve():
    hostname = request.args.get('name')
    if not hostname:
        return jsonify({"error": "Missing name parameter"}), 400
        
    vip = logic.resolve_dns(hostname)
    if vip:
        return jsonify({"ip": vip, "ttl": 5}) # Short TTL
    if hostname in logic.hosts_by_name:
        # Withdrawn: the controller cannot show its address is safe (DEAD v2.0).
        return jsonify({"error": "Host temporarily withdrawn"}), 503
    return jsonify({"error": "Host not found"}), 404

@app.route('/health', methods=['GET'])
def get_health():
    """DEAD health (healthy / degraded / withdrawn); 503 unless healthy."""
    extra = {"lease": lease.snapshot()} if lease is not None else {}
    pool = logic.vip_pool if logic is not None else None
    if pool is not None and getattr(pool, "lanes", None) is not None:
        # Comparable across replicas: equal fingerprints compute equal lanes.
        extra["coordination"] = dict(key_source=pool.key_source(), fingerprint=pool.coordination_fp,
                                     split=pool.coordination_split)
    snapshot = health.snapshot(extra)
    return jsonify(snapshot), (200 if snapshot["status"] == "healthy" else 503)

@app.route('/restore', methods=['POST'])
def restore_hook():
    """Restore hook (CRIU action script, vmgenid agent): redraw deadlines at the next poll."""
    if request.remote_addr not in ("127.0.0.1", "::1"):
        return jsonify({"error": "local only"}), 403
    scheduler.request_restore("hook")
    return jsonify({"requested": True}), 202

@app.route('/state', methods=['GET'])
def get_state():
    hosts_data = []
    for host in logic.hosts_by_id.values():
        hosts_data.append({
            "name": host.name,
            "real_ip": host.real_ip,
            "current_vip": host.current_vip
        })
    return jsonify({"hosts": hosts_data})

if __name__ == '__main__':
    import argparse
    parser = argparse.ArgumentParser()
    parser.add_argument('--config', required=True, help='Path to config file')
    args = parser.parse_args()
    
    init_controller(args.config)
    app.run(port=config.controller.port, debug=False, use_reloader=False)

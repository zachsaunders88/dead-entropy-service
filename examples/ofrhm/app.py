import signal
import threading
import time

from flask import Flask, jsonify, request

from dead.client.health import DeadHealth
from dead.client.lease import LaneLease
from dead.coord.scheduler import MAX_POLL_GAP_S, MutationScheduler
from examples.ofrhm.config import AppConfig, load_config
from examples.ofrhm.logger import setup_logger
from examples.ofrhm.logic import ControllerLogic
from examples.ofrhm.pool import HostRecord

# pool builder and timing defaults live in wiring.py, re-exported for existing callers
from examples.ofrhm.wiring import (  # noqa: F401
    DEFAULT_JITTER_FRACTION,
    build_vip_pool,
    check_secret_pin,
    default_quarantine_s,
    max_mutation_gap_s,
    mutation_jitter_s,
)

app = Flask(__name__)
logger = setup_logger("controller_app")
# library logs plainly now, keep the scheduler on json stdout like before
setup_logger("mutation_scheduler")
setup_logger("controller_wiring")

# Globals
logic: ControllerLogic = None
scheduler: MutationScheduler = None
config: AppConfig = None
health: DeadHealth = None
lease: LaneLease = None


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
        base_ip = config.controller.hosts.subnet.split("/")[0]
        prefix = ".".join(base_ip.split(".")[:3])
        real_ip = f"{prefix}.{i + 1}"

        host = HostRecord(
            host_id=f"h{i + 1}",
            name=f"host-{i + 1}",
            real_ip=real_ip,
            subnet_id="s1",
            mutation_interval_s=config.controller.vip.mutation_interval,
        )
        hosts.append(host)

    # Initialize Entropy Provider
    entropy_source = config.controller.vip.entropy_source
    if entropy_source == "dead":
        from dead.client.providers import DeadEntropyProvider

        entropy_provider = DeadEntropyProvider(server_url=config.controller.vip.dead_server_url, health=health)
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
    scheduler = MutationScheduler(
        vip_pool,
        hosts,
        health=health,
        lease=lease,
        startup_timeout_s=config.controller.vip.startup_timeout_s,
        mutation_jitter_s=mutation_jitter_s(config.controller.vip),
    )
    # Restore triggers beyond the scheduler's own clock-jump check: lease fork
    # detection (backstop), SIGUSR1 and POST /restore for platform restore hooks.
    if lease is not None:
        lease.on_fork = lambda now, reason: scheduler.request_restore(reason)
    if threading.current_thread() is threading.main_thread():
        signal.signal(signal.SIGUSR1, lambda signum, frame: scheduler.request_restore("hook"))
    scheduler.start()


@app.route("/packet_in", methods=["POST"])
def packet_in():
    data = request.json
    src_ip = data.get("src_ip")
    dst_ip = data.get("dst_ip")

    if not src_ip or not dst_ip:
        return jsonify({"error": "Missing src_ip or dst_ip"}), 400

    actions = logic.handle_packet_in(src_ip, dst_ip)

    return jsonify(
        {
            "allow": actions.allow,
            "inbound_dst_rewrite": actions.inbound_dst_rewrite,
            "outbound_src_rewrite": actions.outbound_src_rewrite,
        }
    )


@app.route("/dns_resolve", methods=["GET"])
def dns_resolve():
    hostname = request.args.get("name")
    if not hostname:
        return jsonify({"error": "Missing name parameter"}), 400

    vip = logic.resolve_dns(hostname)
    if vip:
        return jsonify({"ip": vip, "ttl": 5})  # Short TTL
    if hostname in logic.hosts_by_name:
        # Withdrawn: the controller cannot show its address is safe (DEAD v2.0).
        return jsonify({"error": "Host temporarily withdrawn"}), 503
    return jsonify({"error": "Host not found"}), 404


@app.route("/health", methods=["GET"])
def get_health():
    """DEAD health (healthy / degraded / withdrawn); 503 unless healthy."""
    extra = {"lease": lease.snapshot()} if lease is not None else {}
    pool = logic.vip_pool if logic is not None else None
    if pool is not None and getattr(pool, "lanes", None) is not None:
        # Comparable across replicas: equal fingerprints compute equal lanes.
        extra["coordination"] = dict(
            key_source=pool.key_source(), fingerprint=pool.coordination_fp, split=pool.coordination_split
        )
    snapshot = health.snapshot(extra)
    return jsonify(snapshot), (200 if snapshot["status"] == "healthy" else 503)


@app.route("/restore", methods=["POST"])
def restore_hook():
    """Restore hook (CRIU action script, vmgenid agent): redraw deadlines at the next poll."""
    if request.remote_addr not in ("127.0.0.1", "::1"):
        return jsonify({"error": "local only"}), 403
    scheduler.request_restore("hook")
    return jsonify({"requested": True}), 202


@app.route("/state", methods=["GET"])
def get_state():
    hosts_data = []
    for host in logic.hosts_by_id.values():
        hosts_data.append({"name": host.name, "real_ip": host.real_ip, "current_vip": host.current_vip})
    return jsonify({"hosts": hosts_data})


if __name__ == "__main__":
    import argparse

    parser = argparse.ArgumentParser()
    parser.add_argument("--config", required=True, help="Path to config file")
    args = parser.parse_args()

    init_controller(args.config)
    app.run(port=config.controller.port, debug=False, use_reloader=False)

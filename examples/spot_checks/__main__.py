"""
Run one member of the spot-check rota against a DEAD service.

Start DEAD with a secret the members share and the same epoch length:

    DEAD_EPOCH_SECRET=<hex> DEAD_EPOCH_LENGTH_S=30 python -m dead.service

then each member, with a static lane

    python -m examples.spot_checks --member 0 --members 2 --sites 40 --teams 3
    python -m examples.spot_checks --member 1 --members 2 --sites 40 --teams 3

or leasing one of --lanes:

    python -m examples.spot_checks --lease --lanes 4 --sites 40 --teams 3

Each assignment prints as a JSON line {"t", "member", "team", "site"}; health
prints as a last line on exit, and --health-port serves it while running
(200 healthy, 503 otherwise). SIGUSR1 asks for a restore redraw (send it
after resuming from a snapshot).

--keys takes epoch keys and entropy from another DEAD, a replica sharing the
secret, while leases still come from --dead, the scope's lease authority.
--fork-after copies the running process, lease token and counter included,
as restoring two VMs from one snapshot would (the compose demo uses it).
Bearer tokens come from DEAD_TOKEN.
"""

import argparse
import json
import os
import signal
import socketserver
import sys
import threading
import time
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer

from dead import DeadClient, DeadEntropyProvider, Health

from .rota import build_member, start, stop


def _sites(spec: str):
    if spec.isdigit():
        return [f"site-{i:03}" for i in range(int(spec))]
    with open(spec) as f:
        return [line.strip() for line in f if line.strip()]


def _report(member, name: str) -> dict:
    teams = {team.id: team.item for team in member.teams}
    return member.health.snapshot(extra=dict(member=name, lane=member.pool.lane_index, teams=teams))


class _Server(ThreadingHTTPServer):
    def server_bind(self):
        # without HTTPServer's getfqdn, which can be slow and crashes a forked child on macOS
        socketserver.TCPServer.server_bind(self)
        self.server_name, self.server_port = self.server_address[:2]


def _serve_health(port: int, member, label: dict) -> ThreadingHTTPServer:
    class Handler(BaseHTTPRequestHandler):
        def do_GET(self):
            if self.path != "/health":
                self.send_error(404)
                return
            body = _report(member, label["name"])
            data = json.dumps(body).encode()
            self.send_response(200 if body["status"] == "healthy" else 503)
            self.send_header("Content-Type", "application/json")
            self.send_header("Content-Length", str(len(data)))
            self.end_headers()
            self.wfile.write(data)

        def log_message(self, format, *args):
            pass

    server = _Server(("0.0.0.0", port), Handler)
    threading.Thread(target=server.serve_forever, daemon=True).start()
    return server


def _fork(member, provider, args, label: dict, server):
    """Copy this process; both copies carry on with the same lease, teams and sites."""
    # nothing may hold a lock while the process is copied
    if server is not None:
        server.shutdown()
        server.server_close()
    member.scheduler.stop()
    pid = os.fork()
    port = args.health_port
    if pid == 0:
        label["name"] += "-clone"
        port = args.fork_health_port
        if sys.platform == "darwin":
            # the macOS system proxy lookup crashes in a forked child
            os.environ["no_proxy"] = "*"
        # pooled sockets would be shared with the parent
        provider.client = DeadClient(args.keys or args.dead)
        if member.lease is not None:
            member.lease.transport = DeadClient(args.dead)
    else:
        print(json.dumps(dict(t=round(time.time(), 3), member=label["name"], forked=pid)), flush=True)
    member.scheduler.start()
    return _serve_health(port, member, label) if port else None


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m examples.spot_checks", description="one member of a spot-check rota")
    p.add_argument("--dead", default="http://127.0.0.1:8000", help="DEAD service URL")
    p.add_argument("--keys", help="DEAD replica for keys and entropy (default --dead); leases come from --dead")
    lane = p.add_mutually_exclusive_group(required=True)
    lane.add_argument("--member", type=int, help="this member's static lane, 0..members-1")
    lane.add_argument("--lease", action="store_true", help="lease a lane from DEAD instead")
    p.add_argument("--members", type=int, help="lane count with static lanes")
    p.add_argument("--lanes", type=int, help="lane count when leasing (the most members at once)")
    p.add_argument("--sites", default="40", help="a count, or a file with one site per line")
    p.add_argument("--teams", type=int, default=3, help="inspection teams on this member")
    p.add_argument("--interval", type=float, default=30.0, help="seconds between a team's visits, before jitter")
    p.add_argument("--jitter", type=float, default=0.25, help="extra random delay, as a fraction of the interval")
    p.add_argument("--epoch-length", type=float, default=30.0, help="must match DEAD_EPOCH_LENGTH_S")
    p.add_argument("--skew", type=float, default=0.5, help="largest clock difference between members, seconds")
    p.add_argument("--name", help="member name in the output (default member-<lane> or member-<pid>)")
    p.add_argument("--for", dest="duration", type=float, help="stop after this many seconds")
    p.add_argument("--health-port", type=int, help="serve this member's health at :PORT/health")
    p.add_argument("--fork-after", type=float, help="copy this process after this many seconds (snapshot clone)")
    p.add_argument("--fork-health-port", type=int, help="the copy's --health-port")
    args = p.parse_args(argv)
    lanes = args.lanes if args.lease else args.members
    if lanes is None:
        p.error("--members is required with --member, --lanes with --lease")
    name = args.name or (f"member-{os.getpid()}" if args.lease else f"member-{args.member}")

    health = Health()
    provider = DeadEntropyProvider(client=DeadClient(args.keys or args.dead), health=health)
    member = build_member(
        name,
        provider,
        _sites(args.sites),
        args.teams,
        lanes,
        member_index=None if args.lease else args.member,
        transport=DeadClient(args.dead),
        interval_s=args.interval,
        jitter=args.jitter,
        epoch_length_s=args.epoch_length,
        max_skew_s=args.skew,
        health=health,
    )
    signal.signal(signal.SIGUSR1, lambda signum, frame: member.scheduler.request_restore("hook"))
    try:
        start(member)
    except Exception as e:
        print(json.dumps(dict(error=f"not starting: {e}")), flush=True)
        return 1
    label = dict(name=name)
    server = _serve_health(args.health_port, member, label) if args.health_port else None
    fork_at = None if args.fork_after is None else time.time() + args.fork_after
    try:
        deadline = None if args.duration is None else time.time() + args.duration
        while deadline is None or time.time() < deadline:
            time.sleep(0.2)
            if fork_at is not None and time.time() >= fork_at:
                fork_at = None
                server = _fork(member, provider, args, label, server)
    except KeyboardInterrupt:
        pass
    snapshot = _report(member, label["name"])  # before leaving, which withdraws every team
    stop(member)
    print(json.dumps(dict(health=snapshot)), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

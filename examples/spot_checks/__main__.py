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
prints as a last line on exit. SIGUSR1 asks for a restore redraw (send it
after resuming from a snapshot).
"""

import argparse
import json
import os
import signal
import sys
import time

from dead import DeadEntropyProvider, Health

from .rota import build_member, start, stop


def _sites(spec: str):
    if spec.isdigit():
        return [f"site-{i:03}" for i in range(int(spec))]
    with open(spec) as f:
        return [line.strip() for line in f if line.strip()]


def main(argv=None) -> int:
    p = argparse.ArgumentParser(prog="python -m examples.spot_checks", description="one member of a spot-check rota")
    p.add_argument("--dead", default="http://127.0.0.1:8000", help="DEAD service URL")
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
    args = p.parse_args(argv)
    lanes = args.lanes if args.lease else args.members
    if lanes is None:
        p.error("--members is required with --member, --lanes with --lease")
    name = args.name or (f"member-{os.getpid()}" if args.lease else f"member-{args.member}")

    health = Health()
    provider = DeadEntropyProvider(args.dead, health=health)
    member = build_member(
        name,
        provider,
        _sites(args.sites),
        args.teams,
        lanes,
        member_index=None if args.lease else args.member,
        transport=provider.client,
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
    try:
        deadline = None if args.duration is None else time.time() + args.duration
        while deadline is None or time.time() < deadline:
            time.sleep(0.2)
    except KeyboardInterrupt:
        pass
    snapshot = health.snapshot()  # before leaving, which withdraws every team
    stop(member)
    print(json.dumps(dict(health=snapshot)), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())

"""
dead command line.

  dead check-config   whether lane parameters are safe for a pool
  dead sim            run a fleet on simulated time and report collisions, withdrawals and signal latency
  dead token          a new bearer token for a scope, and its line for DEAD_TOKENS_FILE
"""

import argparse
import json
import logging
import sys
from typing import List, Optional

from dead.coord.params import CoordinationParams


def check_config(args: argparse.Namespace) -> int:
    params = CoordinationParams(
        lane_count=args.lanes,
        epoch_length_s=args.epoch_length,
        quarantine_s=args.quarantine,
        window_epochs=args.window,
        swaps_per_epoch=args.swaps,
        max_gap_s=args.max_gap,
    )
    try:
        p = params.resolve(args.items)
    except ValueError as e:
        print(f"invalid: {e}")
        return 1
    assert p.swaps_per_epoch is not None
    floor = CoordinationParams.mixing_floor(args.items)
    print("ok")
    print(f"items            {args.items}, {args.items // p.lane_count}+ per lane over {p.lane_count} lanes")
    print(f"epoch_length_s   {p.epoch_length_s:g}")
    print(f"quarantine_s     {p.quarantine_s:g} ({p.quarantine_s / p.epoch_length_s:.2f} epochs)")
    print(f"window_epochs    {p.window_epochs}")
    total = p.swaps_per_epoch * p.window_epochs
    print(f"swaps_per_epoch  {p.swaps_per_epoch:.3f} (window total {total:.1f}, mixing floor {floor:.1f})")
    return 0


def _event_arg(spec: str, parts: int) -> List[str]:
    fields = spec.split(":")
    if len(fields) != parts:
        raise argparse.ArgumentTypeError(f"expected {parts} fields separated by ':', got {spec!r}")
    return fields


def simulate(args: argparse.Namespace) -> int:
    from dead.sim import FleetSim, SimConfig

    config = SimConfig(interval_s=args.interval_s, jitter=args.jitter, max_skew_s=args.skew_s)
    params = CoordinationParams(lane_count=args.lanes, epoch_length_s=1.0, quarantine_s=config.quarantine)
    try:
        params.resolve(args.items)
        if not args.leased and args.members > args.lanes:
            raise ValueError(f"{args.members} members on static lanes need at least {args.members} lanes")
    except ValueError as e:
        print(f"invalid: {e}")
        return 1

    sim = FleetSim(
        args.items,
        args.lanes,
        holders=args.holders,
        seed=args.seed,
        withdraw=not args.no_withdraw,
        dead_placement=args.placement,
        restore_signal=args.restore_signal,
        config=config,
    )
    names = [f"m{i}" for i in range(args.members)]
    for i, name in enumerate(names):
        sim.join(name, lane_index=None if args.leased else i)

    def member(name):
        if name not in sim.members:
            raise SystemExit(f"invalid: no member {name!r} (members are {', '.join(sim.members)})")
        return sim.members[name]

    events = []
    for name, start, end in (_event_arg(s, 3) for s in args.outage):
        events.append((float(start), lambda n=name: member(n).set_reachable(False)))
        events.append((float(end), lambda n=name: member(n).set_reachable(True)))
    for name, t in (_event_arg(s, 2) for s in args.crash):
        events.append((float(t), lambda n=name: (member(n), sim.crash(n))))
    for name, t in (_event_arg(s, 2) for s in args.leave):
        events.append((float(t), lambda n=name: (member(n), sim.leave(n))))
    for name, t in (_event_arg(s, 2) for s in args.clone):
        events.append((float(t), lambda n=name: (member(n), sim.clone(n, n + "c"))))
    for i, t in enumerate(args.join):
        # joiners lease a lane (a static joiner would need a free lane index)
        events.append((float(t), lambda n=f"j{i}": sim.join(n)))

    if not args.verbose:
        # every simulated failure logs at WARNING or CRITICAL; the report already counts them
        logging.disable(logging.CRITICAL)
    try:
        sim.run(args.until, events=events)
    finally:
        logging.disable(logging.NOTSET)
    print(json.dumps(sim.report(), indent=1))
    return 0


def token(args: argparse.Namespace) -> int:
    from dead.service.auth import new_token

    if not args.scope or "#" in args.scope or any(c.isspace() for c in args.scope):
        print("invalid: a scope is one word, or * for every scope")
        return 1
    secret, digest = new_token()
    print(f"token  {secret}")
    print(f"line   {args.scope} {digest}")
    return 0


def main(argv: Optional[List[str]] = None) -> int:
    parser = argparse.ArgumentParser(prog="dead")
    sub = parser.add_subparsers(dest="command", required=True)
    check = sub.add_parser("check-config", help="check lane parameters against a pool size")
    check.add_argument("--items", type=int, required=True, help="pool size")
    check.add_argument("--lanes", type=int, required=True, help="lane count")
    check.add_argument("--epoch-length", type=float, required=True, help="epoch length, seconds")
    check.add_argument("--quarantine", type=float, required=True, help="quarantine, seconds")
    check.add_argument("--window", type=int, default=120, help="window, epochs (default 120)")
    check.add_argument("--swaps", type=float, default=None, help="swaps per epoch (default: mixing floor / window)")
    check.add_argument("--max-gap", type=float, default=None, help="longest gap between draws of a holder, seconds")
    sim = sub.add_parser("sim", help="run a fleet on simulated time; times are in draw intervals")
    sim.add_argument("--items", type=int, required=True, help="pool size")
    sim.add_argument("--lanes", type=int, required=True, help="lane count")
    sim.add_argument("--members", type=int, required=True, help="members at the start, named m0, m1, ...")
    sim.add_argument("--holders", type=int, default=1, help="holders per member (default 1)")
    sim.add_argument("--leased", action="store_true", help="members lease lanes instead of taking lane i")
    sim.add_argument("--until", type=float, default=100.0, help="intervals to run (default 100)")
    sim.add_argument("--seed", type=int, default=0)
    sim.add_argument("--interval-s", type=float, default=30.0, help="seconds per draw interval (default 30)")
    sim.add_argument("--jitter", type=float, default=0.25, help="firing jitter, fraction of the interval")
    sim.add_argument("--skew-s", type=float, default=0.5, help="largest clock skew between members, seconds")
    sim.add_argument("--placement", choices=["external", "sidecar"], default="external", help="where DEAD runs")
    sim.add_argument("--restore-signal", choices=["none", "clock_jump", "hook", "lease"], default="none")
    sim.add_argument("--no-withdraw", action="store_true", help="keep items that can't be shown safe (to compare)")
    sim.add_argument("--outage", action="append", default=[], metavar="MEMBER:START:END")
    sim.add_argument("--crash", action="append", default=[], metavar="MEMBER:T")
    sim.add_argument("--leave", action="append", default=[], metavar="MEMBER:T")
    sim.add_argument("--clone", action="append", default=[], metavar="MEMBER:T", help="the copy is named MEMBERc")
    sim.add_argument("--join", action="append", default=[], metavar="T", help="a new member leases a lane at T")
    sim.add_argument("--verbose", action="store_true", help="show the library's log lines while it runs")
    tok = sub.add_parser("token", help="a new bearer token for a scope (* for every scope and /metrics)")
    tok.add_argument("scope")
    args = parser.parse_args(argv)
    if args.command == "check-config":
        return check_config(args)
    if args.command == "token":
        return token(args)
    if args.command == "sim":
        try:
            return simulate(args)
        except argparse.ArgumentTypeError as e:
            print(f"invalid: {e}")
            return 1
    return 2


if __name__ == "__main__":
    sys.exit(main())

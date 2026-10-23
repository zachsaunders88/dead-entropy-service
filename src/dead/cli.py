"""dead command line. `dead check-config` says whether lane parameters are safe for a pool."""

import argparse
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
    args = parser.parse_args(argv)
    if args.command == "check-config":
        return check_config(args)
    return 2


if __name__ == "__main__":
    sys.exit(main())

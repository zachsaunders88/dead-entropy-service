"""
The spot-check rota example: it uses only the public dead API, members never send two
teams to one site in-process on a simulated clock, and two real member processes against
a live DEAD don't either.
"""

import ast
import io
import json
import os
import subprocess
import sys
from collections import Counter, defaultdict
from pathlib import Path

from helpers import SECRET

from dead import DeadEntropyProvider, LocalDead
from dead.service.emn import EntropyMixingNetwork
from dead.service.epochs import EpochKeyService, HMACKeySchedule
from dead.service.leases import LaneLeaseTable
from examples.spot_checks.rota import build_member

EXAMPLE = Path(__file__).resolve().parents[2] / "examples" / "spot_checks"
SITES = [f"site-{i:03}" for i in range(30)]


def test_example_imports_only_the_public_api():
    for path in EXAMPLE.glob("*.py"):
        for node in ast.walk(ast.parse(path.read_text())):
            if isinstance(node, ast.Import):
                names = [a.name for a in node.names]
            elif isinstance(node, ast.ImportFrom) and node.level == 0:
                names = [node.module or ""]
            else:
                continue
            for name in names:
                top = name.split(".")[0]
                assert name == "dead" or (top != "dead" and top in sys.stdlib_module_names), (path.name, name)


def _members(clock, leased):
    keys = EpochKeyService(HMACKeySchedule(SECRET), epoch_length_s=30.0)
    dead = LocalDead(LaneLeaseTable(ttl_s=90, stale_s=10), clock, keys=keys, emn=EntropyMixingNetwork())
    out = io.StringIO()
    members = [
        build_member(
            f"m{i}",
            DeadEntropyProvider(client=dead),
            SITES,
            teams=3,
            lanes=4 if leased else 3,
            member_index=None if leased else i,
            transport=dead,
            out=out,
            clock=clock,
        )
        for i in range(3)
    ]
    return members, out


def _run_in_process(leased, tweak=None):
    now = [3_000_000.0]
    members, out = _members(lambda: now[0], leased)
    if tweak:
        tweak(members)
    worst = 0
    while now[0] < 3_000_000.0 + 20 * 60:
        for m in members:
            t = now[0]
            m.scheduler.poll_once(t, fire=lambda team, m=m, t=t: m.scheduler.fire_at(team, t))
        held = Counter(team.item for m in members for team in m.teams if team.item)
        worst = max(worst, max(held.values(), default=0))
        now[0] += 0.5
    return worst, members, [json.loads(line) for line in out.getvalue().splitlines()]


def test_static_members_never_send_two_teams_to_one_site():
    worst, members, lines = _run_in_process(leased=False)
    assert worst == 1
    assert {line["team"] for line in lines} == {t.id for m in members for t in m.teams}
    assert len(lines) > 9 * 30  # every team moved about every 30 to 37.5 s for 20 minutes
    assert all(m.health.status == "healthy" for m in members)


def test_control_two_members_on_one_lane_do_collide():
    def share_lane(members):
        members[1].pool.lane_index = 0

    assert _run_in_process(leased=False, tweak=share_lane)[0] > 1


def test_leased_members_never_send_two_teams_to_one_site():
    worst, members, _ = _run_in_process(leased=True)
    assert worst == 1
    lanes = [m.lease.lane for m in members]
    assert None not in lanes and len(set(lanes)) == 3


def _occupancy(lines, end):
    """(site, team, from, to) for every stay, from the printed rota."""
    by_team = defaultdict(list)
    for line in lines:
        by_team[line["team"]].append((line["t"], line["site"]))
    stays = []
    for team, moves in by_team.items():
        moves.sort()
        for (t, site), (t_next, _) in zip(moves, moves[1:] + [(end, None)], strict=True):
            if site is not None:
                stays.append((site, team, t, t_next))
    return stays


def test_two_member_processes_against_a_live_dead(live_dead_keys):
    args = ["--dead", live_dead_keys, "--members", "2", "--sites", "12", "--teams", "2"]
    args += ["--interval", "1", "--epoch-length", "2", "--for", "6"]
    env = dict(os.environ, PYTHONPATH=os.getcwd())
    procs = [
        subprocess.Popen(
            [sys.executable, "-m", "examples.spot_checks", "--member", str(i), *args],
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            text=True,
        )
        for i in range(2)
    ]
    outputs = [p.communicate(timeout=30)[0] for p in procs]
    assert all(p.returncode == 0 for p in procs)
    lines = [json.loads(line) for out in outputs for line in out.splitlines()]
    healths = [line["health"] for line in lines if "health" in line]
    rota = [line for line in lines if "team" in line]
    assert [h["status"] for h in healths] == ["healthy", "healthy"]
    assert len({line["team"] for line in rota}) == 4 and len(rota) > 4 * 4  # every team kept moving

    stays = _occupancy(rota, end=max(line["t"] for line in rota))
    for i, (site, team, start, end) in enumerate(stays):
        for other_site, other_team, other_start, other_end in stays[i + 1 :]:
            overlap = site == other_site and team != other_team and start < other_end and other_start < end
            assert not overlap, (site, team, start, end, other_team, other_start, other_end)

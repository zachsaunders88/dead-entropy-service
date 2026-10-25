"""
Watches the demo fleet (compose.yaml) and checks that each fault shows its
fail-loud signal: the fork is caught and both copies move to new lanes, the
member with another secret is refused a lane, and a dead reseeder turns DEAD
and its members degraded. Prints every health change, then exits 0 once
every check has passed, or 1 if two teams ever hold one site or time runs
out. Stdlib only.
"""

import json
import os
import re
import sys
import time
import urllib.error
import urllib.request
from collections import defaultdict

DEAD = "http://dead:8000"
MEMBERS = {
    "m0": "http://m0:9000",
    "m1": "http://m1:9000",
    "m2": "http://m2:9000",
    "m2-clone": "http://m2:9001",
    "rogue": "http://rogue:9000",
}
TIMEOUT_S = 120
SAMPLE = re.compile(r"^(\w+)\{(.*)\} (\S+)$")


def get(url, token=None):
    """(status, body), or (None, None) if nothing answers."""
    headers = {"Authorization": f"Bearer {token}"} if token else {}
    try:
        with urllib.request.urlopen(urllib.request.Request(url, headers=headers), timeout=1) as r:
            return r.status, r.read().decode()
    except urllib.error.HTTPError as e:
        return e.code, e.read().decode()
    except OSError:
        return None, None


def metrics(text):
    """{(name, label value, ...): value} for the labelled samples."""
    out = {}
    for line in (text or "").splitlines():
        m = SAMPLE.match(line)
        if m:
            labels = tuple(v for _, v in sorted(re.findall(r'(\w+)="([^"]*)"', m.group(2))))
            out[(m.group(1), *labels)] = float(m.group(3))
    return out


def poll():
    state = {}
    for name, url in MEMBERS.items():
        code, body = get(url + "/health")
        state[name] = json.loads(body) if code else None
    code, body = get(DEAD + "/health")
    state["dead"] = dict(json.loads(body), code=code) if code else None
    state["metrics"] = metrics(get(DEAD + "/metrics", os.environ.get("DEAD_TOKEN"))[1])
    return state


def fleet_up(s):
    hs = [s[m] for m in ("m0", "m1", "m2")]
    if all(h and h["status"] == "healthy" and h["lane"] is not None for h in hs) and len({h["lane"] for h in hs}) == 3:
        return "m0, m1, m2 healthy on lanes " + ", ".join(str(h["lane"]) for h in hs)


def fork_caught(s):
    a, b = s["m2"], s["m2-clone"]
    if a and b and a["withdrawals"] and b["withdrawals"]:
        return f"m2 and its copy withdrew their teams ({a['withdrawals']} and {b['withdrawals']})"


def fork_resolved(s):
    a, b = s["m2"], s["m2-clone"]
    if not (a and b and a["withdrawals"] and b["withdrawals"]):
        return None
    if a["status"] == b["status"] == "healthy" and None not in (a["lane"], b["lane"]) and a["lane"] != b["lane"]:
        return f"both healthy again, m2 on lane {a['lane']} and the copy on lane {b['lane']}"


def rogue_refused(s):
    r = s["rogue"]
    error = (r or {}).get("last_error", {}).get("lease", "")
    if r and r["status"] != "healthy" and r["lane"] is None and "differs from" in error:
        return f"rogue {r['status']} with no lane: {error[:70]}..."


def reseeder_down(s):
    d, m = s["dead"], s["m0"]
    if d and d["code"] == 503 and "reseeder_dead" in d["reasons"] and m and "dead_reseed" in m["failing_since"]:
        return f"DEAD answers 503 {d['reasons']}, m0 {m['status']} on dead_reseed"


def counted(s):
    m = s["metrics"]
    forked = m.get(("dead_lease_conflicts_total", "forked", "spot-checks"), 0)
    mismatch = m.get(("dead_lease_conflicts_total", "mismatch", "spot-checks"), 0)
    degraded = m.get(("dead_health_transitions_total", "degraded"), 0)
    if forked and mismatch and degraded:
        return f"DEAD /metrics: {forked:g} forked and {mismatch:g} mismatch conflicts, {degraded:g} turn to degraded"


CHECKS = [fleet_up, fork_caught, fork_resolved, rogue_refused, reseeder_down, counted]


def shared_sites(s):
    """Sites held by two teams. One team id in both fork copies is the clone itself, reported apart."""
    holders = defaultdict(set)
    for name in MEMBERS:
        for team, site in ((s[name] or {}).get("teams") or {}).items():
            if site:
                holders[site].add(team)
    clash = {site: teams for site, teams in holders.items() if len(teams) > 1}
    copies = s["m2"] and s["m2-clone"] and set(s["m2"]["teams"].items()) & set(s["m2-clone"]["teams"].items())
    return clash, len(copies or ())


def main():
    start = time.time()
    seen, passed, copied = {}, {}, 0.0
    while time.time() - start < TIMEOUT_S:
        s = poll()
        t = time.time() - start
        for name, h in [*((n, s[n]) for n in MEMBERS), ("dead", s["dead"])]:
            if h is None:
                continue
            if name == "dead":
                view = f"{h['status']:9}  {', '.join(h['reasons']) or '-'}"
            else:
                view = f"{h['status']:9}  lane {h['lane']}  withdrawals {h['withdrawals']}"
            if seen.get(name) != view:
                seen[name] = view
                print(f"{t:6.1f}s  {name:9} {view}", flush=True)
        clash, copies = shared_sites(s)
        if clash:
            print(f"{t:6.1f}s  FAIL two teams at one site: {clash}", flush=True)
            return 1
        if copies:
            copied += 0.5
        for check in CHECKS:
            if check.__name__ not in passed and (detail := check(s)):
                passed[check.__name__] = detail
                print(f"{t:6.1f}s  [ok] {check.__name__}: {detail}", flush=True)
        if len(passed) == len(CHECKS):
            print(f"all {len(CHECKS)} checks passed; the fork copies shared sites for about {copied:.1f} s", flush=True)
            return 0
        time.sleep(0.5)
    missing = [c.__name__ for c in CHECKS if c.__name__ not in passed]
    print(f"timed out after {TIMEOUT_S} s; not seen: {', '.join(missing)}", flush=True)
    return 1


if __name__ == "__main__":
    sys.exit(main())

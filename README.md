<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/banner-light.png">
    <img src="docs/assets/banner-dark.png" alt="DEAD" width="380">
  </picture>
</p>

<p align="center"><b>Dedicated Entropy Assurance Daemon:</b> coordinated, unpredictable randomness for replicated systems.</p>

DEAD lets the replicas of a service make random choices from a shared pool without choosing the same thing at the same time, without becoming predictable to an outsider, and without degrading silently when the randomness behind those choices fails. A replica (a *member*) draws *items* from the pool for its *holders*: virtual IP addresses for hosts in a moving target defence, sites for inspection teams, ports for listeners, or units of work for workers.

The problem DEAD addresses is architectural, not cryptographic. Replicas that each draw from a strong generator still collide when they share a pool, still fire on a schedule an observer can learn, and still fall back to a weak generator without anyone noticing. The ESORICS paper shows these failures in OpenFlow Random Host Mutation (OF-RHM) with a cryptographically secure generator on every replica (see [Background](#background)). DEAD partitions the pool into drifting lanes derived from shared epoch keys, so each member draws only inside its own lane and takes its timing from DEAD. A member that can no longer show an item to be safe withdraws the holder from it.

> **Status.** Pre-release (`0.1.0.dev0`). This repository is DEAD v2.0, the version prepared for the journal extension of the ESORICS 2026 paper (see [Background](#background)). The API may still change.

## What it guarantees, and under which assumptions

Members of one scope never hold the same item at the same time, and a failure in coordination is reported rather than absorbed. Both hold only under the following assumptions, which the library checks where it can:

- Every member of a scope draws epoch keys from the same secret and uses the same pool and lane parameters. The lease authority compares the members' coordination fingerprints, and members on static lanes can pin the secret id (`pool.key_source()`), so a member that differs is caught.
- The quarantine covers the longest gap between two draws of a holder plus twice the clock skew between members. `CoordinationParams` refuses a quarantine below the gap it is given, and `quarantine_s()` computes the smallest safe value for a schedule.
- The drift window mixes the pool (`W·S ≥ n ln n`); the default number of swaps per epoch is the smallest value that does.
- A scope has one lease authority, so leased lanes are handed out by a single DEAD instance.

DEAD does not protect a deployment whose epoch secret leaks, since anyone holding it can compute every lane. The service has no authentication yet, so for now it belongs on a trusted network.

## Install

Python 3.11 or later.

```sh
pip install -e ".[service,client]"   # the service and the HTTP client
pip install -e ".[dev]"              # everything, plus the test and lint tools
```

## Run the service

```sh
DEAD_EPOCH_SECRET=<hex, 16 bytes or more> DEAD_EPOCH_LENGTH_S=30 dead-service --port 8000
```

Instances that share `DEAD_EPOCH_SECRET` serve the same epoch keys; without it, each instance draws its own secret, which suits a single instance only. `python -m dead.service.epochs --secret-id <hex>` prints the secret's id, which members can pin to detect a DEAD started with a different secret. Lease timing comes from `DEAD_LEASE_TTL_S` (default 90) and `DEAD_LEASE_STALE_S` (default 10).

The service answers on `/health`, `/status`, `/entropy`, `/entropy_int`, `/epoch_key`, `/epoch_keys` and `/lane_lease` (with `/renew` and `/release`).

## Use it in a member

```python
from dead import (
    CoordinatedPool,
    CoordinationParams,
    DeadEntropyProvider,
    Health,
    Holder,
    JitteredScheduler,
    quarantine_s,
)

health = Health()
provider = DeadEntropyProvider("http://127.0.0.1:8000", health=health)

# member 0 of 3, drawing from 60 work units; every member uses the same pool and params
pool = CoordinatedPool([f"unit-{i:03}" for i in range(60)], provider=provider, member_id="0", scope="audit")
pool.configure(CoordinationParams(lane_count=3, epoch_length_s=30, quarantine_s=quarantine_s(30, 7.5, 0.5)))

workers = [Holder(f"worker-{j}", interval_s=30) for j in range(4)]
for w in workers:
    pool.place(w)

scheduler = JitteredScheduler(pool, workers, health=health, jitter_s=7.5)
scheduler.start()  # each worker moves to a new unit every 30 to 37.5 s
```

For a fleet whose membership changes, configure the pool with `leased=True` and pass a `LaneLease` to the scheduler: the member then leases its lane from DEAD, and a snapshot clone is detected at a lease renewal, usually the second after the clone was made. `health.snapshot()` is the record to serve at the member's own `/health`, and a `draw` callback on the scheduler acts on each new item.

## Check a configuration before deploying it

`dead check-config` says whether lane parameters are safe for a pool, and why not when they are not:

```sh
dead check-config --items 60 --lanes 3 --epoch-length 30 --quarantine 41 --max-gap 40
```

`dead sim` runs the same code on simulated time and reports the fraction of time any item was held twice and how long holders went without an item. For each member it adds withdrawals, lease losses, the time to its first item and how quickly its health showed a fault. Times are in draw intervals:

```sh
dead sim --items 30 --lanes 5 --members 5 --holders 2 --until 80 --outage m0:40:60
dead sim --items 64 --lanes 8 --members 4 --leased --clone m3:30 --crash m1:40 --join 45
```

The same simulator is available as `dead.sim.FleetSim`, configured by `SimConfig`.

## Examples

- [`examples/spot_checks`](examples/spot_checks): a spot-check rota in which inspection teams visit sites at times the sites cannot predict, written against the public API alone. `python -m examples.spot_checks --help` describes how to run members against a DEAD service.
- [`examples/ofrhm`](examples/ofrhm): the OF-RHM controller from the research, in which hosts hold virtual IP addresses. It keeps the original names through thin adapters (`VIPPool`, `HostRecord`).

## Layout

| Path | Contents |
|---|---|
| `src/dead/coord` | Pool, lane partition, coordination parameters, scheduler |
| `src/dead/client` | Entropy providers, `DeadClient` and `LocalDead`, lane leases, health |
| `src/dead/service` | The DEAD service: entropy mixing, reseeding, epoch keys, lease table |
| `src/dead/sim.py` | Fleet simulator |
| `tests/test_golden.py` | Pins the behaviour of v2.0 as imported; a refactor must leave it unchanged |
| `docs/` | Component map |

## Development

```sh
pip install -e ".[dev]"
ruff check . && ruff format --check . && mypy && pytest
```

CI runs the same checks on Python 3.11 to 3.14.

## Background

DEAD originates in a Master's thesis at the University of Auckland, which identified five entropy governance failure modes (S1 to S5) in the OF-RHM moving target defence architecture and built DEAD to remedy them. The companion paper is:

Z. Saunders, A. Mahanti, Y. Y. Liu, and P. Thulasiraman. "Strong Entropy, Weak Guarantees: Governance Failures in Distributed Moving Target Defence." In *Computer Security – ESORICS 2026*, LNCS vol. 16970, pp. 670–689. Springer, 2026. [doi:10.1007/978-3-032-38702-8_33](https://doi.org/10.1007/978-3-032-38702-8_33)

Results reported in the paper are reproduced from the research code, not from this repository.

## Licence

Apache License 2.0; see [LICENSE](LICENSE).

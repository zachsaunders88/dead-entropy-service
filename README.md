<p align="center">
  <picture>
    <source media="(prefers-color-scheme: dark)" srcset="docs/assets/banner-light.png">
    <img src="docs/assets/banner-dark.png" alt="DEAD" width="380">
  </picture>
</p>

<p align="center"><a href="https://doi.org/10.5281/zenodo.24862223"><img src="https://zenodo.org/badge/DOI/10.5281/zenodo.24862223.svg" alt="DOI"></a></p>

<p align="center"><b>Dedicated Entropy Assurance Daemon:</b> coordinated, unpredictable randomness for replicated systems.</p>

DEAD lets the replicas of a service make random choices from a shared pool without choosing the same thing at the same time, without becoming predictable to an outsider, and without degrading silently when the randomness behind those choices fails. A replica (a *member*) draws *items* from the pool for its *holders*: virtual IP addresses for hosts in a moving target defence, sites for inspection teams, ports for listeners, or units of work for workers.

The problem DEAD addresses is architectural, not cryptographic. Replicas that each draw from a strong generator still collide when they share a pool, still fire on a schedule an observer can learn, and still fall back to a weak generator without anyone noticing. The ESORICS paper shows these failures in OpenFlow Random Host Mutation (OF-RHM) with a cryptographically secure generator on every replica (see [Background](#background)). DEAD partitions the pool into drifting lanes derived from shared epoch keys, so each member draws only inside its own lane and takes its timing from DEAD. A member that can no longer show an item to be safe withdraws the holder from it.

> **Status.** Version `0.1.1`, which implements DEAD v2.0, the version prepared for the journal extension of the ESORICS 2026 paper (see [Background](#background)). The API may still change while the version stays below 1.0. Changes are listed in [CHANGELOG.md](CHANGELOG.md).

## What it guarantees, and under which assumptions

Members of one scope never hold the same item at the same time, and a failure in coordination is reported rather than absorbed. Both hold only under the following assumptions, which the library checks where it can:

- Every member of a scope draws epoch keys from the same secret and uses the same pool and lane parameters. Under leased lanes the lease authority compares the members' coordination fingerprints, so a member that differs is refused a lane. Members on static lanes can pin the secret id (`CoordinationParams(secret_id=...)`), but nothing compares their pools or parameters.
- The quarantine covers the longest gap between two draws of a holder plus twice the skew, the largest offset of any member's clock from true time. `CoordinationParams` refuses a quarantine below the gap it is given, `JitteredScheduler` refuses one that does not cover its own schedule, and `quarantine_s()` computes the smallest safe value.
- The drift window mixes the pool (`W·S ≥ n ln n`); the default number of swaps per epoch is the smallest value that does.
- A scope has one lease authority, so leased lanes are handed out by a single DEAD instance.
- `CoordinationParams.max_skew_s` is at least the real skew. Withdrawal comes forward by twice it, so an item's old owner gives it up before its new owner can take it. The default of 0 suits members that share one clock. Nothing measures the skew (see the [threat model](docs/threat-model.md)).

DEAD does not protect a deployment whose epoch secret leaks, since anyone holding it can compute every lane. For the same reason, once `DEAD_TOKENS_FILE` is set, the service serves a scope's keys and leases only to a bearer token issued for that scope; without the file, authentication is off and `/health` carries the warning `auth_off`. The [threat model](docs/threat-model.md) lists every assumption, says which ones the library checks, and covers what DEAD does not protect against.

## Documentation

- [Concepts](docs/concepts.md): scopes, epochs and lanes, and how each part keeps members from colliding.
- [Threat model](docs/threat-model.md): what DEAD protects against, under which assumptions, and what it leaves to the deployment.
- [Operations](docs/operations.md): configuration, tokens, TLS, endpoints, metrics and sizing a scope.
- [Architecture](docs/architecture.md): the modules, how they interact, and how they map to the research code.

## Install

Python 3.11 or newer.

```sh
pip install -e ".[service,client]"   # the service and the HTTP client
pip install -e ".[dev]"              # everything, plus the test and lint tools
```

## Run the service

```sh
DEAD_EPOCH_SECRET=<hex, 16 bytes or more> DEAD_EPOCH_LENGTH_S=30 dead-service --port 8000
```

Instances that share `DEAD_EPOCH_SECRET` serve the same epoch keys; without it, each instance draws its own secret, which suits a single instance only. `python -m dead.service.epochs --secret-id <hex>` prints the secret's id, which members can pin (`CoordinationParams(secret_id=...)`) to detect a DEAD started with a different secret. Lease timing comes from `DEAD_LEASE_TTL_S` (default 90) and `DEAD_LEASE_STALE_S` (default 10). A restarted service has lost its lease table while members may still hold their lanes, so for `DEAD_LEASE_TTL_S` seconds after starting it refuses new leases and returns each lane to the first member that renews it. Set `DEAD_LEASE_FRESH=1` only on a first start, when no member holds a lease yet.

The service answers on `/health`, `/status`, `/metrics`, `/entropy`, `/entropy_int`, `/epoch_key`, `/epoch_keys` and `/lane_lease` (with `/renew` and `/release`).

### Authentication and TLS

Each line of the tokens file names a scope and the SHA-256 hash of a token, so reading the file gives no token away, and `dead token <scope>` generates a token together with the line to add. Epoch keys and leases need a token for their scope, while any listed token may draw entropy; scope `*` covers every scope and `/metrics`. `/health` and `/status` remain open for probes. Members send the token in `DEAD_TOKEN` (or pass `DeadClient(url, token=...)`), and the member's health reports a refused token in the same way as an unreachable DEAD.

`dead-service --ssl-certfile cert.pem --ssl-keyfile key.pem` serves HTTPS. Adding `--ssl-ca-certs ca.pem` requires every client to present a certificate signed by that CA (mTLS), and members then pass `verify=` and `cert=` to `DeadClient`. TLS can equally be terminated at a reverse proxy in front of the service.

### Metrics

`/metrics` serves Prometheus metrics for reseeder liveness and reseed age, epoch-key and lease requests per scope, lease conflicts by reason (such as `forked` or `mismatch`), refused tokens, and changes in DEAD's own health. Scope labels come only from requests that passed authentication.

## Run it in a container

```sh
docker build -t dead-entropy-service .
docker run -p 8000:8000 -e DEAD_EPOCH_SECRET=<hex> dead-entropy-service
```

The image runs the service as a non-root user, and its health check reads `/health`, so a degraded DEAD (a stopped reseeder, for instance) marks the container unhealthy. CI builds the image for amd64 and arm64.

`demo/compose.yaml` runs DEAD with three members of the spot-check rota and injects faults on one timeline. At 15 s one member copies itself, lease included, as two VMs restored from one snapshot would; at 20 s a member starts with epoch keys from a DEAD that holds a different secret; and at about 45 s DEAD's reseeder stops. An observer prints each change in health and exits 0 once every fault has shown its signal: both copies of the cloned member withdraw their teams and move to separate lanes, the member with the other secret is refused a lane, and DEAD and its members report themselves degraded. The observer fails the run if two teams ever hold one site.

```sh
docker compose -f demo/compose.yaml up --build --abort-on-container-exit --exit-code-from observer
```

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
| `demo/` | Compose demo with fault injection, and its observer |
| `Dockerfile` | The service image (default target) and the demo image |
| `tests/test_golden.py` | Pins the behaviour of v2.0 as imported; a refactor must leave it unchanged |
| `docs/` | Concepts, threat model, operations, architecture |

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

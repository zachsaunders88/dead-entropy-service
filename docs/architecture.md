# Architecture

DEAD has two halves. The service (`src/dead/service`) serves entropy, clock-aligned epoch keys and lane leases. The member library (`src/dead/coord` and `src/dead/client`) runs inside each replica and turns those into collision-free draws, jittered timing and a fail-loud health record. The simulator and the command line sit beside them and reuse the member library unchanged.

```
                     DEAD service (FastAPI, dead.service.app)
 ┌─────────────────────────────────────────────────────────────────────────────┐
 │ reseeder ──reseed──▶ emn ──▶ /entropy, /entropy_int     (context-mixed draws) │
 │    │ alive, stale                                                             │
 │    └────────────▶ dead_health ──▶ /health, /metrics, and on every key and    │
 │                                   entropy response                           │
 │ epochs (HMAC key schedule) ──▶ /epoch_key, /epoch_keys  (+ secret_id)        │
 │ leases (LaneLeaseTable on a LeaseStore) ──▶ /lane_lease, /renew, /release    │
 │ auth (bearer tokens per scope) guards keys, leases, entropy and /metrics     │
 └─────────────────────────────────────────────────────────────────────────────┘
                                   ▲ HTTP (DeadClient) or in-process (LocalDead)
 ┌─────────────────────────────────┼───────────────────────────────────────────┐
 │ Member                                                                       │
 │  JitteredScheduler ──poll_once──▶ LaneLease.tick       (lease, fork check)   │
 │     │ per-holder deadlines,              │ set_lane, instance_tag             │
 │     │ restore triggers                   ▼                                    │
 │     ├──draw──▶ CoordinatedPool ──lane_of, recent_arrivals──▶                  │
 │     │          lane pick, quarantine,     DriftingLanePartition (KeyedStream) │
 │     │          safe_until, fingerprint                                        │
 │     ▼                                                                         │
 │  Health ◀── every failure, fail-over and withdrawal ──▶ the member's /health │
 └─────────────────────────────────────────────────────────────────────────────┘
```

## Service

| Module | Component | Role |
|---|---|---|
| `emn.py` | `EntropyMixingNetwork` | HKDF state machine. Each output mixes fresh bytes from the OS generator and an optional context into the output and the state, under a lock. |
| `reseeder.py` | `Reseeder` | Background thread that reseeds the EMN from `os.urandom` every 100 ms plus up to 20% jitter. It reports `alive` and `stale` (no reseed for five worst-case periods) and restarts once after a failure. |
| `epochs.py` | `HMACKeySchedule`, `HashChainKeySchedule`, `EpochKeyService`, `secret_id()` | Clock-aligned epoch keys per scope. Refuses keys for epochs that have not started (1 s allowance) and serves at most 1024 per request. Every response carries the secret id and the schedule. |
| `leases.py` | `LaneLeaseTable`, `LeaseStore`, `MemoryLeaseStore` | Lane leases per scope: acquire, renew and release, fork detection from a replayed counter, hold-back of lapsed lanes, fingerprint refusal and the restart grace period. State lives in a `LeaseStore`, in memory by default. |
| `auth.py` | `Tokens` | Bearer tokens per scope, read as hashes from `DEAD_TOKENS_FILE`. |
| `metrics.py` | `Metrics` | Prometheus metrics; reseeder values are read at scrape time. |
| `app.py` | `create_app()`, `serve_forever()` | Builds the service from the environment. Nothing runs at import; the reseeder starts and stops in the app's lifespan. |
| `__main__.py` | `dead-service` | Command line: address, port and TLS flags. |

## Member library

| Module | Component | Role |
|---|---|---|
| `coord/stream.py` | `KeyedStream` | HMAC-SHA256 counter stream with rejection sampling, identical on every platform. |
| `coord/partition.py` | `DriftingLanePartition` | The drifting-lane partition: the sorted pool dealt into lanes and moved by each window's transpositions; `recent_arrivals` finds items that entered a lane, for the quarantine. |
| `coord/params.py` | `CoordinationParams`, `quarantine_s`, `max_gap_s` | Lane parameters every member of a scope shares, their checks and the coordination fingerprint, plus the timing bounds the scheduler relies on. |
| `coord/pool.py` | `CoordinatedPool`, `Holder` | One member's view of the pool: draws inside its lane, quarantine, the reuse window, `safe_until`, withdrawal, the fingerprint and the pinned secret check. |
| `coord/scheduler.py` | `JitteredScheduler` | Per-holder deadlines drawn from DEAD, wakes, lease renewal, withdrawal before an item stops being safe, and restore detection and redraw. |
| `client/providers.py` | `DeadEntropyProvider`, `SecretsProvider`, `EntropyProvider`, `CoordinationSplit` | Where draws and jitter come from. The DEAD provider records DEAD's health from every response, tracks each scope's key source and epoch length, and falls over to the OS generator for jitter only, with the fail-over recorded. |
| `client/transport.py` | `DeadClient`, `LocalDead` | One method per endpoint, over HTTP or in process; `DeadUnavailable`, `DeadAuthError` and `LeaseConflict`. |
| `client/lease.py` | `LaneLease`, `LaneMember` | The member side of leases: acquire, renew at a third of the TTL, withdraw on `lost`, `forked` or an expiry it cannot prevent, and set the instance tag. |
| `client/health.py` | `Health` | The fail-loud record, by source, with `healthy`, `degraded` and `withdrawn`. |
| `sim.py` | `FleetSim`, `SimConfig` | Runs members built from the classes above on a simulated clock, with a shared `LaneLeaseTable` behind `LocalDead`, and reports collisions, withdrawals and signal latency. |
| `cli.py` | `dead` | `check-config`, `sim` and `token`. |

## How the parts interact

**Startup.** The member configures its pool with `CoordinationParams`, which checks the parameters against the pool size. `JitteredScheduler` then checks that the pool's quarantine covers its schedule (and checks again at `start()`) and connects the lease's fork callback to its restore trigger. Under leased lanes, the first `LaneLease.tick` sends the coordination fingerprint and receives a lane, a token and a `usable_from` time, and the pool takes the lane and an instance tag derived from the token. `scheduler.start()` draws each placed holder's deadline offset from DEAD, retrying for `startup_timeout_s` and refusing to start if DEAD stays unreachable, and then runs its loop in a thread.

**Each wake.** `poll_once` checks for a restore (a clock jump or a pending request) and redraws deadlines if it finds one. It renews the lease when a renewal is due, then draws for every holder whose deadline has passed: the pool fetches any epoch keys it lacks from `/epoch_keys`, computes its lane and the items in quarantine, filters out its other holders' items and the reuse window, and picks one with `/entropy_int`, using the holder id and instance tag as context. Last, it withdraws any holder whose item is within one poll gap of `safe_until`. On the wall clock the safety check also follows every blocking call to DEAD, and a wake starts no new draw after 1 s. The scheduler then sleeps until the next holder is due, or for a delay of 0.5 to 1.0 s drawn from DEAD if that comes first.

**Signal paths.** A stopped or stalled reseeder turns DEAD's `/health` to 503, and every entropy and key response carries `dead_health`, which the member records under `dead_reseed`. When DEAD is unreachable, draws and lease renewals fail and are recorded, jitter falls over to the OS generator with the fail-over recorded, holders are withdrawn before `safe_until`, and the lease is dropped one poll before it expires. A change in DEAD's secret or epoch length under a member, or keys from a secret other than the pinned one, raises `CoordinationSplit`: every holder is withdrawn, and the split stays until the member restarts. A member whose fingerprint differs from the scope's is refused a lane (`mismatch`), and a clone is caught when one copy renews with a counter DEAD has already seen (`forked` for one copy, `lost` for the other).

## Failure modes

The research behind DEAD names five failure modes of randomness in replicated systems, S1 to S5, and splits S4 into four sub-variants by the piece of cloned state at fault. The code refers to them by those labels.

| Mode | What addresses it | Where |
|---|---|---|
| S1, boot-time entropy starvation | The EMN is seeded from `os.urandom`, and every output takes fresh OS bytes. | `service/emn.py`, `service/reseeder.py` |
| S2, cross-replica correlation | Drifting lanes computed from shared inputs only, quarantine on entering a lane, a platform-stable keyed stream, fingerprint and secret checks against split fleets, and leases for changing membership. | `coord/partition.py`, `coord/stream.py`, `coord/params.py`, `coord/pool.py`, `service/epochs.py`, `service/leases.py`, `client/lease.py` |
| S3, schedule leakage | Per-holder deadlines and wake delays drawn from DEAD, with no shared poll unless `jitter_s=0` asks for one. | `coord/scheduler.py` |
| S4, clone and snapshot state reuse | Fork detection from a replayed lease counter puts clones in different lanes (S4d); the instance tag and per-purpose contexts separate clones' draws (S4a, S4b); restore triggers redraw deadlines (S4c). | `service/leases.py`, `client/lease.py`, `coord/scheduler.py`, `coord/pool.py` |
| S5, silent entropy degradation | Coordination fails closed, local jitter fails over with a record, restore redraws refuse to fall back, and DEAD and each member report their own health. | `client/health.py`, `client/providers.py`, `coord/scheduler.py`, `service/app.py`, `service/reseeder.py` |

## Origin

This repository started from DEAD v2.0 as it stood in the research code (tag `v2.0-import`), and `tests/test_golden.py` pins that behaviour, so a refactor that changes it fails. The generic library renamed the research code's classes, and the OF-RHM example (`examples/ofrhm`) keeps the original names as thin adapters.

| Research code | This repository |
|---|---|
| `controller/dead/*` | `dead.service` (`server.py` became `app.py`, `epoch.py` became `epochs.py`) |
| `VIPPool` (lane path) | `dead.coord.pool.CoordinatedPool`; `VIPPool` is an adapter in the example |
| `VIPPool` (v1.1 slot path) | Dropped |
| `HostRecord` | `dead.coord.pool.Holder`; `HostRecord` is an adapter in the example |
| `configure_lanes` checks and fingerprint | `dead.coord.params.CoordinationParams` |
| `lanes.py` | `dead.coord.partition`, `dead.coord.stream` |
| `MutationScheduler` | `dead.coord.scheduler.JitteredScheduler` |
| `DeadHealth` | `dead.client.health.Health` |
| `membership.py` | `dead.client.lease`, with `LocalDead` and `LeaseConflict` in `dead.client.transport` |
| HTTP calls in `DeadEntropyProvider` | `dead.client.transport.DeadClient` |
| `tests/s2_fleet_sim.py` | `dead.sim` and `dead sim` |
| Quarantine and gap defaults in `app.py` | `dead.coord.params.quarantine_s`, `max_gap_s` |
| `expected_secret_id` check in the controller | `CoordinationParams.secret_id`; the OF-RHM example keeps its own check |
| None | `dead.service.auth`, `dead.service.metrics`, TLS, the `LeaseStore` interface, the image and the compose demo |

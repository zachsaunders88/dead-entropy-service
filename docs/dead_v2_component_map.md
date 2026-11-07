# DEAD v2.0 Component Map

State of the research code at commit `5994596` (2026-10-15). Paths are relative to its `logical_reimplementation_OF-RHM/`.

Synced to research commit `d2bf322` (2026-10-19): the DEAD and coordination code is unchanged from `5994596`. The only code change is that the pool builder and timing defaults moved from `app.py` to `controller/wiring.py` (here `examples/ofrhm/wiring.py`), and `build_vip_pool` takes a `pool_cls` so a subclass can hook withdrawals. `app.py` re-exports them.

Synced to research commit `374d05f` (2026-11-06): two code changes since `d2bf322`, both ported. `04ca50d`: a host still due after a failed mutation retries at the next wake, not at once. `b674fd8`: a restarted lease authority refuses new leases (`restarting`) for one TTL and re-adopts each lane from the first holder that renews it (`DEAD_LEASE_FRESH=1` skips this on a first start); the scheduler checks lane safety after every blocking DEAD call and stops a poll's mutations after `POLL_BUDGET_S` (1 s), resuming at the next host; `/epoch_keys` times out at 1.5 s. Simulations take the old path, so their results are unchanged.

Names below are the research repo's. In this repo the generic code has new names; the OF-RHM example keeps the old ones as adapters:

| Research repo | This repo |
|---|---|
| `controller/dead/*` | `src/dead/service/*` (`server.py` → `app.py`, `epoch.py` → `epochs.py`) |
| `VIPPool` lanes path | `dead.coord.pool.CoordinatedPool`; `VIPPool` is an adapter in `examples/ofrhm/pool.py` |
| `VIPPool` slot path (v1.1) | dropped |
| `HostRecord` | `dead.coord.pool.Holder`; `HostRecord` is an adapter in the example |
| `configure_lanes` checks, fingerprint | `dead.coord.params.CoordinationParams` |
| `lanes.py` | `dead.coord.partition`, `dead.coord.stream` |
| `MutationScheduler` | `dead.coord.scheduler.JitteredScheduler` |
| `DeadHealth` | `dead.client.health.Health` (snapshot key `withdrawn`) |
| `membership.py` | `dead.client.lease` (`LaneLease`), `dead.client.transport` (`LocalDead`, `LeaseConflict`) |
| `DeadEntropyProvider` HTTP calls | `dead.client.transport.DeadClient` |
| `tests/s2_fleet_sim.py` | `dead.sim` (`FleetSim`, `SimConfig`, `report()`), and the `dead sim` command |
| `tests/s2_membership_experiment.py` | dropped; results are reproduced from the research repo |
| `app.py` quarantine and gap defaults | `dead.coord.params.quarantine_s`, `max_gap_s` |
| none (endpoints were open) | `dead.service.auth` (bearer tokens per scope), `dead token`; TLS and mTLS flags on `dead-service` |
| none | `dead.service.metrics` (`/metrics`) |
| `LaneLeaseTable` state | the same table on a `LeaseStore` (`MemoryLeaseStore` by default) |
| none | `Dockerfile`, `demo/compose.yaml` (fault demo) |

v2.0 has two halves. The **DEAD service** (`controller/dead/`) serves entropy, clock-aligned epoch keys and lane leases. The **controller side** (`controller/`) turns those into collision-free address allocation, per-host mutation timing and a fail-loud health policy.

---

## 1. Overview

```
                         DEAD service (FastAPI, controller/dead/server.py)
 ┌──────────────────────────────────────────────────────────────────────────────────┐
 │  reseeder.py ──reseed──▶ emn.py ──▶ /entropy, /entropy_int  (context-mixed draws) │
 │       │ alive / stale                                                            │
 │       └──────────────▶ dead_health ──▶ /health, and "dead_health" on every reply  │
 │  epoch.py   (HMAC key schedule) ──▶ /epoch_key, /epoch_keys  (+secret_id, schedule)│
 │  leases.py  (LaneLeaseTable)    ──▶ /lane_lease, /renew, /release  (+fingerprint) │
 └──────────────────────────────────────────────────────────────────────────────────┘
                                   ▲  HTTP (DeadEntropyProvider)
 ┌─────────────────────────────────┼────────────────────────────────────────────────┐
 │ Controller (Flask, controller/app.py)                                            │
 │                                                                                  │
 │  mutation.py MutationScheduler ──poll_once──▶ membership.py LaneLease.tick       │
 │       │  per-host firing, restore triggers         (lease, fork detection)       │
 │       │                                                   │ set_lane, instance_tag│
 │       ▼                                                   ▼                      │
 │  vip_allocator.py VIPPool ──lane_of / recent_arrivals──▶ lanes.py                │
 │       │  lane pick, quarantine, safe_until, fingerprint    DriftingLanePartition │
 │       ▼                                                                          │
 │  health.py DeadHealth ◀── every failure, fail-over, withdrawal ──▶ /health       │
 └──────────────────────────────────────────────────────────────────────────────────┘
```

---

## 2. DEAD service (`controller/dead/`)

| File | Component | Role in v2.0 |
|---|---|---|
| `emn.py` | `EntropyMixingNetwork` | HKDF state machine. `next(context)` mixes fresh `SystemRandom` bytes and an optional context into output and state. All state updates hold an `RLock`; the debug print of internal state is gone. |
| `reseeder.py` | `Reseeder` | Background thread reseeding the EMN from `os.urandom` every 100 ms + up to 20% jitter. Now has liveness: `alive`, `stale(now)` (5 worst-case periods without a reseed), one restart after backoff, `last_error`. |
| `epoch.py` | `HMACKeySchedule`, `HashChainKeySchedule`, `EpochKeyService`, `secret_id()` | Clock-aligned epochs (`e = floor(t / L)`). Default key `k_e = HMAC(secret, scope\|e)`; chain schedule kept as an option only. Refuses keys for epochs not yet started (1 s skew allowance). Every response carries `secret_id` and `schedule`. CLI: `python -m controller.dead.epoch --secret-id <hex>`. |
| `leases.py` | `LaneLeaseTable`, `LeaseError` | Lane lease authority per scope: acquire / renew / release, counter-replay fork detection (clone), lapsed-lane hold-back (`stale_s`), fingerprint `mismatch` refusal, restart grace (re-adopt on renew, `restarting` for new leases, one TTL). Per-instance state, so one authority per scope. |
| `server.py` | FastAPI `app` | Wires the above. Endpoints below. Config from env: `DEAD_EPOCH_SECRET`, `DEAD_EPOCH_SCHEDULE` (`hmac`), `DEAD_EPOCH_LENGTH_S` (30), `DEAD_LEASE_TTL_S` (90), `DEAD_LEASE_STALE_S` (10), `DEAD_LEASE_FRESH` (0: assume a restart). An unset secret is drawn at startup and flagged `secret_ephemeral`. |
| `dead_server.py`, `main.py` | entry points | `python -m controller.dead.dead_server` or `uvicorn controller.dead.server:app`. |
| `eval_battery.py` | statistical battery | Unchanged from v1.1 (NIST-style tests on EMN output). |

**Endpoints**

| Endpoint | Returns | Used by |
|---|---|---|
| `GET /entropy?n=&context=` | base64 bytes + `dead_health` | general draws |
| `GET /entropy_int?bits=&context=` | integer + `dead_health` | `DeadEntropyProvider.choice`, `get_jitter` |
| `GET /epoch_key?scope=&epoch=` | key, epoch, `epoch_length_s`, `secret_id`, `schedule`, `dead_health` | v1.1 slot mode (dropped from this repo, served for compatibility) |
| `GET /epoch_keys?scope=&start=&end=` | up to 1024 keys + same metadata | lane partition replay |
| `POST /lane_lease?scope=&lanes=&fp=` | lane, token, counter, `expires_at`, `usable_from`, or 409 `full` / `mismatch` / `restarting` | `LaneLease.acquire` |
| `POST /lane_lease/renew` | new expiry, or 409 `lost` / `forked` / `mismatch`; `lanes=` lets a holder re-create its scope after a restart | `LaneLease.tick` |
| `POST /lane_lease/release` | released | `LaneLease.release` |
| `GET /health` | 200 healthy / 503 degraded (`reseeder_dead`, `reseed_stale`) | monitoring |
| `GET /status` | reseed counters, `secret_id`, `secret_source` | compatibility |

---

## 3. Controller side (`controller/`, `common/`)

| File | Component | Role in v2.0 |
|---|---|---|
| `lanes.py` | `KeyedStream`, `DriftingLanePartition` | Core S2 fix. Partitions the *shared* sorted pool into `fleet_size` lanes (position `p` → lane `p mod k`). Each epoch key gives ~S transpositions read from `HMAC-SHA256(k_e, "dead-v2-drift\|" ‖ counter)`; the arrangement at epoch e applies the last W epochs' transpositions, so it depends on W keys only and drifts by a bounded amount. `recent_arrivals` finds addresses that entered a lane recently (for quarantine). Requires `W·S ≥ n ln n`. |
| `vip_allocator.py` | `DeadEntropyProvider` | HTTP client for every DEAD endpoint. Records `dead_health` from each reply into `DeadHealth`; tracks each scope's key source (`schedule:secret_id`) and DEAD's epoch length, raising `CoordinationSplit` if either changes. Jitter falls over to `secrets` (never `random`) with a recorded failure; `allow_fallback=False` for restore offsets. |
| | `VIPPool` (lanes path) | `configure_lanes` (validates quarantine ≥ max mutation gap, mixing floor, window ≤ 958). `_pick_in_lane`: lane at current epoch, minus quarantined arrivals, minus own `in_use_map`, then reuse filter (relaxed only if empty, counted). `safe_until`: deadline from cached keys only, so it works during a DEAD outage. `coordination_fingerprint`: hash of key source, pool, lane count, L, S, W, quarantine. `instance_tag` mixed into every draw context. |
| `membership.py` | `LaneLease`, `LocalLeaseTransport`, `LeaseConflict` | Client side of leases. `tick` on every scheduler poll: acquire if no lane, renew at TTL/3 with an incremented counter, withdraw all hosts and re-lease on `lost`/`forked`, withdraw one poll before local expiry if DEAD is unreachable. Sends the fingerprint. Sets `pool.instance_tag = sha256(token)[:16]`. `on_fork` fires a restore. |
| `mutation.py` | `MutationScheduler` | Per-host firing (S3 fix): host fires at `last + I + J`, `J ~ U[0, R]` from DEAD with context `fire:<host>`, default R = I/4. Wakes at next due host or after `U[0.5, 1.0]` s drawn from DEAD (`poll`), so outages surface within a wake. `mutation_jitter_s: 0` = legacy shared poll. Restore (S4c): `on_restore` redraws every deadline offset from DEAD (`restore` context, no fallback); triggers are clock jump > 2 s, `request_restore` (SIGUSR1, `POST /restore`), lease fork. `enforce_lane_safety` withdraws hosts one poll before `safe_until`, and on the wall clock also runs after every blocking DEAD call; a poll stops mutating after `POLL_BUDGET_S` (1 s) and the next resumes at the following host. |
| `health.py` | `DeadHealth` | Fail-loud record. Sources: `allocation`, `jitter`, `start_offset`, `restore`, `lease`, `dead_reseed`. Status `healthy` / `degraded` / `withdrawn`; CRITICAL log on each transition. |
| `app.py`, `wiring.py` | `build_vip_pool`, `check_secret_pin` (wiring); `init_controller`, Flask routes (app) | Builds the pool from config (`pool_cls` defaults to `VIPPool`) and refuses bad coordination at startup. Defaults: `R = 0.25·I`, `quarantine = I + R + 2.5 s + 2·skew`. `check_secret_pin` compares DEAD's `secret_id` to `expected_secret_id` (static lanes). Routes: `/health` (DeadHealth + lease + coordination fingerprint), `POST /restore` (localhost only), `/dns_resolve` returns 503 for withdrawn hosts. |
| `common/config.py` | `VIPConfig` | v2.0 fields: `coordination_mode` (`lanes`), `lane_assignment` (`static`/`lease`), `fleet_size`, `epoch_length_s`, `swaps_per_epoch`, `drift_window_epochs` (120), `max_clock_skew_s` (0.5), `quarantine_s`, `startup_timeout_s` (10), `mutation_jitter_s`, `expected_secret_id`. |

---

## 4. How they interact

**Startup** (`app.init_controller`)
1. `DeadHealth` and `DeadEntropyProvider` are created; `build_vip_pool` calls `configure_lanes`, then `check_secret_pin` fetches a key and checks `secret_id`.
2. Leased mode: `LaneLease.tick` sends the fingerprint, gets a lane, sets `instance_tag` and `lane_usable_from`.
3. Initial addresses come from `_pick_in_lane`.
4. `MutationScheduler.start` runs `on_restore("start")`, which needs DEAD (retries for `startup_timeout_s`, then refuses to start).

**Each scheduler wake** (`poll_once`)
1. `_check_restore`: clock jump or pending hook → redraw deadlines.
2. `lease.tick`: renew or re-lease (leased mode).
3. Due hosts → `VIPPool.choose_new_vip` → `_choose_in_lane`:
   `/epoch_keys` (missing window keys only) → `DriftingLanePartition.lane_of` + `recent_arrivals` → filter → `/entropy_int` with context `host_id|instance_tag` → allocate.
4. `enforce_lane_safety`: any host within one poll of `safe_until` is withdrawn (DNS returns 503) until allocation works again. On the wall clock it also runs after each blocking DEAD call in steps 2 and 3, and step 3 stops after 1 s.
5. Sleep until the next host's `last + I + J`, capped by a DEAD-drawn `U[0.5, 1.0]` s; a host still due after a failed mutation waits for the next wake.

**Signal paths (S5)**
- DEAD reseeder dies or stalls → DEAD `/health` 503, and `dead_health` on every reply → provider marks source `dead_reseed` failing.
- DEAD unreachable → jitter fails over to `secrets` (recorded), allocation fails (recorded), hosts withdrawn before `safe_until`, lease dropped before expiry.
- Secret or epoch length changes under a replica → `CoordinationSplit`, permanent until restart; all hosts withdrawn.
- Replicas with different secrets or lane parameters → lease `mismatch` (leased) or `expected_secret_id` refusal at startup (static).

---

## 5. How v2.0 closes each failure mode

| Mode | Mechanism | Where |
|---|---|---|
| S1 | EMN seeded from `os.urandom`; every output takes fresh OS bytes. | `emn.py` |
| S2 | Drifting lanes from shared inputs only, quarantine on lane entry, keyed HMAC stream (platform-stable), fingerprint and secret-id checks against fleet splits, leases for dynamic membership. | `lanes.py`, `vip_allocator.py`, `epoch.py`, `leases.py`, `membership.py` |
| S3 | Per-host firing times from DEAD, wake times from DEAD, no shared poll tick. | `mutation.py`, `wiring.py` |
| S4 | Lease fork detection (counter replay) puts clones in different lanes; `instance_tag` and purpose contexts (`poll`, `restore`, `fire:<host>`) separate clone draws; restore triggers redraw deadlines. | `leases.py`, `membership.py`, `mutation.py`, `vip_allocator.py` |
| S5 | Fail closed on coordination, fail over (recorded) on local jitter, refuse start on restore offset, DEAD self-health, controller `/health`. | `health.py`, `server.py`, `reseeder.py`, `mutation.py` |

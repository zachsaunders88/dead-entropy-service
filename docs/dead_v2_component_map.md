# DEAD v2.0 Component Map

State as of commit `5994596` (2026-10-15), after the DEAD v2.0 improvement plan (`procedures/dead_v2_0_improvement_plan.md`, IMP-1 to IMP-14). Paths are relative to `logical_reimplementation_OF-RHM/`. `dead_architecture_report.md` in this folder documents v1.1 and is now historical.

Synced to journal `d2bf322` (2026-10-19): the DEAD and coordination code is unchanged from `5994596`. The only code change is that the pool builder and timing defaults moved from `app.py` to `controller/wiring.py` (here `examples/ofrhm/wiring.py`), and `build_vip_pool` takes a `pool_cls` so a subclass can hook withdrawals. `app.py` re-exports them.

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
| `tests/s2_membership_experiment.py` (E7) | dropped; results are reproduced from the research repo |
| `app.py` quarantine and gap defaults | `dead.coord.params.quarantine_s`, `max_gap_s` |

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

| File | Component | Role in v2.0 | Changed by |
|---|---|---|---|
| `emn.py` | `EntropyMixingNetwork` | HKDF state machine. `next(context)` mixes fresh `SystemRandom` bytes and an optional context into output and state. All state updates hold an `RLock`; the debug print of internal state is gone. | IMP-1, IMP-2 |
| `reseeder.py` | `Reseeder` | Background thread reseeding the EMN from `os.urandom` every 100 ms + up to 20% jitter. Now has liveness: `alive`, `stale(now)` (5 worst-case periods without a reseed), one restart after backoff, `last_error`. | IMP-6 |
| `epoch.py` | `HMACKeySchedule`, `HashChainKeySchedule`, `EpochKeyService`, `secret_id()` | Clock-aligned epochs (`e = floor(t / L)`). Default key `k_e = HMAC(secret, scope|e)`; chain schedule kept as an option only. Refuses keys for epochs not yet started (1 s skew allowance). Every response carries `secret_id` and `schedule`. CLI: `python -m controller.dead.epoch --secret-id <hex>`. | IMP-4, IMP-5 |
| `leases.py` | `LaneLeaseTable`, `LeaseError` | Lane lease authority per scope: acquire / renew / release, counter-replay fork detection (clone), lapsed-lane hold-back (`stale_s`), fingerprint `mismatch` refusal. Per-instance state, so one authority per scope. | IMP-5, IMP-9 |
| `server.py` | FastAPI `app` | Wires the above. Endpoints below. Config from env: `DEAD_EPOCH_SECRET`, `DEAD_EPOCH_SCHEDULE` (`hmac`), `DEAD_EPOCH_LENGTH_S` (30), `DEAD_LEASE_TTL_S` (90), `DEAD_LEASE_STALE_S` (10). An unset secret is drawn at startup and flagged `secret_ephemeral`. | IMP-4 to IMP-6 |
| `dead_server.py`, `main.py` | entry points | `python -m controller.dead.dead_server` or `uvicorn controller.dead.server:app`. | |
| `eval_battery.py` | statistical battery | Unchanged from v1.1 (NIST-style tests on EMN output). | |

**Endpoints**

| Endpoint | Returns | Used by |
|---|---|---|
| `GET /entropy?n=&context=` | base64 bytes + `dead_health` | general draws |
| `GET /entropy_int?bits=&context=` | integer + `dead_health` | `DeadEntropyProvider.choice`, `get_jitter` |
| `GET /epoch_key?scope=&epoch=` | key, epoch, `epoch_length_s`, `secret_id`, `schedule`, `dead_health` | v1.1 slot mode (dropped from this repo, served for compatibility) |
| `GET /epoch_keys?scope=&start=&end=` | up to 1024 keys + same metadata | lane partition replay |
| `POST /lane_lease?scope=&lanes=&fp=` | lane, token, counter, `expires_at`, `usable_from` | `LaneLease.acquire` |
| `POST /lane_lease/renew` | new expiry, or 409 `lost` / `forked` / `mismatch` | `LaneLease.tick` |
| `POST /lane_lease/release` | released | `LaneLease.release` |
| `GET /health` | 200 healthy / 503 degraded (`reseeder_dead`, `reseed_stale`) | monitoring |
| `GET /status` | reseed counters, `secret_id`, `secret_source` | compatibility |

---

## 3. Controller side (`controller/`, `common/`)

| File | Component | Role in v2.0 | Changed by |
|---|---|---|---|
| `lanes.py` | `KeyedStream`, `DriftingLanePartition` | Core S2 fix. Partitions the *shared* sorted pool into `fleet_size` lanes (position `p` → lane `p mod k`). Each epoch key gives ~S transpositions read from `HMAC-SHA256(k_e, "dead-v2-drift|" ‖ counter)`; the arrangement at epoch e applies the last W epochs' transpositions, so it depends on W keys only and drifts by a bounded amount. `recent_arrivals` finds addresses that entered a lane recently (for quarantine). Requires `W·S ≥ n ln n`. | IMP-3 |
| `vip_allocator.py` | `DeadEntropyProvider` | HTTP client for every DEAD endpoint. Records `dead_health` from each reply into `DeadHealth`; tracks each scope's key source (`schedule:secret_id`) and DEAD's epoch length, raising `CoordinationSplit` if either changes. Jitter falls over to `secrets` (never `random`) with a recorded failure; `allow_fallback=False` for restore offsets. | IMP-5, IMP-6 |
| | `VIPPool` (lanes path) | `configure_lanes` (validates quarantine ≥ max mutation gap, mixing floor, window ≤ 958). `_pick_in_lane`: lane at current epoch, minus quarantined arrivals, minus own `in_use_map`, then reuse filter (relaxed only if empty, counted). `safe_until`: deadline from cached keys only, so it works during a DEAD outage. `coordination_fingerprint`: hash of key source, pool, lane count, L, S, W, quarantine. `instance_tag` mixed into every draw context. | IMP-3, IMP-5, IMP-8 |
| `membership.py` | `LaneLease`, `LocalLeaseTransport`, `LeaseConflict` | Client side of leases. `tick` on every scheduler poll: acquire if no lane, renew at TTL/3 with an incremented counter, withdraw all hosts and re-lease on `lost`/`forked`, withdraw one poll before local expiry if DEAD is unreachable. Sends the fingerprint. Sets `pool.instance_tag = sha256(token)[:16]`. `on_fork` fires a restore. | IMP-5, IMP-8, IMP-9 |
| `mutation.py` | `MutationScheduler` | Per-host firing (S3 fix): host fires at `last + I + J`, `J ~ U[0, R]` from DEAD with context `fire:<host>`, default R = I/4. Wakes at next due host or after `U[0.5, 1.0]` s drawn from DEAD (`poll`), so outages surface within a wake. `mutation_jitter_s: 0` = legacy shared poll. Restore (S4c): `on_restore` redraws every deadline offset from DEAD (`restore` context, no fallback); triggers are clock jump > 2 s, `request_restore` (SIGUSR1, `POST /restore`), lease fork. `enforce_lane_safety` withdraws hosts one poll before `safe_until`. | IMP-9, IMP-11, IMP-13 |
| `health.py` | `DeadHealth` | Fail-loud record. Sources: `allocation`, `jitter`, `start_offset`, `restore`, `lease`, `dead_reseed`. Status `healthy` / `degraded` / `withdrawn`; CRITICAL log on each transition. | IMP-6 |
| `app.py`, `wiring.py` | `build_vip_pool`, `check_secret_pin` (wiring); `init_controller`, Flask routes (app) | Builds the pool from config (`pool_cls` defaults to `VIPPool`) and refuses bad coordination at startup. Defaults: `R = 0.25·I`, `quarantine = I + R + 2.5 s + 2·skew`. `check_secret_pin` compares DEAD's `secret_id` to `expected_secret_id` (static lanes). Routes: `/health` (DeadHealth + lease + coordination fingerprint), `POST /restore` (localhost only), `/dns_resolve` returns 503 for withdrawn hosts. | IMP-5, IMP-9, IMP-11 |
| `common/config.py` | `VIPConfig` | v2.0 fields: `coordination_mode` (`lanes`), `lane_assignment` (`static`/`lease`), `fleet_size`, `epoch_length_s`, `swaps_per_epoch`, `drift_window_epochs` (120), `max_clock_skew_s` (0.5), `quarantine_s`, `startup_timeout_s` (10), `mutation_jitter_s`, `expected_secret_id`. | IMP-5, IMP-11 |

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
4. `enforce_lane_safety`: any host within one poll of `safe_until` is withdrawn (DNS returns 503) until allocation works again.
5. Sleep until the next host's `last + I + J`, capped by a DEAD-drawn `U[0.5, 1.0]` s.

**Signal paths (S5)**
- DEAD reseeder dies or stalls → DEAD `/health` 503, and `dead_health` on every reply → provider marks source `dead_reseed` failing.
- DEAD unreachable → jitter fails over to `secrets` (recorded), allocation fails (recorded), hosts withdrawn before `safe_until`, lease dropped before expiry.
- Secret or epoch length changes under a replica → `CoordinationSplit`, permanent until restart; all hosts withdrawn.
- Replicas with different secrets or lane parameters → lease `mismatch` (leased) or `expected_secret_id` refusal at startup (static).

---

## 5. How v2.0 closes each failure mode

| Mode | Mechanism | Where |
|---|---|---|
| S1 | EMN seeded from `os.urandom`; every output takes fresh OS bytes. E11 prices weak-seed sources. | `emn.py`, `tests/s1_seed_space_cost.py` |
| S2 | Drifting lanes from shared inputs only, quarantine on lane entry, keyed HMAC stream (platform-stable), fingerprint and secret-id checks against fleet splits, leases for dynamic membership. | `lanes.py`, `vip_allocator.py`, `epoch.py`, `leases.py`, `membership.py` |
| S3 | Per-host firing times from DEAD, wake times from DEAD, no shared poll tick. | `mutation.py`, `wiring.py` |
| S4 | Lease fork detection (counter replay) puts clones in different lanes; `instance_tag` and purpose contexts (`poll`, `restore`, `fire:<host>`) separate clone draws; restore triggers redraw deadlines. | `leases.py`, `membership.py`, `mutation.py`, `vip_allocator.py` |
| S5 | Fail closed on coordination, fail over (recorded) on local jitter, refuse start on restore offset, DEAD self-health, controller `/health`. | `health.py`, `server.py`, `reseeder.py`, `mutation.py` |

---

## 6. Tests, experiments and results

| Item | Script (`tests/`) | Results (`documentation/results/`) |
|---|---|---|
| Lanes, epoch keys unit tests | `test_dead_v2_lanes.py` | |
| Fail-loud, leases, restore, contexts | `test_dead_v2_resilience.py` | |
| Fleet simulator (runs real controller code on simulated time) | `s2_fleet_sim.py` | |
| E6: v2.0 under local-state divergence, pool-size sweep | `s2_local_state_divergence.py`, `plot_s2_pool_size_sweep.py` | `S2_local_state_divergence_results.md`, `s2_local_state_divergence.json`, `figures/fig_s2_pool_size_sweep.*` |
| E7: membership change and outages | `s2_membership_experiment.py` | `s2_membership.json` (write-up in the S2 results doc) |
| E8: S5 fault-to-signal latency | `s5_signal_latency.py` | `S5_signal_latency_results.md`, `s5_signal_latency*.json` |
| E9: S3 hit model vs real scheduler | `s3_scheduler_model.py` | `S3_scheduler_model_results.md`, `figures/fig_s3_delay_density.*` |
| E10: shared-poll tick leakage, per-host fix | `s3_tick_leakage.py` | `S3_tick_leakage_results.md`, `s3_tick_leakage*.json` |
| E11: S1 seed-space cost | `s1_seed_space_cost.py` | `S1_seed_space_cost_results.md`, `s1_seed_space_cost.json` |
| Lane derivation cost (EV-15) | `bench_lane_derivation.py` | `lane_derivation_cost.json` |

Not part of v2.0: `concrete_reimplementation_OF-RHM/` (untouched), the v1.1 slot path, and `tests/s2_coordination_strategies.py` (the prototype strategies the lane design replaced).

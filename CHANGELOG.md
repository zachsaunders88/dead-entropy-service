# Changelog

## 0.1.1 (unreleased)

- Withdrawal allows for clock skew. `CoordinationParams.max_skew_s` (default 0) brings `safe_until` forward by twice the skew, so two members whose clocks are offset in opposite directions no longer hold one item at once after a slow scheduler step. This removes the known limitation of 0.1.0 for members that set it. With `max_gap_s` given, a quarantine below the gap plus twice the skew is refused. `dead sim` runs every member on one clock and leaves the skew at 0.

## 0.1.0 (2026-12-06)

First release, which packages DEAD v2.0 as a standalone service and library.

Changes since the code was taken from the research repository (tag `v2.0-import`):

- A generic API on any item pool (`CoordinatedPool`, `Holder`, `JitteredScheduler`, `LaneLease`, `CoordinationParams`), with OF-RHM moved to `examples/ofrhm`. `tests/test_golden.py` pins the behaviour of v2.0 as imported.
- `DeadClient` for every endpoint and `LocalDead` in process.
- Per-scope bearer tokens for keys and leases, while any listed token may draw entropy (`DEAD_TOKENS_FILE`, `dead token`), and TLS or mTLS on `dead-service`.
- The lease token and counter for `/lane_lease/renew` and `/lane_lease/release` go in the JSON body, not the URL, so clients of v2.0 need updating.
- `CoordinatedPool` draws from the OS CSPRNG by default.
- The v1.1 slot path is gone; the research repository keeps it.
- `/metrics` for Prometheus.
- The lease table sits behind a `LeaseStore` interface, held in memory by default. A restarted lease authority refuses new leases for one TTL and gives each lane back to the member that renews it.
- Scheduler changes: lane safety is checked between DEAD calls as well as once per poll, per-holder jitter is on by default, a failed holder retries at the next wake rather than in a loop, a lease fork redraws every deadline, and a quarantine that does not cover the schedule is refused.
- Members can pin the secret id (`CoordinationParams(secret_id=...)`).
- `dead check-config` and `dead sim`, a fleet simulation on simulated time.
- A Docker image and a Compose fault demo.
- Docs: concepts, threat model, operations and architecture.

Known limitation: withdrawal makes no allowance for clock skew, so after a slow scheduler step two members whose clocks are offset in opposite directions can hold one item for up to twice the skew. See the [threat model](docs/threat-model.md).

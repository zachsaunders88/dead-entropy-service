# Operations

This is the reference for running the DEAD service and the members that use it. The model behind the settings is in [concepts.md](concepts.md), and what a deployment must ensure for the guarantees to hold is in [threat-model.md](threat-model.md).

## Deployment shape

Every member of a scope must draw its epoch keys from one secret and its leases from one authority. Key serving is deterministic, so any number of DEAD instances started with the same `DEAD_EPOCH_SECRET` serve the same keys, and a member can fail over between them. Leasing is not: the lease table lives in the process that serves it, so each scope that uses leased lanes needs exactly one DEAD instance answering its lease requests. A deployment with static lanes needs no lease authority at all.

The epoch length is a property of the scope. `DEAD_EPOCH_LENGTH_S` on the service and `epoch_length_s` in every member's `CoordinationParams` must agree, and a member that sees a different value from DEAD raises `CoordinationSplit` and stops drawing in that scope.

## Service configuration

The service reads its settings from the environment when it starts.

| Variable | Default | Meaning |
|---|---|---|
| `DEAD_EPOCH_SECRET` | drawn at startup | Hex, 16 bytes or more. Instances that share it serve the same keys. Without it each instance draws its own secret, which suits a single instance only, and `/health` warns `secret_ephemeral`. |
| `DEAD_EPOCH_SCHEDULE` | `hmac` | `hmac` or `chain` (see [concepts.md](concepts.md#epoch-keys)). |
| `DEAD_EPOCH_LENGTH_S` | `30` | Epoch length in seconds. |
| `DEAD_TOKENS_FILE` | none | Path to the tokens file. Without it, authentication is off and `/health` warns `auth_off`. |
| `DEAD_LEASE_TTL_S` | `90` | How long a lease lasts without renewal. Members renew at a third of it. |
| `DEAD_LEASE_STALE_S` | `10` | How long a lapsed member's holders may still be using their items (for addresses, cached DNS and open flows) plus the member's reaction time. A lapsed lane is not handed out before its expiry plus this. |
| `DEAD_LEASE_FRESH` | `0` | `1` only on a first start, when no member holds a lease. See [Restarting the lease authority](#restarting-the-lease-authority). |

`dead-service` takes the listening address and TLS settings as flags.

| Flag | Default | Meaning |
|---|---|---|
| `--host` | `127.0.0.1` | Address to listen on. |
| `--port` | `8000` | Port to listen on. |
| `--ssl-certfile` | none | Serve HTTPS with this certificate (PEM). |
| `--ssl-keyfile` | none | Its private key, if not in the certificate file. |
| `--ssl-ca-certs` | none | Require a client certificate signed by this CA (mTLS). Needs `--ssl-certfile`. |

`python -m dead.service.epochs --secret-id <hex>` prints the id of a secret. Members on static lanes pin it with `CoordinationParams(secret_id=...)`.

## Authentication

Each line of the tokens file names a scope and the SHA-256 hash of a token, so the file gives no token away to someone who reads it:

```
audit  3f1c...e9a0
*      71b2...4c5d
```

`dead token <scope>` generates a token and prints it together with the line to add. A token listed for a scope may fetch that scope's keys and hold its leases. A token for `*` covers every scope and is the only kind that may read `/metrics`. Any listed token may draw entropy, and `/health` and `/status` remain open for probes. A refused request gets 401 (no token, or one not listed) or 403 (a token for another scope), with the reason in the body. The file is read once at startup.

Members send their token through `DEAD_TOKEN`, or `DeadClient(url, token=...)`. A member treats a refused token in the same way as an unreachable DEAD: it records the failure and withdraws holders before their items stop being safe.

## TLS

`--ssl-certfile` and `--ssl-keyfile` serve HTTPS, and adding `--ssl-ca-certs` requires every client to present a certificate signed by that CA. On the member side, `DeadClient(url, verify=..., cert=...)` takes the CA bundle to check DEAD against and the member's own certificate. TLS can equally be terminated at a reverse proxy in front of the service. Without TLS, epoch keys, tokens and every entropy value cross the network in the clear, so serve over TLS whenever the network between members and DEAD is not trusted.

## Endpoints

| Endpoint | Token | Returns |
|---|---|---|
| `GET /health` | none | DEAD's own health: 200 `healthy`, or 503 `degraded` with `reasons` (`reseeder_dead`, `reseed_stale`). Warnings (`secret_ephemeral`, `auth_off`) do not change the status. |
| `GET /status` | none | Uptime, reseed counters, `secret_id` and `secret_source`. |
| `GET /metrics` | `*` | Prometheus metrics. |
| `GET /entropy?n=&context=` | any | `n` bytes (default 32), base64. |
| `GET /entropy_int?bits=&context=` | any | An integer of `bits` random bits (default 64). |
| `GET /epoch_key?scope=&epoch=` | scope | The key for one epoch (the current one if `epoch` is left out), with `epoch_length_s`, `secret_id` and `schedule`. |
| `GET /epoch_keys?scope=&start=&end=` | scope | Keys for epochs `start` to `end`, at most 1024 at once, with the same metadata. |
| `POST /lane_lease?scope=&lanes=&fp=` | scope | A lane, its token and counter, `expires_at` and `usable_from`; or 409 with reason `full`, `mismatch` or `restarting`. |
| `POST /lane_lease/renew?scope=&lane=&fp=&lanes=` | scope | A new expiry; or 409 with reason `lost`, `forked`, `mismatch` or `unknown_scope`. The body is `{"token": ..., "counter": ...}`. |
| `POST /lane_lease/release?scope=&lane=` | scope | Release, or 409 with reason `lost`, `forked` or `unknown_scope`; the body as for renew. |

Every entropy and key response also carries `dead_health`, so a member learns that DEAD is degraded on its next call without polling `/health`. Keys for an epoch that has not started are refused with 400, allowing 1 s for clocks that run ahead.

## Monitoring

`/metrics` serves the following.

| Metric | Labels | Meaning |
|---|---|---|
| `dead_healthy` | | 1 while `/health` says healthy |
| `dead_health_transitions_total` | `to` | Changes of DEAD's own health |
| `dead_reseeder_alive` | | 1 while the reseeder runs |
| `dead_reseed_age_seconds` | | Seconds since the last reseed |
| `dead_reseeds_total`, `dead_reseeder_restarts_total` | | Reseeds, and restarts of the reseeder after a failure |
| `dead_key_requests_total` | `scope`, `endpoint` | Epoch key requests |
| `dead_lease_requests_total` | `scope`, `op` | Lease requests |
| `dead_lease_conflicts_total` | `scope`, `reason` | Lease requests refused, by reason |
| `dead_auth_failures_total` | `reason` | Requests refused for their token |

Scope labels come only from requests that passed authentication; with authentication off, any client can add scopes. Each member should also serve `health.snapshot()` at its own `/health`, since that is where withdrawals and fail-overs show. The signals that need attention are a DEAD that is not healthy, any member whose status is `degraded` or `withdrawn`, lease conflicts with reason `forked` (a clone) or `mismatch` (a member with the wrong secret or parameters), and token refusals.

## Restarting the lease authority

A restarted service has lost its lease table, while members may still hold their lanes. For one TTL after it starts, it therefore refuses new leases with `restarting` and gives each lane back to the first member that renews it, and lanes nobody renews become available after the TTL plus `DEAD_LEASE_STALE_S`. A member that joins during that period retries until the authority accepts it. `DEAD_LEASE_FRESH=1` skips this, which is correct only when no member holds a lease; set on a restart, it lets the authority hand out lanes that members still hold, and two members may then share one.

A program that embeds the service can keep the table elsewhere with `create_app(lease_store=...)`, given an object that implements `dead.service.leases.LeaseStore`. A store that keeps its state across restarts has nothing to recover, so it can run with `DEAD_LEASE_FRESH=1`. No external store ships with the library.

## Sizing a scope

The lane parameters follow from the pool size, the number of members and the holders' schedule. `quarantine_s(interval_s, jitter_s, max_skew_s)` gives the smallest safe quarantine for a schedule; pass the same skew as `CoordinationParams(max_skew_s=...)`, which brings withdrawal forward by twice it. `dead check-config` checks a set of parameters against a pool:

```sh
dead check-config --items 60 --lanes 3 --epoch-length 30 --quarantine 41 --max-gap 40
```

`CoordinationParams` accepts a quarantine of at most 64 epochs, so a schedule with a long interval needs epochs long enough to fit its quarantine. `dead sim` runs the library's own code on simulated time for a proposed deployment and reports the fraction of time any item was held twice, how long holders went without an item, and for each member its withdrawals, lease losses, time to first item and how quickly its health showed a fault. It is worth running with the faults the deployment expects:

```sh
dead sim --items 64 --lanes 8 --members 4 --leased --clone m3:30 --crash m1:40 --join 45
```

Times in `dead sim` are in draw intervals, and `dead sim --help` lists the faults it can inject.

## Members

A member needs the scope's token, the same pool and lane parameters as the rest of the scope, and a `quarantine_s` that covers its schedule, since `JitteredScheduler` refuses the pool otherwise. Three further settings matter in production. The scheduler's `jitter_s` should remain at its default or above, since `jitter_s=0` makes holders move in step. A restore hook, such as a signal handler that calls `scheduler.request_restore("hook")`, allows the platform to report a snapshot restore at once instead of leaving it to the clock-jump heuristic or the next lease renewal. And the member's own `/health` should serve `health.snapshot()`, so monitoring sees withdrawals as they happen. The spot-check example (`examples/spot_checks`) does all three and is a working template.

## Container

The image runs `dead-service` on port 8000 as a non-root user (uid 10001). Its health check reads `/health`, so a degraded DEAD marks the container unhealthy.

```sh
docker build -t dead-entropy-service .
docker run -p 8000:8000 -e DEAD_EPOCH_SECRET=<hex> -e DEAD_TOKENS_FILE=/run/dead/tokens \
  -v /path/to/tokens:/run/dead/tokens:ro dead-entropy-service
```

The `demo` target adds the HTTP client, the spot-check example and the observer that `demo/compose.yaml` uses. The compose demo runs DEAD with three members and injects a clone, a member with another secret and a stopped reseeder on one timeline, and its observer exits 0 once each fault has shown its signal. Its secrets and tokens are public and for the demo only.

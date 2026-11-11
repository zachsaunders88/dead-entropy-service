# Concepts

DEAD coordinates the random choices that the replicas of a service make from one pool. Every guarantee in the library rests on one construction: each member computes the same partition of the pool from common inputs alone, draws only inside its own part, and stops holding an item the moment it cannot show that no other member could take it.

## Terms

| Term | Meaning |
|---|---|
| scope | One coordinated pool and the members that share it. Epoch keys, leases and tokens are all per scope. |
| item | Anything in the pool: an address, a port, a site, a unit of work. Items are opaque strings. |
| holder | Something that holds at most one item at a time, such as a host, a listener or an inspection team, and moves to a new item every interval. |
| member | One replica of the service, drawing items for its own holders. |
| epoch | A clock-aligned period of fixed length *L*: epoch *e* covers [*eL*, (*e*+1)*L*). |
| lane | One member's share of the pool at an epoch. |

## Epoch keys

Members compute the same lanes only if every input to the computation is shared, so lanes depend on nothing but the pool, the lane parameters and one key per epoch. DEAD derives the key for epoch *e* of a scope as HMAC-SHA256(secret, scope | *e*). Since epochs are aligned to the clock, a member computes the current epoch locally and can ask for the key of any past epoch by its index, and DEAD instances started with the same secret serve identical keys. DEAD serves no key for an epoch that has not started (allowing 1 s for members whose clocks run ahead), and under this schedule one epoch's key reveals nothing about another's. A hash-chain schedule (`DEAD_EPOCH_SCHEDULE=chain`) is kept as an option; nothing on the member side uses what it adds.

Every key response also carries the secret's id (an HMAC of a fixed label under the secret, truncated to 8 bytes) and the schedule's name, which together identify the key source without revealing it. A member records the source of the first key it receives for a scope. If a later key comes from another source, or DEAD reports a different epoch length, the member raises `CoordinationSplit` and trusts no lane in that scope until it restarts. This catches a DEAD whose secret changes under a member, such as an instance restarted without `DEAD_EPOCH_SECRET`. Members that each talk to their own DEAD, each with its own secret, see one consistent source apiece; the lease fingerprint ([Leased lanes](#leased-lanes)) or a pinned secret id ([Static lanes](#static-lanes)) catches that case.

## Drifting lanes

The partition starts from the pool sorted and laid out at positions 0 to *n*−1, with position *p* in lane *p* mod *k* for *k* lanes, so lane sizes differ by at most one. Each epoch key defines a set of transpositions of positions, *S* per epoch on average, read from HMAC-SHA256 of the key and a counter with rejection sampling for the indices. The arrangement at epoch *e* applies the transpositions of the last *W* epochs to the sorted layout. It therefore depends on *W* keys and nothing older: a member that starts cold computes the same partition as one that has been running for weeks, with no history to replay, and from one epoch to the next the arrangement moves by at most 2⌈*S*⌉ transpositions, so lanes drift without ever jumping.

The drift has to mix the pool, or lanes remain close to the sorted layout, which anyone who knows the pool can compute. `CoordinationParams` therefore requires *W*·*S* ≥ *n* ln *n*. The window defaults to 120 epochs, and if `swaps_per_epoch` is not given the library uses the smallest *S* that meets the bound. A larger *S* costs lane capacity, since every item that changes lane is quarantined in its new one.

The stream is specified down to the byte rather than taken from a language's generator, so members on different interpreters and platforms compute the same lanes from the same keys.

## Drawing an item

A member draws only inside its own lane. From the lane at the current epoch it removes the items still in quarantine and the items its other holders hold, two constraints it never relaxes. It then removes the items this holder released within the reuse window (60 s by default). If nothing is left, the reuse window gives way and `pool.relaxations` counts it, because a repeated item is a smaller fault than a collision. The choice among the remaining items uses entropy from DEAD, requested with the holder's id and the member's instance tag as context. A failed draw raises and leaves the holder on its current item.

A pool that is never configured draws from the whole pool, with the OS generator unless given another provider, and suits a single member only.

## Quarantine

An item enters lane *j* at epoch *t* when it is in lane *j* at *t* but was not at *t*−1. A holder in its previous lane may still have it until that holder next draws, so lane *j* may not use the item before the start of epoch *t* plus the quarantine. The quarantine must therefore cover the longest gap between two draws of a holder plus twice the clock skew between members. `quarantine_s(interval_s, jitter_s, max_skew_s)` gives the smallest safe value under `JitteredScheduler`: the interval, the jitter, one poll gap (`MAX_POLL_GAP_S`, 2.5 s) and twice the skew. `CoordinationParams` refuses a quarantine shorter than `max_gap_s` when that is given, and one longer than 64 epochs, and `JitteredScheduler` refuses a pool whose quarantine is shorter than the longest gap its own schedule allows.

## Withdrawal

A member can tell until when a holder's item is safe without calling DEAD. `safe_until()` works from the epoch keys the member already holds: if the item is in the member's lane at the latest epoch *e* with a known key, it can leave the lane at *e*+1 at the earliest, and its next owner then waits out the quarantine. Whatever cannot be established from held keys counts as unsafe. When the scheduler has not moved a holder in time (DEAD unreachable, or no eligible item in the lane), it withdraws the holder one poll gap before that deadline. A withdrawn holder holds nothing until its next successful draw. An outage then shows as lost availability, where a duplicate item would have gone unnoticed, and a member cut off from DEAD keeps serving for at most one epoch plus the quarantine before it withdraws.

## Timing

`JitteredScheduler` moves each holder at its own deadline: the time of its last draw, plus its interval *I*, plus a jitter *J* drawn from DEAD uniformly in [0, *R*], where *R* is `jitter_s` and defaults to a quarter of the longest holder interval. The holders of one member therefore move independently, and watching one of them says nothing about when the others move. `jitter_s=0` selects the shared poll of earlier versions, every 1.0 to 1.5 s, in which holders that once move together keep moving together. The scheduler wakes when the next holder falls due, and in any case after a delay of 0.5 to 1.0 s drawn from DEAD, so a DEAD outage reaches the member's health within one wake even when no holder is due. At each wake it renews the lane lease if a renewal is due, moves the holders that are due and checks every holder against `safe_until()`. On the wall clock it repeats that check after every blocking call to DEAD, and it starts no new draw once 1 s of the wake has passed, resuming with the next holder at the following wake.

When DEAD cannot be reached, scheduler jitter falls over to the OS generator, which is as unpredictable for a local delay, and the fail-over is recorded in the member's health; it never falls back to Python's `random`.

A VM or container restored from a snapshot resumes with its holders' last draw times, so two copies of one member would move their holders at the same moments. The scheduler redraws every holder's deadline from DEAD when it starts and whenever it detects a restore: a jump of more than 2 s between the wall clock and the monotonic clock (a heuristic, since hypervisors correct guest time differently), or a call to `request_restore()` from a signal handler or an admin endpoint, for instance, or a lease fork ([Leased lanes](#leased-lanes)). These redraws never fall over to the OS generator, since a restored copy may share the kernel generator's state with its original. At start the scheduler retries DEAD for `startup_timeout_s` (10 s) and then refuses to start. After a restore it tries DEAD once, and if that fails the old deadlines stay and `restore` reports failing in the member's health.

## Static lanes

With static lanes, the member's id is its lane and the lane count is the fleet size, which suits a fixed fleet with ids from 0 to *k*−1. To catch a DEAD started with a different secret, set `secret_id` in `CoordinationParams` to the secret's id, which `python -m dead.service.epochs --secret-id <hex>` prints. Keys from any other secret then raise `CoordinationSplit` at the member's first draw, and the member draws nothing in that scope until it restarts. Static lanes cannot tell two copies of a member apart: a snapshot clone keeps the original's id and so its lane.

## Leased lanes

With `configure(params, leased=True)` and a `LaneLease`, a member leases any free lane of the scope from DEAD and renews it at a third of the lease TTL (90 s by default), with a counter it increments on every attempt. DEAD accepts any counter above the last one it saw, so a retry after a lost response is not mistaken for a clone. A snapshot clone carries the original's token and counter, and as both copies renew, one of them presents a counter DEAD has already seen, usually at the second renewal after the clone was made. DEAD then revokes the lease: one copy hears `forked` at once and the other `lost` at its next renewal, and both withdraw their holders, lease again in different lanes and redraw their deadlines. The redraw goes through the lease's `on_fork` callback, which `JitteredScheduler` connects to `request_restore()` unless the application has set its own. Each lease also sets the member's instance tag, a hash of the lease token that is mixed into every draw's context, so the two copies draw differently from then on even if the kernel generator was cloned with them.

A lane that has just changed hands may still carry its previous holder's items. DEAD returns a `usable_from` time with every grant: immediately after a clean release, the lease's expiry plus `stale_s` (10 s by default) after a lapse, and the time of revocation plus the TTL and `stale_s` after a fork. A member that cannot reach DEAD to renew keeps serving until one poll before its own expiry, which it measures from when it sent the request and so is never after DEAD's, and then withdraws.

Every acquire and renewal carries the member's coordination fingerprint, a hash of the key source, the pool and the lane parameters. DEAD refuses a lane (`mismatch`) to a member whose fingerprint differs from that of the scope's current holders, since it would compute different lanes. Each scope has one lease authority, a single DEAD instance. After a restart the authority has lost its lease table while members may still hold their lanes, so for one TTL it refuses new leases (`restarting`) and returns each lane to the first member that renews it. Set `DEAD_LEASE_FRESH=1` only on a first start, when no member holds a lease.

## Health

How a member reacts when DEAD fails depends on what it needed DEAD for. Epoch keys and leases have no local substitute, because they must be shared: draws stop and holders are withdrawn before their items stop being safe. Scheduler jitter has an equal local substitute and falls over to the OS generator. Restore redraws have none (a clone may share the OS generator's state), so the scheduler refuses to start without DEAD, and after a restore it keeps the old deadlines and reports the failure.

`Health` records every failure, fail-over and withdrawal by source (`allocation`, `jitter`, `start_offset`, `restore`, `lease`, `dead_reseed`, or any name the application adds), logs at CRITICAL on each change into a failing state, and reports `healthy`, `degraded` or `withdrawn`. `health.snapshot()` is the record to serve at the member's own `/health`.

DEAD reports on itself in the same way. Its `/health` answers 503 when the reseeder has stopped or has not reseeded for five worst-case periods, and every entropy and key response carries the same status as `dead_health`, which a member records under `dead_reseed` on its next call. A degraded DEAD keeps serving, because every output already takes fresh bytes from the OS generator: a stopped reseeder is a failure of policy to report, not a reason to stop.

## Where each part lives

| Concept | Public API |
|---|---|
| Pool, holders, drawing, withdrawal | `CoordinatedPool`, `Holder` |
| Lane parameters and their checks | `CoordinationParams`, `quarantine_s`, `max_gap_s`, `dead check-config` |
| Partition and keyed stream | `DriftingLanePartition`, `KeyedStream` |
| Timing and restore | `JitteredScheduler`, `MAX_POLL_GAP_S` |
| Leased lanes | `LaneLease`, `LaneMember`, `LeaseConflict` |
| Entropy and keys from DEAD | `DeadEntropyProvider`, `SecretsProvider`, `EntropyProvider`, `CoordinationSplit` |
| Talking to DEAD | `DeadClient`, `LocalDead`, `DeadUnavailable`, `DeadAuthError` |
| Health | `Health` |
| Simulation | `dead.sim.FleetSim`, `SimConfig`, `dead sim` |

Each name carries a docstring with its arguments and behaviour.

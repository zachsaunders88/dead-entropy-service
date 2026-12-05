# Threat model

DEAD addresses failures in how replicas use randomness, not in the randomness itself. Its outputs take their unpredictability from the operating system's generator (every output mixes in fresh OS bytes), and DEAD claims nothing stronger about their quality. What it adds is coordination, timing and reporting around those outputs. Terms are defined in [concepts.md](concepts.md).

## Adversary and faults

The adversary is an outsider who watches the service: which items holders hold over time and when they move, as an attacker scanning a moving target defence would. The adversary wants to predict a future item or the time of a holder's next move, or to find that two members hold one item.

DEAD also guards against faults with no adversary behind them, which in a replicated service are at least as likely to cause collisions or predictability. These are members cloned from one snapshot, members whose clocks or configuration disagree, a DEAD instance that restarts or changes its secret, a DEAD that cannot be reached, and a reseeder that stops.

## What DEAD provides

**No collisions within a scope.** Members never hold the same item at the same time, provided the assumptions below hold. The guarantee rests on the lane partition and the quarantine, not on the quality of any member's generator.

**Unpredictable items and times.** An observer who does not hold a scope's epoch keys cannot compute the lanes, and within a lane each choice uses fresh entropy from DEAD. Each holder moves at its own time drawn from DEAD, so the moves of one holder reveal nothing about the others. This does not hold with `jitter_s=0`, which selects the shared poll of earlier versions: holders that once move together keep moving together, and watching one holder shows when the others move.

**Detection of clones.** Under leased lanes, two copies of a member made from one snapshot are detected at a lease renewal, usually the second after the copy was made. Both copies then lease separate lanes, and their draws differ from then on because each copy mixes its own lease into its draw context. A restore that the scheduler detects (a jump between the wall and monotonic clocks, which is a heuristic since hypervisors correct guest time differently, or an explicit `request_restore()`) redraws every holder's deadline at the next wake if DEAD answers; otherwise the old deadlines remain and `restore` reports failing. A lease fork triggers the same redraw, since `JitteredScheduler` connects the lease's `on_fork` to it unless the application has set its own.

**No silent degradation.** Each of the following failures reaches a health record that monitoring can read.

| Failure | Signal | Effect on the member |
|---|---|---|
| DEAD unreachable | `allocation` or `lease` failing; `jitter` failing over to the OS generator | Holders withdrawn before their items stop being safe; the lease dropped one poll before it expires |
| DEAD's reseeder stops or stalls | DEAD's `/health` 503 (`reseeder_dead`, `reseed_stale`); `dead_reseed` failing on each member at its next call | None: outputs still take fresh OS bytes |
| DEAD's secret or epoch length changes under a member | `CoordinationSplit` | Every holder withdrawn until the member restarts |
| Member with another secret or other lane parameters (leased lanes) | Lease refused (`mismatch`), recorded under `lease` | That member's holders stay withdrawn |
| Snapshot clone (leased lanes) | Lease `forked` or `lost` | Both copies withdraw, lease again and redraw their deadlines |
| Lease authority restarts | New leases refused (`restarting`) for one TTL | Members that renew keep their lanes |
| Token refused | `DeadAuthError`, treated as DEAD unreachable | As for DEAD unreachable |

## Assumptions

The collision guarantee holds only under the following assumptions. Each says whether the library checks it.

- Every member of a scope uses epoch keys from the same secret and the same pool and lane parameters. Under leased lanes the coordination fingerprint enforces this, against whichever fingerprint the first member to lease into an empty scope presented, so a misconfigured member that leases first is the one that gets through and the others are refused. Under static lanes the library checks the secret only if `CoordinationParams.secret_id` pins it, and nothing compares the pools or parameters of static members.
- Static member ids are distinct. Two static members configured with the same id share a lane, and nothing detects it.
- Members are not cloned under static lanes. A clone keeps its original's id and so its lane, and nothing detects it.
- The quarantine covers the longest gap between two draws of a holder plus twice the skew, the largest offset of any member's clock from true time, and the skew in practice remains within the value used to compute it. `JitteredScheduler` refuses a quarantine that does not cover the gap its schedule allows, but nothing measures the skew.
- No scheduler step takes longer than the poll gap minus twice the skew. Withdrawal, unlike the quarantine, makes no allowance for skew: a member judges `safe_until` on its own clock and the item's next owner admits the item on its own. If the old owner's clock runs behind, the new owner's runs ahead, and one step takes longer than that, both can hold the item for up to twice the skew. Nothing checks this. Subtracting twice the skew from `safe_until` would remove the gap.
- The member's scheduler is never stalled for longer than one poll gap. Withdrawal happens only when the scheduler runs, so a process paused by garbage collection, CPU starvation or a VM suspend that leaves the clocks in step keeps its items past their safe time. Nothing detects such a stall.
- The drift window mixes the pool (*W*·*S* ≥ *n* ln *n*), which `CoordinationParams` enforces.
- One DEAD instance is the lease authority for a scope, and `DEAD_LEASE_FRESH=1` is set only when no member holds a lease. Setting it on a restart allows the authority to hand out lanes that members still hold.
- DEAD and the members are honest. The library coordinates members that follow the protocol; it does not enforce the lanes against one that does not.

The unpredictability of items and times further assumes that the epoch secret and the scope's keys remain secret, that the channel between members and DEAD is confidential (TLS), that `jitter_s` is not 0, and that the OS generator on the DEAD host is sound.

## What DEAD does not protect against

**A leaked secret or leaked keys.** Anyone holding the epoch secret computes every key, and anyone holding a scope's recent keys computes its lanes. They still cannot predict the choice within a lane, which uses fresh entropy, but they learn which items each member can hold and when items change lane. Set `DEAD_TOKENS_FILE`, so that only a scope's token can fetch its keys or leases, and serve over TLS. Without the file DEAD serves keys and leases to any client. Without TLS, keys, tokens and the entropy values themselves cross the network in the clear, so an observer of that traffic reads each chosen item and each delay.

**A compromised member.** A member holds its scope's token, so it can fetch the keys and compute every member's lanes. DEAD does not know which items a member holds, so a member that ignores its lane can take any item, and a member's own health record reports only what that member chooses to report.

**A compromised DEAD.** DEAD holds the secret, serves every key and supplies the entropy for every choice and every delay. It is trusted completely.

**Loss of availability.** Failing closed is deliberate: when DEAD cannot be reached, members withdraw holders rather than risk a collision, so an attacker who can cut members off from DEAD can take holders out of service. The lease table can be exhausted as well. Any client when authentication is off, or any holder of the scope's token when it is on, can lease every lane (`full`), lease first into an empty scope with a false fingerprint so that honest members are refused (`mismatch`), or renew lanes during the restart grace period. Key serving can be replicated across instances that share the secret, but leasing cannot: the service keeps its lease table in one process. `create_app(lease_store=...)` accepts an external store that implements `LeaseStore`, but none ships with the library, and `dead-service` always keeps the table in its own process.

**The window before a clone is detected.** Between the moment a member is cloned and the lease renewal that detects it, the two copies share a lane and do not know of each other's holders, so they can draw the same item. Members renew every third of the TTL (30 s with the defaults), and the copy that renews second is refused, usually within one renewal period of the clone. A restore hook called by the platform at the moment of the restore, or a clock jump the scheduler sees, redraws deadlines sooner, but only a new lease separates the lanes.

**Traffic analysis.** A member calls DEAD before each draw and at every wake. With TLS an observer of that traffic still sees its timing. Under per-holder timing the scheduler also calls DEAD every 0.5 to 1.0 s, so a draw is not the only call, but DEAD makes no attempt to hide traffic patterns.

**Weaknesses in the OS generator, and side channels on the DEAD host.** They are outside the library's scope.

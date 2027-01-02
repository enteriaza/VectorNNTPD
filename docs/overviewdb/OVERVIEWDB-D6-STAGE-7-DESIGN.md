# OverviewDB D6 Stage 7 — Fenced locator-shard movement design

**Date:** 2026-12-24
**Status:** Stage 7 design recorded against the accepted Stage 1–6 contracts. The project owner authorised Stage 7 implementation on 2026-12-24. Stage 8 and D8 remain unauthorised. D6 remains incomplete.

Authoritative contracts:

- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-3-DESIGN.md`](OVERVIEWDB-D6-STAGE-3-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-4-DESIGN.md`](OVERVIEWDB-D6-STAGE-4-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-5-DESIGN.md`](OVERVIEWDB-D6-STAGE-5-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-6-DESIGN.md`](OVERVIEWDB-D6-STAGE-6-DESIGN.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)
- [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md) — D6-3 and R3

This document records the Stage 7 contract. Historical Stage 1–6 audit and implementation records are unchanged.

## Objective

Move one physical locator shard from its current OverviewDB owner to another registered OverviewDB server. Membership references keep exact Message-ID octets, canonical newsgroup octets, `PartitionId`, and the original `ulong` article number. Bucket mapping and hashing are unchanged. Partition logs are not moved, copied, or rewritten.

MySQL primary remains ownership, generation, lifecycle, bucket-map, and movement-state authority. Partition logs remain membership authority. The locator remains derived.

## Single-owner rule

At every point there is exactly one authoritative writable owner, or no writable owner while the shard is quiesced or unavailable.

- Destination staging is never authoritative.
- The source remains the recorded owner until the catalogue switch commits.
- The destination is not the recorded owner before that commit.
- After the commit, the source generation is stale and the destination uses the new generation.
- After the switch, recovery completes destination activation or leaves the shard unavailable. Ownership is never rolled back automatically.

R3 is binding: quiesce and drain the source, finish destination catch-up, then switch catalogue ownership. The source does not keep writing until after the switch.

The catalogue ownership switch is the linearisation point.

## Why schema version 5 is required

Schema version 4 stores `destination_server_id` and `movement_source_generation`, and it can store `Copying` and `Quiescing`. It cannot store a durable movement identity or distinguish Preparing, Copying, Quiescing, Drained, CaughtUp, Switched, Activated, Completed, Failed, and Cancelled. Stage 7 therefore adds `overviewdb_locator_movements` and raises `schema_version` to 5. There is no in-process production migrator. Operators apply the version-5 DDL.

## Movement state machine

| Durable phase | Shard state | Owner | Writable | Lookup |
|---|---|---|---|---|
| Preparing / Copying | `Copying` | Source | Source | Source |
| Quiescing | `Quiescing` | Source | None | Stage 3 lookup serving remains true while writes drain |
| Drained | `Unavailable` | Source | None | Fail closed |
| CaughtUp | `Unavailable` | Source | None | Fail closed |
| Switched / Activated | `Unavailable` | Destination, generation + 1 | None | Fail closed |
| Completed | `Open` | Destination | Destination | Destination |
| Failed / Cancelled before switch | Restored `Open` when the source store is still valid; otherwise `Unavailable` | Source | Source only after restored `Open` | Same |

`Copying` remains writable by the source so publication can continue during the initial copy. After source drain, lookup and writes fail closed until destination activation.

## Protocol

Cross-server copy requires an OVDL extension. Version 1 therefore adds:

- `ExportShard` — source pages locator membership references
- `MovePrepare` — destination creates isolated staging
- `MoveApply` — destination writes a staging page
- `MoveVerify` — destination validates staging identity and assignment
- `MoveActivate` — destination publishes staging after the switch

`CopyShard` remains rejected. Membership UpsertConfirm, LookupMessageId, and ExportMemberships are unchanged.

Staging lives at `{DataDirectory}/locator-move/{shardId:x16}/`. Authoritative storage remains `{DataDirectory}/locator/{shardId:x16}/`. Staging is opened with `LocatorShardStore.OpenDirectoryAsync` and its own `writer.ovlk`. Staging is never attached to `LocatorShardHost`.

## Fencing

`overviewdb:l:{shardId}` remains the distributed ownership fence. `writer.ovlk` remains the local writer lock. Partition named locks are never used as locator fences.

The control fence is acquired for catalogue transitions and the ownership switch. It is released during the initial copy so the source can remain writable. If a movement fence is lost, that attempt fails closed and is not continued on a reconnected session. A later retry is a new controlled attempt against the durable movement row.

## Sequence

1. Read the primary. Verify source owner, registered destination, movable `Open` state, and that the destination is not already the owner.
2. Acquire the source control fence. Insert or reuse the unresolved movement identity. Record destination and source generation. Transition to `Copying`.
3. Ask the destination to prepare staging.
4. Release the fence. Copy source membership references to destination staging. The source may still accept writes.
5. Re-acquire the source control fence. Transition to `Quiescing`. Drain in-flight source writes.
6. Final catch-up copy. Verify exact `(canonical newsgroup, exact Message-ID) -> (PartitionId, article number)` equality. Reject conflicts and destination-only differences.
7. Transition to `Unavailable`.
8. In one primary transaction, with the fence still held: verify source owner, generation, destination, movement identity, drained/caught-up phase, and unchanged bucket map; set destination owner, generation + 1, `Unavailable`, `store_initialized = 0`.
9. If the commit response is lost, read the live primary and the durable movement identity. Do not infer commit from the client response.
10. Destination opens the published store, validates it, confirms live owner and new generation, attaches the shard, marks it initialised, transitions to `Open`, and records `Activated`.
11. Destination then records `Completed`. Restart after activation but before completion recovers by completing the already-open destination shard.
12. Source detaches the old local store. The source copy is no longer authoritative.

## Recovery

Restart reads the live movement row and current ownership before acting.

- Before the switch, a retry may resume copy or catch-up from a verifiable durable phase, or leave the shard unavailable.
- Staging files never prove completion.
- After the switch, recovery may only complete destination activation. It never restores the source as owner.
- Destination activation failure after the switch leaves the shard unavailable.

## Cancellation

Cancellation before the switch may restore source `Open` only after the source store is still valid and still owned. Cancellation after the switch is refused. Ownership is not reversed.

## Runtime behaviour

- Before quiescence, the source continues normal lookup and publication.
- During quiescence and catch-up, writes are not acknowledged without durable locator confirmation. Publication fails closed.
- The destination does not serve lookup or publication before activation.
- After the switch, the source fails closed. Clients resolve the new owner from the MySQL primary. There is no last-known-good endpoint fallback.
- `NotFound` is never returned because a shard is moving or unavailable.
- Other shards continue operating.
- Stage 4 membership ACK and Stage 5 group-less lookup keep their existing durability and fail-closed rules.

## Operational API

`IOverviewLocatorMovement.MoveAsync(shardId, destinationServerId)` starts or resumes one movement. `TryGetProgress` returns a snapshot. `TryCancel` cancels only before the switch.

The host watches `{DataDirectory}/control/locator-move.request`.

## Out of scope

Stage 8 measurement, partition movement or split, bucket remapping, hash changes, automatic rebalancing, replication, TLS/mTLS, NNTP `OVER <message-id>`, Reader distributed query aggregation, and D8.

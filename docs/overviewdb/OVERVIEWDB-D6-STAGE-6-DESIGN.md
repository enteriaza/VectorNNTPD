# OverviewDB D6 Stage 6 — Locator rebuild and consistency repair design

**Date:** 2026-12-24
**Status:** Stage 6 design recorded against the accepted Stage 1–5 contracts. The project owner authorised Stage 6 implementation on 2026-12-24. Stage 7, Stage 8, and D8 remain unauthorised. D6 remains incomplete.

Authoritative contracts:

- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-3-DESIGN.md`](OVERVIEWDB-D6-STAGE-3-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-4-DESIGN.md`](OVERVIEWDB-D6-STAGE-4-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-5-DESIGN.md`](OVERVIEWDB-D6-STAGE-5-DESIGN.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)
- [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md)

This document records the Stage 6 contract. Historical Stage 1–5 audit and implementation records are unchanged.

## Objective

Rebuild one unavailable or damaged locator shard from the complete authoritative partition inventory. The locator is derived. Partition logs and their membership records remain membership authority. MySQL primary remains placement, ownership, generation, bucket-map, and shard-lifecycle authority.

A rebuilt shard becomes `Open` only after completeness, ownership, generation, storage durability, and catalogue publication have all been verified. An incomplete, interrupted, ambiguous, or unverified rebuild remains unavailable.

Stage 6 does not move locator shards, remap buckets, move or split partitions, rebalance, replicate, add TLS/mTLS, redesign group-less lookup, implement NNTP `OVER <message-id>`, or start D8.

## Authority model

- Partition logs and authoritative partition membership records determine membership existence and article-number assignment.
- MySQL primary determines partition inventory, partition ownership and generation, locator shard ownership, bucket mapping, and shard lifecycle state.
- Locator logs are derived membership references.
- Rebuild never invents a membership or article number.
- A locator reference never overrides an authoritative partition record.
- A missing locator reference is never proof that a partition membership does not exist.
- Last-known-good catalogue data is never used to authorise rebuild or publication.
- The partition named lock `overviewdb:p:{partitionId}` is never a locator-shard fence.

No second membership store, replication, consensus, Raft, etcd, or second writable owner is introduced.

## Authoritative inventory

Schema version 4 has no catalogue snapshot token. Inventory is every `overviewdb_partitions` row visible on the MySQL primary at enumeration time, including:

- `Creating` replacements
- `Open` tails
- `Sealed` partitions, including draining and drain-complete predecessors
- `Copying` and `Switching` rows if present
- `Retired` rows if present
- replacement-tail partitions

Scanning only current `Open` tails is insufficient. A membership stored on a sealed predecessor keeps that predecessor `PartitionId`.

A partition is excluded only when it is no longer present in the live catalogue. Stage 6 does not treat a successful TCP connection, an empty export, or a missing local directory as proof of emptiness, except for a `Creating` partition whose local directory does not yet exist. That `Creating` case is confirmed empty because the replacement has not been published.

Any other missing, unreadable, unreachable, or unverified partition makes the rebuild incomplete.

## Inventory consistency

Schema version 4 cannot freeze a catalogue snapshot. Stage 6 uses detect-and-invalidate:

1. Enumerate every partition and the complete 65,536-row bucket map on the original locator-shard fence connection.
2. Reconstruct memberships from that inventory.
3. Re-enumerate partitions and buckets on the same fence.
4. Re-read every partition's `LastCommittedLogSeq` and mapped membership identities.
5. Repeat the catalogue fingerprint and membership scan immediately before `Open`.

Any change of partition identity, owner, generation, state, drain state, bucket mapping, log watermark, or mapped membership identity invalidates the attempt. An in-memory list observed only at the start is never treated as authority. A partition created or changed during rebuild cannot be silently omitted.

Membership publication for a Message-ID that maps to the rebuilding shard cannot receive a durable locator ACK while the shard is unavailable. A partition record may still become durable before locator confirmation. The membership re-scan detects that watermark change and fails the attempt closed. A later retry reconstructs the durable partition membership.

## Rebuild fencing and ownership

Rebuild targets one physical locator shard.

1. Read the live shard owner and generation from the MySQL primary.
2. Reject a non-local owner and reject `Copying` or `Quiescing`.
3. Acquire `overviewdb:l:{shardId}` with the control fence and hold that exact connection for the attempt.
4. Confirm the lock on that connection before catalogue reads, state transitions, and publication.
5. Detach the local shard store so lookup and writes cannot treat it as available.
6. Transition `Unavailable`, then `Rebuilding`, on the held fence.
7. After fence loss, fail the current attempt closed. Do not reconnect and continue under a newly acquired lock.

`MarkLocatorShardStoreInitialized` and rebuild state transitions run on the held fence so a second `GET_LOCK` cannot deadlock the original session.

## Reconstruction rules

For each inventoried partition:

- Resolve the live owner, generation, and locator endpoint.
- Read recovered memberships bounded by `LastCommittedLogSeq`.
- Compute `LocatorHash.BucketId` from exact Message-ID octets.
- Include the membership only when the live bucket map selects the target shard.
- Preserve exact Message-ID octets, canonical newsgroup octets, `PartitionId`, and the original `ulong` article number.
- Do not store `ServerId` in the locator record.
- Do not use runtime `GetHashCode()` or another hash algorithm.

Membership identity is `(canonical newsgroup, exact Message-ID)`.

- Identical duplicate references collapse.
- A conflicting `PartitionId` or article number for the same identity fails the rebuild.
- Distinct Message-IDs that share a fingerprint remain independent.
- The same Message-ID in different newsgroups remains independent.
- Independent memberships on different partitions remain independent unless they share the same membership identity.

Local partitions are read through `OverviewPartition.ListMemberships`. Remote partitions are read through `OVDL` `ExportMemberships` pages. Export pages must keep a stable partition generation and `LastCommittedLogSeq`.

## Staging and publication

Authoritative storage remains `{DataDirectory}/locator/{shardId:x16}/`. Staging is `{DataDirectory}/locator-rebuild/{shardId:x16}/`. The previous live directory is retained as `{live}.previous` until `Open` succeeds.

The existing `writer.ovlk` exclusivity model is preserved. Staging uses `LocatorShardStore.OpenDirectoryAsync`. Two writable authoritative stores for the same shard are not permitted. The only existing locator directory is not deleted before a verified replacement is ready.

Publication sequence:

1. Confirm or mark the target shard `Unavailable`.
2. Establish fenced rebuild ownership and transition to `Rebuilding`.
3. Discard leftover staging from an earlier attempt.
4. Build isolated replacement storage and append reconstructed frames.
5. Flush through the existing durability abstraction.
6. Re-verify catalogue inventory and membership watermarks.
7. Reopen staging, validate frames, sidecar, in-memory index, exact lookup, and bucket mapping.
8. Write `rebuild.ovlc` only after that verification. Presence of this file is never sufficient to mark `Open`.
9. Rename the live directory to `{live}.previous` when it exists, then move staging to the live path, then flush the parent directory.
10. Reopen the published directory, verify reconstructed references, and attach it under normal writer exclusivity.
11. Confirm the original fence, re-verify inventory and memberships, confirm owner, generation, and `Rebuilding`.
12. Mark store initialised on the held fence if needed.
13. Transition to `Open` only after those checks succeed.
14. Delete `{live}.previous` only after `Open`.

Windows and the current storage abstraction do not provide a single atomic directory swap. Publication is an ordered rename while the shard is detached and not lookup-serving. If the process stops after the live directory was renamed aside and before staging became live, the catalogue remains unavailable. A later attempt reconstructs from partition logs. Power-loss durability is not claimed beyond the existing flush and directory-flush abstractions.

If any step fails, the shard remains unavailable. A failed attempt must not leave the catalogue claiming `Open` while local storage is incomplete or missing.

## Crash recovery

Restart never infers completion from staging files or from `rebuild.ovlc`.

| Boundary | Restart action |
|---|---|
| Before staging exists | Discard nothing authoritative. Start a new fenced attempt. |
| During segment creation or frame append | Discard staging. Keep the previous live directory. Start again. |
| After append, before flush | Discard staging. Start again. |
| After flush, before inventory completion | Discard staging. Start again. |
| After inventory completion, before validation | Discard staging. Start again. |
| After validation, before publication | Discard staging. Start again. |
| During storage publication | Catalogue remains unavailable. Retry reconstructs from partitions. |
| After publication, before `Open` | Validate or replace the published directory on a new fenced attempt. |
| After `Open`, before the caller observes success | Fail-closed handling marks the shard unavailable if the attempt did not complete. Retry is a new fenced attempt. |

There is no background retry loop that can promote an incomplete shard. Process restart of an `Unavailable` or `Rebuilding` shard does not open that shard for lookup.

## Cancellation

`IOverviewLocatorRebuild.TryCancel` and the rebuild cancellation token fail the current attempt closed. Cancellation never marks the shard `Open`. Disconnect of an operator caller does not mark the shard `Open`. The operator request processor never retries a failed attempt automatically.

## Runtime behaviour while rebuilding

While the target shard is `Unavailable` or `Rebuilding`:

- Group-less lookup fails closed and does not return `NotFound`.
- `OVDL` lookup does not return confirmed absence.
- `OVDL` membership publication does not succeed.
- Membership ACK does not bypass locator durability.
- Journal `Committed` is not written for an incomplete membership.
- Existing durable partition records remain intact.
- Other locator shards continue operating.

The OverviewDB process is not stopped for a single-shard rebuild.

## Consistency verification

Before `Open`, Stage 6 verifies:

- every required partition was enumerated
- every required partition read completed
- partition owner, generation, and state remained stable under the chosen mechanism
- every reconstructed reference has valid identity fields
- every reference maps to the target shard under the verified bucket map
- no conflicting membership assignment exists
- rebuilt frames, sidecar, and in-memory index are valid
- exact Message-ID lookup does not confuse hash collisions
- reconstructed membership counts are internally consistent with exact identity comparison
- owner, generation, and bucket mapping remain valid
- the original fence is still held

Matching record counts alone are not proof of correctness.

## Operational API

`IOverviewLocatorRebuild` is the in-process production API:

- `RebuildAsync(shardId)` targets an explicit shard
- `TryGetProgress(shardId)` returns a snapshot without exposing mutable coordinator state
- `TryCancel(shardId)` requests fail-closed cancellation

The host also watches `{DataDirectory}/control/locator-rebuild.request` and writes `{DataDirectory}/control/locator-rebuild.status`. The request names one shard identity. Concurrent rebuilds of the same shard are rejected. A non-local owner is rejected. Outcomes are `Completed`, `Failed`, `Cancelled`, or `Indeterminate`.

## Observability

Structured logs record shard identity, generation, outcome, partition counts, reconstructed references, duplicate counts, duration, and a bounded failure reason. Metrics record attempts, duration, outcomes, partitions enumerated and verified, reconstructed references, duplicates, conflicts, and verification failures. Labels never include Message-ID, newsgroup, article number, producer identity, or partition identity. Full Message-ID values are not logged.

## Security limitations

- MySQL primary remains the catalogue authority.
- Source-IP allowlisting remains network admission only. It is not cryptographic authentication.
- Stage 6 does not add TLS or mTLS.
- Locator and partition endpoints remain restricted to trusted networks.
- Remote membership export data is validated.
- Network and collection allocations remain bounded by existing RPC frame limits.
- Remote errors do not include filesystem paths.

## Out of scope

Stage 7 shard movement, Stage 8 measurement, locator bucket remapping, partition movement or split, automatic rebalancing, replication, TLS/mTLS, group-less lookup redesign, NNTP `OVER <message-id>`, Reader distributed query aggregation, and D8.

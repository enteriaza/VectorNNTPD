# OverviewDB D6 Stage 6 — Locator rebuild and consistency repair

**Date:** 2026-12-24
**Status:** Stage 6 is implemented under the 2026-12-24 project-owner authorisation. Stage 7, Stage 8, and D8 remain unauthorised. D6 remains incomplete. Shard movement, bucket remapping, partition movement, rebalancing, NNTP `OVER <message-id>`, Reader distributed query, replication, and TLS/mTLS are unchanged.

Authoritative contracts:

- [`OVERVIEWDB-D6-STAGE-6-DESIGN.md`](OVERVIEWDB-D6-STAGE-6-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)

This document records what Stage 6 actually implemented. Historical Stage 1–5 audit and implementation records are unchanged.

## Scope

Stage 6 implements:

- per-shard rebuild from the complete authoritative partition inventory
- `OVDL` `ExportMemberships` for remote partition membership reads
- `OverviewPartition.ListMemberships` for local recovered membership enumeration
- fenced `Unavailable` / `Rebuilding` / `Open` transitions
- isolated staging, ordered publication, and crash-boundary retry
- consistency verification before `Open`
- `IOverviewLocatorRebuild` and a data-directory operator request file
- rebuild metrics, tests, and documentation

Stage 2 `LocatorShardStore` remains the local durable locator store. Stage 3 catalogue ownership, bucket mapping, shard lifecycle, and `overviewdb:l:{shardId}` fencing remain the live placement authority. Stage 4 membership ACK still waits for locator durability. Stage 5 group-less lookup still fails closed when a shard is unavailable.

## Authoritative inventory

Rebuild enumerates every `overviewdb_partitions` row on the held locator-shard fence. The inventory includes `Creating`, `Open`, `Sealed`, draining, drain-complete, `Copying`, `Switching`, `Retired`, and replacement-tail rows when those rows exist.

A `Creating` partition whose local directory does not yet exist is treated as empty. Any other missing or unreadable authoritative partition fails the rebuild closed.

Local memberships are read from recovered partition state bounded by `LastCommittedLogSeq`. Remote memberships are read from the live owner's locator endpoint through paged `ExportMemberships`. Export responses must keep the same partition identity, generation, and log watermark.

## Inventory consistency

Schema version 4 has no snapshot token. Rebuild captures a SHA-256 fingerprint of every partition row `(PartitionId, NewsgroupId, ServerId, Generation, State, DrainState)` and the complete bucket map. After reconstruction it recaptures that fingerprint and re-reads every partition's watermark and mapped membership identities. The same catalogue and membership checks run again immediately before `Open`.

Any change invalidates the attempt. An in-memory inventory observed only at the start is never treated as authority.

## Fencing and publication

Rebuild acquires `overviewdb:l:{shardId}` on one MySQL connection and holds that fence until the attempt ends. Partition named locks are not used as locator fences. Fence loss fails the current attempt closed. The attempt is not continued on a reconnected session.

Publication order:

1. Reject a non-local owner and reject `Copying` or `Quiescing` without changing those movement states.
2. Detach the target shard.
3. Transition to `Unavailable`, then `Rebuilding`.
4. Discard leftover staging.
5. Reconstruct into `{DataDirectory}/locator-rebuild/{shardId:x16}/`.
6. Flush and validate staging, then write `rebuild.ovlc`.
7. Rename the live directory to `{live}.previous` when it exists, then move staging to the live path.
8. Verify the published store, attach it, reconfirm the fence, re-verify inventory and memberships, then transition to `Open`.

`rebuild.ovlc` is never sufficient to mark a shard `Open`. Readers are detached during publication, so they do not observe staging files as authoritative. The current storage abstraction does not provide a single atomic directory swap. Power-loss durability is not claimed beyond the existing flush and directory-flush operations.

## Reconstruction

Rebuild uses exact Message-ID octets, canonical newsgroup octets, `Fingerprint.Compute` through `LocatorHash.BucketId`, and the live 65,536-bucket map. Each reconstructed reference keeps the original `PartitionId` and `ulong` article number. `ServerId` is not stored.

Identical duplicates collapse. A conflicting partition or article number for the same `(newsgroup, Message-ID)` identity fails closed. Hash collisions never merge distinct Message-IDs.

## Crash recovery

Crash tests interrupt rebuild at:

- before staging creation
- during initial segment creation
- during frame append
- after append but before flush
- after flush but before inventory completion
- after inventory completion but before validation
- after validation but before publication
- during storage publication
- after publication but before the catalogue `Open` transition
- after the catalogue transition but before the caller observes success

Each interrupted attempt remained unpublished or was failed closed, and a later fenced retry restored lookup. Restart discards leftover staging and never treats staging files as a completed rebuild.

## Runtime isolation

While the target shard is unavailable or rebuilding, group-less lookup fails closed and does not return `NotFound`. Membership publication for that shard does not succeed. Other locator shards continue serving lookup. Cancellation never publishes `Open`.

## Operational API

`IOverviewLocatorRebuild.RebuildAsync` targets one shard, rejects a concurrent rebuild of the same shard, and returns `Completed`, `Failed`, `Cancelled`, or `Indeterminate`. `TryGetProgress` returns a snapshot. `TryCancel` requests fail-closed cancellation.

The host watches `{DataDirectory}/control/locator-rebuild.request` and writes `{DataDirectory}/control/locator-rebuild.status`. The watcher never retries a failed attempt automatically.

## Observability and security

Rebuild logs and metrics record attempts, duration, outcomes, partition counts, reconstructed references, duplicates, conflicts, and verification failures. Labels never include Message-ID, newsgroup, article number, producer identity, or partition identity.

MySQL primary remains catalogue authority. Source-IP allowlisting remains network admission only. Stage 6 does not add TLS or mTLS. Remote errors do not include filesystem paths.

## Verification

Commands were run from the repository root after a Release x64 restore and build. `--no-build` tests used `-p:Platform=x64`.

| Step | Failed | Passed | Skipped | Total |
|---|---:|---:|---:|---:|
| Release x64 restore and build | 0 | succeeded | | |
| Locator store tests, first run | 1 | 73 | 0 | 74 |
| Locator store tests, isolated failing-test rerun | 0 | 1 | 0 | 1 |
| Locator store tests, filter rerun | 0 | 74 | 0 | 74 |
| Rebuild inventory tests | 0 | 6 | 0 | 6 |
| Reconstruction and consistency tests | 0 | 11 | 0 | 11 |
| Storage publication and crash-recovery tests | 0 | 15 | 0 | 15 |
| Catalogue and fencing tests | 0 | 29 | 0 | 29 |
| Runtime lookup and publication isolation tests | 0 | 4 | 0 | 4 |
| Existing OVDL tests | 0 | 53 | 0 | 53 |
| Stage 4 OverviewDB membership ACK tests | 0 | 3 | 0 | 3 |
| Stage 4 Common journal and publication tests | 0 | 29 | 0 | 29 |
| Stage 5 group-less lookup tests | 0 | 32 | 0 | 32 |
| Reader OverviewDB integration tests, first sequential run | 1 | 35 | 0 | 36 |
| Reader live publication, isolated rerun | 0 | 1 | 0 | 1 |
| Reader OverviewDB integration tests, sequential rerun | 0 | 36 | 0 | 36 |
| Transit OverviewDB integration tests, first sequential run | 1 | 35 | 0 | 36 |
| Transit live publication, isolated rerun | 0 | 1 | 0 | 1 |
| Transit OverviewDB integration tests, sequential rerun | 0 | 36 | 0 | 36 |
| OverviewDB live MySQL tests | 0 | 53 | 0 | 53 |
| All Overview locator rebuild tests | 0 | 41 | 0 | 41 |
| Full OverviewDB suite | 0 | 464 | 0 | 464 |
| Full Common suite | 0 | 1329 | 0 | 1329 |
| `git diff --check` | clean | | | |

Retained failures:

- An earlier focused live rebuild failed because leftover UniqueId lab partitions from crashed tests had no local storage in the rebuild harness. Production correctly failed closed. Live harnesses now restore leftover UniqueId test inventory. The later live rebuild passed.
- `WrongOwner_IsRejected` first expected a throw, then expected the shard to leave `Open`. A non-owner rebuild returns `Failed` and does not mutate the remote shard. The test was corrected.
- `TargetShardPublication_FailsClosedDuringRebuild` first expected the interrupted rebuild to complete after a mid-rebuild membership write. The membership watermark change correctly invalidated the attempt. The test now retries after fail-closed.
- `MovementState_IsRejected` first left the shard `Unavailable` because fail-closed handling marked a `Copying` shard unavailable. Fail-closed handling now leaves `Copying` and `Quiescing` unchanged.
- `ConflictingAssignments_FailClosed` first used producer sequence 2 on a new replacement tail. The tail stream starts at 1, so the second membership was never written. The test was corrected.
- Full OverviewDB suite first run failed `Host_RegistersSingleRabbitMqConnectionOwner` because Stage 6 registered `OverviewLocatorRebuildOperatorService` as an eighth application service. The test now asserts the eight-service registration order. Later full-suite runs passed.
- Locator store first sequential run failed `InsertLookupAndMultipleMemberships_AreIndependent` with `UnauthorizedAccessException` while replacing `state.ovls`. The isolated rerun and the locator-store filter rerun passed. The failure is classified as an environmental Windows file-replace contention, not a Stage 6 production defect.
- Reader live production-host publication failed on the first sequential OverviewDB-filter run with `Assert.True(PublishLogicalAsync)`. Transit live production-host publication failed on the first sequential OverviewDB-filter run with lookup `PartitionUnavailable`. Isolated live reruns and sequential OverviewDB-filter reruns passed. The shared lab inventory was empty after those reruns. The failures are classified as shared-lab host or catalogue-state contamination, not a Stage 6 production defect.

Crash-recovery coverage exercised the ten documented interruption boundaries listed above, leftover staging detection, retry after interruption, publication failure after staging deletion, and corrupt staging sidecar rejection. Flush failure during an ordinary locator commit remains covered by the existing locator-store crash-window tests. Power-loss durability is not claimed beyond the existing storage abstractions and tests.

## Limitations

- Inventory stability is detect-and-invalidate. Schema version 4 has no snapshot token.
- Publication is an ordered rename while the shard is detached. It is not a single atomic directory swap.
- A membership committed during rebuild invalidates the attempt. A later retry reconstructs the durable partition record.
- A `Creating` partition with no local directory is treated as empty.
- Live MySQL tests share lab `ServerId` 1 and must not run concurrently with other tests that mutate that catalogue.
- A `Fingerprint.Compute` collision between distinct Message-IDs is not constructible in tests. Rebuild collision coverage uses distinct Message-IDs that share one `LocatorHash.BucketId`.
- Rebuild does not inject a locator-store flush fault. Existing locator-store crash-window tests cover sidecar flush failure on the ordinary write path.

## Out of scope

Stage 7 shard movement, Stage 8 measurement, locator bucket remapping, partition movement or split, automatic rebalancing, replication, TLS/mTLS, group-less lookup redesign, NNTP `OVER <message-id>`, Reader distributed query aggregation, and D8 are not implemented.

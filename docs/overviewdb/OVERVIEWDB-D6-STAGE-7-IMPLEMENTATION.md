# OverviewDB D6 Stage 7 — Fenced locator-shard movement implementation

**Date:** 2026-12-24
**Status:** Stage 7 is implemented under the 2026-12-24 project-owner authorisation. Stage 8 and D8 remain unauthorised. D6 remains incomplete. Partition movement, bucket remapping, rebalancing, replication, NNTP `OVER <message-id>`, Reader distributed query, and TLS/mTLS are unchanged.

Authoritative contracts:

- [`OVERVIEWDB-D6-STAGE-7-DESIGN.md`](OVERVIEWDB-D6-STAGE-7-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-3-DESIGN.md`](OVERVIEWDB-D6-STAGE-3-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-4-DESIGN.md`](OVERVIEWDB-D6-STAGE-4-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-6-DESIGN.md`](OVERVIEWDB-D6-STAGE-6-DESIGN.md)
- [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md) — D6-3 and R3

Historical Stage 1–6 audit and implementation records are unchanged.

## What Stage 7 implements

Stage 7 moves one physical locator shard from its current OverviewDB owner to another registered server. Membership references keep exact Message-ID octets, canonical newsgroup octets, `PartitionId`, and the original `ulong` article number. The 65,536 virtual-bucket map and `Fingerprint.Compute` / `LocatorHash.BucketId` are unchanged. Partition logs are not moved, copied, or rewritten.

MySQL primary remains ownership, generation, lifecycle, bucket-map, and movement-state authority. `writer.ovlk` remains the local writer lock. `overviewdb:l:{shardId}` remains the distributed locator fence. Partition named locks are never used as locator fences.

Schema version 5 adds `overviewdb_locator_movements`. There is no in-process production migrator. Operators apply [`../schema/overviewdb-placement-catalogue-v5-upgrade.sql`](../schema/overviewdb-placement-catalogue-v5-upgrade.sql) on an existing version-4 catalogue, or the full [`../schema/overviewdb-placement-catalogue.sql`](../schema/overviewdb-placement-catalogue.sql) on a fresh install. Startup verifies `schema_version = 5` and the movement table.

## Movement state machine

Durable phases: `Preparing`, `Copying`, `Quiescing`, `Drained`, `CaughtUp`, `Switched`, `Activated`, `Completed`, `Failed`, `Cancelled`.

| Durable phase | Shard state | Owner | Writable | Lookup |
|---|---|---|---|---|
| Preparing / Copying | `Copying` | Source | Source | Source |
| Quiescing | `Quiescing` | Source | None | Stage 3 lookup serving remains true while writes drain |
| Drained / CaughtUp | `Unavailable` | Source | None | Fail closed |
| Switched / Activated | `Unavailable` | Destination, generation + 1 | None | Fail closed |
| Completed | `Open` | Destination | Destination | Destination |
| Failed / Cancelled before switch | Restored `Open` when cancellation succeeds; otherwise `Unavailable` | Source | Source only after restored `Open` | Same |

The source remains the only writable owner until the catalogue switch commits. Destination staging under `{DataDirectory}/locator-move/{shardId:x16}/` is never attached as an authoritative shard.

## Protocol

`OVDL` version 1 adds `ExportShard` (5), `MovePrepare` (6), `MoveApply` (7), `MoveVerify` (8), and `MoveActivate` (9). `CopyShard` (4) remains rejected. UpsertConfirm, LookupMessageId, and ExportMemberships are unchanged.

1. Validate source owner, registered destination, and movable state. Record or reuse the durable movement identity. Transition to `Copying`.
2. Destination prepares isolated staging under its own `writer.ovlk`.
3. Source membership references are copied to destination staging. Frames are validated by the existing locator store upsert path. Identical duplicates are accepted. Conflicting assignments fail closed.
4. Source blocks new writes and drains in-flight operations. Catalogue state becomes `Quiescing`, then `Unavailable` after drain.
5. Final catch-up copies the quiesced source again. Verification compares exact `(canonical newsgroup, exact Message-ID) -> (PartitionId, article number)` and a SHA-256 fingerprint of the sorted identities. Record counts alone are not accepted.
6. One primary transaction, with the locator control fence held, verifies source owner, generation, destination, movement identity, `CaughtUp` / `Unavailable`, and a complete bucket map, then sets destination owner, generation + 1, `Unavailable`, and `store_initialized = 0`.
7. If the commit response is lost, the live primary and durable movement identity are read. A client response is never treated as proof of commit. A lost fence is not continued on a reconnected session.
8. Destination publishes staging to `{DataDirectory}/locator/{shardId:x16}/`, opens the store, confirms live owner and new generation, attaches the shard, marks it initialised, and records `Activated`.
9. Destination then records `Completed`. Restart after activation but before completion recovers by completing the already-open destination shard.
10. Source detaches the old local store.

R3 is binding: quiesce and drain the source, finish destination catch-up, then switch catalogue ownership.

## Single-owner guarantee

- Before the switch, the source remains the recorded owner.
- After source quiescence, the source is not writable.
- Destination staging is not authoritative and does not serve lookup or publication.
- After the switch, the source generation is stale and the destination is the only recorded owner.
- Destination lookup and publication start only after activation.
- After the switch, recovery may only complete destination activation. Ownership is never rolled back automatically.
- Two authoritative writable stores for one shard are not opened.

## Recovery and cancellation

Restart reads the live movement row and current ownership before acting. Staging files never prove completion.

- Before the switch, a retry resumes from the durable movement identity or leaves the shard unavailable.
- A `Failed` pre-switch attempt may be retried against the same destination while the source still owns the original generation.
- After the switch, recovery completes destination activation or leaves the shard unavailable.
- Cancellation before the switch restores source `Open` only while the source still owns the original generation.
- Cancellation after the switch is refused.

## Runtime behaviour

- Before quiescence, the source continues lookup and publication.
- During quiescence, new writes fail closed and are not acknowledged without durable locator confirmation.
- After drain, lookup fails closed. `NotFound` is never returned because a shard is moving or unavailable.
- After the switch, clients resolve the destination from the MySQL primary. There is no last-known-good endpoint fallback.
- Other locator shards continue operating.
- Stage 4 membership ACK and Stage 5 group-less lookup keep their existing durability and fail-closed rules.

## Operational API

`IOverviewLocatorMovement.MoveAsync(shardId, destinationServerId)` starts or resumes one movement. `TryGetProgress` returns a snapshot. `TryCancel` cancels only before the switch. `RecoverAsync` inspects unresolved durable movements after process start. Outcomes are `Completed`, `Failed`, `Cancelled`, or `Indeterminate`. Indeterminate is returned when the live primary cannot be re-read, or when ownership has already switched and destination activation has not finished.

The host watches `{DataDirectory}/control/locator-move.request` with `shardId=` and `destinationServerId=`, or `cancel=true`.

Structured logs use event IDs 1916–1918. Metrics count attempts, duration, outcomes, copied records and identity octets, catch-up records, verification failures, switch success/failure, recovery, and cancellation. Labels never include Message-ID, newsgroup, article number, producer, or partition identity. Full Message-IDs are not logged.

## Security limitations

MySQL primary remains authoritative. Source-IP allowlisting remains network admission only. Stage 7 does not add cryptographic authentication or TLS/mTLS. Internal locator endpoints remain restricted to trusted networks. Remote errors do not include filesystem paths or Message-IDs.

## Verification

Commands were run from the repository root after a Release x64 restore and build. `--no-build` tests used `-p:Platform=x64`. `ConnectionStrings__NntpDB` was set, so live MySQL tests ran and did not skip.

```text
dotnet restore VectorNNTPD.slnx -p:Platform=x64
dotnet build VectorNNTPD.slnx --configuration Release -p:Platform=x64 --no-restore
```

| Step | Failed | Passed | Skipped | Total |
|---|---:|---:|---:|---:|
| Release x64 restore and build | 0 | succeeded | | |
| Movement state-machine tests | 0 | 18 | 0 | 18 |
| Storage copy and validation tests | 0 | 8 | 0 | 8 |
| Final catch-up tests | 0 | 9 | 0 | 9 |
| Catalogue and fencing tests | 0 | 54 | 0 | 54 |
| Ownership-switch tests | 0 | 7 | 0 | 7 |
| Restart and crash-recovery tests | 0 | 21 | 0 | 21 |
| Runtime lookup and publication tests | 0 | 7 | 0 | 7 |
| Existing OVDL tests | 0 | 53 | 0 | 53 |
| Stage 4 OverviewDB membership ACK tests, first sequential run after parallel live contamination | 4 | 7 | 0 | 11 |
| Stage 4 OverviewDB membership ACK tests, sequential rerun | 0 | 11 | 0 | 11 |
| Stage 4 OverviewDB membership ACK tests, later sequential rerun | 0 | 7 | 0 | 7 |
| Stage 4 Common journal and publication tests | 0 | 32 | 0 | 32 |
| Stage 5 group-less lookup tests, first sequential run after parallel live contamination | 3 | 14 | 0 | 17 |
| Stage 5 group-less lookup tests, sequential rerun | 0 | 17 | 0 | 17 |
| Stage 6 rebuild tests, first sequential run after parallel live contamination | 2 | 39 | 0 | 41 |
| Stage 6 rebuild tests, sequential rerun | 0 | 41 | 0 | 41 |
| Reader OverviewDB integration tests | 0 | 37 | 0 | 37 |
| Transit OverviewDB integration tests, first sequential run | 1 | 36 | 0 | 37 |
| Transit live publication, isolated rerun | 0 | 1 | 0 | 1 |
| Transit OverviewDB integration tests, sequential rerun | 0 | 37 | 0 | 37 |
| OverviewDB live MySQL tests | 0 | 97 | 0 | 97 |
| Stage 7 movement tests, first run after activation/indeterminate fixes | 3 | 51 | 0 | 54 |
| Stage 7 movement tests, rerun | 0 | 54 | 0 | 54 |
| Full OverviewDB suite, first run | 1 | 499 | 0 | 500 |
| `PartitionStoreTests.ProcessKill_RecoversAcknowledgedPartitionPrefix`, isolated rerun | 0 | 1 | 0 | 1 |
| Full OverviewDB suite, later run | 0 | 518 | 0 | 518 |
| Full Common suite | 0 | 1329 | 0 | 1329 |
| `git diff --check` | clean | | | |

The later Stage 4 OverviewDB sequential rerun used `MembershipLocatorAckTests` and `MembershipLocatorLiveTests` and passed 7. The earlier sequential Stage 4 filter also included journal tests and passed 11. Both later sequential runs passed.

Retained failures:

- Stage 4 ACK, Stage 5 lookup, and Stage 6 rebuild first sequential runs failed while those live MySQL filters were executed concurrently against the shared lab catalogue. Isolated and later sequential reruns passed. Those failures are classified as shared-test-state contamination, not Stage 7 production defects.
- Transit live production-host publication first sequential run failed lookup with `PartitionUnavailable` after a successful publish. Isolated rerun and sequential OverviewDB-filter rerun passed. The leftover UniqueId group was the failed test's own inventory. The failure is classified as shared-lab host or catalogue-state contamination.
- Full OverviewDB suite first run failed `ProcessKill_RecoversAcknowledgedPartitionPrefix` because `writer.ovlk` was still held after the child process kill. Isolated rerun passed in 222 ms. The later full suite passed. The failure is classified as a Windows exclusive-lock release race after process termination, not a Stage 7 production defect.
- Stage 7 tests after the activation/indeterminate production fix failed `RepeatedSwitch_IsIdempotent` because a source process cannot reacquire the source generation fence after the ownership switch. The test now asserts that a repeated switch is rejected and destination ownership is unchanged. `RestartAfterSwitch_CompletesDestinationActivation` and `RestartAfterActivate_RecordsCompletion` first expected `Failed`; after ownership has switched the coordinator now returns `Indeterminate`. The tests were corrected. The Stage 7 rerun passed.

Crash-recovery coverage exercised the nine documented interruption boundaries, copy-then-resume, switch-then-activate recovery, activation-then-completion recovery, cancellation before switch, catalogue unavailability, destination unavailability, corrupt destination staging, and sidecar mismatch. Power-loss durability is not claimed beyond the existing storage abstractions and tests.

## Limitations

- Quiescing still uses Stage 3 lookup serving until drain completes. After drain the shard is `Unavailable` and lookup fails closed.
- Destination activation and movement completion are two durable steps. A crash between them leaves the destination `Open` and the movement `Activated` until recovery records `Completed`.
- Live MySQL tests share lab `ServerId` 1 and must not run concurrently with other tests that mutate that catalogue.
- A `Fingerprint.Compute` collision between distinct Message-IDs is not constructible in tests.
- This implementation does not claim power-loss durability beyond the existing locator store abstractions and the tests that actually ran.

## Out of scope

Stage 8 measurement, partition movement or split, locator bucket remapping, hash changes, automatic rebalancing, replication, TLS/mTLS, NNTP `OVER <message-id>`, Reader distributed query aggregation, and D8.

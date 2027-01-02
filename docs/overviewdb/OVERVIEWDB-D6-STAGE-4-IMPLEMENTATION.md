# OverviewDB D6 Stage 4 — OVDL locator RPC and durable membership integration

**Date:** 2026-12-24
**Status:** Stage 4 is implemented under the 2026-12-24 project-owner authorisation. Stage 5 and later stages remain unauthorised. D6 remains incomplete. Group-less lookup, `OVER <message-id>`, rebuild, movement, replication, and TLS/mTLS are unchanged.

Authoritative contracts:

- [`OVERVIEWDB-D6-STAGE-4-DESIGN.md`](OVERVIEWDB-D6-STAGE-4-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)
- [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md)

This document records what Stage 4 actually implemented. Historical Stage 1–3 audit reports are unchanged.

## Scope

Stage 4 implements:

- sibling `OVDL` version 1 UpsertConfirm protocol, client, and receiver
- live MySQL owner and advertised-endpoint resolution
- local in-process fenced locator writes and remote locator RPC
- membership ACK wait for locator durability and a final partition-fence confirmation
- publisher journal `Committed` only after that locator-confirmed ACK
- grouped `Present` confirm-and-repair
- partial fan-out and identical retry of the frozen assignment

Stage 2 `LocatorShardStore` remains the local durable locator store. Stage 3 catalogue ownership, bucket mapping, shard fencing, shard lifecycle, endpoint registration, and source-IP allowlisting remain the live placement authority.

## OVDL framing and operations

`OverviewLocatorRpc` encodes little-endian frames with magic `OVDL` and version `1`. Each TCP frame is a 4-byte length prefix plus a body of 1 through 1,048,576 bytes.

UpsertConfirm request body:

| Field | Encoding |
|---|---|
| Magic | `u32` |
| Version | `u16` |
| Operation | `u8` = `1` |
| ShardId | `u64` |
| ServerId | `i32`, advisory |
| Generation | `u64`, advisory |
| BucketId | `u16` |
| MessageId | length-prefixed exact octets |
| Newsgroup | length-prefixed canonical octets |
| PartitionId | `u64` |
| ArticleNumber | `u64` |

UpsertConfirm response body:

| Field | Encoding |
|---|---|
| Magic | `u32` |
| Version | `u16` |
| Status | `u8` |
| ShardId | `u64` |
| Generation | `u64` |
| PartitionId | `u64` |
| ArticleNumber | `u64` |
| FailureReason | length-prefixed UTF-8, at most 1,024 bytes |

Statuses:

| Value | Name |
|---|---|
| 1 | Durable |
| 2 | AlreadyPresent |
| 3 | CatalogueUnavailable |
| 4 | ShardUnavailable |
| 5 | OwnershipMismatch |
| 6 | GenerationMismatch |
| 7 | InvalidRequest |
| 8 | Conflict |
| 9 | Indeterminate |
| 10 | BucketMismatch |
| 11 | ShardNotWritable |

Message-ID length is 5 through 250. Newsgroup length is at most 256. Decode rejects invalid magic, version, operation, enum/status, truncated frames, oversized fields, and trailing bytes. Lookup, export, and copy operations are rejected.

The sibling listener binds the configured locator listen address, admits loopback and `LocatorAllowedSources`, and serves UpsertConfirm. Malformed requests return `InvalidRequest` and close the connection. The listener does not crash on malformed input.

## Endpoint resolution and receiver validation

`OverviewLocatorPublisher` reads the live bucket map, shard row, and advertised `locator_endpoint` from the MySQL primary on every call. Catalogue unreadability returns `CatalogueUnavailable`. A missing advertised endpoint returns `ShardUnavailable`. There is no last-known-good endpoint fallback.

If the live shard owner is this process, the publisher writes through `LocatorShardHost` and `LocatorFencedShard`. If the owner is remote, the publisher re-reads live shard, bucket, and endpoint state, then sends one `OVDL` call to the advertised endpoint.

`OverviewLocatorReceiver` recomputes `LocatorHash.BucketId` from the exact Message-ID octets, checks live local ownership, writable state, and bucket mapping, then calls the Stage 3 facade. The sender's ServerId and generation are not authority. Success is returned only after the Stage 2 durable append and Stage 3 fence confirmation.

Identical retry returns `AlreadyPresent`. A conflicting PartitionId or article number returns `Conflict` and leaves the stored assignment unchanged.

## Membership ACK durability boundary

`OverviewMembershipReceiver` still uses `OVDM` frozen publish. After a durable partition append, or after an identical existing membership, it:

1. Releases the partition fence.
2. Calls `IOverviewLocatorPublisher.UpsertConfirmAsync` with the frozen Message-ID, newsgroup, PartitionId, and article number.
3. Reconfirms live partition ownership and reacquires the partition fence.
4. Returns `Durable` or `AlreadyPresent` only after both the locator confirmation and the partition-fence confirmation succeed.

If the locator is unavailable or the RPC outcome is indeterminate, the partition record remains durable and the membership is not acknowledged. If the locator write is durable and the later partition-fence confirmation fails, the membership is not acknowledged. Retry uses the original frozen assignment and article number. Durable partition and locator records are never rolled back.

Locator failures map onto the existing `OVDM` publish statuses. `OVDM` itself is unchanged.

When sealed drain is already complete, the append fence cannot be reacquired. The receiver still confirms live ownership and the durable membership identity before ACK.

## Publisher journal Committed boundary

`OverviewMembershipPublication` no longer records `Committed` from grouped `Present` alone. A Present lookup still requires a frozen assignment match, then a frozen publish so the partition owner can confirm or repair the locator reference. Journal `Committed` follows that ACK. `LogicalCompleted` follows every frozen membership ACK.

Restart recovery keeps the frozen membership set, article numbers, producer sequence, and partition assignment. NNTP `240` and TAKETHIS `239` remain queue admission.

## Retry and fan-out

Each membership is independently durable. Cross-partition fan-out is not atomic. A failure on one locator path does not undo an already acknowledged membership. Retries keep the original frozen assignment. `LogicalCompleted` is not recorded until every frozen membership has completed.

One Message-ID maps to one locator shard. Independent memberships of that Message-ID are stored as independent references on that shard. Cross-post fan-out can still span multiple partition owners.

## Failure outcomes

| Failure | Membership result | Durable records |
|---|---|---|
| Locator unavailable, connection loss, timeout | Not ACK. Retryable or indeterminate | Partition membership kept if already appended |
| Catalogue unavailable at sender or receiver | Not ACK | Existing durable records kept |
| Ownership, generation, bucket, or writable-state mismatch | Not ACK | Existing durable records kept |
| Locator fence loss after append | Not ACK. Same-process writes fail closed until the shard is reopened | Locator record kept |
| Partition fence loss after locator success | Not ACK. Identical retry can complete | Partition and locator records kept |
| Conflicting assignment | `AssignmentConflict` / locator `Conflict` | Original assignment kept |
| Grouped Present without locator-confirmed publish | Journal not `Committed` | Partition membership kept |

Unavailability is never treated as confirmed absence.

## Observability and security

Locator RPC outcomes are logged with event `1910` using shard identity, status, elapsed milliseconds, and process-wide success/failure counts. Message-ID, article number, producer identity, and arbitrary partition identifiers are not metric labels. Connection failures use event `1911`.

Source-IP allowlisting remains network admission only. Stage 4 does not add TLS or mTLS. The locator listener must stay on a trusted internal network. There remains one authoritative writer per shard.

Durability claims follow the existing Stage 2 and Stage 3 storage and fencing abstractions. Stage 4 tests do not establish power-loss durability beyond those abstractions.

## Host start order

The production host starts the locator listener before the membership listener so membership ACK can complete locator confirmation:

NntpDB → placement catalogue → OverviewStore → locator shards → locator listener → membership listener.

## Verification

Commands used from the repository root, Release x64:

```text
dotnet build VectorNNTPD.slnx --configuration Release -p:Platform=x64
dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~OverviewLocatorRpcTests"
dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~VectorNNTPD.OverviewDbService.Tests.Locator"
dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~VectorNNTPD.OverviewDbService.Tests.Membership|FullyQualifiedName~OverviewDbProductionHostRpcTests|FullyQualifiedName~MembershipLocatorAckTests"
dotnet test tests/VectorNNTPD.Common.Tests/VectorNNTPD.Common.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~OverviewMembershipPublicationTests|FullyQualifiedName~OverviewPublisherJournalTests|FullyQualifiedName~OverviewMembershipRpcTests"
dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~MySqlPublisherJournalTests|FullyQualifiedName~PublisherJournalFanOutTests"
dotnet test tests/VectorNNTPD.ReaderService.Tests/VectorNNTPD.ReaderService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~OverviewDbJournalRecoveryTests|FullyQualifiedName~OverviewDbHandoffPublisherTests|FullyQualifiedName~OverviewDbPublisherStageTests|FullyQualifiedName~IncomingSpoolOverviewHandoffTests"
dotnet test tests/VectorNNTPD.TransitService.Tests/VectorNNTPD.TransitService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~OverviewDbJournalRecoveryTests|FullyQualifiedName~OverviewDbHandoffPublisherTests|FullyQualifiedName~OverviewDbPublisherStageTests|FullyQualifiedName~IncomingSpoolOverviewHandoffTests"
dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~MembershipLocatorLiveTests|FullyQualifiedName~CrossServerMembershipTests|FullyQualifiedName~ReplacementTailPublicationTests|FullyQualifiedName~SealedDrainLifecycleTests|FullyQualifiedName~MembershipReceiverTests|FullyQualifiedName~OverviewDbLiveProductionHostTests|FullyQualifiedName~MySqlFanOutTests|FullyQualifiedName~MySqlPlacementCatalogueTests|FullyQualifiedName~MySqlLocatorCatalogueTests|FullyQualifiedName~MySqlPublisherJournalTests"
dotnet test tests/VectorNNTPD.ReaderService.Tests/VectorNNTPD.ReaderService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~OverviewDbLiveMysqlPublicationTests"
dotnet test tests/VectorNNTPD.TransitService.Tests/VectorNNTPD.TransitService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~OverviewDbLiveMysqlPublicationTests"
dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build
dotnet test tests/VectorNNTPD.Common.Tests/VectorNNTPD.Common.Tests.csproj --configuration Release -p:Platform=x64 --no-build
git diff --check
```

`ConnectionStrings__NntpDB` was set. Live tests ran and were not skipped.

Results from the completing sequential run:

| Run | Failed | Passed | Skipped | Total |
|---|---|---|---|---|
| Release x64 build | 0 errors, 0 warnings | | | |
| Protocol tests | 0 | 14 | 0 | 14 |
| Locator tests | 0 | 125 | 0 | 125 |
| Membership publication, first run after Stage 4 coverage additions | 1 | 54 | 0 | 55 |
| Isolated live fan-out rerun after test repair | 0 | 1 | 0 | 1 |
| Membership publication rerun | 0 | 55 | 0 | 55 |
| Common publication, journal, and membership RPC | 0 | 32 | 0 | 32 |
| OverviewDB publisher journal | 0 | 4 | 0 | 4 |
| Reader journal and D5 publication | 0 | 35 | 0 | 35 |
| Transit journal and D5 publication | 0 | 35 | 0 | 35 |
| OverviewDB live membership, catalogue, and host tests | 0 | 89 | 0 | 89 |
| Reader live MySQL publication | 0 | 2 | 0 | 2 |
| Transit live MySQL publication | 0 | 2 | 0 | 2 |
| Full OverviewDB suite | 0 | 383 | 0 | 383 |
| Full Common suite | 0 | 1329 | 0 | 1329 |
| `git diff --check` | clean | | | |

Retained failures investigated during Stage 4:

- An earlier locator-suite run failed 4 of 121 because the tests used the wrong shard identity or deleted an open data directory. Those were test defects. The locator suite later passed.
- An earlier Common publication assertion expected one publish after Present; Stage 4 confirm-and-repair issues a second publish. The assertion was updated. `Committed` is still refused when that confirm fails.
- An earlier membership-suite run failed `LostResponseAfterCommit_ReconcilesWithoutNewNumber` because the test proxy dropped every publish response. Stage 4 recovery requires a successful confirm-and-repair ACK. The proxy now drops only the first publish response.
- Reader and Transit live production-host tests failed when run in parallel against the shared lab ServerId 1. Sequential reruns passed. That was shared-test-state contamination, not a production ACK defect.
- The first membership-suite run after the new live fan-out test failed 1 of 55 because the test reused a journal whose producer sequences had not advanced after direct RPC publishes. The test now uses the publication coordinator. Isolated rerun and the membership-suite rerun passed.

## Out of scope

Stage 5 group-less lookup, NNTP `OVER`, rebuild, shard movement, partition movement, rebalancing, replication, TLS/mTLS, and D8 Reader aggregation are not implemented.

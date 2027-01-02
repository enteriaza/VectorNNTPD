# OverviewDB D6 Stage 3 — Catalogue shard map and fencing

**Date:** 2026-12-24
**Status:** Stage 3 catalogue shard map and fencing is implemented under the 2026-12-24 project-owner authorisation. Stage 4 and later stages remain unauthorised. D6 remains incomplete. Membership ACK, `OVDL` request handling, group-less lookup, rebuild, movement, and replication are unchanged.

Authoritative contracts:

- [`OVERVIEWDB-D6-STAGE-3-DESIGN.md`](OVERVIEWDB-D6-STAGE-3-DESIGN.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)
- [`OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md)
- [`OVERVIEWDB-D6-STAGE-2-F12-F13-INDEPENDENT-REAUDIT.md`](OVERVIEWDB-D6-STAGE-2-F12-F13-INDEPENDENT-REAUDIT.md)
- [`OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md`](OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md)

This document records what Stage 3 actually implemented.

## Scope

Stage 3 implements:

- operator-applied MySQL DDL and schema version 4
- live primary reads for shard, bucket-map, shard-list, and partition-list state
- independent locator-shard named fence `overviewdb:l:{shardId}`
- stale-owner and stale-generation rejection
- shard states `Open`, `Copying`, `Quiescing`, `Unavailable`, and `Rebuilding`
- advertised locator endpoint registration
- separate listener binding and advertised endpoint configuration
- source-IP allowlisting for OverviewDB hosts
- host startup and shutdown for locally owned shards
- a fenced local facade over the unchanged Stage 2 `LocatorShardStore`

Stage 3 does not implement `OVDL` request handling, membership ACK changes, journal `Committed` integration, group-less Message-ID lookup, locator rebuild, shard movement or split, replication, or TLS/mTLS.

## Schema v4 and operator instructions

Fresh installs apply [`docs/schema/overviewdb-placement-catalogue.sql`](../schema/overviewdb-placement-catalogue.sql). Existing schema-version-3 databases apply [`docs/schema/overviewdb-placement-catalogue-v4-upgrade.sql`](../schema/overviewdb-placement-catalogue-v4-upgrade.sql). There is no in-process migrator. Startup verifies `overviewdb_schema.schema_version = 4`, 256 shards, 65,536 buckets, and allocator `next_shard_id >= 257`. Any other version fails closed.

The v4 DDL adds:

- `overviewdb_servers.locator_endpoint`
- `overviewdb_locator_shards`
- `overviewdb_locator_buckets`
- `overviewdb_locator_shard_allocator`
- `store_initialized` on each shard row

The lab seed registers server 1 if absent and assigns all 256 shards to server 1. Multi-host operators update `overviewdb_locator_shards.server_id` after every owner exists in `overviewdb_servers`. Shard `s` owns buckets `[(s-1)*256, s*256)`.

`store_initialized` is a Stage 3 deviation from the Stage 1 DDL. Seed rows start at `0`. After the recorded owner successfully opens the local store, a fenced update sets `1`. Missing directory creation is permitted only when `store_initialized = 0` and the shard is a new empty locally owned `Open` shard. A missing directory after initialisation is treated as data loss and the shard is marked `Unavailable`.

## Configuration

Listener binding and the advertised endpoint are separate.

| Key | Role |
|---|---|
| `OverviewDb:LocatorListenAddress` | Bind address. Loopback, a private interface, or a wildcard |
| `OverviewDb:LocatorListenPort` | Bind port. Default `11991` |
| `OverviewDb:LocatorAdvertisedAddress` | Address other OverviewDB servers use. Unicast only |
| `OverviewDb:LocatorAdvertisedPort` | Advertised port. Default `11991` |
| `OverviewDb:LocatorAllowedSources` | Unicast source addresses. Required when listen or advertised address is not loopback |

The catalogue records the advertised `host:port`. Loopback must not be advertised to remote hosts.

Single-host lab:

```json
"LocatorListenAddress": "127.0.0.1",
"LocatorListenPort": 11991,
"LocatorAdvertisedAddress": "127.0.0.1",
"LocatorAdvertisedPort": 11991,
"LocatorAllowedSources": []
```

Multi-host:

```json
"LocatorListenAddress": "10.0.0.12",
"LocatorListenPort": 11991,
"LocatorAdvertisedAddress": "10.0.0.12",
"LocatorAdvertisedPort": 11991,
"LocatorAllowedSources": [ "10.0.0.13", "10.0.0.14" ]
```

A wildcard listen bind such as `0.0.0.0` is permitted. The advertised address must still be a reachable unicast address. Allowlisting is network admission only. The locator port must not be exposed on an untrusted network.

## Fence lifetime

The named lock `overviewdb:l:{shardId}` is held on one MySQL primary connection for the complete authoritative write:

1. Acquire the locator shard named lock.
2. Confirm the lock is held on that exact connection with `CONNECTION_ID()` / `IS_USED_LOCK`.
3. Read live owner, generation, writable state, and bucket mapping on that connection.
4. Confirm local `ServerId` and generation match the recorded owner.
5. Confirm the target bucket maps to this shard.
6. Perform the Stage 2 durable append, including log flush and sidecar update.
7. Confirm the named lock is still held on the same connection.
8. Re-read live owner, generation, writable state, and bucket mapping.
9. Return successful local locator durability only after that confirmation.

If the connection is lost, the lock disappears, ownership or generation changes, the shard becomes non-writable, or the bucket mapping changes, the operation fails closed. The implementation never reconnects and continues under a newly acquired lock. A lost fence blocks later writes on that opened facade.

If Stage 2 bytes were durably appended before fence confirmation failed, those bytes are preserved. Success is not reported. An identical retry is idempotent. Durable frames are not rolled back.

The partition lock `overviewdb:p:{partitionId}` is not acquired for locator-shard writes. `GET_LOCK` remains connection-scoped and is not a process lease. Process exclusivity remains shard-directory `writer.ovlk`. Startup acquires the shard control fence while opening each owned store, then releases it. Each later write acquires a new fence.

## Startup and shutdown

Host start order:

1. NntpDB
2. Placement catalogue: verify schema 4, register `QueryEndpoint` and the advertised locator endpoint, list locally owned shards
3. Optional RabbitMQ logging
4. OverviewStore
5. Locator shard open for locally owned shards
6. Membership listener
7. Sibling locator listener

For each locally owned shard the host acquires the control fence, re-reads the live row, opens the Stage 2 store under `writer.ovlk`, recovers, and marks `store_initialized` after a successful first open. Damaged recovery, sidecar mismatch, or a missing initialised directory marks the shard `Unavailable` when a valid fence can be acquired. Host start continues. Lookup and writes for that shard fail closed. Failure to acquire `writer.ovlk` fails host start.

`Unavailable` and `Rebuilding` shards are not opened. A healthy reopen does not clear `Unavailable`.

Shutdown reverses the start order: the locator listener stops accepting, new shard operations are refused, in-flight shard operations finish or fail, opened stores are disposed, writer locks are released, and per-operation fences are released with their connections.

## Listener behaviour

Stage 3 binds `LocatorListenAddress`/`LocatorListenPort`, admits loopback and `LocatorAllowedSources`, and closes admitted connections without an `OVDL` response. The listener does not serve locator requests.

## Catalogue APIs

`IOverviewDbPlacementCatalogue` now includes live partition list, shard list, locally owned shard list, shard read, bucket-map read, write fence, control fence, store-initialised mark, and Unavailable mark. `IOverviewDbShardFence` confirms the lock and reads live shard and bucket rows on the fencing connection.

Copying and Quiescing are representable. Stage 3 does not implement a movement protocol. Production Stage 3 mutations are endpoint registration, store initialisation, and fenced Unavailable.

## Observability

Source-generated logs record locator catalogue readiness, shard open, shard unavailability, rejected operations, fence loss, append completion, listener bind and advertised registration, allowlist rejection, and listener bind failure. Message-IDs and article payloads are not logged. No metrics stack was added.

## Tests

Release x64 verification on 2026-12-24:

```text
dotnet build tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64
dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~VectorNNTPD.OverviewDbService.Tests.Locator"
dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build
dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~MySqlLocatorCatalogueTests|FullyQualifiedName~MySqlPlacementCatalogueTests|FullyQualifiedName~OverviewDbLiveProductionHostTests"
dotnet test tests/VectorNNTPD.ReaderService.Tests/VectorNNTPD.ReaderService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~OverviewDb"
dotnet test tests/VectorNNTPD.TransitService.Tests/VectorNNTPD.TransitService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~OverviewDb"
dotnet test tests/VectorNNTPD.Common.Tests/VectorNNTPD.Common.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~OverviewDb"
git diff --check
```

Results:

- OverviewDB locator tests: Passed 93, Failed 0, Skipped 0
- Live catalogue and production-host tests: Passed 33, Failed 0, Skipped 0
- Complete OverviewDB test project: Passed 344, Failed 0, Skipped 0 on the final verification run
- Reader D5 OverviewDB tests: Passed 36, Failed 0, Skipped 0
- Transit D5 OverviewDB tests: Passed 36, Failed 0, Skipped 0
- Common D5 OverviewDB tests: Passed 60, Failed 0, Skipped 0
- `git diff --check`: exit code 0

Live MySQL tests ran because `ConnectionStrings__NntpDB` was set. None were skipped. Stage 2 locator recovery tests were not modified and passed.

An earlier OverviewDB run failed `Host_RegistersSingleRabbitMqConnectionOwner` because Stage 3 added two application services. The assertion was updated from five services to the seven-service start order. A later full run passed.

A subsequent OverviewDB run failed five live locator tests because a production-host test had initialised the shared lab shards and then deleted its temp data directory. The next host start treated the missing initialised directories as data loss and marked 254 shards `Unavailable`. Live OverviewDB tests now restore the lab shard seed.

Two later complete OverviewDB runs failed one partition test each, then passed on isolated re-run and on a later complete run:

- `CrashAfterLogFlushBeforeProducerPersist_RecoversLeaderAndAllowsRetry`: expected RecordCount 2, actual 1. The same test then passed five isolated repeats.
- `LargeRange_WalksOnlyTheRequestedWindow`: `UnauthorizedAccessException` during atomic `producers.ovps` replace. The same test then passed in isolation.

Those two partition tests are outside the Stage 3 locator surface. They are recorded here because they failed during Stage 3 verification. The final complete OverviewDB run passed 344 tests.

Existing D5 Reader and Transit live tests start the production OverviewDB host and then delete the temporary data directory. Those tests were left unchanged. After they run, the shared lab seed can remain `store_initialized = 1` with missing directories, so a later host start marks the shards `Unavailable`. Membership publication still passed.

## Deviations

- `store_initialized` was added so a missing directory after prior open is not treated as a new empty shard.
- Catalogue method names are `GetLocatorBucketShardAsync` and `ListLocallyOwnedLocatorShardsAsync`. Semantics match the Stage 3 design.
- Named locks are held for startup open and for each write, not for process lifetime.
- Stage 3 logs fence loss. Per-write fence acquisition is not logged, to avoid unbounded hot-path volume.
- Live OverviewDB tests restore the shared lab locator-shard seed after host start mutates `store_initialized` and after a deleted temp data directory would otherwise mark those shards `Unavailable`. Production hosts do not reset catalogue state.

## Remaining limitations

- Stage 4 `OVDL`, membership ACK wait, and publisher `Committed` remain unimplemented.
- Group-less lookup, rebuild, movement, split, and replication remain unimplemented.
- Common membership placement reads still select `overviewdb_servers.endpoint` only. Locator endpoint consumption belongs to later stages.
- TLS/mTLS remains outside D6.
- Copying and Quiescing can be stored and enforced. Production movement is not implemented.
- Existing D5 live Reader and Transit tests delete the temporary OverviewDB data directory after host start. Because Stage 3 records `store_initialized`, that leftover lab state can mark shards `Unavailable` on a later start against a different empty directory. Those D5 tests were preserved unchanged.
- Two pre-existing partition tests failed once each during Stage 3 verification and later passed. They were not changed.

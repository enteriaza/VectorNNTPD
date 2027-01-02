# OverviewDB implementation report

**Date:** 2026-12-24
**Scope:** Remove replication and establish the production OverviewDB projects. This is not a continuation of Phase 4.

## 1. Revised architecture summary

OverviewDB is a single-copy, locally durable storage service.

- Each newsgroup belongs to one ownership partition.
- Each partition has one authoritative local writer and one authoritative local durable log.
- A producer acknowledgement requires that local durable copy, durable producer-sequence state, and exact duplicate recognition.
- Live and historical ingestion use the same logical contract.
- Article numbers are assigned locally. Historical finalisation assigns chronological numbers before publication. After launch, new records receive the next number in durable log order.
- There is no primary/replica pair, etcd authority, ownership epoch, lease, promotion, replica transport, or second-machine acknowledgement.

The production host opens configured storage, owns a Common RabbitMQ connection, and declares the existing `overviewdb.queue` topology. It does not listen for NNTP or consume messages.

## 2. Files and projects

### Created

- `src/VectorNNTPD.OverviewDbService/` production project
- `tests/VectorNNTPD.OverviewDbService.Tests/` test project
- `docs/overviewdb/OVERVIEWDB-REASSESSMENT.md`
- `docs/overviewdb/OVERVIEWDB-ARCHITECTURE.md`
- `docs/overviewdb/OVERVIEWDB-STORAGE-FORMAT.md`
- `docs/overviewdb/OVERVIEWDB-INGESTION.md`
- `docs/overviewdb/OVERVIEWDB-RECOVERY.md`
- `docs/overviewdb/OVERVIEWDB-IMPLEMENTATION-REPORT.md`

### Production source

Migrated Phase 1 contracts:

- `Contracts/ContractError.cs`
- `Contracts/ContractRules.cs`
- `Contracts/Crc32C.cs`
- `Contracts/Fingerprint.cs`
- `Contracts/IndexCodec.cs`
- `Contracts/IngestionCodec.cs`
- `Contracts/IngestionModels.cs`
- `Contracts/LittleEndian.cs`
- `Contracts/LogCodec.cs`
- `Contracts/LogModels.cs`
- `Contracts/ManifestCodec.cs`
- `Contracts/OverviewDbLimits.cs`
- `Contracts/ServingCodec.cs`

Migrated and narrowed Phase 2 log:

- `Log/AppendLogException.cs`
- `Log/AppendLogOptions.cs`
- `Log/DurableAppendLog.cs`
- `Log/ICommitClock.cs`
- `Log/IDurableStorage.cs`
- `Log/PlatformDurableStorage.cs`
- `Log/SegmentRecovery.cs`

New single-copy catalogue and host:

- `Catalogue/DurableFileStore.cs`
- `Catalogue/IdentityTable.cs`
- `Catalogue/OverviewPartition.cs`
- `Catalogue/OverviewRecord.cs`
- `Catalogue/OverviewStore.cs`
- `Catalogue/OverviewStoreException.cs`
- `Catalogue/PartitionOptions.cs`
- `Catalogue/SidecarCodec.cs`
- `Configuration/OverviewDbOptions.cs`
- `Configuration/OverviewDbOptionsValidator.cs`
- `Hosting/KillHost.cs`
- `Hosting/OverviewDbBenchmark.cs`
- `Hosting/OverviewDbHostedService.cs`
- `Program.cs`
- `VectorNNTPD.OverviewDbService.csproj`
- `VectorNNTPD.OverviewDbService.json`
- `.editorconfig`

### Tests

- Migrated Phase 1 contract tests and `Fixtures/vectors.json`
- Migrated Phase 2 log tests, with replica assigned-append tests removed
- New `Catalogue/PartitionStoreTests.cs` and `Catalogue/PartitionTestSupport.cs`
- `VectorNNTPD.OverviewDbService.Tests.csproj`
- `GlobalUsings.cs`
- `.editorconfig`

### Modified

- `VectorNNTPD.slnx` — added both projects
- `README.md` — OverviewDbService listed as a single-copy local store
- `docs/README.md` — OverviewDB documents indexed

### Deleted from the feasibility tree

- `.artifacts/overviewdb-feasibility-20261223/phase3/`
- `.artifacts/overviewdb-feasibility-20261223/phase4/`

Historical Phase 3/4 reports remain under `.artifacts` and are marked discarded experimental work. Phase 1/2 feasibility copies remain as audit material. Production projects do not reference them.

## 3. Replication components and dependencies removed

Removed from the production architecture and from the feasibility implementation home:

- Primary/replica roles and replica directories
- Replica transports, TLS/`OVNW`, and mutual-TLS replication certificates
- etcd ownership authority
- Distributed leases, ownership epochs, fencing, and promotion
- Automatic or manual failover
- Replica catch-up and repair
- Dual-node commit and replica acknowledgements
- `AppendAssignedAsync` as a production commit path
- Replication metrics, options, tests, and benchmarks

No replacement consensus system, distributed lock, or external ownership authority was added.

## 4. Phase 1/2 components retained

Retained without binary-layout changes:

- Exact Message-ID octets
- Historical Date octets and live canonical timestamps
- Little-endian integers and CRC-32C
- Ingestion batch versions 1 and 2, including version 2 header integrity
- OVLG append-only log, torn-tail recovery, and fail-closed complete corruption
- Producer sequence validation in the ingestion codec
- Single-writer group commit, durable flush before append completion, segment rollover
- Cancellation before versus after acceptance

Changes:

- Namespaces moved to `VectorNNTPD.OverviewDbService.*`
- `AppendAssignedAsync` removed; the writer assigns `log_seq` locally
- Segment recovery no longer mentions repair from another copy
- Kill-host tests invoke `VectorNNTPD.OverviewDbService --kill-host` instead of a third project

Golden vectors were not changed.

## 5. Production API and component boundaries

Service-facing API:

- `OverviewStore.OpenAsync` / `GetPartitionAsync`
- `OverviewPartition.IngestAsync`
- `OverviewPartition.FinaliseAsync`
- `OverviewPartition.TryGetByArticleNumber`
- `OverviewPartition.TryGetByMessageId`
- `OverviewPartition.QueryRange`

`OVER`/`XOVER` can use range and article-number lookup. `HDR`/`XHDR` can use the same overview fields and Message-ID lookup. NNTP command handlers are not implemented here.

## 6. Durability and recovery semantics

A successful ingest means the expanded non-duplicate records were flushed to the local log and producer/catalogue sidecars were replaced durably.

Recovery:

- Truncates only an incomplete final tail
- Fails closed on complete CRC failure, malformed frames, sequence gaps, and sidecar checksum failure
- Fails closed if the catalogue commit watermark is ahead of the recovered log
- Completes or discards a prepare sidecar; a partial prepared range fails closed

Durability boundary: `FileStream.Flush(flushToDisk: true)` plus directory flush where the platform supports it. Process-kill tests recover a durable prefix. They are not a power-loss guarantee.

## 7. Test results

### Earlier failed or hung runs

1. First full OverviewDB test run hung and was terminated:
   - Command: `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build`
   - Result: no completed test summary; process terminated after about 197 seconds
2. Partition tests then hung in `CancellationAfterAccept_StillObservesDurableCommit`:
   - Command: `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~PartitionStoreTests" --blame-hang-timeout 1m --blame-hang-dump-type mini --logger "console;verbosity=detailed"`
   - Result: aborted after the 60-second hang bound; 3 tests had passed
   - Cause: the test blocked the caller thread inside a synchronous sidecar flush while waiting for that same flush
   - Change: those tests now start ingest with `Task.Run`

### Later passing runs

- Contract tests: 27 passed
- Log tests: 18 passed
- Partition tests after the deadlock fix: 19 passed, then 20 after the acknowledged-tail fail-closed test was added
- Full OverviewDB suite:
  - Command: `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --blame-hang-timeout 2m --blame-hang-dump-type mini`
  - Result: Passed 65, Failed 0, Skipped 0

Existing solution tests:

| Project | Command result |
|---|---|
| Common | Passed 1284 |
| BackFiller | Passed 2278 |
| Storage | Passed 865, Skipped 8 |
| Reader | Passed 3805, Skipped 118 |
| Transit | Passed 2993, Skipped 18 |

## 8. Build, formatting, and static analysis

| Step | Command | Result |
|---|---|---|
| Restore | `dotnet restore VectorNNTPD.slnx -p:Platform=x64` | exit 0 |
| Production Release build | `dotnet build src/VectorNNTPD.OverviewDbService/VectorNNTPD.OverviewDbService.csproj --configuration Release -p:Platform=x64 --no-restore` | succeeded, 0 warnings |
| Test Release build | `dotnet build tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-restore` | succeeded, 0 warnings |
| Full solution Release build | `dotnet build VectorNNTPD.slnx --configuration Release -p:Platform=x64 --no-restore` | succeeded, 0 warnings |
| OverviewDB format | `dotnet format src/VectorNNTPD.OverviewDbService/VectorNNTPD.OverviewDbService.csproj --verify-no-changes` and the matching test project | exit 0 |
| Solution format | `dotnet format VectorNNTPD.slnx --verify-no-changes` | exit 2 |
| Analyzers | Release builds with warnings as errors, plus `-warnaserror` rebuilds of both OverviewDB projects | succeeded, 0 warnings |

The solution-wide format check failed on pre-existing whitespace in unrelated BackFiller and Transit files. Those files were left unchanged. The new OverviewDB projects passed format verification.

## 9. Benchmark results

The figures in this section are the establishment measurements from `2026-12-23T22:57:37Z`. Later commit-linger and cross-platform timing measurements are recorded in [`OVERVIEWDB-LINGER.md`](OVERVIEWDB-LINGER.md). Those later measurements used grouped partition commits and a measurement `MaxPendingRecords` of 32. They do not replace the historical numbers below.

Command:

```text
dotnet src/VectorNNTPD.OverviewDbService/bin/x64/Release/net10.0/VectorNNTPD.OverviewDbService.dll --bench
```

Measured on this machine at `2026-12-23T22:57:37Z`. These are local measurements, not production guarantees. The earlier 3,091 records/s figure remains a historical validation target.

| Workload | Records | Throughput | p50 | p95 | p99 | Flush count | Batch size |
|---|---:|---:|---:|---:|---:|---:|---|
| Single-record append | 200 | 3,767.7 rec/s | 0.208 ms | 0.316 ms | 0.482 ms | 201 | 1 |
| Grouped append | 1,024 | 60,351.4 rec/s | 0.369 ms | 1.140 ms | 2.757 ms | 33 | ~31 |
| Concurrent producers | 400 | 64.3 rec/s | 61.928 ms | 63.240 ms | 65.031 ms | not counted | 1 |
| Sustained ingestion | 3,200 | 1,034.9 rec/s | 15.438 ms | 16.297 ms | 17.446 ms | 802 | 16 |
| Segment rollover | 200 | 3,867.6 rec/s | 0.197 ms | 0.513 ms | 1.401 ms | 207 | 1; 4 segments |
| Recovery of 1,000 records | 1,000 | 11.714 ms open | — | — | — | — | — |
| Dedup lookup | 200 | 81,363.7 rec/s | 0.001 ms | 0.001 ms | 0.003 ms | 0 | 1 |

The log-only grouped append path is far above the earlier validation target. Partition ingestion is slower because each acknowledged batch currently performs several durable sidecar replacements in addition to the log flush. That is the measured bottleneck. Durability was not weakened to raise the number.

Concurrent producers serialize on the partition commit lock, so their latency is dominated by the same per-batch durable sidecar path.

## 10. Outstanding issues and risks

- Reader/Transit integration and the Common protobuf handoff are not implemented.
- Historical provider import is not implemented.
- Compressed serving segments, Bloom filters, and SATA placement of sealed files are not implemented.
- Native AOT packaging, systemd, and operator deployment for OverviewDbService are deferred until integration.
- In-memory lookup is linear in the partition record count.
- Partition ingest currently flushes several sidecars per batch. That preserves the acknowledgement contract and is the current throughput limit.
- Native AOT and CI publish still cover the original four hosts only.
- Process-kill recovery is not a power-loss proof.

## 11. No replication remains in the production architecture

Confirmed:

- Production source contains no replica, etcd, `OVNW`, epoch, or assigned-replica-append commit path.
- Production tests contain no replication tests.
- No production project references `.artifacts`.
- No etcd, Consul, ZooKeeper, or other coordination dependency was added.

## 12. Production location

Confirmed: the production implementation is in `src/VectorNNTPD.OverviewDbService`, and the production tests are in `tests/VectorNNTPD.OverviewDbService.Tests`. They are members of `VectorNNTPD.slnx` and are included in the normal Release solution build. CI test discovery includes every test project under `tests/`.

## 13. Phase A host foundation

The host now uses Common configuration, Serilog, and `ApplicationLifecycle`. `OverviewStoreApplicationService` opens the store, recovers existing partitions, and publishes one store instance. Lifecycle `Running` is reported only after that recovery. Shutdown disposes the store exactly once.

Standalone `--kill-*` and `--bench*` paths still bypass the Generic Host.

## 14. Phase B shared configuration and RabbitMQ connection

OverviewDB now loads `ConnectionStrings:NntpDB`, reads MySQL `nntpsharedconfig` through the Common reader, and registers Common `AddMysqlExclusiveRabbitMqOptions` plus `AddRabbitMqInfrastructure`. `RabbitMqService` is the single process connection owner and is started as an `IApplicationService` after shared configuration is published.

Phase B startup order was NntpDB → nntpsharedconfig → RabbitMQ connection → connection observation → OverviewStore. Lifecycle `Running` required an initial usable RabbitMQ connection and completed store recovery. After start, Common owns reconnect. Consumers, message mapping, health checks, systemd, and Native AOT packaging remained unimplemented at the end of Phase B.

## 15. Phase C RabbitMQ topology compatibility

OverviewDB now declares the existing Reader/Transit publisher queue on the Common connection:

- default exchange, queue and routing key `overviewdb.queue`
- durable, non-exclusive, non-auto-delete quorum queue
- declaration arguments: only `x-queue-type=quorum`
- no dedicated exchange and no explicit default-exchange binding

Startup order is NntpDB → nntpsharedconfig → RabbitMQ connection → connection observation → topology declaration → OverviewStore. Lifecycle `Running` requires a successful initial queue declaration. After start, Common owns reconnect. A replacement generation is declared again on a channel from that generation. Shutdown releases topology resources before Common disposes the connection.

An incompatible existing queue fails closed. OverviewDB does not delete or recreate it. Consumers and acknowledgement remain unimplemented. Phase E1 later removed the 2,000 ms publisher expiration.

## 16. Phase D ingestion contract resolution

Phase D inspected the Reader/Transit publisher path, `OverviewArticleV1`, RabbitMQ handoff properties, and the OverviewDB storage API. Findings, field mapping, recommended producer and partition design, ACK semantics, and the blocking decision register are in [`OVERVIEWDB-INGESTION-CONTRACT.md`](OVERVIEWDB-INGESTION-CONTRACT.md).

Verified mismatches at the end of Phase D included: the wire contract had no producer identity or sequence; storage required both; no newsgroup-to-partition mapping was implemented; live storage needed `CanonicalUtc`; publisher expiration was 2,000 ms. Phase D made no runtime change.

## 17. Phase E1 durable publisher journal and sequencing

Phase E1 implemented the publisher side of the ingestion contract:

- schema version 2 with `producer_id` and `producer_seq`
- persisted producer identity and contiguous publisher sequences
- durable Common journal shared by ReaderService and TransitService
- canonicalisation before serialization
- ordered single-stream publication and exact-payload retry
- removal of the 2,000 ms AMQP expiration

The OverviewDB consumer, ACK/NACK handling, and poison/dead-letter topology were not implemented. Runtime ingest into `OverviewStore` was not tested.

Phase E1 verification on this tree:

- Release solution build: succeeded, 0 warnings, 0 errors
- Common focused journal/codec/canonicaliser tests: Passed 42
- Reader focused OverviewDB/spool tests: Passed 79
- Transit focused OverviewDB/spool tests: Passed 79
- Common complete suite: Passed 1310
- OverviewDB complete suite: Passed 111
- Reader complete suite: Passed 3811, Skipped 118
- Transit complete suite: Passed 2999, Skipped 18
- Changed production projects passed `dotnet format --verify-no-changes`
- Solution-wide format still fails on pre-existing whitespace in unrelated files

# NumberingService tests

Project: `tests/VectorNNTPD.NumberingService.Tests`.

The suite covers codec contracts, allocator identity, checkpoint durability, heartbeat encoding, publisher-confirm settlement, SQLite reservation and ownership fencing, backup and restore, live MySQL catalogue watermarks, live RabbitMQ end-to-end numbering against the simulator, live Redis heartbeat publication, recovery, and an opt-in sustained benchmark.

## Structure

| Area | Files | Kind |
|---|---|---|
| Codecs and identity | `Contracts/*`, `Identity/GroupNameTests.cs` | Unit |
| Allocator and membership index | `Allocation/*`, `Callbacks/*` | Unit, including incomplete producer-sequence reuse rejection |
| Checkpoints | `Checkpoint/NumberingCheckpointTests.cs` | Unit, including durable flush and recovery |
| Publication settlement | `Publication/*` | Unit |
| Configuration | `Configuration/*` | Unit |
| Heartbeat | `Heartbeat/NumberingHeartbeatTests.cs` | Unit plus opt-in live Redis |
| SQLite allocator store | `Catalogue/SqliteAllocatorStoreTests.cs` | Unit reservation, ownership, schema, and recovery |
| Backup and restore | `Catalogue/NumberingAllocatorBackupTests.cs` | Unit backup, populated `membership.sqlite` restore, sidecar rewind detection, and incomplete-backup fail-closed |
| MySQL catalogue | `Catalogue/NumberingMysqlCatalogueTests.cs` | Opt-in live MySQL plus SQLite fencing and watermark retry |
| RabbitMQ path | `RabbitMq/*` | Opt-in live MySQL and RabbitMQ |
| Fixtures | `Fixtures/*` | Live endpoint discovery, temp directories, overview encoding |
| Fakes | `TestDoubles/FakeRedis.cs` | In-memory Redis for heartbeat unit tests |

Live tests skip by default. They are not Windows-only.

## Environment variables

| Variable | Purpose |
|---|---|
| `ConnectionStrings__NntpDB` | MySQL connection string. Required for live catalogue and RabbitMQ tests. |
| `VECTORNNTP_NNTPDB_INTEGRATION` | Optional dedicated MySQL connection string. Takes precedence over `ConnectionStrings__NntpDB`. |
| `VECTORNNTP_NUMBERING_RABBITMQ_HOST` and companions | Optional dedicated RabbitMQ override. When unset, live tests read broker settings from `nntpsharedconfig`. |
| `VECTORNNTP_REDIS_INTEGRATION` | Redis `host:port` for live heartbeat tests. Live Redis tests do not fall back to host JSON. |
| `VECTORNNTP_NUMBERING_DATA_DIR` | Optional root for test checkpoint directories. Defaults to the process temp directory. |
| `VECTORNNTP_NUMBERING_STORAGE_FAILURE_DIR` | Isolated size-limited directory for membership disk-full tests. Those tests skip when the variable is unset. Do not point it at a live numbering data directory. |
| `VECTORNNTP_NUMBERING_BENCH` | Set to `1` to run the sustained complete-path benchmark. |
| `VECTORNNTP_NUMBERING_BENCH_WARMUP_SECONDS` | Benchmark warmup. Default `10`. |
| `VECTORNNTP_NUMBERING_BENCH_SECONDS` | Benchmark measure window. Default `30`. |
| `VECTORNNTP_NUMBERING_BENCH_INFLIGHT` | Producer inflight. Default depends on the selected benchmark method. |
| `VECTORNNTP_NUMBERING_SOAK` | Set to `1` to run the standalone NumberingService process soak. |
| `VECTORNNTP_NUMBERING_SOAK_WARMUP_SECONDS` | Standalone soak warmup. Default `10`. |
| `VECTORNNTP_NUMBERING_SOAK_SECONDS` | Standalone soak measure window. Default `1800`. |

The standalone soak records membership and allocator WAL-index `mxFrame`, backfilled frames, and remaining frames from the SHM files, plus dead-letter queue depth. Those SHM reads do not issue a checkpoint. After the measure window the process is stopped, `membership.sqlite` is reopened, and a PASSIVE checkpoint records busy/log/checkpointed frames.

Never print connection strings or passwords from these variables.

## Commands

Windows, from the repository root, after a matching Release x64 build:

```text
dotnet restore VectorNNTPD.slnx -p:Platform=x64
dotnet build tests/VectorNNTPD.NumberingService.Tests/VectorNNTPD.NumberingService.Tests.csproj --configuration Release -p:Platform=x64
dotnet test tests/VectorNNTPD.NumberingService.Tests/VectorNNTPD.NumberingService.Tests.csproj --configuration Release -p:Platform=x64 --no-build
```

Linux / WSL, from the repository root with the Linux SDK:

```text
dotnet restore tests/VectorNNTPD.NumberingService.Tests/VectorNNTPD.NumberingService.Tests.csproj -p:Platform=x64
dotnet build tests/VectorNNTPD.NumberingService.Tests/VectorNNTPD.NumberingService.Tests.csproj --configuration Debug -p:Platform=x64
dotnet build tests/VectorNNTPD.NumberingService.Tests/VectorNNTPD.NumberingService.Tests.csproj --configuration Release -p:Platform=x64
dotnet test tests/VectorNNTPD.NumberingService.Tests/VectorNNTPD.NumberingService.Tests.csproj --configuration Release -p:Platform=x64 --no-build
```

Use the same `-p:Platform=x64` on a `--no-build` test as on the preceding build.

## Checkpoint and recovery tests

`NumberingCheckpointTests` write partitioned checkpoint files, compact them, and reload latest records. Recovery tests combine checkpoint state with durable `reserved_high` and require that an unprovable range is abandoned rather than reused.

Live recovery tests abort the numbering broker connection and require the next article to keep a unique number.

Live settlement tests publish a valid article, a malformed NMIB envelope, and a malformed NMCB envelope, then compare process-local ACK, NACK-with-requeue, reject-without-requeue, and dead-letter queue state with broker observations. A lost-ownership case requires input NACK with requeue. A blocked membership writer requires callback NACK with requeue.

Membership WAL tests read `membership.sqlite-shm` for `mxFrame` and backfilled frames without issuing a checkpoint, confirm the writer still uses `synchronous=FULL` and the SQLite default `wal_autocheckpoint` of 1000, then run a PASSIVE checkpoint and reopen after dispose.

## Benchmark

The benchmark is skipped unless `VECTORNNTP_NUMBERING_BENCH=1`. It uses live MySQL, RabbitMQ, and Redis, the development OverviewDB simulator, a warmup window, and a measure window. Reports are written under `.artifacts/numbering-bench/`. Those reports are local evidence, not a CI baseline.

The complete-path acceptance floor is 8,000 completed article operations/sec. Interpret ops/s together with p50/p95/p99 and the recorded inflight, warmup, and duration. Do not compare Windows and Linux numbers without recording hardware, runtime, and storage differences.

## Windows and Linux

The same test project runs on both platforms. Checkpoint tests exercise directory metadata flush on the current OS. Live tests need network reachability to MySQL, RabbitMQ, and Redis from that environment. WSL must be able to reach the same development endpoints used on Windows.

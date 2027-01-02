# OverviewDB architecture

**Date:** 2026-12-24
**Status:** Production foundation. Single-copy local storage. Host lifecycle, Serilog, MySQL placement, and the membership RPC listener are in place. RabbitMQ is started only when OverviewDB RabbitMQ logging is enabled. Phase E1 implemented the Reader/Transit durable publisher journal, schema version 2, and expiration removal. D1 implemented local serving indexes. D2 implemented the MySQL placement catalogue, article-number grants, and generation fencing. D3 implemented OverviewDB-side multi-group membership fan-out. D4 implemented the durable multi-membership publisher journal. D5 implemented production membership publication. D6 Stage 4 implemented locator RPC and made membership ACK wait for locator durability. D6 Stage 5 implemented group-less Message-ID resolution. D6 Stage 6 implemented locator rebuild and consistency repair. D6 Stage 7 implemented fenced locator-shard movement. D6 Stage 8 recorded performance, reliability, and acceptance evidence. The Stage 8 verdict is **CONDITIONAL PASS**. See [`OVERVIEWDB-INGESTION-CONTRACT.md`](OVERVIEWDB-INGESTION-CONTRACT.md), [`OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md`](OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md), [`OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md`](OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md), [`OVERVIEWDB-D4-PUBLISHER-JOURNAL.md`](OVERVIEWDB-D4-PUBLISHER-JOURNAL.md), [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md), [`OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md), [`OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md), [`OVERVIEWDB-D6-STAGE-6-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-6-IMPLEMENTATION.md), [`OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md), and [`OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md`](OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md).

## Purpose

OverviewDB is a persistent local storage service for overview catalogue records used later by `OVER`, `XOVER`, `HDR`, and `XHDR`. `NEWNEWS` is out of scope. `LIST ACTIVE` remains owned elsewhere. Cross-post tracking and Xref generation are not required.

The production implementation lives in `src/VectorNNTPD.OverviewDbService`. Tests live in `tests/VectorNNTPD.OverviewDbService.Tests`. Neither project reads code from `.artifacts`.

## Central rule

OverviewDB is a single-copy, locally durable storage service. A partition has one authoritative local writer and one authoritative local durable log. A producer acknowledgement requires that local durable copy only.

There is no primary/replica pair, no second-machine acknowledgement, no ownership epoch, no lease, no promotion, and no distributed coordination service inside the commit path.

Backup and disaster recovery are separate operational concerns and are not part of this commit protocol.

## Partition model

- Each newsgroup belongs to one ownership partition.
- That assignment is placement metadata. It is not a consensus protocol.
- Partition directories live under the configured data root as `partitions/{partitionId:x16}/`.
- `OverviewStore` opens partitions on first use.
- A hosted partition accepts memberships only for its catalogue newsgroup. An unplaced D1 partition still expands one ingest record into many local newsgroups.
- D3 fan-out publishes one logical article as independent memberships on each target newsgroup’s writable tail. See [`OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md`](OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md).
- **Implemented for publishers:** D4 journals a frozen membership set and per-partition sequences. D5 publishes those frozen memberships through the remote membership RPC. RabbitMQ confirmation is not OverviewDB membership durability.

## Data path

1. A producer submits a versioned ingestion batch.
2. The partition admits the batch, then the writer may group it with other admitted batches.
3. At commit time the writer validates producer sequence continuity.
4. Each article is expanded to one catalogue record per newsgroup.
5. Exact duplicates on `(group_id, Message-ID octets)` are recognised and not appended again.
6. New expansions are appended to the local OVLG log and flushed durably.
7. Producer-sequence state and the catalogue watermark are persisted.
8. Each successful batch in the group is acknowledged.

Group formation, `CommitInterval`, and `MaxPendingRecords` are specified in [`OVERVIEWDB-INGESTION.md`](OVERVIEWDB-INGESTION.md). Platform linger measurements are recorded separately in [`OVERVIEWDB-LINGER.md`](OVERVIEWDB-LINGER.md).

Live and historical ingestion use the same logical contract. Historical ingestion writes through the same local partition writer.

No accepted record is silently discarded. When admission limits are reached, additional producers wait.

## Article numbers

Article numbers are assigned locally. Upstream article numbers are never authoritative. The accepted representation is unsigned 64-bit (`ulong`), maximum `ulong.MaxValue`.

- Before publication, records may be stored without article numbers.
- Historical catalogue finalisation assigns chronological numbers ordered by `(canonical_utc, Message-ID octets)` before publication.
- After launch, a new record receives the next article number for its newsgroup in durable log order.
- Allocation fails closed at overflow. Numbers are never wrapped, clamped, or reused.

## Derived serving state

The partition log is the source of truth for accepted ingestion. `catalogue.ovct` is the durable source of assigned article numbers. Identity indexes, the article-number index, and overview octets are derived from that log and catalogue.

After publication, `TryGetByArticleNumber` uses the ordered article-number index, `TryGetByMessageId` uses the identity index with exact Message-ID verification, and `QueryRange` walks a bounded inclusive window in article-number order. Serving-index rebuild publishes a complete snapshot so a concurrent lookup cannot observe a cleared index and report a durable membership as absent. Compact locators remain in memory. Overview fields are loaded from the log for each hit. Zstandard-compressed serving segments remain a later packaging step. The repository currently has no Zstd package, and this work does not claim the earlier compressed-corpus capacity numbers.

Sealed segments may later be placed on SATA while active logs and indexes use NVMe, subject to the previously documented storage design. This establishment does not move sealed files between media.

## Component boundaries

| Namespace | Responsibility |
|---|---|
| `Contracts` | Ingestion, log, identity, serving, and manifest codecs |
| `Log` | Single-writer durable append log and torn-tail recovery |
| `Catalogue` | Partition writer, producer sequences, exact deduplication, finalisation, lookup |
| `Configuration` | Host options, validation, and configuration bootstrap diagnostics |
| `NntpDb` | Loads `nntpsharedconfig` and publishes MySQL-exclusive RabbitMQ options |
| `Placement` | MySQL placement catalogue, grant authority, and generation fencing |
| `RabbitMq` | Declares the existing publisher-compatible `overviewdb.queue` topology |
| `Hosting` | Common lifecycle adapter, store ownership, RabbitMQ connection observation, process-kill helper, and local benchmarks |
| `Logging` | Thin Serilog facade over Common `HostFileLogging` |

## Host startup

`Program.Main` first handles standalone diagnostic and benchmark switches. Those paths bypass the Generic Host.

Otherwise the process:

1. Creates a Serilog bootstrap logger.
2. Builds the Generic Host from `AppContext.BaseDirectory`.
3. Loads `{entry assembly}.json` and `{entry assembly}.{environment}.json` through Common `ApplicationJsonConfiguration`.
4. Registers Serilog from `OverviewDb:Logging` and the Common `ApplicationLifecycle` stack.
5. Validates `OverviewDb` options, requires `OverviewDb:ServerId`, and requires `ConnectionStrings:NntpDB`.
6. Starts application services in registration order:
   - `NntpDbService` opens MySQL and runs `SELECT 1`.
   - `OverviewDbPlacementCatalogueService` verifies catalogue schema version 5 on the MySQL primary and registers this server's membership and advertised locator endpoints.
   - Optional RabbitMQ logging starts only when `OverviewDb:Logging:RabbitMQ:Enabled` is true: shared configuration, Common `RabbitMqService`, and connection observation.
   - `OverviewStoreApplicationService` opens `OverviewStore`, confirms live ownership of every existing local partition, recovers those partitions, and publishes the single store instance. Partition recovery takes an exclusive process writer lock on each partition directory before the log is opened.
   - `LocatorShardApplicationService` opens every locally owned locator shard under its `writer.ovlk` lock.
   - `OverviewLocatorListenerService` binds `OverviewDb:LocatorListenAddress`/`LocatorListenPort` and serves `OVDL` UpsertConfirm to allowlisted sources.
   - `OverviewMembershipListenerService` binds `OverviewDb:QueryEndpoint` after the locator listener is ready.
7. Reports lifecycle `Running` only after that sequence succeeds.

Relative `OverviewDb:DataDirectory` values resolve against `AppContext.BaseDirectory` through Common `ApplicationLocalPath`.

Storage and logging settings come from OverviewDB JSON, environment JSON overlay, Generic Host environment variables (`OverviewDb__*`), `VECTOR__*` variables, then command-line arguments.

`ConnectionStrings:NntpDB` comes from Generic Host configuration, normally `ConnectionStrings__NntpDB`. Membership publication requires that MySQL primary. RabbitMQ broker settings, when the optional log sink is enabled, come only from MySQL `nntpsharedconfig` through Common `AddMysqlExclusiveRabbitMqOptions`.

The host does not declare `overviewdb.queue`, consume messages, publish OverviewDB records, or listen for NNTP. Membership RPC is documented in [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md).

Publisher identity, durable sequencing, schema version 2, canonicalisation, and expiration removal are implemented. D6 Stage 2 implemented local locator storage. D6 Stage 3 implemented catalogue shard map and fencing. D6 Stage 4 implemented `OVDL` locator RPC. Membership ACK (`Durable` / `AlreadyPresent`) now waits for durable partition membership, durable locator confirmation, and a final partition-fence confirmation. Publisher journal `Committed` follows that ACK. Grouped `Present` is not completion by itself. D6 Stage 5 implemented group-less Message-ID resolution: the locator discovers candidate memberships, and the live partition owner verifies each one. Unavailable or incomplete lookup is never reported as absence. D6 Stage 6 implemented per-shard locator rebuild from the complete authoritative partition inventory. A rebuilt shard returns to `Open` only after fenced verification. D6 Stage 7 implemented fenced movement of one physical locator shard between registered OverviewDB servers. The catalogue ownership switch is the linearisation point. D6 Stage 8 recorded measured locator, OVDL, publication, lookup, soak, and reliability evidence. The Stage 8 verdict is **CONDITIONAL PASS**. NNTP `OVER <message-id>` remains unimplemented. Production ingest remains gated by backup/restore. Earlier text that called the locator wait future work predates Stage 4.

## RabbitMQ connection ownership

Common `RabbitMqService` is the single process-level connection owner. OverviewDB does not create a second connection manager, reconnect loop, or connection wrapper.

`RabbitMqService.StartAsync` runs only when OverviewDB RabbitMQ logging is enabled. In that case initial connect failure fails startup and does not report `Running`. When logging is disabled, broker unavailability does not prevent membership RPC.

After a successful start, a lost connection is a degraded runtime state. Common reconnects with backoff until a new generation is installed or shutdown cancels recovery. The Common lifecycle remains `Running` during that recovery. OverviewDB observes replacement through `IRabbitMqService.ConnectionReplaced`. It does not represent a separate readiness state.

Callers must use `TryGetCurrent` for each use. They must not retain ownership of, or dispose, the Common connection.

## RabbitMQ topology

ReaderService and TransitService still declare `overviewdb.queue`. D5 membership completion does not publish to that queue. OverviewDB does not declare or consume it. The historical publisher contract remains:

| Property | Value |
|---|---|
| Exchange | AMQP default exchange (`""`) |
| Queue | `overviewdb.queue` |
| Routing key | `overviewdb.queue` |
| Queue type | `quorum` (`x-queue-type`) |
| Durable | `true` |
| Exclusive | `false` |
| Auto-delete | `false` |
| Explicit binding | none |
| Other queue arguments | none |
| Publisher confirms | enabled on the publisher channel |
| Mandatory publish | `true` |
| Per-message expiration | omitted |

The default exchange delivers a publication to the queue whose name equals the routing key. Reader and Transit declare the queue. OverviewDB membership publication does not use it.

The declaration arguments contain only `x-queue-type=quorum`. There is no `x-max-length`, `x-message-ttl`, or dead-letter argument.

## Host shutdown

Shutdown stops application services in reverse registration order:

1. `OverviewMembershipListenerService` stops accepting connections and waits for in-flight membership handlers.
2. `OverviewStoreApplicationService` stops publishing the store and disposes it exactly once.
3. Optional RabbitMQ logging stops when it was started.
4. Placement and `NntpDbService` stop.

Partition disposal finishes the writer loop so already accepted ingest reaches its durable completion boundary. The host does not add a separate drain queue.

Startup failure, including missing MySQL configuration, catalogue failure, store open/recovery failure, listener bind failure, or optional RabbitMQ logging connect failure, does not report `Running` and does not leave the store published.

## Out of scope

- Historical provider connectivity and the complete historical import workflow
- RabbitMQ consumers and acknowledgement implementation
- Consumer-side poison handling and dead-letter topology
- Multi-partition routing beyond publisher journal partition `1`
- Health checks and systemd notify
- Native AOT packaging, systemd units, and operator deployment of this host
- Compressed serving-segment publication
- Backup tooling

Phase E1 closed the publisher-side mapping gaps. The consumer, ACK boundary, and poison topology remain unimplemented. See [`OVERVIEWDB-INGESTION-CONTRACT.md`](OVERVIEWDB-INGESTION-CONTRACT.md).

## Durability boundary

A successful append or ingest means the covering `FileStream.Flush(flushToDisk: true)` completed, and a newly created or replaced directory entry was flushed where the platform API supports it. Process-kill tests recover a durable prefix. Those tests are not a power-loss proof. See `OVERVIEWDB-RECOVERY.md`.

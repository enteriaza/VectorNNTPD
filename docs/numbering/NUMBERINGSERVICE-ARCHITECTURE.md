# NumberingService — In-memory allocation architecture

**Date:** 2026-12-25  
**Status:** Implemented NumberingService architecture. Primary allocation counters are in memory. Durable membership and replay identity live in `membership.sqlite`. Allocator coordination lives in independent `allocator.sqlite`. MySQL remains authoritative for `nntpgroups`. Transit and Reader workers publish NMIB. OverviewDB consumes numbered NMOB memberships and does not allocate article numbers.  
**Service:** `VectorNNTPD.NumberingService` (in-memory allocator, SQLite reservation/fencing, SQLite membership index, Bloom accelerator, MySQL catalogue, partitioned checkpoints, batched RabbitMQ, development OverviewDB simulator)  
**Revision:** End-to-end numbering integration. Heartbeat interval is 1,000 ms and Redis TTL is 2 seconds. Those timing values are settled. Transit and Reader workers publish NMIB. OverviewDB consumes NMOB. Production IdentityRetention is permanent.

Evidence classes:

- **Verified RFC requirement:** quoted or paraphrased from the local RFC text under `docs/standards/rfcs/`.
- **Verified existing behaviour:** observed in the current working tree.
- **Measured local evidence:** a benchmark or probe report present on this machine. Not a CI baseline and not a production claim.
- **Proposed design:** a recommendation awaiting implementation.
- **Calculated estimate:** arithmetic from stated sizes or rates. Not a measurement.
- **Unverified assumption:** a claim this investigation could not establish.
- **Tunable parameter:** a numeric or policy value that implementation must leave configurable and that production must set from measurement.
- **Decision requiring approval:** a product or operational choice that implementation must not invent.
- **Settled product decision:** an explicit VectorNNTP rule that this document must not reopen.

This document records the NumberingService allocation architecture and the implemented end-to-end numbering path. Transit and Reader workers publish NMIB after heartbeat admission. OverviewDB consumes NMOB. `Xref` header writing remains later producer work.

---

## 1. Executive summary and architectural recommendation

**Foundational principle:** NumberingService is the sole authority for article-number allocation, group membership numbers, and the membership set used to construct `Xref`. OverviewDB is a downstream persistence service.

The current implementation allocates in memory from a fenced SQLite reserved range, publishes batched `NMRB`/`NMOB` results, and completes an article only after the development OverviewDB simulator commits and the callback is applied. MySQL remains the `nntpgroups` catalogue. Local complete-path measurement on 2026-12-25, with live MySQL, RabbitMQ, and Redis, 10-second warmup, 30-second measure, and producer inflight 2,048, completed **10,149.6 article operations/sec**, with p50 **164.51 ms**, p95 **369.07 ms**, and p99 **478.34 ms**. **Measured local evidence.** Those figures are not a production baseline. They do show that the completed path is above the 8,000/s floor. Historical SQLite-path measurement on the same day completed 3,178 ops/s and is retained only as predecessor evidence.

**Settled product decisions retained:**

- `nntpgroups.count_low` is always 0 and never changes. Article allocation starts at 1. Article number 0 is a watermark value only and is never allocated. Empty groups use `count_low = 0` and `count_high = 0`.
- Article numbers use the full unsigned 64-bit range.
- OverviewDB reports durable persistence outcomes asynchronously. Exactly-once persistence is not promised.
- HistoryDB/Redis duplicate filtering is not a NumberingService identity store.
- No distributed transaction, two-phase commit, global allocator lock, or timestamp-based waiting is introduced.
- No backwards compatibility or legacy-format preservation is required.

**Settled product decisions of this redesign:**

- Local `allocator.sqlite` owns schema version, owner fencing, and durable `reserved_high`. Durable membership identity lives in independent `membership.sqlite`. There is no per-article allocator journal. Membership inserts are durable SQLite writes on the allocation path.
- Steady-state allocation of a group that already holds a valid reserved range does not wait for reservation I/O, checkpoint flush, or OverviewDB. The first allocation of a previously unreserved group waits for that group’s initial reservation.
- Deployment assumes one NumberingService host and one local durable data directory. SQLite locking is not distributed fencing across machines.
- An article number that might have been exposed externally is never reused. Gaps are acceptable.
- NumberingService returns the complete membership allocation for an article. That allocation is the information required to construct `Xref`. The `Xref` hostname is the stable numbering namespace `number.vectornntp.net`. Per-storage-node `Xref` hostnames are forbidden. Producer-side header writing is future integration work.
- NumberingService publishes its Redis heartbeat at least once per second. Redis key expiry is exactly 2 seconds. Those values are settled product requirements and are not subject to benchmark approval. Producers treat a missing, expired, malformed, or unreadable heartbeat as Unavailable and fail closed when they cannot verify availability.
- Healthy is published only after ownership, recovery, RabbitMQ connectivity, and allocation readiness are established. A transition to Degraded or Unavailable is reflected immediately in the next heartbeat publication. Heartbeat publication failure must not leave producers believing NumberingService is Healthy. Graceful shutdown publishes Unavailable or removes the heartbeat key. Heartbeat publication is lightweight and must not block the allocation path.

**Recommended architecture:**

1. One active NumberingService process owns allocation. Owner generation is a fencing token. SQLite verifies it on reservation and watermark writes. A process lock on `allocator.lock` rejects a second instance on the same data directory. A later OverviewDB change must enforce owner generation at durable commit.
2. Per-group allocation state lives in memory: current article number, reserved high-water mark, owner generation, allocation generation, and reservation-replenishment state. Membership identity and replay live in `membership.sqlite`, with a bounded Bloom filter as a reconstructible accelerator.
3. Groups are partitioned so allocation of different groups proceeds concurrently. One group has one serial allocator. There is no process-wide allocation lock.
4. Range reservation is lazy and activity-driven. Inactive groups receive no reservation. Replenishment happens before exhaustion. Reservation and owner-generation fencing occur in one SQLite transaction.
5. `count_high` continues to follow OverviewDB availability evidence. Reservation does not publish unused reserved numbers as `count_high`.
6. Crash recovery uses partitioned checkpoint files plus SQLite `reserved_high`. If checkpoint state is uncertain, the remainder of the previously reserved range is abandoned and allocation resumes above the durable reserved high-water mark. If `membership.sqlite` stores a higher article number than the recovered cursor, recovery raises the cursor so a lagged checkpoint cannot reuse an exposed number.
7. Producers and NumberingService exchange batched RabbitMQ messages. NumberingService returns the complete membership allocation for each article. Producer-side `Xref` header writing can follow later. NumberingService publishes membership batches to OverviewDB.
8. NumberingService publishes a Redis heartbeat at least once per second with a 2-second key expiry, using the existing Redis client functionality. The heartbeat carries readiness, ownership, capacity, and acceptance state. Healthy is published only after ownership, recovery, RabbitMQ connectivity, and allocation readiness. Degraded or Unavailable appears in the next heartbeat publication immediately. Redis failure, publication failure, and unverifiable heartbeat are treated as not Healthy. Producers fail closed. Heartbeat publication is lightweight and does not block the allocation path.
9. The accepted exceptional-failure trade-off is limited loss of recently accepted articles. Article-number uniqueness and non-reuse of exposed numbers remain protected. BackFiller is the expected recovery path for retrievable missing articles.

**Do not assume** in-memory allocation is fast enough by itself, RabbitMQ delivery is exactly-once, OverviewDB commit order equals allocation order, BLAKE3 is collision-free, buffered checkpoint writes are durable, Redis unavailability means NumberingService is healthy, or that current OverviewDB already implements the numbering callback contract.

OverviewDB production ingest stores the NumberingService article number from NMOB. Local article-number allocation is not a production OverviewDB path. Reader/Transit workers check `nntpd:numbering:hb` and publish NMIB. A numbered membership RPC remains available for catalogue lookup and test ingest; it does not allocate numbers.

---

## 2. Authority and ownership

### 2.1 NumberingService owns

- Per-newsgroup article-number allocation.
- Allocation identity, allocation generation, and durable replay of a committed unexpired identity.
- The complete membership set returned for `Xref` construction.
- Owner generation and fencing of allocation side effects.
- Durable SQLite range reservation.
- Durable membership and replay identity in `membership.sqlite`.
- Checkpoint publication of recoverable allocator counters.
- Publication of `count_low = 0` and the current `count_high` into `nntpgroups` from OverviewDB availability evidence.
- Redis heartbeat publication at least once per second, with a 2-second key expiry, for producer admission.

### 2.2 OverviewDB owns

- Durable storage of the numbered membership and its allocation generation.
- Atomic generation comparison and owner-generation comparison as part of that durable commit.
- Idempotent handling of a duplicate `(canonical group, Message-ID)` membership: keep the originally stored article number.
- Reporting persistence outcomes and current stored state back to NumberingService.
- Reporting subsequent membership removals or availability changes.

An OverviewDB callback reports what became durable. It does not grant allocation authority.

These OverviewDB ownership statements are the required later contract. They are not current OverviewDB behaviour.

### 2.3 Future producer integration owns

Reader and Transit workers own these producer responsibilities. NumberingService still does not speak NNTP and does not allocate from command handlers.

- Publishing numbering input batches.
- Receiving the complete membership allocation returned by NumberingService.
- Constructing `Xref` from that allocation and the stable numbering hostname, when that later work is authorised.
- Heartbeat verification, admission control, bounded spooling of already accepted work, replay, and fail-closed behaviour when NumberingService is unavailable.
- Existing HistoryDB duplicate filtering for Message-IDs.

### 2.4 Current repository state

Current NumberingService allocates article numbers in memory from reserved ranges, records membership identity in `membership.sqlite`, publishes batched `NMIB`/`NMRB`/`NMOB`/`NMCB` contracts, returns memberships to producers, and does not reclaim or reuse an unconfirmed number. **Verified existing behaviour.**

Current OverviewDB production ingest stores the NumberingService article number from NMOB. Local article-number allocation is not a production OverviewDB path. OverviewDB consumes `overviewdb.numbering.input`. A numbered membership RPC remains available for catalogue lookup and test ingest; it does not allocate numbers. Reader `OVER` is not implemented. The current reader-facing catalogue lookup is OverviewDB membership/locator RPC. **Verified existing behaviour.**

OverviewDB stores the NumberingService-assigned number, consumes numbered membership batches, treats duplicate `(group, Message-ID)` as the original membership when the stored number matches, and fails closed on a conflicting number or occupied article number. Producer workers check `nntpd:numbering:hb`, publish NMIB, and settle journal work only after OverviewDB catalogue confirmation. `Xref` construction remains later work.

### 2.5 Current-stage boundary

The OverviewDB simulator remains a NumberingService development path. Production catalogue commit is OverviewDB NMOB consumption. Production readiness is not established by NumberingService unit tests alone. The complete live crash and replay matrix, physical power-loss acceptance, and the measured complete-path floor remain outstanding.

---

## 3. Scope and explicit non-goals

### 3.1 In scope

- In-memory per-group allocation.
- Lazy, fenced SQLite range reservation and adaptive reservation policy.
- Partitioned checkpoint files and crash recovery that never reuses a possibly exposed number.
- Batched RabbitMQ input, membership output, producer result, and callback contracts.
- Return of the complete membership allocation required to construct `Xref`.
- Redis heartbeat publication at least once per second with a 2-second key expiry, and the producer-visible admission contract that later producer integration consumes.
- The future producer spool contract, retained only as an interface for accepted work that cannot yet be numbered.
- `count_low = 0` and `count_high` from OverviewDB availability evidence.
- The development OverviewDB simulator exercising the actual batch contracts through RabbitMQ.
- Performance measurement of the complete path.

### 3.2 Non-goals

- Implementing OverviewDB storage in this documentation task.
- Redesigning `OverviewArticleV1`.
- D8 NNTP overview commands.
- Implementing Reader/Transit integration, producer-side `Xref` header writing, producer heartbeat admission, or producer spooling in the current NumberingService stage.
- Treating current Reader/Transit `Xref`, spool, or admission behaviour as a NumberingService defect.
- Article-body storage.
- Exactly-once RabbitMQ delivery.
- Exactly-once OverviewDB persistence.
- Distributed transactions or a mandatory cancellation handshake.
- Multi-writer allocation for the same newsgroup.
- Using HistoryDB as allocation state.
- Applying the RFC 3977 32-bit article-number ceiling to VectorNNTP.
- Raising `count_low` to follow the lowest currently available membership.
- Preserving SQLite schema, WAL, or recovery format.
- Reusing an article number that might have been exposed.

---

## 4. Existing repository infrastructure inventory

### 4.1 Solution and host conventions

| Item | Finding | Class |
|---|---|---|
| Solution | `VectorNNTPD.slnx` contains BackFiller, Common, Numbering, OverviewDb, Reader, Storage, Transit, and their tests. | Verified existing behaviour |
| NumberingService | `src/VectorNNTPD.NumberingService` exists. Current implementation uses an in-memory allocator, fenced SQLite range reservation, durable `membership.sqlite` identity, a bounded Bloom accelerator, MySQL `nntpgroups` catalogue operations, partitioned checkpoints, batched NMIB/NMRB/NMOB/NMCB frames, Redis heartbeat, and a development OverviewDB simulator. | Verified existing behaviour |
| Target | `net10.0`, x64 only, nullable, warnings as errors. | Verified existing behaviour |
| Host model | .NET Generic Host worker. JSON is `{entry assembly}.json`. NumberingService already uses entry-assembly JSON and Common RabbitMQ/NntpDB helpers. | Verified existing behaviour |
| Common lifecycle | NumberingService already registers Common `ApplicationLifecycle` / `ApplicationServiceManager` and hosts `NumberingRuntime` as an `IApplicationService`. | Verified existing behaviour |
| Production publish | Native AOT `win-x64` / `linux-x64` is enabled for BackFiller, Storage, Reader, Transit, and NumberingService. | Verified existing behaviour |
| Common identity visibility | `VectorNNTPD.Common.csproj` already grants `InternalsVisibleTo` to NumberingService and its tests. The previous architecture statement that NumberingService was absent is stale. | Verified existing behaviour |

NumberingService already uses the Common lifecycle stack. systemd packaging and Native AOT publish are in the current NumberingService deployment path.

### 4.2 Common lifecycle

Reuse `ApplicationLifecycle`, `ApplicationServiceManager`, `IApplicationService`, and `ApplicationState` unchanged. `ApplicationState` is only `Created`, `Starting`, `Running`, `Stopping`, `Stopped`. **Verified existing behaviour.** Healthy / Degraded / Unavailable are NumberingService runtime states layered on that lifecycle. **Verified existing behaviour.**

`IApplicationService.Execution` lets the manager observe unexpected worker completion. Numbering workers must expose their loops through `Execution` and must not swallow exceptions.

### 4.3 Common RabbitMQ

Reuse `RabbitMqService`, `IRabbitMqManualAckChannel`, and `IRabbitMqAsyncConfirmPublishChannel`. One process connection, monotonic generation, automatic recovery disabled. Confirm channel `PublishAsync` returns after the write. Outstanding confirms are bounded. Publisher confirms, nacks, and `BasicReturn` remain distinct. **Verified existing behaviour.**

The confirm-publish channel remains internal to Common. NumberingService already consumes it through `InternalsVisibleTo`. A public Common boundary remains a **decision requiring approval** only if a different boundary is wanted.

NumberingService must not reuse `overviewdb.queue`. Producer workers publish NMIB to `numbering.input`. The development OverviewDB simulator remains available for NumberingService tests.

AMQP already carries the body length. Numbering RabbitMQ frames do not add a second length prefix.

### 4.4 MySQL / NntpDB

`ConnectionStrings:NntpDB` is the established MySQL authority. NumberingService already uses it. Article-number and generation columns must be `BIGINT UNSIGNED`. `MySqlNntpDbConnection.ConvertUnsignedCount` accepts CLR `ulong` through `ulong.MaxValue`. **Verified existing behaviour.**

Checked-in `docs/schema/` scripts do not create `nntpgroups`. **Verified existing behaviour.**

Current `NumberingCatalogue.ReserveRangesAsync` confirms each group in MySQL `nntpgroups`, then advances SQLite `reserved_high` in an owner-fenced `BEGIN IMMEDIATE` transaction. **Verified existing behaviour.**

Current reservation does not update `nntpgroups`. **Verified existing behaviour.** That remains correct for `count_high`, because `count_high` is an availability watermark, not a reservation watermark.

Allocator coordination files live under the NumberingService data directory:

```text
{DataDirectory}/allocator.sqlite
{DataDirectory}/allocator.lock
```

SQLite uses WAL and `synchronous=FULL`. Unsigned 64-bit article numbers and owner generations are stored as 8-byte big-endian BLOBs. Owner fencing uses `generation` only. The unused MySQL column `last_accepted_owner_generation` is not part of the SQLite owner contract. SQLite is the only coordination authority. The previous MySQL tables `numbering_allocator_state`, `numbering_owner`, and `numbering_schema` have been retired and are not runtime dependencies.

Authoritative local recovery files are `allocator.sqlite`, `allocator.hwm`, and `checkpoints/`. Backup uses SQLite online backup plus a checkpoint copy taken before the SQLite snapshot. Restore fails closed when recency cannot be proved. `nntpgroups.count_high` is never a reservation recovery source.

### 4.5 Redis

NumberingService reuses the existing Redis client functionality already present in this repository: one shared connection, `SET` with native TTL, and fail-closed availability. It does not invent a second Redis protocol or a second client implementation.

Common now contains `VectorNNTPD.Common.Redis`. NumberingService uses that client for heartbeat `SET` with native TTL. **Verified existing behaviour.** Reader/Transit still carry duplicated Redis stacks. A third incompatible heartbeat protocol is forbidden.

### 4.6 Identity and hashing

| Item | Finding | Class |
|---|---|---|
| Package | `Blake3` 3.1.0. | Verified existing behaviour |
| `ArticleId.FromMessageId` | BLAKE3-256 of exact Message-ID value octets, including `<` and `>`, no trim, no case-fold. | Verified existing behaviour |
| Overview canonicalisers | Newsgroup: unfold, ASCII trim, ASCII-lowercase, length 1–256. Message-ID: unfold, length 5–250 including brackets, case preserved. | Verified existing behaviour |
| Current Numbering identity | `GroupHash = BLAKE3("VNNTP-NG-v1\0" \|\| canonicalGroup)`, `MessageIdHash` equals `ArticleId`. | Verified existing behaviour |

### 4.7 `nntpgroups` usage and field meanings

Checked-in DDL for `nntpgroups` does not exist. The previously supplied live DDL remains **unverified** against live MySQL in this revision.

```sql
CREATE TABLE `nntpgroups` (
  `group_name` varchar(255) NOT NULL,
  `group_description` varchar(150) DEFAULT NULL,
  `count_high` bigint unsigned NOT NULL DEFAULT '0',
  `count_low` bigint unsigned NOT NULL DEFAULT '0',
  `posting_status` enum('y','n','m','x','j') NOT NULL DEFAULT 'y',
  `last_update` datetime NOT NULL DEFAULT CURRENT_TIMESTAMP,
  `last_stored_message_id` varchar(250) DEFAULT NULL,
  `last_stored_article_date` int unsigned DEFAULT NULL,
  `last_stored_article_number` bigint unsigned DEFAULT NULL,
  PRIMARY KEY (`group_name`),
  KEY `idxLastUpdate` (`last_update`,`group_name`),
  KEY `idx_nntpgroups_count_high` (`count_high` DESC)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_0900_ai_ci;
```

Current NumberingService checkpoint writes `count_low = 0` and `count_high` from `available_high`. **Verified existing behaviour.** External writers of `nntpgroups` outside this repository are **unverified**.

`nntpgroups` has no `reserved_high` column. Durable reservation high-water belongs in SQLite `numbering_allocator_state`. Updating `nntpgroups.count_high` at reservation time would advertise unused numbers and is forbidden.

The supplied `group_name` width is `varchar(255)`, while OverviewDB canonicalisation allows 256 octets. That mismatch remains **unverified** against live MySQL.

| Field | Meaning |
|---|---|
| `count_low` | Fixed catalogue watermark. Always 0. |
| `count_high` | Current externally reported upper article-number watermark, maintained from confirmed availability. |
| Estimated article count | Derived by `NewsgroupSnapshot.EstimateCount`. Not stored. |
| `last_stored_*` | Unused in this tree. Not RFC watermarks. |

NumberingService does not create `nntpgroups` rows unless a later product decision authorises catalogue administration. **Recommended default; decision requiring approval.**

### 4.8 Xref contract inputs

RFC 5536 section 3.2.14 defines `Xref` as `"Xref:" SP server-name 1*(FWS location)`, where `location` is `newsgroup-name ":" article-locator`. The traditional locator is a decimal article number. **Verified RFC requirement.**

NumberingService returns the complete membership allocation required to construct that header. Producer-side header writing is future integration work and is not a current NumberingService implementation item.

Giganews `Xref` output is an external convention reference only: a stable server hostname followed by `group:number` pairs. It is not evidence of Giganews internals. The VectorNNTP example is:

```text
Xref: number.vectornntp.net 0.test:124646
```

A cross-post contains each applicable canonical newsgroup and its own group-local number.

### 4.9 Producer input contract

NumberingService consumes producer overview payloads on the numbering input contract in section 6. The current producer ingest path is future integration context. It is not a NumberingService defect and is not documented further here.

### 4.10 Binary-format conventions already in the repository

| Convention | Use for numbering? |
|---|---|
| Little-endian integers | Yes |
| CRC-32C | Yes, for numbering RabbitMQ frames and checkpoint records |
| IEEE CRC-32 | No |
| Protobuf `OverviewArticleV1` schema version 2 | Yes, as the opaque overview payload |
| TCP 4-byte length prefix | No. AMQP already delimits the body. |
| Membership RPC magic/version without CRC | Do not copy the missing CRC. |

### 4.11 Current measured bottlenecks this design removes

Local reports under the NumberingService test output directory, dated 2026-12-25, recorded:

| Probe | Result | Class |
|---|---|---|
| End-to-end completed path, 30 s warmup + 120 s measure | 3,178.1 ops/s; p50 575.36 ms; p95 908.85 ms; p99 975.17 ms | Measured local evidence |
| Same report, allocation wait | `avg_allocate_ms=86.27`, including SQLite durability wait | Measured local evidence |
| Same report, callback apply | `avg_callback_apply_ms=70.90` | Measured local evidence |
| Same report, publication | `avg_publish_ms=38.90` | Measured local evidence |
| Same report, per-group gate wait | `avg_gate_wait_ms=15.89` | Measured local evidence |
| SQLite journal probe | 9,779.1 ops/s | Measured local evidence |
| Simulator store probe | 7,544.9 ops/s | Measured local evidence |
| RabbitMQ hop probe | 37,324.5 ops/s | Measured local evidence |
| Three-hop probe | 17,062.3 ops/s | Measured local evidence |
| Dual-hop, 8 workers | 28,088.1 aggregate ops/s | Measured local evidence |
| ACK queue probe, quorum | about 38,600–38,800 ops/s | Measured local evidence |

These historical measurements used one NMIN per article, one NMOU per membership, and SQLite durability on the allocation and callback paths. They are evidence from one machine and one run. They are not a CI baseline.

The replacement path removed those SQLite and per-article publication waits. Current complete-path wait states from the 2026-12-25 inflight-2048 measurement are dominated by publisher-confirm wait (`avg_publish_wait_ms=77.925`), batch linger/fill (`avg_linger_wait_ms=33.222`), and simulator durable commit (`avg_simulator_commit_wait_ms=22.601`). Allocation itself averaged `0.006 ms`. Input-queue wait averaged `0.040 ms`. Callback apply averaged `0.000 ms`. Checkpoint flush plus watermark write averaged `729.526 ms` and runs off the allocation wait path.

---

## 5. Existing HistoryDB assessment

HistoryDB is a producer duplicate filter keyed by Message-ID digest. It is not per-group, not durable across Redis TTL, and not a numbering journal. NumberingService must not consult HistoryDB for allocation idempotency. How later producer integration orders HistoryDB remember against numbering result is future producer work, not a current NumberingService implementation decision.

---

## 6. Numbering, result, OverviewDB, and callback contracts

Contracts below are implemented as batched v2 frames. There is no v1 compatibility layer.

### 6.1 Encoding rules common to all numbering frames

- Integers are unsigned little-endian.
- Hashes are raw 32-byte values, not hex.
- Variable fields are length-prefixed. Lengths are `u16` except where a table states `u32`.
- The AMQP body is the complete frame. There is no extra length prefix.
- The last 4 bytes are CRC-32C of every preceding byte in the body.
- CRC-32C uses the Castagnoli polynomial already used by OverviewDB storage.
- Unknown version, bad magic, truncated body, leftover bytes, CRC failure, or a field outside the stated range is invalid.
- Flags that are not defined here must be zero.
- Article number 0 is invalid on any allocated membership.
- A batch is a transport grouping. Each contained article and membership remains independently identifiable.

### 6.2 Existing overview payload

ReaderService and TransitService already produce `OverviewArticleV1` schema version 2. NumberingService does not reconstruct overview metadata. It may decode the payload only far enough to read identity fields and to reject a payload that `OverviewArticleV1Codec.Decode` already rejects.

`OverviewArticleV1` does not contain an article number, allocation generation, owner generation, or `Xref`. Those values travel in numbering envelopes.

One payload is one logical article and may name more than one newsgroup.

### 6.3 Batch framing

Four batch magics replace the unbatched hot-path frames:

| Magic | Direction | Purpose |
|---|---|---|
| `NMIB` | Producer → NumberingService | Input batch of overview payloads |
| `NMRB` | NumberingService → producer | Complete membership allocation results, used to construct `Xref` |
| `NMOB` | NumberingService → OverviewDB | Numbered membership batch |
| `NMCB` | OverviewDB → NumberingService | Persistence callbacks. Callback batching is permitted under the same size and linger rules. |

Snapshot requests remain on `overviewdb.numbering.snapshot`. Snapshot and current-state responses may be batched as `NMCB` records.

#### 6.3.1 Common batch header

| Offset | Field | Size |
|---|---|---|
| 0 | Magic | 4 |
| 4 | Version `u16` = 2 | 2 |
| 6 | Flags `u16` = 0 | 2 |
| 8 | RecordCount `u32` | 4 |
| 12 | Batch sequence `u64` | 8 |
| 20 | Records | … |
| end-4 | CRC-32C | 4 |

`RecordCount` must equal the number of records actually present. A batch with `RecordCount = 0` is invalid. A batch with leftover bytes after the declared records is invalid.

Maximum batch payload, maximum record count, and maximum linger are **tunable parameters**. Candidate payload sizes to measure: 64 KiB, 128 KiB, 256 KiB, 512 KiB, 1 MiB, and 2 MiB. The expected operational range is approximately 512 KiB–1 MiB, subject to benchmark results. No production default is approved here.

The service must not delay low-volume traffic indefinitely while waiting for a batch to fill. Linger expiry publishes a partial batch.

Three size-protection boundaries remain distinct:

1. Broker/transport maximum, where available.
2. Consumer inspection of the delivered body length before parsing.
3. Envelope declared-length checks against the delivered body and the approved maxima.

A consumer-side length check does not prevent the RabbitMQ client from initially allocating the delivered body.

### 6.4 Input record inside `NMIB`

Each input record is one logical article:

| Field | Size | Notes |
|---|---|---|
| Record length `u32` | 4 | Length of the remainder of this record |
| ProducerId `u64` | 8 | Must equal payload `producer_id` |
| ProducerSeq `u64` | 8 | Must equal payload `producer_seq` |
| Reply key length `u16` | 2 | Producer result routing key, 1–255 |
| Reply key octets | K | Instance-scoped. A shared competing result queue is forbidden. |
| Overview payload length `u32` | 4 | |
| `OverviewArticleV1` bytes | P | Copied unchanged |

Validation of each record, after batch envelope checks:

- Reject a payload that `OverviewArticleV1Codec.Decode` rejects.
- Reject a decoded payload whose `article_id` does not equal BLAKE3 of `message_id`.
- Reject zero producer identity or sequence.
- Reject a payload that names no newsgroup.
- Reject a membership token outside 1–255 octets. NumberingService group identity uses `GroupName` and `NumberingLimits.MaxGroupOctets`.
- Do not recanonicalise overview fields.

A malformed batch is dead-lettered as a unit only when the batch envelope itself is invalid. When the envelope is valid and one record is invalid, NumberingService allocates the valid records and returns a per-record rejection for the invalid record. One bad article must not discard unrelated articles in the same batch.

### 6.5 Result record inside `NMRB`

NumberingService returns one result record per input article, to the reply key named by that input record.

| Field | Size | Notes |
|---|---|---|
| Record length `u32` | 4 | |
| ProducerId `u64` | 8 | |
| ProducerSeq `u64` | 8 | |
| Status `u8` | 1 | 1 allocated, 2 duplicate replay, 3 rejected |
| Reject reason length `u16` | 2 | 0 on success |
| Reject reason octets | R | Empty on success |
| MembershipCount `u16` | 2 | Number of allocated memberships. 0 on rejection. |
| Memberships | … | Repeated membership blocks |

Each membership block:

| Field | Size |
|---|---|
| Group length `u16` | 2 |
| Canonical group octets | G |
| ArticleNumber `u64` | 8 |
| AllocationGeneration `u64` | 8 |
| OwnerGeneration `u64` | 8 |

The membership list is the complete allocation set for that article, in the canonical payload newsgroup order after duplicate-name collapse. That list is sufficient for later producer integration to construct:

```text
Xref: number.vectornntp.net group1:number1 group2:number2
```

NumberingService may also return the preformatted `Xref` octets as an optional trailing field. If both are present, they must describe the same memberships. The membership list remains authoritative. Header writing itself is future producer work.

A duplicate identity that is still present in `membership.sqlite` and inside the retention window returns status 2 and the original numbers.

### 6.6 Membership record inside `NMOB`

Each membership record is one numbered membership. Cross-post expansion happens once, in NumberingService.

| Field | Size |
|---|---|
| Record length `u32` | 4 |
| OwnerGeneration `u64` | 8 |
| AllocationGeneration `u64` | 8 |
| ArticleNumber `u64` | 8 |
| GroupHash | 32 |
| MessageIdHash | 32 |
| Membership newsgroup length `u16` | 2 |
| Membership newsgroup octets | G |
| Overview payload length `u32` | 4 |
| `OverviewArticleV1` bytes | P |

Consumer rules:

- One membership record represents exactly one membership.
- The consumer uses the membership-newsgroup token. It must not fan out over the embedded `newsgroups` list.
- The embedded protobuf bytes must be identical to the originating input payload.
- If `(canonical group, Message-ID)` is already stored, OverviewDB keeps the original article number and reports the stored membership. It must not store a second number for the same identity.

The development simulator must consume this `NMOB` contract through RabbitMQ.

### 6.7 Callback contract

Callback event kinds remain:

| Value | Kind | Purpose |
|---|---|---|
| 1 | `Committed` | Named membership is durably stored |
| 2 | `Replaced` | Forbidden under the no-reuse rule except as an operator-visible fault if a later generation ever appears for the same number with a different identity |
| 3 | `RejectedStale` | Incoming generation or owner generation was stale |
| 4 | `Removed` | Named membership is no longer available |
| 5 | `CurrentState` | Reconciliation report of the currently stored occupant, or of absence |
| 6 | `GroupSnapshot` | Group-level `available_high`, emptiness, and snapshot version |
| 7 | `DuplicateIdentity` | Incoming publication named an already stored `(group, Message-ID)`; stored article number is authoritative |

Because numbers are not reused, a later OverviewDB implementation must not replace a stored occupant of a number with a different identity. A different identity at an occupied number is a fail-closed fault.

Callback records keep generation, owner generation, availability version, article number, hashes, and canonical octets, plus CRC-32C. Duplicate callbacks are harmless. Availability-changing events apply only when `AvailabilityVersion` is newer than the last applied version for that group. An empty-group snapshot reports the stored availability version, which is 0 before the first durable membership. A snapshot must not invent version 1, because that would make the first committed version 1 look stale.

A callback is applied in memory. Callback ACK does not wait for a disk flush. Checkpointing of `available_high` is asynchronous. After crash, `count_high` is rebuilt from OverviewDB snapshots, not from an unproven callback suffix.

### 6.8 Durability boundary a callback may represent

A callback may represent success only after OverviewDB has durably stored the generation-aware membership decision. RabbitMQ receipt, consume ACK, in-memory enqueue, or an uncommitted batch entry is not success.

### 6.9 Availability evidence for `count_high`

`count_high` changes only from current availability evidence:

- current-generation `Committed` above `available_high`
- `Removed` of the current `available_high`, using the carried `AvailableHigh`
- a newer `GroupSnapshot`

`count_low` remains 0. Unused reserved numbers and unconfirmed allocations must not appear in `count_high`.

### 6.10 Article-number range

RFC 3977 section 6 requires article numbers between 1 and 2,147,483,647. **Verified RFC requirement.** VectorNNTP allocates `1 .. ulong.MaxValue`. Exhaustion fails closed. No wrap, clamp, or signed truncation.

### 6.11 Later OverviewDB request path

Startup and recovery need OverviewDB to emit `GroupSnapshot` and `CurrentState`. Duplicate-identity recovery after NumberingService restart uses `membership.sqlite`. A committed unexpired identity returns the original article number. OverviewDB remains responsible for durable storage of the numbered membership it accepted.

### 6.12 Development-only OverviewDB simulator

The simulator remains a NumberingService integration-testing component. It must:

- Consume `NMOB` from `overviewdb.numbering.input` through RabbitMQ.
- Apply generation, owner-generation, and duplicate-identity rules.
- Persist simulated commit and callback obligation atomically.
- Publish callbacks only after that simulated commit.
- Exercise snapshot requests.
- Support the same confirm, return, timeout, and retry rules as NumberingService publication.

End-to-end tests and performance measurements must use the actual RabbitMQ queues and batch contracts. Direct method calls or in-process queues do not satisfy this contract.

---

## 7. Identity

### 7.1 Identity octets

Numbering identity is the exact `(canonical newsgroup, Message-ID)` octet pair from `OverviewArticleV1`. NumberingService hashes those octets only as accelerators. It does not rewrite them.

| Digest | Input |
|---|---|
| MessageIdHash | Exact Message-ID octets only. Must equal `ArticleId`. |
| GroupHash | `BLAKE3("VNNTP-NG-v1\0" \|\| canonicalGroup)` |

Accelerator key: `GroupHash[32] || MessageIdHash[32]`. Equality is the complete original group and Message-ID octets. The same Message-ID in two newsgroups is two memberships. There is no global Message-ID uniqueness constraint.

### 7.2 Durable membership and Bloom acceleration

`membership.sqlite` is the durable membership and replay authority. The primary key is the exact group and Message-ID octets. A live hit returns the original article number and generation. A committed identity associated with a different article number is a conflict.

The Bloom filter is a fixed-memory reconstructible accelerator. It never decides identity. A Bloom miss skips SQLite only while the filter is marked complete. A Bloom positive always verifies SQLite. A false positive cannot discard a new identity. Identities are added to the Bloom filter before the covering SQLite commit. After a rebuild scan, identities committed during the rebuild are added to the replacement filter before it becomes the serving filter.

Shipped defaults are `BloomFilterMemoryBytes = 536870912`, `BloomFilterFalsePositiveRate = 0.01`, and `IdentityRetention = 00:00:00`. Zero retains every committed identity for the lifetime of the OverviewDB catalogue. Finite expiry is rejected because replay and catalogue membership have no proven bound. Capacity consequences are documented in [configuration.md](configuration.md) and [operations.md](operations.md).

### 7.3 Retention and expiry

Membership retention is independent of Redis HistoryDB. Production retention is permanent. A live identity returns the original article number. Test-only finite windows may still expire rows; production configuration rejects a positive `IdentityRetention`. SQLite remains authoritative.

### 7.4 Collision bounds

BLAKE3-256 remains the identity digest. Accidental collision is possible. Uniqueness is not claimed. Original octets are stored in `membership.sqlite` for the retention window so a hash or Bloom hit can be verified.

---

## 8. Allocation lifecycle, generations, and the no-reuse rule

### 8.1 Allocation states

| State | Meaning |
|---|---|
| Allocated | Number and generation assigned in memory. Not yet published. |
| Result published | Producer result publication met the complete success condition. |
| Membership published | OverviewDB membership publication met the complete success condition. |
| Confirmed | Matching OverviewDB callback recorded for the current generation. |
| Abandoned | Recovery or failure left the number unprovable or unpublished after it might have been exposed. The number is a gap. It is never reused. |

Input ACK is a delivery state. An input batch may be ACKed while allocations are still unconfirmed by OverviewDB.

### 8.2 Fresh allocation only

Every successful new membership receives the next unused number from the group’s reserved range. The counter advances. There is no reclaim pool and no reuse of an unconfirmed number.

If a callback is lost, the number remains assigned to that membership until OverviewDB evidence or operator action proves otherwise. The number is not given to a different article.

### 8.3 Duplicate classes

| Case | Expected behaviour |
|---|---|
| RabbitMQ redelivers an unacked input while identity is live | Return the same numbers and generations. Republish result and membership records if needed. Do not allocate again. |
| Producer retries while identity is live | Same numbers. Status duplicate replay. |
| Same Message-ID in two newsgroups | Two identities, two article numbers. |
| Hash hit, octets differ | Fail closed. |
| Identity miss after restart, membership committed and unexpired | Return the original number from `membership.sqlite`. |
| Identity miss after restart, membership not committed | Allocate a new number from the recovered cursor, which is above any possibly exposed number. An uncommitted number is a gap if it might have been exposed. |
| Identity miss after retention expiry | NumberingService allocates a new number from the current range. If OverviewDB still stores the earlier membership, OverviewDB keeps the original stored number and reports `DuplicateIdentity`. The new number becomes a gap. |
| Callback for an unknown or obsolete generation | Ignore for current state. |

### 8.4 Allocation generation

Allocation generation remains a per-group monotonic operation sequence. Every new allocation in a group receives the next generation. Duplicate replay returns the original generation. Generation does not reset after identity expiry. Owner generation remains a separate fencing value.

### 8.5 Cross-post allocation

One article naming N groups receives N group-local numbers. Allocation of those memberships is one article-level operation: either every named group that exists in `nntpgroups` is allocated, or the article is rejected. A missing group rejects the article. Partial `Xref` is forbidden.

If one group’s range cannot be replenished, the article is not partially numbered. The input record remains unsettled and is retried, or the producer is told the service is degraded.

### 8.6 No-reuse rule

An article number that might have been exposed externally must never be reused.

A number is treated as possibly exposed when any of the following is true:

- it was allocated in memory
- a producer result containing it was published or might have been published
- a membership record containing it was published or might have been published
- recovery cannot prove that it was never allocated

If recovery cannot prove the fate of a reserved range, the unused remainder is abandoned. Allocation resumes at `reserved_high + 1` after a new reservation.

---

## 9. RFC 3977 watermark semantics and the VectorNNTP `count_low` convention

RFC 3977 section 6 requires one article per number in a group, permits different numbers for cross-posts, and describes later arrivals as having higher numbers. **Verified RFC requirement.** VectorNNTP extends the numeric range. Fresh allocation assigns increasing unused numbers. Gaps from abandoned ranges are allowed. Reuse of exposed numbers is forbidden.

`count_low` remains always 0. Article 0 is never allocated. Empty groups use `0,0`. NumberingService writes those catalogue watermarks. How later producers serve or estimate them is outside the current NumberingService stage.

| Value | Meaning | Client-visible? |
|---|---|---|
| `count_low` | Fixed 0 | Yes |
| `count_high` | Highest currently available confirmed number | Yes |
| `reserved_high` | Highest number reserved against allocator rewind | No |
| `next_article` | Next fresh number to allocate | No |
| `allocated_high` | Highest number allocated | No |
| `available_high` | Highest currently stored confirmed number | No |

`reserved_high` is not `count_high`.

---

## 10. In-memory allocation and SQLite range reservation

### 10.1 In-memory group state

For each group that has required allocation, NumberingService keeps:

- canonical group octets and `GroupHash`
- `next_article`
- `reserved_high`
- `allocated_high`
- `next_allocation_generation`
- owner generation under which the current range was reserved
- reservation-in-flight flag and replenishment threshold
- activity counters used by the adaptive reservation policy
- `available_high` and `availability_version`

Groups that have never required allocation have no reservation and no in-memory allocator state.

Approximately 144,000 groups exist, and most receive little or no traffic. **Unverified assumption** of the group count until live catalogue measurement. The design must not reserve ranges for inactive groups.

### 10.2 Partitioning and concurrency

Groups are assigned to a fixed set of allocator partitions. Partition count is a **tunable parameter**. A candidate starting point for measurement is 256 partitions, matching the checkpoint partition recommendation. Partition identity is derived from `GroupHash`.

Within one partition, groups may be allocated concurrently if each group’s counter updates are serialised. Different partitions allocate concurrently. There is no process-wide allocation lock.

A practical serialisation rule: one group is updated by one allocator lane. Cross-posts touch multiple groups and therefore multiple lanes. Cross-post allocation acquires those group lanes in `GroupHash` order to avoid deadlock. It does not take a global lock.

Current implementation serialises each group with `SemaphoreSlim` and converts group octets to `string`. **Verified existing behaviour.** The replacement uses byte-oriented group keys and partitioned concurrent maps.

### 10.3 Allocation path

1. Decode and validate the input record.
2. For each membership, look up `membership.sqlite` through the Bloom accelerator and exact octet verification.
3. If every membership is a live duplicate, return the original numbers.
4. If any named group is absent from the known catalogue, reject the article.
5. If a group has no reserved range yet, wait for the first lazy reservation of that group to complete. If a range exists and remaining numbers are at the replenishment threshold, start or join an asynchronous reservation and continue allocating from the current range. If the current range is exhausted and reservation has not completed, do not allocate.
6. Assign `next_article` and the next allocation generation. Advance the counters.
7. Add the identity to the Bloom filter and commit it to `membership.sqlite`.
8. Enqueue the producer result record and the OverviewDB membership records into outbound batch builders.
9. Continue without waiting for MySQL, checkpoint I/O, or OverviewDB.

Steady-state allocation of a group that already holds a valid reserved range performs no MySQL round trip or OverviewDB round trip. A new identity waits for the membership SQLite commit. The first allocation of a previously unreserved group waits for that group’s initial reservation. Input ACK still waits for successful result and membership publication.

### 10.4 Catalogue lookup

Known group names are loaded into a byte-keyed in-memory catalogue at startup and refreshed asynchronously. Allocation uses that cache and does not query MySQL. A group absent from the cache is rejected. Catalogue refresh may later admit a newly created group. The service does not create `nntpgroups` rows under the recommended default.

### 10.5 Lazy reservation

Reserve only when a group actually requires allocation.

Proposed activity classes and initial candidate range sizes:

| Group activity | Candidate initial range |
|---|---:|
| Ordinary / low activity | 10,000 |
| Moderate activity | 25,000 |
| Busy | 50,000 |
| Very busy | 100,000 |

These are investigation starting values, not immutable requirements and not approved production defaults. The adaptive policy:

1. First allocation of a previously unreserved group uses the ordinary class.
2. After each reservation, record allocations per second and time-to-exhaustion for that group.
3. Promote the next reservation size when the current range is consumed faster than the reservation round-trip plus safety margin.
4. Do not demote a currently reserved range. Size changes apply to the next reservation.
5. Never reserve a range so large that a crash-abandonment gap is unbounded without measurement. The upper candidate in this investigation is 100,000 until benchmarks justify a different cap.

Replenish when remaining numbers fall to a threshold. The threshold is a **tunable parameter**. Replenishment is asynchronous. Allocation continues while a valid remaining range exists.

### 10.6 Reservation transaction and fencing

One reservation transaction must:

1. Confirm each requested group exists in MySQL `nntpgroups`.
2. `BEGIN IMMEDIATE` the SQLite allocator database.
3. Verify instance identity, owner generation, and unexpired lease on `numbering_owner`.
4. Insert or CAS-update SQLite `numbering_allocator_state.reserved_high` for the group.
5. Commit only if every fenced predicate still holds. `synchronous=FULL` makes that commit durable before numbers from the new range can become externally visible.

Overlapping reservations are prevented by the process lock, the SQLite immediate transaction, and CAS on the previous `reserved_high`. Two processes cannot both advance the same group’s reservation on the same data directory.

Batch reservation of multiple groups in one SQLite transaction is permitted and preferred when several groups need replenishment at the same time. Each group still CAS-advances from its own previous `reserved_high`. The owner fence is checked once per transaction.

`nntpgroups.count_high` is not updated in the reservation transaction. The durable high-water against rewind is SQLite `reserved_high`. Catalogue `count_high` is updated later from availability evidence. SQLite availability fields and MySQL `count_high` are not one atomic cross-store transaction.

### 10.7 MySQL outage and range exhaustion

A temporary MySQL outage is tolerated while a valid reserved range remains.

As a range approaches exhaustion:

- replenishment is attempted asynchronously
- heartbeat remains Healthy only while remaining capacity and in-flight work stay within bounds
- if remaining numbers fall below the exhaustion floor and reservation cannot complete, that group stops allocating
- if any hot group cannot allocate, heartbeat becomes Degraded and `AcceptingBatches = 0`. That transition is published immediately; the service does not wait for an unrelated periodic health check.
- the service never allocates past `reserved_high`
- the service never invents a range because MySQL is unreachable

If MySQL is unavailable at startup, NumberingService does not become ready.

### 10.8 `nntpgroups` high-water

The user requirement to keep catalogue updates out of the individual article path is met by reservation ahead of demand and by asynchronous watermark writes. Watermark writes persist SQLite availability fields, fenced by owner generation, then set MySQL `count_low = 0` and `count_high` from `available_high`.

---

## 11. Checkpoint files and crash recovery

### 11.1 Why checkpoints replace SQLite

Checkpoint files store recoverable allocator counters. They are not a per-article journal. They exist so a restart can resume from a trustworthy cursor when that cursor’s relationship to exposed allocations can be established. When that relationship cannot be established, recovery abandons the unprovable range.

### 11.2 Partitioned layout

One file per newsgroup is forbidden. Approximately 144,000 files would impose unacceptable filesystem metadata, inode, directory, and operational overhead.

Use a fixed number of checkpoint partitions. 256 files is the recommended investigation starting point, not an approved production constant. Groups map deterministically:

```text
partition = GroupHash[0] when partition count is 256
```

If a different partition count is chosen, the mapping function must remain deterministic and documented.

Directory layout:

```text
{DataDirectory}/checkpoints/part-000
...
{DataDirectory}/checkpoints/part-255
{DataDirectory}/checkpoints/MANIFEST
```

### 11.3 Checkpoint record

Each record is compact binary:

| Field | Size |
|---|---|
| Magic `NMCK` | 4 |
| Format version `u16` | 2 |
| Flags `u16` | 2 |
| GroupHash | 32 |
| Group length `u16` | 2 |
| Group octets | G |
| NextArticle `u64` | 8 |
| ReservedHigh `u64` | 8 |
| AllocatedHigh `u64` | 8 |
| NextAllocationGeneration `u64` | 8 |
| OwnerGeneration `u64` | 8 |
| AvailableHigh `u64` | 8 |
| AvailabilityVersion `u64` | 8 |
| CheckpointUnixMs `u64` | 8 |
| CRC-32C | 4 |

The format must be efficient to load sequentially. Records are not a complete identity history.

### 11.4 Write strategy

Checkpointing is asynchronous. There is no synchronous flush per article.

Recommended strategy:

- On each `CheckpointIntervalMs` tick, append a durable record for every active group.
- Periodically compact a partition by writing a snapshot of the latest record per group to a temporary file, flushing file contents and directory metadata to stable storage, then atomically replacing the partition file.
- Append-only growth between snapshots is bounded by compaction.

`CheckpointIntervalMs` and `CheckpointCompactionIntervalMs` are retained JSON settings. Checkpoint flush is asynchronous and is not on the per-article allocation wait path.

Atomic replacement uses write-temp, optional flush, then replace. A crash during replacement must leave either the previous complete partition file or a detectable incomplete temp file. Startup ignores incomplete temp files.

### 11.5 Durability classes

Ordinary buffered writes are not durable.

| Failure | What checkpoints can protect | What they cannot protect |
|---|---|---|
| Process crash | Records already written to the OS and still readable after restart, if the file is intact | Records still only in process buffers |
| Machine crash / power loss | Only records that the configured flush policy actually persisted to stable storage | Unflushed OS cache |
| Permanent local-disk loss | Nothing on that disk | SQLite reservation state and checkpoints are both lost. Restore must not invent a lower `reserved_high`. |

The checkpoint flush policy is a **tunable parameter**. If the policy does not flush, recovery must treat the latest checkpoint suffix as uncertain whenever a crash may have lost it.

### 11.6 Corruption and partial writes

- CRC-32C failure invalidates that record and every later record in the same append stream.
- A truncated trailing record is discarded.
- A partition with a bad header, unknown version, or unreadable file is treated as missing.
- Manifest CRC failure treats the checkpoint set as untrusted.

### 11.7 Startup loading

1. Take SQLite ownership and load `reserved_high` for groups that have allocator rows.
2. Load checkpoint partitions sequentially.
3. For each group, compare checkpoint state with SQLite `reserved_high`.
4. Resume only when the checkpoint is trustworthy and its relationship to exposed allocations can be established.
5. Otherwise abandon the unprovable range.

A checkpoint is trustworthy only when all of the following hold:

- magic, version, CRC, and group identity match
- `owner_generation` is compatible with the recovery policy
- `allocated_high <= reserved_high`
- `next_article = allocated_high + 1`, or `next_article = 1` for a never-allocated group
- checkpoint `reserved_high` equals durable `reserved_high`
- the checkpoint is not older than a reservation that recovery cannot account for

If the checkpoint `next_article` is behind durable `reserved_high`, and the checkpoint cannot prove which numbers in `(checkpoint.allocated_high, reserved_high]` were exposed, recovery sets the next allocation to a newly reserved range starting at `reserved_high + 1`. The unused and unprovable numbers become gaps.

### 11.8 Missing, corrupt, or stale checkpoints

| Condition | Recovery |
|---|---|
| Checkpoint missing, SQLite `reserved_high` present | Abandon `1 .. reserved_high` if any reservation ever occurred. Reserve a new range above `reserved_high`. |
| Checkpoint corrupt | Same as missing for every group in that partition. |
| Checkpoint stale relative to SQLite | Abandon through SQLite `reserved_high`. Reserve forward. |
| Checkpoint present, SQLite unavailable | Do not allocate. Fail closed. |
| Local disk lost | Same as missing checkpoints. |

Gaps are acceptable. Reusing a possibly exposed number is not.

### 11.9 Identity after crash

`membership.sqlite` survives process restart. Startup rebuilds the Bloom filter from unexpired rows and does not load every allocation record into a dictionary. A committed unexpired identity returns the original article number. A crash before the membership commit leaves no durable identity; recovery must not reuse a number that might have been exposed.

Process crash retains committed WAL pages. `membership.sqlite` uses `synchronous=FULL`, so a successful membership or confirmation commit is fsynced before the corresponding input or callback acknowledgement. `allocator.sqlite` remains `synchronous=FULL`.

---

## 12. RabbitMQ topology, batching, and delivery

### 12.1 Topology

| Entity | Name | Properties |
|---|---|---|
| Exchange | `numbering.exchange` | Durable direct |
| Input queue | `numbering.input` | Durable quorum. `NMIB` batches. |
| Result queues | producer instance reply queues | Exclusive, non-durable classic queues per live producer instance. `NMRB` batches. |
| OverviewDB input queue | `overviewdb.numbering.input` | Durable quorum. `NMOB` batches. Not `overviewdb.queue`. |
| Callback queue | `numbering.callback` | Durable quorum. |
| Snapshot request queue | `overviewdb.numbering.snapshot` | Durable quorum. |
| Dead-letter exchange | `numbering.dlx` | Durable direct |
| Dead-letter queue | `numbering.dlq` | Durable quorum |

NumberingService declares the numbering queues. Producers declare their own result queues and reply keys. NumberingService never creates, consumes, or deletes `numbering.reply.*`. Each live producer owns one exclusive classic queue for as long as its declaring connection remains open. Dispose deletes the queue; unexpected producer termination closes the connection and the broker removes the exclusive queue. Reconnect of NumberingService does not create reply queues.

### 12.2 Producer batching contract

The future producer integration contract is: accumulate accepted overview payloads into `NMIB` batches, publish when the size limit, record-count limit, or linger interval is reached, and bound producer buffering. NumberingService itself must accept partial batches published when linger expires. Producer buffering, admission, and spooling remain future producer work.

### 12.3 NumberingService consume and ACK

NumberingService consumes `NMIB` with bounded prefetch. Prefetch is a **tunable parameter**.

Input ACK policy:

- ACK an input batch only after every valid record in that batch has been allocated or recognised as a live duplicate, and every corresponding result publication and membership publication has met the complete success condition in section 12.5.
- Do not wait for OverviewDB callback before ACK.
- If any required publication fails or remains uncertain, do not ACK the batch. Retry the same numbers, generations, and payloads.
- Invalid records produce rejection results. They do not allocate numbers.

Because a batch is not one indivisible logical operation, a crash after some records were exposed and before input ACK causes redelivery. Live identity returns the original numbers. After process loss, recovery follows section 11.

### 12.4 Concurrent batch publication

NumberingService publishes `NMRB` and `NMOB` batches concurrently, with a bounded outstanding-confirm window. Confirm window remains at most the Common channel limit of 128 unless a later Common change raises it. Multiple publisher channels are permitted. Each channel has its own publisher-channel generation and sequence namespace.

### 12.5 Confirm, routing, timeout, and success

These outcomes remain distinct:

| Boundary | Meaning |
|---|---|
| In-memory allocation | Numbers and generations assigned. Not durable by itself. |
| Publication-attempt outcome | Confirm, return, timeout, or loss of one attempt identified by publisher-channel generation and sequence. |
| Logical publication success | Positive publisher confirm, no corresponding mandatory `BasicReturn`, and otherwise known successful outcome, while the attempt is still active. |
| Input ACK | NumberingService has accepted responsibility for the input batch after allocation and successful result and membership publication. |
| OverviewDB callback | Downstream durable persistence report. |

A positive confirm alone does not prove routability. A mandatory return fails the publication even if a later confirm arrives. Confirm timeout classifies the attempt as uncertain. A late confirm after timeout retirement cannot restore success.

Each publication attempt is identified by publisher-channel generation and channel-local publish sequence. Mandatory returns are correlated by that identity. Each attempt leaves active outstanding state only once, through one serialized transition. If timeout retirement wins first, a later confirm cannot restore success. Timed-out attempts retain bounded tombstones. Tombstone cleanup waits until the retired channel generation is quiescent. Detach and dispose alone are not that boundary. Those rules apply to batch publications. A batch publication succeeds or fails as one AMQP message. The records inside a successfully published batch remain individually identifiable for idempotent consume.

Retry republishes the same batch contents, or a reconstructed batch of the same logical records, with the same numbers, generations, and overview bytes.

### 12.6 Duplicate batches and partial failure

- Duplicate `NMIB` delivery is resolved per record through `membership.sqlite`. After restart, a committed unexpired identity returns the original numbers.
- Duplicate `NMOB` delivery is idempotent at OverviewDB.
- Duplicate `NMRB` delivery is idempotent at the producer: the same producer identity and sequence yield the same memberships.
- If OverviewDB commits some memberships of a batch and then fails, retry of the batch must not assign new numbers. Already committed memberships remain committed. Uncommitted memberships retry with the original numbers.

### 12.7 Poison and backpressure

Invalid batch envelopes go to DLQ. Bounded prefetch, in-flight work, confirms, identity-map memory, outbound linger buffers, and callback backlog remain required. If callback processing stalls beyond the configured bound, NumberingService pauses input consume, marks heartbeat Degraded, and publishes that state immediately.

---

## 13. Xref contract

### 13.1 Authority

NumberingService is the authoritative source for article numbers and group memberships used to construct `Xref`. It returns the complete membership allocation for each article. OverviewDB stores those memberships. Producer-side header writing is future integration work. Readers later consume the header.

### 13.2 Hostname

The `Xref` server-name is `number.vectornntp.net`. It names the numbering namespace. It is not a Reader hostname, Transit hostname, Storage hostname, or OverviewDB hostname. Per-storage-node `Xref` hostnames are forbidden.

### 13.3 Generation rules

- Canonical newsgroup identity is the producer-canonicalised token already present in `OverviewArticleV1`.
- Each membership uses its own group-local article number.
- Cross-posts list every allocated membership.
- Duplicate identity returns the original memberships and therefore the same `Xref` set.
- Generations are not written into `Xref`. `Xref` carries hostname, group names, and article numbers.
- Gaps do not appear in `Xref`.
- Later producer integration writes `Xref` only after receiving a successful `NMRB` result for that article.
- Incoming client `Xref` is not a NumberingService allocation input. Later producer handling of client `Xref` is future integration work and is not a current NumberingService implementation item.

### 13.4 Relationship to OverviewDB

Each `Xref` location corresponds to one OverviewDB membership record: same canonical group, same Message-ID, same article number, same allocation generation. OverviewDB must not assign a different number for that membership.

### 13.5 Result sufficiency

NumberingService returns a membership allocation sufficient to construct `Xref`. A completed producer article operation, for later producer integration, includes receipt of that membership result. A completed article operation, for the NumberingService benchmark path defined in section 19, includes OverviewDB simulator commit and callback completion. Both definitions are required. They measure different ends of the same allocation.

Producer-side storage rewrite of the numbered article image is future producer integration work. The numbering contract requires that the returned allocation exist and be sufficient to write `Xref`.

---

## 14. Redis heartbeat and producer admission

### 14.1 Heartbeat publication

NumberingService publishes a heartbeat through the existing Redis client functionality: one shared connection, `SET` with native TTL, fail-closed availability. It does not invent a second Redis protocol or a second client implementation.

The implemented key is `nntpd:numbering:hb`. The value is a 42-byte NMHB v1 payload in little-endian. JSON heartbeats are not published.

Heartbeat fields:

| Field | Offset / size | Meaning |
|---|---|---|
| Magic | 0 / 4 | `NMHB` |
| Version | 4 / 2 | `1` |
| InstanceId | 6 / 16 | Current process identity |
| OwnerGeneration | 22 / 8 | Current fencing generation |
| Readiness | 30 / 1 | Starting, Healthy, Degraded, Unavailable, Stopping |
| AcceptingBatches | 31 / 1 | 1 only when Healthy |
| HeartbeatUnixMs | 32 / 8 | Publication time |
| TtlSeconds | 40 / 2 | Redis expiry. Required value: 2 |

In-flight counts, callback backlog, and reservation pressure are process-local metrics. They are not encoded in the heartbeat payload.

Heartbeat interval and Redis TTL are **settled product requirements**:

| Setting | Required value |
|---|---:|
| Heartbeat interval | 1,000 ms |
| Redis TTL | 2 seconds |

NumberingService publishes the heartbeat at least once per second. Redis key expiry is exactly 2 seconds. These values are not tunable and are not subject to benchmark approval. A 2-second TTL allows one missed 1-second publication to remain visible until expiry, and expires promptly after process death.

Publication uses the existing Redis `SET` with native TTL. Publication is lightweight and must not block the allocation path.

NumberingService publishes Healthy only after ownership is held, recovery is complete, RabbitMQ connectivity is established, and allocation readiness exists. That includes registered consumers, successful Redis publication of the current state, capacity bounds that allow more work, and every active group still holding a valid remaining range above the exhaustion floor. A temporary MySQL outage does not by itself force Degraded while those remaining ranges are sufficient.

A transition to Degraded or Unavailable is reflected immediately in the next heartbeat publication. The service must not wait for an unrelated periodic health check.

Heartbeat publication failure must not leave producers believing NumberingService is Healthy. If the current state cannot be published, NumberingService does not refresh a previous Healthy value. Producers treat a missing, expired, malformed, or unreadable heartbeat as Unavailable.

During graceful shutdown, NumberingService publishes Unavailable or removes the heartbeat key.

### 14.2 Producer-visible states

Reader and Transit workers implement this admission contract. A missing, expired, malformed, Degraded, or Unavailable heartbeat leaves journal work pending.

| State | Producer interpretation |
|---|---|
| Healthy | Heartbeat present, unexpired, schema valid, `Readiness = Healthy`, `AcceptingBatches = 1`. Producers may forward work. |
| Degraded | Heartbeat present and unexpired, but readiness is Degraded or `AcceptingBatches = 0`. Producers stop forwarding new real-time work. Already accepted work is spooled. |
| Unavailable | Heartbeat missing, expired, malformed, unreadable, owner generation unexpected, Redis read failed, or Redis circuit open. Producers fail closed. |

Producers must treat a missing, expired, malformed, or unreadable heartbeat as Unavailable. Producers must fail closed when they cannot verify service availability. Redis unavailability is not proof that NumberingService is Healthy. Failure to verify the heartbeat is Unavailable.

### 14.3 Producer admission contract

TransitService and ReaderService workers stop forwarding real-time numbering work when NumberingService is Unavailable or Degraded, or when the heartbeat cannot be verified. TAKETHIS and IHAVE protocol admission is unchanged.

TAKETHIS `239` remains ingestion-queue admission. IHAVE remains serial. Command handlers do not publish NMIB.

Already accepted work is owned by the existing OverviewDB publisher journal:

- journal acceptance appends OverviewArticleV1 with producer identity and sequence
- missing, expired, malformed, Degraded, or Unavailable heartbeat leaves journal work pending
- NMIB confirmation is not journal settlement
- NMRB records the NumberingService article number
- journal settlement waits for OverviewDB catalogue confirmation of that same `(newsgroup, Message-ID)` and article number
- replay uses the same journal identity; NumberingService duplicate replay returns the original number
- `Xref` header writing remains later work and is not required for journal settlement

When NumberingService returns to Healthy, workers resume journal publication. Already accepted journal work is retried with the same identity.

### 14.4 Heartbeat versus systemd readiness

systemd `READY=1` remains the process-lifecycle signal. The Redis heartbeat is the producer admission signal. A process can be systemd-ready and still Degraded for numbering admission. Reader and Transit workers use the Redis heartbeat, not systemd state.

---

## 15. Lifecycle and failure-state model

Readiness for allocation means ownership is held, recovery is complete, RabbitMQ connectivity is established, the service can allocate, results and memberships can be published, and a Healthy heartbeat can be published. Healthy is not published before those conditions hold. Membership lookup is safe before Healthy because recovery rebuilds the Bloom filter before `_recoveryComplete` is set, and an incomplete Bloom filter consults SQLite. A failed membership-database open fails startup.

| Failure | Behaviour |
|---|---|
| RabbitMQ connection or channel loss | Pause consume. Do not ACK unsettled input. Treat unresolved publications as uncertain. Retry the same numbers and payloads. Publish Degraded or Unavailable immediately. |
| Publication confirm timeout | Classify uncertain. Do not ACK input. Retry the same allocation. |
| Mandatory return or negative confirm | Publication failed. Do not ACK input. Retry the same allocation. |
| OverviewDB callback delay | Keep the allocation assigned. Do not reuse the number. |
| Callback consumer stalled past the configured bound | Pause input consume. Heartbeat Degraded. Publish that state immediately. |
| Owner generation lost | Stop allocating and publishing immediately. Heartbeat Unavailable. Publish that state immediately. |
| MySQL disconnect with remaining reserved ranges | Continue allocating inside those ranges. Attempt replenishment. Become Degraded when any required group cannot replenish. Publish that state immediately. |
| MySQL disconnect with an exhausted range | Stop allocating that group. Do not invent a range. Publish Degraded immediately if required allocation cannot proceed. |
| Checkpoint write failure | Continue allocating while memory state remains intact. Recovery after crash becomes range abandonment. If checkpoint directory is unwritable at startup, fail closed. |
| Redis heartbeat publication failure | Do not refresh a previous Healthy value. The last successful heartbeat expires after 2 seconds. Producers fail closed when they cannot verify the heartbeat. A missing, expired, malformed, or unreadable heartbeat is Unavailable. |
| Membership store unhealthy | Pause new allocation. Heartbeat Degraded. Publish that state immediately. Do not treat Bloom state as durable authority. |
| Availability reports missing | Continue allocation. Do not invent `count_high` from `allocated_high`. Keep `count_low = 0`. |

Graceful shutdown stops admission, finishes in-flight allocations, publishes outstanding batches, writes a final checkpoint, publishes Unavailable or removes the heartbeat key, then stops.

---

## 16. Concurrency, ordering, and timestamps

Four sequences remain distinct:

| Sequence | Meaning |
|---|---|
| Producer sequence | `producer_id` + `producer_seq` |
| NumberingService receive time | Local operational timestamp. Not producer metadata. |
| NumberingService allocation order | Order of allocation operations in a group |
| OverviewDB durable commit order | Order of persisted memberships |

Many groups allocate concurrently. One group has one serial allocator. Fresh numbers increase within a group except for gaps after recovery. OverviewDB commit order may differ from allocation order.

The design does not introduce global serialization or timestamp-based waiting.

---

## 17. Configuration

Settled values below are required as stated. Remaining operational numbers are either retained from a verified existing host setting or left unapproved. Implementation must keep those remaining values configurable.

The retained JSON inventory, units, and validation live in [configuration.md](configuration.md). Heartbeat interval 1,000 ms, Redis TTL 2 seconds, key `nntpd:numbering:hb`, and the 42-byte NMHB v1 payload are codec constants and are not JSON settings. Publisher-confirm timeout is 5,000 ms. Publication tombstone limit is 256.

| Key | Status | Notes |
|---|---|---|
| `Numbering:DataDirectory` | Required | Checkpoint root. Relative paths resolve under the application base. |
| `Numbering:CheckpointPartitionCount` | Tunable | Shipped 256. Must match the on-disk manifest. |
| `Numbering:CheckpointIntervalMs` | Tunable | Shipped 1000. Flushes every active group. |
| `Numbering:CheckpointCompactionIntervalMs` | Tunable | Shipped 10000. |
| `Numbering:RangeSizeOrdinary` | Tunable | Shipped 10000. |
| `Numbering:RangeSizeModerate` | Tunable | Shipped 25000. |
| `Numbering:RangeSizeBusy` | Tunable | Shipped 50000. |
| `Numbering:RangeSizeVeryBusy` | Tunable | Shipped 100000. |
| `Numbering:RangeReplenishThreshold` | Tunable | Shipped 2000. |
| `Numbering:AllocatorPartitionCount` | Tunable | Shipped 256. |
| `Numbering:IdentityRetention` | Required | Shipped `00:00:00`. Independent of Redis HistoryDB. A positive finite window is rejected. |
| `Numbering:BloomFilterMemoryBytes` | Tunable | Shipped 512 MiB. Fixed Bloom budget. |
| `Numbering:BloomFilterFalsePositiveRate` | Tunable | Shipped 0.01. Used to choose the probe count. |
| `Numbering:MembershipCleanupBatchSize` | Tunable | Shipped 10,000 rows per expiry batch. |
| `Numbering:MaxNmibBodyBytes` / `MaxNmobBodyBytes` / `MaxNmcbBodyBytes` | Required | Shipped 2097152. |
| `Numbering:MaxBatchRecords` | Tunable | Shipped 2048. |
| `Numbering:BatchLingerMs` | Tunable | Shipped 2. |
| `Numbering:Prefetch` | Tunable | Shipped 256. |
| `Numbering:PublishConfirmWindow` | Tunable; ≤ 128 | Shipped 64. |
| `Numbering:PublishConfirmTimeout` | Required | Operational value 5,000 ms. |
| `Numbering:PublicationTombstoneLimit` | Required | Operational value 256. |
| `Numbering:MaxInFlight` | Tunable | Shipped 1024. |
| `Numbering:CallbackBacklogLimit` | Tunable | Shipped 100000. |
| Heartbeat interval / TTL / key | Settled constants | 1,000 ms, 2 seconds, `nntpd:numbering:hb`. Not JSON. |
| `Numbering:LeaseSeconds` | Tunable | Lease only; generation fences ownership. |
| `Numbering:GracefulShutdownTimeout` | Tunable | Shipped `00:00:30`. Common lifecycle shutdown bound. |
| `Numbering:StopHostOnUnexpectedServiceTermination` | Tunable | Shipped `true`. |
| `Numbering:Logging` | Required logging section | Common host logging. See [configuration.md](configuration.md). |
| Xref hostname | Settled | `number.vectornntp.net`. Not a NumberingService JSON setting. |
| `ConnectionStrings:NntpDB` | Required env | |
| RabbitMQ | `nntpsharedconfig` | |
| Redis | Required | Hosts and port. Heartbeat key and timing are not JSON. |
| `OverviewDbSimulator` | Simulator only | Used by `--overviewdb-simulator`. |

Producer spool capacity, spool flush policy, and resume rate belong in Reader/Transit configuration when that integration is implemented. They are not NumberingService defaults.

---

## 18. Logging, metrics, and health

Required measurements:

- completed article operations/sec
- input batch rate and size distribution
- result and membership batch rate and size distribution
- linger wait
- allocation latency p50/p95/p99
- reservation rate, reservation latency, reservation failures
- remaining range depth per hot group
- checkpoint append and compaction latency
- publisher confirm latency and uncertain publications
- callback apply latency and backlog
- identity-map size and memory
- heartbeat state and publication failures
- skipped-number / abandoned-range counts
- stale owner-generation rejects

Later producer integration may additionally measure spool depth, replay rate, and spool-full events. Those producer metrics are future integration work.

Do not log Message-IDs, payloads, or credentials on the hot path. NumberingService uses Common `HostFileLogging` and source-generated `NumberingLogMessages` events 4100–4134. High-throughput allocation, reservation, and checkpoint-flush events are Debug. Information events cover lifecycle, ownership, topology, recovery, and heartbeat transitions.

The measurements listed above are the operational evidence this service is expected to produce. Process-local counters and lock-free duration histograms are sampled every five seconds and pushed to the configured Pushgateway. Exported series distinguish input receipt, allocation request, fresh allocation or reuse, durable membership insert, publication confirm, catalogue callback confirmation, input acknowledgement, input NACK with requeue, malformed input reject without requeue, callback acknowledgement, callback NACK with requeue, and callback NACK without requeue. A completed article operation is one decoded NMIB record whose allocated memberships have all received a first matching Committed or DuplicateIdentity callback. That first confirmation persists `allocation_state = Confirmed` and increments the durable `article_operations` remainder so redelivery and process restart do not complete the article again. An article completes only when the durable confirmed count equals the allocated membership count. A later fresh allocation that reuses a completed producer identity and sequence starts a new remainder. An incomplete remainder is not reset. A fresh allocation that reuses an incomplete producer identity and sequence for a different Message-ID is rejected and leaves the original remainder and memberships unchanged. A live retry of the original Message-ID still returns the original article numbers. `numbering_operations_received_total`, `numbering_operations_completed_total`, `numbering_operations_failed_total`, `numbering_operations_rejected_total`, `numbering_operations_inflight`, and `numbering_operations_unsettled` expose article-level throughput and backlog. Rolling completed and received operations/sec are derived from those cumulative counters. The five-second exporter period is the sampling cadence; each rate uses the actual monotonic elapsed time between samples. Allocation-to-confirm duration is recorded from the membership allocation timestamp; NumberingService does not retain NMIB receive timestamps through callback confirmation, so producer-to-callback latency remains a benchmark measurement. Remaining reserved capacity is exported as process-wide minimum remaining, blocked-group, and exhausted-group gauges rather than per-group labels. Skipped-number counts remain recovery state. Metric labels do not include Message-ID, newsgroup, or producer identity. Membership and allocator database sizes are sampled off the allocation path.

Health requires current owner generation, recovery complete, RabbitMQ generation current and consumers registered, checkpoint directory writable, allocation readiness, and Redis heartbeat publication succeeding. Healthy is published only after those conditions hold. A temporary MySQL outage does not by itself force Degraded while remaining reserved ranges are sufficient.

---

## 19. Performance model and measurement plan

The minimum acceptance threshold is **8,000 completed article operations/sec sustained**. This is a floor. The broader objective is maximum achievable throughput.

A completed article operation for this benchmark is:

```text
Producer NMIB batch
  -> NumberingService consume
  -> in-memory number assignment and durable membership commit
  -> NMRB result publication
  -> NMOB membership batch
  -> OverviewDB simulator commit
  -> callback completion
```

Allocation-only throughput is not success. SQLite journal probes are obsolete as an acceptance measure.

Measured complete-path results on 2026-12-25 after the membership-index change, live MySQL/RabbitMQ/Redis, development simulator, 8 MiB fixture Bloom, 10 s warmup and 30 s measure:

| Producer inflight | ops/s | p50 / p95 / p99 ms | input NACKs |
|---|---|---|---|
| 1,024 | 5,691.3 | 143.92 / 339.99 / 486.87 | 0 |
| 2,048 | 7,725.9 | 228.01 / 458.44 / 603.00 | 0 |
| 4,096 | 9,983.9 | 368.00 / 655.89 / 759.14 | 0 |
| 8,192 | 10,797.9 | 735.18 / 1,055.96 / 1,370.14 | 0 |
| 16,384 | 10,823.5 | 1,505.93 / 2,080.99 / 2,743.74 | 0 |
| 32,768 | 10,855.7 | 3,300.24 / 4,377.76 / 4,894.12 | 8 |

A prior membership-index run at inflight 8,192 measured 11,251.4 ops/s. Reproduction before this investigation’s corrections measured 10,653.6 ops/s. After the targeted membership-index corrections, inflight 8,192 measured 10,845.7 ops/s over 30 seconds and 10,983.7 ops/s over 120 seconds, with zero input NACKs. The previous in-memory identity-map complete path measured 26,361.9 ops/s. Throughput plateaus near 10,800 ops/s; additional inflight increases latency. These complete-path results do not establish 24-hour retention capacity at the shipped Bloom and disk budgets.

The benchmark must include:

- batch-size sweeps across 64 KiB, 128 KiB, 256 KiB, 512 KiB, 1 MiB, and 2 MiB
- linger-time sweeps
- allocation concurrency
- group distribution skew, including the top 10–20 groups
- large long-tail group populations
- cross-post frequency
- SQLite range-reservation load
- checkpoint overhead
- RabbitMQ confirms
- callback completion
- producer backpressure and recovery

Measure throughput, p50/p95/p99 latency, CPU, memory, broker utilisation, network, disk activity, queue depth, and failure behaviour.

The simulator and integration tests must exercise the actual batch contracts through RabbitMQ.

Do not claim the floor is met until that complete path has been measured in the target environment.

---

## 20. Failure model and accepted data-loss trade-off

This design accepts a limited possibility of losing recently accepted articles during exceptional failures. Expected operational recovery includes BackFiller retrieving missing articles where possible.

The following remain protected:

- article-number uniqueness
- non-reuse of possibly exposed article numbers
- durable, fenced SQLite range reservations
- the future producer spool contract that does not silently discard accepted work

### 20.1 Distinctions

| Outcome | Meaning |
|---|---|
| Lost article | An accepted article is not stored, not numbered durably downstream, and not recoverable from the later producer spool. |
| Lost numbering allocation | NumberingService assigned a number that no surviving producer or OverviewDB record can prove. The number is abandoned. |
| Skipped number / gap | A number or range is unused and will never be assigned. Clients observe a missing article number. |

A lost allocation becomes a skipped number. A skipped number is not a reused number. A lost article may be recovered by BackFiller if a provider still has it. Recovery of the article does not recover the abandoned number; the recovered article receives a new number if it is numbered again.

### 20.2 Data-loss window

The precise window is:

1. Later producer integration has accepted the article from the NNTP peer.
2. The article is in producer memory or in an unflushed spool buffer.
3. NumberingService has allocated in memory, or has published a result, or has published a membership batch.
4. OverviewDB has not yet durably committed the membership, or later producer integration has not yet persisted the numbered article image.
5. A crash, disk loss, or broker loss occurs before those later durable steps.

Within that window:

- the article may be lost if later producer spool did not persist it
- the allocated number is never reused
- SQLite `reserved_high` still prevents rewind
- if later producer spool retained the article, replay may complete numbering after recovery

The window is bounded operationally by later producer spool durability, NumberingService checkpoint recency, OverviewDB commit latency, and broker persistence. It is not bounded by a SQLite commit on the allocation path. Producer spool durability is a future integration contract, not a current NumberingService implementation blocker.

### 20.3 What is not accepted

- Reusing a possibly exposed number to avoid a gap
- Allocating without a valid reserved range
- Treating Redis failure as Healthy
- Treating heartbeat publication failure as continued Healthy
- Silently dropping accepted work under the future producer spool contract
- Treating RabbitMQ consume ACK as OverviewDB commit

---

## 21. Crash/recovery matrix

| Boundary | Recovery |
|---|---|
| Input received, not validated | Broker redelivers. Validate. |
| Validated, not allocated | Redeliver. Allocate. |
| Bloom updated, membership not committed | Process crash loses the uncommitted identity. Restart rebuilds Bloom from SQLite. Recovered cursor must not reuse a number that might have been exposed. |
| Membership committed, result and membership not published | Restart returns the original number from `membership.sqlite`. Redelivery is a duplicate replay. |
| Result or membership published, input not ACKed | Redeliver. A committed unexpired identity returns the same numbers. |
| Input ACKed, OverviewDB not confirmed | Allocation remains assigned. Number is not reused. Callback or snapshot later confirms or leaves the membership unconfirmed. |
| OverviewDB committed, callback lost | Membership is stored. Snapshot or retry recovers confirmation. Number is not reused. |
| Checkpoint missing, corrupt, or stale | Abandon through SQLite `reserved_high`. Reserve forward. |
| Local disk lost | SQLite reservation state, the high-water sidecar, and checkpoints are gone. Restore the latest coordinated backup with operator confirmation, or keep the service stopped. Do not invent `reserved_high` from `count_high`. |
| MySQL lost | Catalogue lookup and `count_high` writes fail. Stop allocating when a range cannot be reserved because `nntpgroups` cannot be confirmed. Restore must not rewind SQLite `reserved_high` or owner generation. |
| Owner failover | New owner generation. Previous process must stop. In-flight publications remain subject to OverviewDB owner-generation enforcement. |
| Producer crash with durable spool | Future producer integration replays the spool and deduplicates. |
| Producer crash with only memory or unflushed spool | Accepted articles in that window may be lost. Numbers already exposed are gaps if numbering is not completed. |
| Redis heartbeat expired, missing, malformed, or unreadable | Later producer integration treats NumberingService as Unavailable and stops forwarding. |

---

## 22. Sequence diagrams

### 22.1 Normal allocation, Xref return, and confirmation

```text
Producer        InputQ     Numbering     ResultQ     OverviewIn     Simulator     CallbackQ
   |--NMIB-------->|          |            |            |              |             |
   |               |--deliver>|            |            |              |             |
   |               |          |--allocate in memory     |              |             |
   |               |          |--NMRB----->|            |              |             |
   |<--memberships-|          |            |            |              |             |
   | later: Xref   |          |            |            |              |             |
   |               |          |--NMOB------------------>|              |             |
   |               |          |            |            |--commit----->|             |
   |               |          |            |            |              |--NMCB------>|
   |               |          |<--callback------------------------------------------|
   |               |<-ACK-----|            |            |              |             |
```

Input ACK occurs after allocation and successful result and membership publication, and does not wait for OverviewDB. NumberingService returns the complete membership allocation. Later producer integration writes `Xref` from `NMRB`. The benchmark complete path continues through simulator commit and callback.

### 22.2 Range replenishment

```text
Group remaining numbers reach threshold
Numbering starts asynchronous SQLite reservation
Allocation continues inside the current reserved range
Reservation commits reserved_high under owner fence
In-memory reserved_high advances
If reservation fails and the range exhausts, that group stops allocating
Heartbeat becomes Degraded if required work cannot proceed
That Degraded state is published immediately
```

### 22.3 Uncertain checkpoint recovery

```text
Process crashes
Checkpoint cannot prove next_article relative to exposed allocations
SQLite reserved_high = R
Recovery abandons through R
New reservation starts at R+1
Gaps remain
No exposed number is reused
```

### 22.4 Heartbeat fail-closed

```text
NumberingService publishes heartbeat at least once per second with Redis TTL 2 seconds
Redis read fails, heartbeat missing, malformed, unreadable, or TTL expires
Later producer integration marks NumberingService Unavailable and fails closed
Later producer integration stops forwarding real-time work
Already accepted articles enter the future bounded NVMe spool
If the spool is full, producer stops accepting further articles
When a Healthy heartbeat is verified again, producer drains the spool at a bounded rate
```

### 22.5 Cross-post Xref

```text
Article names alt.test and alt.example
Numbering allocates alt.test:41 and alt.example:7
NMRB returns both memberships, which is sufficient to construct:
  Xref: number.vectornntp.net alt.test:41 alt.example:7
Later producer integration writes that header
NMOB carries two membership records with the same OverviewArticleV1 bytes
```

### 22.6 Stale owner fencing

```text
Owner generation 7 pauses
Lease expires
New owner takes generation 8
Paused owner must not reserve, allocate, or publish
If a generation-7 publication still reaches OverviewDB after generation 8 was accepted, OverviewDB rejects it
```

---

## 23. Test strategy, including fault injection

Current tests cover the items below. Remaining production confirmation still requires later OverviewDB and Reader/Transit integration.

- Steady-state allocation of a group that already holds a valid reserved range does not wait for reservation I/O, checkpoint flush, or OverviewDB. The first allocation of a previously unreserved group waits for that group’s initial reservation.
- Inactive groups receive no reservation.
- Reservation is fenced inside the SQLite transaction.
- Overlapping reservations cannot occur.
- Batch reservation of multiple groups preserves per-group CAS.
- Allocation never proceeds past `reserved_high`.
- MySQL outage is tolerated only while a valid range remains.
- Range exhaustion without replenishment stops allocation and degrades heartbeat.
- `count_high` does not include unused reserved numbers.
- `count_low` remains 0.
- Article number 0 is never allocated.
- Numbers are never reused.
- Uncertain recovery abandons the reserved range and resumes above `reserved_high`.
- Checkpoint CRC failure, truncated tail, missing partition, and stale checkpoint all fail closed into range abandonment.
- Checkpoint writes are asynchronous and not per article.
- `NMIB`, `NMRB`, `NMOB`, and callback batches round-trip through RabbitMQ.
- Linger publishes a partial batch.
- Low-volume traffic is not delayed indefinitely.
- One invalid record does not discard unrelated records in a valid batch.
- Cross-post allocation is all-or-nothing and returns every membership.
- Duplicate identity returns the original numbers.
- Returned memberships are sufficient to construct `Xref: number.vectornntp.net` with group-local numbers.
- OverviewDB or the simulator does not fan out an `NMOB` membership record.
- Duplicate `(group, Message-ID)` keeps the original stored number.
- Input ACK does not wait for callback.
- Confirm timeout, mandatory return, and late confirm follow serialized attempt settlement.
- NumberingService publishes its Redis heartbeat at least once per second.
- Redis key expiry is exactly 2 seconds.
- Heartbeat Healthy, Degraded, and Unavailable are producer-visible.
- Missing, expired, malformed, or unreadable heartbeat is Unavailable.
- Redis failure is Unavailable and fail-closed.
- Healthy is published only after ownership, recovery, RabbitMQ connectivity, and allocation readiness.
- A transition to Degraded or Unavailable is published immediately and does not wait for an unrelated periodic health check.
- Heartbeat publication failure does not refresh a previous Healthy value.
- Graceful shutdown publishes Unavailable or removes the heartbeat key.
- Heartbeat publication does not block allocation.
- Later producer integration stops forwarding when heartbeat cannot be verified, spools already accepted work without silent discard, and replays that spool with deduplication. Those producer tests belong to future producer integration and are not current NumberingService blockers.
- End-to-end throughput measurement uses the complete RabbitMQ path.
- Simulator restart recovers pending callbacks.
- Crash injection at each section 21 boundary.

NumberingService tests, including live MySQL, RabbitMQ, and Redis integration, cover these contracts. Production OverviewDB and Reader/Transit tests remain later work.

---

## 24. Phased implementation plan

1. NumberingService now uses the in-memory partitioned allocator, fenced SQLite reservation, durable `membership.sqlite` identity, a bounded Bloom accelerator, MySQL catalogue watermarks, and checkpoint recovery.
2. Batched `NMIB`/`NMRB`/`NMOB`/`NMCB` contracts, including producer result return, are implemented.
3. Redis heartbeat publication uses key `nntpd:numbering:hb`, interval 1,000 ms, TTL 2 seconds, and a 42-byte NMHB v1 payload.
4. The development OverviewDB simulator consumes `NMOB` and publishes callbacks through RabbitMQ.
5. The complete path has been measured above the 8,000/s floor on this machine. Remaining independent sweeps are listed in section 19.
6. Live `nntpgroups` DDL and external writers still need production verification.
7. Only later: Reader/Transit publish `NMIB`, consume `NMRB`, write `Xref`, verify heartbeat, and spool accepted work. This is future producer integration, not a current NumberingService blocker.
8. Only later: OverviewDB receive of `NMOB`, durable generation-aware persist, owner-generation enforcement, duplicate-identity handling, callback emission, removal reports, snapshot responses, and identity lookup for recovery.

Do not modify OverviewDB or Reader/Transit in this documentation task.

### 24.1 Future producer integration boundary

Current Reader/Transit behaviour is outside the current NumberingService stage. Whether producers currently discard incoming `Xref`, generate `Xref`, use an NVMe spool, or implement heartbeat admission does not block NumberingService implementation. Those items remain future producer integration contracts and are not NumberingService defects.

---

## 25. Acceptance criteria

1. The complete path in section 19 sustains at least 8,000 completed article operations/sec, measured, not assumed.
2. Steady-state allocation of a group that already holds a valid reserved range performs no reservation transaction, no MySQL query, and no OverviewDB round trip. A new identity waits for the membership SQLite commit. The first allocation of a previously unreserved group waits only for that group’s initial SQLite reservation.
3. `allocator.sqlite` owns allocator schema, ownership, and `reserved_high`. `membership.sqlite` owns durable membership identity. Allocator coordination is not a per-article journal.
4. NumberingService is the only allocator.
5. `count_low` is always 0. Article number 0 is never allocated. Empty groups use `count_high = 0`.
6. Inactive groups are not reserved until they require allocation.
7. Reservation and owner fencing occur in one SQLite transaction. Overlapping reservations cannot occur on the same data directory.
8. Allocation never proceeds without a valid reserved range.
9. A possibly exposed article number is never reused. Uncertain recovery creates gaps.
10. Checkpoint files are partitioned. Recovery detects missing, corrupt, truncated, and stale checkpoints.
11. Input, result, and membership traffic use batched RabbitMQ contracts. Low-volume traffic is linger-bounded.
12. Individual article identities, memberships, and generations remain distinguishable inside a batch.
13. NumberingService returns the complete membership allocation, which is sufficient to construct `Xref: number.vectornntp.net group:number ...`. Producer-side header writing is later integration work.
14. OverviewDB stores the NumberingService-assigned number. Duplicate identity keeps the original number.
15. Input ACK waits for successful result and membership publication, and does not wait for OverviewDB callback.
16. Heartbeat communicates readiness, ownership, capacity, and acceptance. NumberingService publishes it at least once per second. Redis key expiry is exactly 2 seconds. Healthy is published only after ownership, recovery, RabbitMQ connectivity, and allocation readiness. Degraded or Unavailable is published immediately. Redis failure, missing, expired, malformed, or unreadable heartbeat is fail-closed. Publication failure does not leave producers believing the service is Healthy. Shutdown publishes Unavailable or removes the key. Publication does not block allocation.
17. The future producer integration contract requires producers to stop forwarding when NumberingService is Unavailable or unverifiable, fail closed, and spool already accepted work without silent discard. Implementing that contract is later Reader/Transit work and is not a current NumberingService blocker.
18. `count_high` follows OverviewDB availability evidence.
19. Article numbers above `long.MaxValue` round-trip.
20. A stale owner cannot reserve or publish after a new owner generation is issued.
21. HistoryDB is not required as numbering state.
22. The RFC 3977 32-bit ceiling is not applied to VectorNNTP allocation or storage.
23. Exactly-once persistence is not claimed.
24. The development simulator consumes the actual `NMOB` contract over RabbitMQ.
25. Batch, linger, skew, cross-post, reservation, checkpoint, confirm, callback, and backpressure behaviour are measured on the complete path.

---

## 26. Open architectural decisions and risks

Settled and not reopened: NumberingService allocation authority, `count_low = 0`, allocation starting at 1, full unsigned 64-bit article numbers, asynchronous callbacks, HistoryDB exclusion as numbering state, no cancellation handshake, in-memory number assignment, durable `membership.sqlite` membership, SQLite range reservation and fencing on one local data directory, MySQL `nntpgroups` catalogue authority, no reuse of possibly exposed numbers, lazy/adaptive reservation, partitioned checkpoints, batched RabbitMQ contracts, NumberingService return of the complete membership allocation for `Xref`, `Xref` hostname `number.vectornntp.net`, fail-closed heartbeat admission, heartbeat interval 1,000 ms, Redis TTL 2 seconds, and the 8,000 completed operations/sec minimum acceptance threshold. The previous allocator per-article SQLite journal remains removed.

### 26.1 Decision table

| Decision | Status | Recommended direction | Approval |
|---|---|---|---|
| Adaptive range sizes | Tunable; candidates 10k / 25k / 50k / 100k | Investigate and benchmark | Requires measurement before production defaults |
| Checkpoint partition count | Tunable; 256 is the investigation starting point | Measure load and recovery time | Requires measurement |
| Checkpoint flush policy | Tunable | Must document process-crash versus machine-crash protection | Requires explicit approval |
| Batch payload maximum | Tunable; sweep 64 KiB–2 MiB | Expected operational range about 512 KiB–1 MiB | Requires measurement |
| Batch linger | Tunable | Must bound low-volume delay | Requires measurement |
| Identity retention and Bloom budget | Tunable; shipped 24 hours and 512 MiB | Membership is durable in `membership.sqlite`. Bloom is a bounded accelerator. 24-hour retention at 8,000–11,000 unique identities/sec is not viable on the shipped Bloom budget or modest disk. | Requires measurement and approval before changing defaults |
| Heartbeat interval and TTL | Settled | Interval 1,000 ms; Redis TTL 2 seconds; fail closed on missing, expired, malformed, or unreadable heartbeat | Not subject to benchmark approval |
| Redis client placement | Implemented in Common | NumberingService uses `VectorNNTPD.Common.Redis` | Implemented for NumberingService |
| Heartbeat key and codec | Implemented `nntpd:numbering:hb`, 42-byte NMHB v1 | One shared codec for publisher and later producers | Settled for NumberingService publication |
| HistoryDB remember point | Future producer integration | Remember only after numbering result is the recommended later rule | Requires approval at producer integration |
| Whether NumberingService may create `nntpgroups` rows | Recommended no | Missing group is rejected | Requires explicit approval |
| Native AOT and systemd packaging | Recommended production AOT plus systemd | NumberingService is not currently in the AOT list | Requires approval |
| Live `nntpgroups` DDL verification | Unverified | Do not implement catalogue writes until verified | Requires live check |
| External writers of `nntpgroups` | Unverified | NumberingService is the only writer of `count_low` / `count_high` | Requires live check |
| Confirm timeout, tombstone bound, callback quiescence | Unresolved numeric/implementation limits | Keep configurable; do not invent defaults | Requires explicit approval |
| OverviewDB receive, generation fencing, duplicate-identity, callbacks, snapshots, identity lookup | Future OverviewDB work | Required for production numbering | Future OverviewDB task |
| Reader/Transit `NMIB`/`NMRB`, `Xref` write, heartbeat admission, NVMe spool | Future producer work | Required for production numbering; not a current NumberingService blocker | Future Reader/Transit task |

### 26.2 Risks

- In-memory allocation plus asynchronous checkpointing can lose recently accepted articles. That loss is accepted only inside the documented window.
- Committed unexpired membership identity survives process restart in `membership.sqlite`. Membership commits use `synchronous=FULL` so a successful commit is durable before input or callback acknowledgement.
- If later producer integration writes `Xref` from a speculative post-restart number and OverviewDB later reports the original stored number, the stored OverviewDB number remains authoritative. Later producer `Xref` correction is future integration work.
- A lease without owner-generation fencing lets a paused owner reserve or publish stale work. Reservation now verifies the owner row in the same SQLite transaction. A second host with a different data directory is not fenced by that local store.
- Current OverviewDB still assigns article numbers locally. That path must change later or numbering authority is split.
- NumberingService uses the Common Redis client. Reader and Transit still carry duplicated Redis stacks.
- Checkpoint files and SQLite reservation state live on the same local disk. Disk loss removes both rewind protections. Restore from backup must not lower `reserved_high`.
- 144,000-group catalogue load, long-tail reservation chatter, and hot-group skew are unmeasured on the replacement path.
- The previous 3,178 ops/s end-to-end measurement is evidence that the SQLite path missed the floor. The replacement path has been measured above the floor on this machine; that is not a production or CI baseline.
- Permanent identity retention keeps exact Message-ID octets and overview payloads in `membership.sqlite`. Local measurement stored about 450–724 bytes per identity depending on measurement conditions. The 512 MiB Bloom budget is a fixed accelerator size, not a population-sized dictionary.
- Checkpoint flush/fsync plus MySQL watermark writes averaged hundreds of milliseconds and remain off the allocation wait path.
- Production OverviewDB still does not implement the numbering callback contract.
- Fixed `count_low = 0` continues to diverge from conventional rising-low NNTP behaviour.
- Batch linger reduces message rate and increases per-article latency. The linger value must be measured against the latency budget, which this document does not invent.

---

## 27. Implementation-readiness assessment

**Ready for NumberingService implementation against the development simulator:** yes. The in-memory allocator, fenced reservation, durable membership index, Bloom accelerator, checkpoints, batch contracts, and settled heartbeat are implemented.

**Ready for production end-to-end numbering:** no.

Blocking items:

1. A later OverviewDB task that receives `NMOB`, stores NumberingService numbers, enforces generations, handles duplicate identities, and emits callbacks.
2. A later Reader/Transit task that publishes batches, consumes membership results, writes `Xref`, verifies heartbeat, and spools accepted work. This is future producer integration. It is required for production end-to-end numbering and is not a current NumberingService implementation blocker.
3. Live verification of `nntpgroups` DDL and any external writers remains required before treating catalogue watermark writes as production-complete.

Not blocking for NumberingService planning against the development OverviewDB simulator:

- Reader/Transit numbered retrieval
- Current Reader/Transit `Xref`, spool, or heartbeat-admission behaviour
- HistoryDB as numbering state
- OverviewDB code changes in the current documentation stage

This revision does not claim that any future OverviewDB or producer guarantee already exists.

---

## Final recommendation

NumberingService is a single-owner, in-memory, partitioned allocator. `allocator.sqlite` is the durable fenced range-reservation authority on one host and one data directory. `membership.sqlite` is the durable membership and replay authority. The Bloom filter is a bounded reconstructible accelerator only. Redis HistoryDB remains an independent producer duplicate filter and is not numbering state. MySQL remains authoritative for `nntpgroups`. Reserve lazily, replenish before exhaustion, and never allocate without a valid range. Recover from partitioned checkpoint files when those files prove the cursor; otherwise abandon the unprovable range and resume above SQLite `reserved_high`. Never reuse a possibly exposed article number.

Batch RabbitMQ traffic in both directions. Return the complete membership allocation to producers. That allocation is sufficient to construct `Xref: number.vectornntp.net group:number`. Producer-side header writing can follow later. Publish numbered membership batches to OverviewDB. Keep OverviewDB downstream of allocation.

Publish a Redis heartbeat at least once per second with a 2-second key expiry, using the existing Redis client functionality. The heartbeat communicates readiness, ownership, capacity, and acceptance. Healthy is published only after ownership, recovery, RabbitMQ connectivity, and allocation readiness. Degraded or Unavailable is reflected immediately. Publication failure, missing heartbeat, expired heartbeat, malformed heartbeat, or unreadable heartbeat must not leave producers believing NumberingService is Healthy. Producers fail closed when availability cannot be verified. Heartbeat publication is lightweight and does not block allocation. Graceful shutdown publishes Unavailable or removes the heartbeat key. Later producer integration spools already accepted work without silent discard; that spool is future producer work, not a current NumberingService blocker.

Accept limited exceptional loss of recently accepted articles. Do not accept reuse of exposed numbers, unfenced reservation, or allocation past a durable range. `allocator.sqlite` remains the coordination store. `membership.sqlite` records durable membership identity and article-completion remainders with `synchronous=FULL`. The complete path has been measured above the 8,000/s floor on this machine. Permanent membership retention at catalogue lifetime is a separate capacity question from the 30-second benchmark.

Heartbeat interval 1,000 ms and Redis TTL 2 seconds are settled. Do not claim production numbering until OverviewDB and Reader/Transit implement their later contracts. Current Reader/Transit behaviour is not a NumberingService implementation blocker.

This revision updated this document to match the implemented membership-index service and the measured complete-path results. OverviewDB and Reader/Transit were not modified.

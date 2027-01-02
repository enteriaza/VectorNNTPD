# OverviewDB D6 Stage 3 — Catalogue shard map and fencing design

**Date:** 2026-12-24
**Status:** Stage 3 design finalised. The project owner authorised D6 Stage 3 implementation on 2026-12-24, including the listener-binding and fence-lifetime corrections in this revision. Stage 4 and later stages remain unauthorised. D6 remains incomplete.

Stage 2 local durable locator storage independently passed F12/F13 re-audit with verdict **PASS — READY FOR STAGE 3**. That PASS is not itself Stage 3 authorisation. This revision records the approved Stage 3 implementation contract.

Authoritative contracts:

- [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md) — D6-1, D6-2, D6-3, R1, R2, R3, R4, R5
- [`OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md`](OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md`](OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md)
- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)
- [`OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md)
- [`OVERVIEWDB-D6-STAGE-2-F12-F13-INDEPENDENT-REAUDIT.md`](OVERVIEWDB-D6-STAGE-2-F12-F13-INDEPENDENT-REAUDIT.md)
- [`OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md`](OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md)
- [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md)

Evidence classes used throughout:

- **Verified existing implementation:** observed in current source, tests, operator DDL, or accepted phase documents.
- **Accepted architectural decision:** D0 Decisions 1–7 and accepted D6-1, D6-2, D6-3, R1, R2, R3, R4, R5. These are binding and are not reopened.
- **Stage 1 selected design:** engineering choices already recorded for later implementation.
- **Stage 3 selected design:** engineering choices approved for Stage 3 implementation.
- **Later-stage work:** Stage 4 and later. Stage 3 must not implement it.

The user-named files `OVERVIEWDB-D6-STAGE-2-INDEPENDENT-REAUDIT.md`, `OVERVIEWDB-D6-PLAN.md`, `OVERVIEWDB-READINESS-REVIEW.md`, and `OVERVIEWDB-ROADMAP.md` are not present. The matching documents are the Stage 2 follow-up and F12/F13 re-audit reports, the D6 implementation plan, the D6 implementation-readiness review, and the distributed roadmap.

---

## 1. Executive summary

Stage 2 established one local, single-copy, durable locator shard store. It does not map virtual buckets to physical shards, fence shards in MySQL, register a locator endpoint, or prove that only the recorded owner at the recorded generation can write a shard.

Stage 3 is the next planned capability: **catalogue shard map and fencing**.

Stage 3 adds:

- operator DDL and schema version 4
- live MySQL-primary shard, bucket-map, shard-list, and partition-list reads
- independent locator-shard named fence `overviewdb:l:{shardId}`
- live owner, generation, and writable-state checks
- stale-owner rejection
- shard states `Open`, `Copying`, `Quiescing`, `Unavailable`, and `Rebuilding`
- sibling locator endpoint registration and OverviewDB source allowlisting
- a fenced local shard facade that consumes the Stage 2 store unchanged

Stage 3 exit:

> Only the recorded owner at the recorded generation can write a shard.

Stage 3 does not put locator writes on the membership ACK path, does not implement `OVDL`, does not serve group-less cluster lookup, and does not rebuild or move shards.

No accepted D6 decision is reopened. Stage 2 local storage remains the on-disk locator format. Stage 3 implementation later raised the catalogue to schema version 4 and added locator tables, shard-list APIs, partition-list APIs, and `overviewdb:l:{shardId}` fencing. Section 2 records the pre-implementation baseline.

---

## 2. Repository baseline inspected for this design

This section records the pre-implementation baseline. Stage 3 implementation later raised schema version to 4 and added the locator catalogue APIs, fences, and listener.

| Item | Observed value |
|---|---|
| Branch | `overviewdb` |
| HEAD | `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c` |
| Staged changes | None |
| Working tree | Dirty. D1–D5 tracked modifications remain. OverviewDB, locator, Common membership, Reader/Transit OverviewDB, tests, `docs/overviewdb/`, and `docs/schema/overviewdb-placement-catalogue.sql` remain untracked or previously modified as existing D6 work |
| Placement schema | Operator DDL and `OverviewDbPlacementLimits.SchemaVersion` are `3`. `overviewdb_servers.endpoint` is the membership `QueryEndpoint`. No locator tables exist |
| Partition fence | `GET_LOCK('overviewdb:p:{partitionId}', 50)` plus partition-directory `writer.ovlk` |
| Catalogue APIs | Read one partition, one newsgroup, or one server. No partition-list, shard-list, or bucket-map API |
| Stage 2 store | `LocatorShardStore` under `src/VectorNNTPD.OverviewDbService/Locator/`. Local upsert and lookup only. Not on the membership path |
| Membership listener | Binds `OverviewDb:QueryEndpoint`. Default JSON value `127.0.0.1:11990`. Allowlist `MembershipAllowedSources` |
| Host start order | NntpDB → placement catalogue → optional RabbitMQ logging → OverviewStore → membership listener |

Stage 2 F12/F13 independent re-audit recorded **PASS — READY FOR STAGE 3**. Stage 2 remains local storage. Local `Inserted` is not membership ACK.

---

## 3. Stage 3 boundary

### 3.1 Capability Stage 3 introduces

The accepted D6 plan names Stage 3 **Catalogue shard map and fencing**. Stage 1 names the same later-stage need: operator DDL, schema version 4, bucket map, shard fencing, partition list, locator endpoint and allowlist.

Stage 3 introduces locator-shard **placement authority and write fencing**:

1. MySQL primary records which server owns each physical shard, at which generation, and in which state.
2. MySQL primary maps each of the 65,536 virtual buckets to one physical shard.
3. A process writes a shard only after a live primary read and an independent shard fence prove that this process is the recorded owner at the recorded generation, the shard is writable, and the Message-ID bucket maps to that shard.
4. The host registers a sibling locator endpoint and validates OverviewDB source allowlisting so later stages can send locator RPC without mixing that traffic with publisher membership RPC.

### 3.2 Stage 2 functionality consumed unchanged

Stage 3 consumes these Stage 2 contracts without changing their storage semantics:

| Stage 2 contract | Stage 3 use |
|---|---|
| `LocatorHash.ComputeFingerprint` / `BucketId` | Recompute `bucketId` from exact Message-ID octets. Hash is not identity |
| `LocatorShardStore.OpenAsync` | Acquire shard `writer.ovlk`, recover the local log, rebuild derived indexes |
| `LocatorShardStore.UpsertAsync` | Durable local insert or confirm after fencing succeeds |
| `LocatorShardStore.Lookup` | Local exact Message-ID lookup after fencing and availability checks |
| `LocatorMembershipReference` | Stored `PartitionId` and `ulong` article number |
| `LocatorUpsertStatus.Inserted` / `AlreadyPresent` | Local durability outcomes. Neither is membership ACK |
| `LocatorShardException` | Local recovery and write failure. Storage failure is not absence |
| Shard layout `{DataDirectory}/locator/{shardId:x16}/` with `writer.ovlk`, `log/{segmentId:x16}.ovll`, `state.ovls` | Unchanged |
| Torn-tail recovery, sidecar watermark, writer exclusivity, conflict fail-closed | Unchanged |
| `LocatorShardOptions.Storage` fault injection | Reused by Stage 3 tests around the fenced facade |

Stage 3 does not change Stage 2 codecs, recovery rules, or the Stage 2 implementation record.

### 3.3 Explicit Stage 3 non-goals

Stage 3 does not implement:

- `OVDL` protocol version 1 or any locator RPC operation
- membership `Durable` / `AlreadyPresent` waiting for locator durability
- publisher journal `Committed` after locator-confirmed completion
- grouped `Present` confirm-and-repair
- group-less Message-ID lookup across shards
- post-hit confirmation against live partition owners
- rebuild inventory execution, membership export, or return-to-service
- shard copy, quiesce, destination catch-up, or atomic ownership switch
- D9 partition movement or D10 rebalance
- TLS or mutual TLS
- replication, Raft, etcd, consensus, or a second authoritative membership copy
- caching `ServerId` on locator entries
- last-known-good shard, bucket, or partition ownership
- an in-process schema migrator
- NNTP `OVER` / `OVER <message-id>`

Membership ACK, `OverviewMembershipReceiver`, `OverviewMembershipPublication`, Reader/Transit publication, and current schema-version-3 D5 behaviour remain unchanged until a later authorised stage.

---

## 4. A. Responsibilities and boundaries

### 4.1 Stage 3 owns

| Responsibility | Contract |
|---|---|
| Operator DDL | Schema version 4 tables, `overviewdb_servers.locator_endpoint`, and the initial 256-shard / 65,536-bucket seed |
| Schema verification | Startup requires version 4 and a complete bucket map. Version 3 fails closed |
| Live catalogue reads | Every shard write, shard lookup, and map resolution reads the MySQL primary |
| Independent shard fence | Named lock `overviewdb:l:{shardId}`, timeout 50 seconds, `ConfirmHeld` matching partition fencing |
| Stale-owner rejection | Live owner, generation, and state checks. `writer.ovlk` possession is not authority |
| Shard states | Store and enforce the five Stage 1 states. Fail writes and lookup closed for non-serving states |
| Local shard open | Open only shards whose live `server_id` equals this process `ServerId` |
| Damaged-log unavailability | If Stage 2 recovery fails for a locally owned shard, mark or keep that shard `Unavailable` |
| Locator endpoint | Bind `LocatorListenAddress`/`LocatorListenPort`. Record advertised `LocatorAdvertisedAddress`/`LocatorAdvertisedPort` at host start |
| Allowlisting | Validate `OverviewDb:LocatorAllowedSources`. Bind the sibling listener with source-IP admission only |
| Partition list | Live primary list of every `overviewdb_partitions` row, for later rebuild inventory |
| Fenced local facade | In-process write and local lookup used by tests and later Stage 4/5 |

### 4.2 Later stages own

| Stage | Owns |
|---|---|
| 4 | `OVDL` upsert, remote shard writes, membership ACK integration, publisher `Committed` rule |
| 5 | Group-less lookup, live partition confirmation, fail-closed unavailability |
| 6 | Rebuild inventory execution, membership enumeration, remote export, return to `Open` |
| 7 | Movement state transitions, destination copy, quiesce, atomic switch, stale-source rejection after switch |
| 8 | Measurement |

Stage 3 implements catalogue primitives those stages will call. It does not implement their protocols.

### 4.3 Stage 3 catalogue mutations

Stage 1 section 8.3 lists later-stage APIs that Stage 3 does not have today. Stage 3 implements only the mutations required for its exit:

- server locator-endpoint registration
- fenced transition of a locally owned shard to `Unavailable` after damaged recovery or sidecar mismatch
- named-fence acquire, confirm, and release

Stage 3 stores `Copying`, `Quiescing`, and `Rebuilding` and fails closed when those states are live. Stage 6 owns `Rebuilding` transitions. Stage 7 owns `Copying`, `Quiescing`, and the atomic ownership switch. Tests that need a non-`Open` state or a generation change write those rows through a live-MySQL test helper. That helper is test-only. Production Stage 3 does not ship a movement or rebuild command.

---

## 5. B. Interfaces and contracts

Names below are the Stage 3 design contract. Implementation may use equivalent type names if the semantics remain identical.

### 5.1 Catalogue records

```text
OverviewDbLocatorShardRecord
  ShardId                 ulong     >= 1, never reused
  ServerId                int       1..255, current owner
  Generation              ulong     >= 1
  State                   enum      Open | Copying | Quiescing | Unavailable | Rebuilding
  DestinationServerId     int?      set only while movement metadata is recorded
  MovementSourceGeneration ulong?   set only while movement metadata is recorded
  UpdatedUtc              DateTime

OverviewDbLocatorBucketRecord
  BucketId                ushort    0..65535
  ShardId                 ulong     mapped physical shard

OverviewDbServerRecord                 // existing record, extended
  ServerId                int
  Endpoint                string    membership QueryEndpoint
  LocatorEndpoint         string?   advertised sibling locator endpoint; required for schema 4 hosts
```

`OverviewDbPartitionRecord` is unchanged. Stage 3 adds a list read of every partition row. It does not change partition state meaning.

### 5.2 Catalogue interface extensions

Existing `IOverviewDbPlacementCatalogue` remains the placement authority. Stage 3 adds:

| Operation | Semantics |
|---|---|
| `VerifySchemaAsync` | Requires schema version 4. Missing tables, missing `locator_endpoint`, incomplete 65,536-row bucket map, missing allocator row, or shard count other than the seeded set fails closed |
| `EnsureLocalServerAsync(queryEndpoint, locatorEndpoint)` | Registers or updates this server's membership endpoint and locator endpoint. Existing QueryEndpoint-only callers used by current membership test hosts must be updated with the Stage 3 host |
| `GetServerAsync` | Returns membership and locator endpoints from the primary |
| `ListPartitionsAsync` | Returns every partition row from the primary. No last-known-good snapshot |
| `ListLocatorShardsAsync` | Returns every shard row from the primary |
| `GetLocatorShardAsync(shardId)` | Returns one live shard row or fails closed |
| `GetLocatorBucketAsync(bucketId)` | Returns the live shard identity for one bucket |
| `ListLocatorBucketsAsync` | Returns the complete live bucket map. Used by startup verification |
| `EnsureLocalShardOwnerAsync(shardId)` | Live read. Succeeds only when `server_id` equals `LocalServerId` |
| `AcquireShardFenceAsync(shardId, expectedGeneration)` | Opens a primary session, acquires `overviewdb:l:{shardId}`, re-reads the live row, and returns a fence only if owner, generation, and writable state still match |
| `MarkLocatorShardUnavailableAsync(shardId, expectedGeneration)` | Acquires the shard fence, re-reads owner and generation, sets `Unavailable`, and confirms the fence. Used after damaged recovery |

`IOverviewDbShardFence` mirrors `IOverviewDbAppendFence`:

- `ShardId`, `Generation`, `ServerId`
- `ConfirmHeldAsync`
- `IAsyncDisposable` that releases the named lock and disposes the primary session

Fence acquisition never uses partition lock `overviewdb:p:{partitionId}`.

### 5.3 Fenced local shard facade

Stage 3 adds one in-process facade over an opened Stage 2 store. Production membership code does not call it in Stage 3. Tests and later stages do.

**Fenced upsert request**

- exact Message-ID octets
- canonical newsgroup octets
- `PartitionId` as `ulong`
- article number as `ulong`
- optional caller-observed shard identity, owner, and generation, advisory only

**Fenced upsert validation**

1. Reject invalid Message-ID, newsgroup, `PartitionId < 1`, or article number `< 1` using the existing Stage 2 codec rules.
2. Recompute `fingerprint = LocatorHash.ComputeFingerprint(messageId)` and `bucketId = LocatorHash.BucketId(fingerprint)`.
3. Live-read the bucket map. The mapped `shardId` must equal the store's shard identity.
4. Confirm this process holds shard `writer.ovlk`.
5. Live-read owner, generation, and state.
6. Acquire the shard named fence and re-read those fields.
7. Writable state is `Open`, or `Copying` only when this process is the recorded source owner. Stage 3 production hosts keep shards `Open` unless recovery marked them `Unavailable`. `Copying` is accepted by the writable check so Stage 7 does not have to reopen Stage 3 fencing.

**Fenced upsert outcomes**

| Outcome | Meaning |
|---|---|
| Durable inserted | Stage 2 returned `Inserted` after flush, sidecar update, fence confirm, and final live re-read |
| Durable already present | Identical reference already durable. Same confirmation sequence. No second logical membership |
| Conflict | Existing identity has a different `PartitionId` or article number. Fail closed. Do not overwrite |
| Catalogue unavailable | Primary unreadable. Fail closed. Not absence |
| Ownership mismatch | Live owner is not this process |
| Generation mismatch | Live generation differs from the fence generation |
| Shard not writable | State is `Quiescing`, `Unavailable`, or `Rebuilding`, or `Copying` on a non-source |
| Bucket mismatch | Live map does not assign this Message-ID's bucket to this shard |
| Storage failure | Stage 2 write or flush failed. The store is unusable until reopen. Not absence |
| Fence lost | Named lock no longer held. Fail closed. If the local flush already completed, the outcome is ambiguous and a retry is required |

A successful facade upsert is a durable locator write. It is not membership ACK and not journal `Committed`.

**Fenced local lookup**

Stage 3 local lookup is not group-less cluster lookup. It is the shard-local read that later Stage 5 will call on the owner:

1. Recompute `bucketId` from the exact Message-ID.
2. Live-read the bucket map and confirm this shard owns the bucket.
3. Live-read owner, generation, and state.
4. Lookup is permitted only when this process is the recorded owner and the state is `Open`, or `Copying` / `Quiescing` on the recorded source.
5. `Unavailable` and `Rebuilding` fail closed. They never return an empty list.
6. A recovered open store may return an empty list only after those checks succeed.

Lookup does not take the shard named fence. A concurrent write is serialised by the Stage 2 store gate. Lookup still performs a live primary read so a stale owner cannot serve after a generation change.

### 5.4 Idempotency

- Identical retry of `(canonical newsgroup, exact Message-ID, PartitionId, article number)` is `AlreadyPresent`.
- Conflicting `PartitionId` or article number fails closed.
- Duplicate requests after a lost response retry the same identity and original assignment.
- Catalogue registration of the local server is idempotent: the same endpoints leave the row unchanged.
- `MarkLocatorShardUnavailableAsync` is idempotent when the shard is already `Unavailable` at the expected generation and owner.

### 5.5 Error semantics

Stage 3 distinguishes these failure classes. It does not collapse them into confirmed absence:

- catalogue unavailable
- shard unavailable
- ownership mismatch
- generation mismatch
- fence acquisition failure
- fence lost
- bucket mismatch
- identity conflict
- local storage failure
- invalid request

Callers retry only after a classified durable or already-present result is absent. Stage 3 does not define a production retry loop. Stage 4 owns membership-path retry.

---

## 6. C. Ownership and fencing

### 6.1 Two independent writer domains

| Domain | Named lock | OS lock | Authority |
|---|---|---|---|
| Partition | `overviewdb:p:{partitionId}` | partition-directory `writer.ovlk` | Live partition owner and generation |
| Locator shard | `overviewdb:l:{shardId}` | shard-directory `writer.ovlk` | Live shard owner and generation |

The prefixes cannot collide. MySQL `GET_LOCK` names are limited to 64 characters. `overviewdb:l:` plus a decimal `ulong` fits.

The partition fence never covers a locator shard. The shard fence never covers a partition append. Stage 3 local shard writes do not acquire a partition fence. Stage 4 must release the partition fence before the locator write and must never hold one fence while waiting for the other.

### 6.2 Writer exclusivity

Shard `writer.ovlk` remains the process-exclusion lock already implemented by Stage 2 `ExclusiveWriterLock`. Only one process may open a given shard directory as a writer.

`writer.ovlk` is not ownership. A stale process that still holds the file lock fails the live owner and generation check. A new owner that cannot acquire `writer.ovlk` fails closed and does not recover or append.

Operators must not delete `writer.ovlk` while a writer may still be alive. The same local-filesystem lock assumption as partition directories applies.

### 6.3 Live primary validation

Every Stage 3 write and local lookup reads the MySQL primary. Last-known-good shard ownership is forbidden. Last-known-good bucket placement is forbidden.

Writable means:

- state `Open` and live owner equals this process, or
- state `Copying` and live owner equals this process, the recorded source

Lookup-serving means:

- recorded owner, and state `Open`, `Copying`, or `Quiescing`

Non-serving states:

- `Unavailable` and `Rebuilding` fail lookup and writes closed
- after a Stage 7 switch commit and before destination activation, the destination is not yet serving; Stage 3 represents that later condition by owner/generation/state mismatch rather than by implementing movement

### 6.4 Fence protocol for one local write

The MySQL named lock `overviewdb:l:{shardId}` remains held on the same primary connection for the complete authoritative write. The live shard owner:

1. Confirms shard `writer.ovlk` is held.
2. Acquires `overviewdb:l:{shardId}` on the primary with a 50-second timeout.
3. Verifies the lock is held on that exact connection with `CONNECTION_ID()` / `IS_USED_LOCK`.
4. Reads live shard ownership, generation, writable state, and bucket mapping from the primary on that same connection.
5. Confirms local `ServerId` and generation match the recorded owner, and that the shard is writable.
6. Confirms the target bucket maps to this shard.
7. Performs the Stage 2 local durable append, including its existing log flush and sidecar update.
8. Confirms the named lock is still held on the same connection.
9. Re-reads the live owner, generation, writable state, and bucket mapping from the primary.
10. Only then returns successful local locator durability.
11. Releases the fence.

If the MySQL connection is lost, the lock disappears, ownership changes, generation changes, the shard becomes non-writable, or the bucket mapping changes, the operation fails closed. The implementation never reconnects and silently continues an operation under a newly acquired lock. A new connection requires a new operation and fresh validation.

The partition lock `overviewdb:p:{partitionId}` is not a substitute for the locator lock and is not acquired for locator-shard writes.

If Stage 2 bytes were durably appended before fence confirmation failed, those bytes are preserved. Success is not reported. An identical retry is idempotent. Durable frames are not rolled back.

Lock loss, generation loss, owner mismatch, or a non-writable state fails closed. Stage 3 does not ACK memberships.

### 6.5 Stale-owner prevention

A process is refused service or write when any of the following is true:

- live `server_id` is not `LocalServerId`
- live generation differs from the generation observed under the fence
- the process no longer holds shard `writer.ovlk`
- the named lock is not held by this fencing session
- the primary cannot be read

A process that reacquires the named lock after a crash still fails the live owner and generation check if the catalogue no longer names it.

### 6.6 Startup ownership

On process start, after schema verification and local-server registration, for each shard the catalogue records as locally owned:

1. Read live owner and generation.
2. If this process is not the live owner, do not open the shard directory.
3. Acquire shard `writer.ovlk` by opening the Stage 2 store.
4. Recover the locator log and rebuild derived indexes.
5. Missing shard directory creation is permitted only when the catalogue explicitly establishes a new, empty, locally owned shard: `store_initialized = 0`, state `Open`, and this process is the recorded owner. `store_initialized` is a Stage 3 catalogue column that records that this owner has successfully opened the shard at least once. Stage 3 must not infer emptiness from missing files when `store_initialized = 1` or when recovery evidence shows prior data.
6. If the log is damaged, sidecar identity mismatches, the directory is missing after initialisation, or recovery otherwise fails closed, mark or keep the shard `Unavailable` and fail lookup and writes closed until rebuild.

A healthy reopen restores durable locator state. It does not invent entries. Destination directories created during later movement remain non-authoritative until the catalogue switch. Stage 3 does not open a shard this process does not own.

If a locally owned `Open` shard cannot acquire `writer.ovlk`, host start fails closed. Two writers for one recorded owner are not a recoverable serving state.

If recovery marks a shard `Unavailable`, host start continues. Membership serving remains the current D5 path. Locator operations for that shard fail closed.

---

## 7. D. Durability and recovery

### 7.1 Ordering for one fenced local upsert

Stage 3 preserves Stage 2 durability and adds catalogue and fence confirmation. The named lock stays on one primary connection for the whole operation:

1. Validate request octets and identifiers.
2. Recompute `bucketId` from the exact Message-ID octets.
3. Confirm shard `writer.ovlk` is held.
4. Acquire `overviewdb:l:{shardId}` on the primary.
5. Verify the lock is held on that exact connection.
6. Read live owner, generation, writable state, and bucket mapping from the primary.
7. Confirm local `ServerId` and generation match, the shard is writable, and the bucket maps to this shard.
8. Stage 2 appends one CRC-32C frame, or confirms an identical existing reference, then covering `FlushFile` and atomic `state.ovls` update.
9. Confirm the named lock is still held on the same connection.
10. Re-read live owner, generation, writable state, and bucket mapping from the primary.
11. Release the fence.
12. Return durable inserted or already present only after steps 8 through 10 succeed.

A buffered write, a derived-index update, a sent later-stage RPC frame, or partition-log durability is not a durable locator update. Stage 3 success means steps 5 through 10 completed.

`AlreadyPresent` does not append a second frame. Stage 2 currently returns `AlreadyPresent` without a covering flush because the identical reference is already durable from recovery or a previous successful upsert. Stage 3 still requires fence confirmation and the final live re-read before reporting success.

### 7.2 Recovery

Stage 2 recovery remains authoritative for local files:

- complete CRC-valid frames are replayed
- only an incomplete last-segment tail may be truncated
- a complete corrupt frame, a sequence gap, unrecognised log files, or a sidecar watermark ahead of the recovered log fails closed
- sidecar shard identity must match the opened shard

Stage 3 adds catalogue recovery:

- catalogue unreadability at startup fails host start
- schema version other than 4 fails host start
- incomplete bucket map fails host start
- damaged local recovery marks the shard `Unavailable` when this process is the live owner
- `Unavailable` survives process restart until a later rebuild returns the shard to `Open`
- a healthy reopen does not clear `Unavailable` by itself

Process crash recovery does not invent locator entries. Restart re-reads the primary and reopens locally owned shards.

### 7.3 Sidecar mismatch

If `state.ovls` cannot be decoded, names a different shard, or records a watermark ahead of the recovered log, Stage 2 already fails closed. Stage 3 treats that failure as damaged local storage:

- the shard is not opened for lookup or write
- the live owner marks or keeps `Unavailable`
- operator intervention or later Stage 6 rebuild is required
- Stage 3 does not rewrite a sidecar to hide the mismatch

### 7.4 Acknowledgement boundary

Stage 3 durable success is a local locator confirmation. Membership ACK remains the current D5 path: partition append, article number, producer assignment, and partition-fence confirmation. Stage 4 will make membership ACK wait for both partition membership durability and locator-entry durability.

---

## 8. E. Concurrency

### 8.1 Local store gate

Stage 2 serialises lookup, upsert, and dispose with one store gate. Stage 3 keeps that gate. Concurrent callers of one shard observe sequential Stage 2 outcomes.

The fenced facade acquires the MySQL named fence around the Stage 2 call. The named fence serialises writers that share the catalogue even if they are different processes. `writer.ovlk` still prevents two local processes from opening the same directory.

### 8.2 Concurrent updates

Two writers for the same membership identity:

- identical references: one inserts, the other observes `AlreadyPresent`
- conflicting references: the later writer fails closed

Two writers for different Message-IDs on the same shard serialise on the named fence and the store gate. Different shards use different named locks and different directories.

### 8.3 Duplicate membership handling

Membership identity remains `(canonical newsgroup, exact Message-ID octets)`. Cross-posts are independent references with independent `PartitionId` and article numbers. Hash collisions select the same bucket and never merge identities. Exact Message-ID and newsgroup octets remain authoritative.

### 8.4 Partition and locator-shard interaction

Stage 3 does not call partition ingest. The required later-stage lock order is specified here so Stage 4 cannot invent a different order:

1. Acquire, confirm, and release the partition fence around membership append.
2. Acquire, confirm, and release the shard fence around the locator write.
3. Never hold a partition fence while waiting for a shard fence.
4. Never hold a shard fence while waiting for a partition fence.

Rebuild may later read partition memberships without taking partition write fences. Stage 3 only supplies the partition-list API that rebuild inventory will use.

### 8.5 Catalogue concurrency

Named-lock acquisition waits up to 50 seconds, matching the partition fence. Timeout fails closed. Ownership or later-stage state transitions that take the same shard named lock wait until an in-flight fenced write releases it. That closes the check-then-append race.

`GET_LOCK` is connection-scoped. It is not a process lease. If the fencing connection dies, MySQL releases the lock. A lost or uncertain fence must not permit Stage 3 success.

---

## 9. F. Failure matrix

| Failure | Detection | Operation result | Retry | Recovery | Operator intervention |
|---|---|---|---|---|---|
| MySQL unavailable at startup | `OpenAsync` / schema verify / seed verify fails | Host does not reach Running | Host restart after primary returns | Re-read primary on next start | Restore primary if the outage is not transient |
| MySQL unavailable during write or local lookup | Live read or fence acquire throws | Fail closed. Not absence | Caller may retry after primary returns. Stage 3 has no background retry | Next live read uses the primary. No cached ownership | Restore primary if needed |
| Locator shard owner process unavailable | Later-stage remote call cannot reach the owner. Stage 3 local calls run only on the owner | Fail closed | Stage 4/5 retry. Stage 3 local tests restart the owner process | Restart reopens owned shards after live ownership check | Restore the owner process. Do not promote another copy |
| Locator shard local storage failure | Stage 2 flush, sidecar, rollover, or I/O failure | Fail closed. Store unusable until reopen | Retry only after reopen. Identical identity | Reopen recovers committed frames. Damaged recovery marks `Unavailable` | If recovery cannot complete, rebuild in Stage 6 or restore from partition logs |
| Stale shard owner | Live owner or generation mismatch | Fail closed. No write, no lookup service | Retry against the live owner after re-resolving the primary | Stale process may still hold `writer.ovlk`. Authority remains the primary | Stop the stale process if it is no longer the recorded owner |
| Lost request | Caller never receives a result | Ambiguous. Not success and not absence | Retry identical identity | Owner confirms identical durable reference or inserts if missing | None if retry succeeds |
| Lost response | Owner completed durability; caller timed out or disconnected | Ambiguous | Retry identical identity. Owner returns already present | Durable entry remains | None if retry succeeds |
| Duplicate request | Identical retry | Durable already present after confirmation | Not required | None | None |
| Conflicting duplicate | Same identity, different `PartitionId` or article number | Fail closed | Do not retry with a changed assignment | Existing durable reference is preserved | Investigate the conflicting assignment. Do not overwrite |
| Process restart | Process exits. `writer.ovlk` and named lock release | In-flight unconfirmed write is ambiguous | Retry identical identity after restart | Re-read primary, reopen owned shards, replay committed frames | None if recovery is healthy |
| Incomplete last-segment tail | Stage 2 recovery truncates the torn tail | Shard opens if the remaining log is valid | Not a client retry condition | Torn-tail rule unchanged from Stage 2 | None |
| Incomplete or corrupt complete frame | Stage 2 recovery fails closed | Shard not opened. Owner marks `Unavailable` | Lookup and writes fail closed until rebuild | Restart does not invent a replacement empty log | Stage 6 rebuild or restore |
| Sidecar mismatch | Decode failure, wrong shard identity, or watermark ahead of log | Fail closed. Mark `Unavailable` | No | Reopen still fails closed | Repair or rebuild. Do not hand-edit the sidecar |
| Ownership transition interruption | Stage 3 has no production switch. A test-injected generation or owner change during a write | Fence wait or live re-read fails closed | Retry against the live row | Exactly one live owner remains in the catalogue | Complete or reverse the interrupted catalogue change. Stage 7 owns production movement recovery |
| Acknowledgement ambiguity | Flush succeeded and `ConfirmHeld` or final re-read failed | Fail closed. Local entry may be durable | Retry identical identity | Reopen plus identical retry yields already present if the frame committed | None if retry confirms durability |
| Named-lock timeout | `GET_LOCK` does not return 1 | Fail closed | Caller may retry | Lock holder finishes or dies and MySQL releases the lock | Investigate a stuck fencing session |
| Bucket map incomplete or remapped away from this shard | Startup verify or live bucket read | Host start fails, or the write/lookup fails closed | Retry only after the primary map is complete and consistent | Startup re-verifies the map | Operator repairs the seed. Stage 3 does not remap buckets |
| Second process opens the same shard directory | `writer.ovlk` acquisition fails | Fail closed | No | First process remains the local writer | Stop the extra process |
| Schema version 3 host after Stage 3 binary | `VerifySchemaAsync` | Host start fails closed | No | Operator applies version 4 DDL and seed | Apply operator DDL. No in-process migrator |
| Non-allowlisted locator connection | Source IP not loopback and not in `LocatorAllowedSources` | Connection closed. No locator success | Caller must originate from an admitted address | None | Correct the allowlist and firewall |

Shard unavailability always fails lookup and writes closed. It is never confirmed absence.

---

## 10. G. Observability

Stage 3 adds source-generated structured logs. It does not add a metrics stack. OverviewDB currently records serving counters in process memory and has no locator meter. Speculative metric proliferation is avoided.

### 10.1 Required logs

| Event | Level | Structured properties | When |
|---|---|---|---|
| Locator catalogue ready | Information | `ServerId`, `SchemaVersion`, `ShardCount`, `OwnedShardCount` | After schema 4 verification and seed verification |
| Locator shard opened | Information | `ShardId`, `Generation`, `State` | After healthy recovery of a locally owned shard |
| Locator shard unavailable | Error | `ShardId`, `Generation`, `Reason` | Damaged recovery, sidecar mismatch, or fenced mark-unavailable |
| Locator write rejected | Warning | `ShardId`, `Reason` | Stale owner, generation mismatch, non-writable state, bucket mismatch, catalogue unavailable, fence failure |
| Locator fence lost | Error | `ShardId`, `Generation` | `ConfirmHeld` failure after a write attempt |
| Locator listener started | Information | `ListenEndpoint`, `AdvertisedEndpoint`, `ServerId` | Sibling listener bound |
| Locator connection rejected | Information | none that identify article payload | Non-allowlisted source. Do not log Message-ID or article octets |
| Catalogue startup failed | Error | exception | Existing placement startup failure path, extended to schema 4 |

Never log credentials, connection strings, or article payloads. Message-ID octets are protocol identity. Stage 3 logs shard identity and failure reason. It does not log Message-ID values on the hot path.

### 10.2 Failure reasons

Use a closed reason set:

- `CatalogueUnavailable`
- `SchemaMismatch`
- `BucketMapIncomplete`
- `OwnershipMismatch`
- `GenerationMismatch`
- `ShardNotWritable`
- `ShardUnavailable`
- `BucketMismatch`
- `FenceAcquireFailed`
- `FenceLost`
- `WriterLockFailed`
- `StorageFailure`
- `SidecarMismatch`
- `IdentityConflict`
- `InvalidRequest`

### 10.3 Gauges that may be added later

Stage 8 owns measurement. Stage 3 may expose process-local counts already available from opened stores:

- locally owned shard count
- locally unavailable shard count

Those counts are operational state. They are not throughput claims.

---

## 11. H. Tests and acceptance criteria

Live MySQL tests remain opt-in through the existing `VECTORNNTP_NNTPDB_INTEGRATION` or `ConnectionStrings__NntpDB` gate. Default `dotnet test` must keep skipping those facts.

### 11.1 Unit tests

- schema-version constant is 4 after Stage 3 implementation
- locator listen and advertised parse, wildcard rejection, and unicast advertised rules
- non-loopback listen or advertised address requires `LocatorAllowedSources`
- advertised locator endpoint must not equal `QueryEndpoint`
- non-loopback listen rejects a loopback advertised address
- writable-state table: `Open` writable by owner; `Copying` writable only by source; other states not writable
- lookup-serving table: owner may serve `Open`, `Copying`, and `Quiescing`; `Unavailable` and `Rebuilding` fail closed
- bucket selection still uses `fingerprint & 0xFFFF`
- fence name is `overviewdb:l:{shardId}` and cannot equal a partition fence name
- advisory caller generation is ignored as authority

### 11.2 Catalogue and fencing tests

Live MySQL:

- version 3 schema fails Stage 3 startup
- version 4 with a complete seed starts
- incomplete bucket map fails closed
- live shard read returns owner, generation, and state from the primary
- live bucket read maps `bucketId` to `shardId`
- partition list returns sealed, draining, drained, creating, and open rows that exist
- shard list returns all seeded shards
- only the recorded owner can acquire a successful write fence
- stale generation fails closed even if the process holds `writer.ovlk`
- catalogue outage fails write and local lookup closed
- partition named lock is not acquired by a shard write
- two sessions cannot hold the same shard named lock

### 11.3 Recovery tests

- healthy Stage 2 reopen still recovers committed memberships under the Stage 3 facade
- damaged complete frame marks the locally owned shard `Unavailable`
- sidecar watermark ahead of the log marks `Unavailable`
- restart while `Unavailable` keeps lookup and writes failed closed
- empty first open of a locally owned shard succeeds in Stage 3
- second process cannot open the same shard directory

### 11.4 Concurrency tests

- concurrent identical upserts produce one durable membership and already-present confirmations
- conflicting concurrent upserts fail closed and preserve the first durable assignment
- concurrent writes to two shards proceed independently
- a write that loses the named lock after flush returns ambiguous failure and a retry confirms already present

### 11.5 Integration and multi-process tests

- two OverviewDB processes with different `ServerId` values: only the recorded owner writes
- owner process killed and restarted: committed locator entries survive; a stale second process is rejected
- host start registers both `QueryEndpoint` and the advertised locator endpoint
- if Stage 3 binds the sibling listener, a non-allowlisted source is rejected and an allowlisted source is admitted without `OVDL` success
- existing D5 membership publication tests continue to pass unchanged

### 11.6 Acceptance criteria

Stage 3 is complete only when all of the following are objectively true:

1. Operator DDL records schema version 4, locator tables, `locator_endpoint`, 256 shards, 65,536 buckets, and allocator `next_shard_id = 257`.
2. Startup verifies version 4 and a complete bucket map, and fails closed otherwise.
3. Every Stage 3 shard write and local lookup reads the MySQL primary. No last-known-good ownership path exists.
4. Shard writes use `overviewdb:l:{shardId}` and shard `writer.ovlk`. They do not use `overviewdb:p:{partitionId}`.
5. Only the recorded owner at the recorded generation can write a shard.
6. A stale owner that still holds `writer.ovlk` is rejected.
7. Catalogue unavailability fails shard writes and local lookup closed.
8. `Unavailable` and `Rebuilding` fail lookup and writes closed. They do not return absence.
9. Partition list returns every partition row needed by later rebuild inventory.
10. Host start registers the sibling locator endpoint. Allowlist validation matches the accepted R2 admission model.
11. Stage 2 recovery, identity, conflict, and writer-exclusivity tests still pass.
12. Membership ACK, publisher `Committed`, `OVDL`, group-less lookup, rebuild, and movement remain unimplemented.
13. Locator entries still store `PartitionId`. Hash remains XxHash3 seed 0 over exact Message-ID octets and is not identity.
14. No replication, consensus service, or TLS/mTLS work is added.

---

## 12. Proposed implementation files

These files are the Stage 3 implementation surface.

| Area | Files |
|---|---|
| Operator DDL | `docs/schema/overviewdb-placement-catalogue.sql`, `docs/schema/README.md` |
| Schema and catalogue | `OverviewDbPlacementLimits`, `OverviewDbPlacementSchema`, `OverviewDbPlacementModels`, `IOverviewDbPlacementCatalogue`, `MySqlOverviewDbPlacementCatalogue` |
| Configuration | `OverviewDbOptions`, `OverviewDbOptionsValidator`, `VectorNNTPD.OverviewDbService.json`, configuration tests |
| Fenced local facade | new types under `src/VectorNNTPD.OverviewDbService/Locator/` that wrap `LocatorShardStore` |
| Host lifecycle | catalogue startup, new locator-store application service, optional sibling listener admission, `OverviewDbServiceCollectionExtensions` |
| Logging | new source-generated locator catalogue messages |
| Tests | `tests/VectorNNTPD.OverviewDbService.Tests` catalogue, fencing, recovery, concurrency, and configuration tests |

Stage 3 does not modify Reader or Transit publication code. Stage 3 does not change Common membership RPC.

Proposed host start order:

1. NntpDB
2. Placement catalogue: verify schema 4, verify seed, register QueryEndpoint and the advertised locator endpoint
3. Optional RabbitMQ logging
4. OverviewStore
5. Locator shard open for locally owned shards
6. Membership listener
7. Sibling locator listener admission, if this design's listener decision is approved

Shutdown reverses that order: the locator listener stops accepting, new shard operations are refused, in-flight shard operations finish or fail, fences and writer locks are released, and local stores are disposed. systemd readiness remains the existing OverviewDB lifecycle behaviour. Stage 3 does not invent a new readiness trigger.

---

## 13. Schema and seed contract

Proposed operator DDL, not applied by this design task:

```sql
-- Proposed only. Stage 3 implementation applies this through operator DDL.
ALTER TABLE overviewdb_servers
  ADD COLUMN locator_endpoint VARCHAR(256) CHARACTER SET ascii COLLATE ascii_bin NULL,
  ADD CONSTRAINT chk_overviewdb_servers_locator_endpoint
    CHECK (locator_endpoint IS NULL OR CHAR_LENGTH(locator_endpoint) BETWEEN 1 AND 256);

CREATE TABLE overviewdb_locator_shards (
  shard_id BIGINT UNSIGNED NOT NULL,
  server_id INT UNSIGNED NOT NULL,
  generation BIGINT UNSIGNED NOT NULL,
  state VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  destination_server_id INT UNSIGNED NULL,
  movement_source_generation BIGINT UNSIGNED NULL,
  updated_utc DATETIME(3) NOT NULL,
  PRIMARY KEY (shard_id),
  KEY ix_overviewdb_locator_shards_server (server_id),
  CONSTRAINT fk_overviewdb_locator_shards_server
    FOREIGN KEY (server_id) REFERENCES overviewdb_servers (server_id),
  CONSTRAINT fk_overviewdb_locator_shards_destination
    FOREIGN KEY (destination_server_id) REFERENCES overviewdb_servers (server_id),
  CONSTRAINT chk_overviewdb_locator_shards_id CHECK (shard_id >= 1),
  CONSTRAINT chk_overviewdb_locator_shards_generation CHECK (generation >= 1),
  CONSTRAINT chk_overviewdb_locator_shards_state CHECK (
    state IN ('Open', 'Copying', 'Quiescing', 'Unavailable', 'Rebuilding')
  )
);

CREATE TABLE overviewdb_locator_buckets (
  bucket_id SMALLINT UNSIGNED NOT NULL,
  shard_id BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (bucket_id),
  KEY ix_overviewdb_locator_buckets_shard (shard_id),
  CONSTRAINT fk_overviewdb_locator_buckets_shard
    FOREIGN KEY (shard_id) REFERENCES overviewdb_locator_shards (shard_id),
  CONSTRAINT chk_overviewdb_locator_buckets_id CHECK (bucket_id <= 65535)
);

CREATE TABLE overviewdb_locator_shard_allocator (
  allocator_id TINYINT UNSIGNED NOT NULL,
  next_shard_id BIGINT UNSIGNED NOT NULL,
  PRIMARY KEY (allocator_id),
  CONSTRAINT chk_overviewdb_locator_shard_allocator_id CHECK (allocator_id = 1),
  CONSTRAINT chk_overviewdb_locator_shard_allocator_next CHECK (next_shard_id >= 1)
);
```

Initial mapping remains the Stage 1 seed: shard `s` owns buckets `[(s-1)*256, s*256)` for `s = 1..256`. Generation starts at `1`. State starts at `Open`. Allocator `next_shard_id` starts at `257`.

`locator_endpoint` is nullable in DDL so an operator can add the column before every server has registered. A Stage 3 process fails closed if its own registered advertised locator endpoint is missing after startup registration.

Stage 3 also adds `store_initialized TINYINT NOT NULL DEFAULT 0` on `overviewdb_locator_shards`. Seed rows start at `0`. After the recorded owner successfully opens the local store, a fenced update sets `store_initialized = 1`. This column is the catalogue evidence that distinguishes a new empty shard from a missing directory after prior data. Stage 1 did not include this column. It is required by the approved missing-directory rule.

There is no in-process migrator. Existing schema-version-3 deployments require an operator upgrade script that adds the column, creates the tables, inserts the seed, and sets `schema_version = 4`. Fresh installs use the updated full script.

Initial owners are an operator choice. The recommended lab seed assigns all 256 shards to the local `ServerId`. A multi-server seed assigns each shard to a registered `server_id`. Stage 3 verifies that every shard owner exists in `overviewdb_servers`. It does not invent owners.

---

## 14. Configuration contract

Listener binding and the advertised locator endpoint are separate.

| Key | Rule |
|---|---|
| `OverviewDb:QueryEndpoint` | Unchanged membership endpoint |
| `OverviewDb:MembershipAllowedSources` | Unchanged publisher admission list |
| `OverviewDb:LocatorListenAddress` | Address the sibling locator listener binds. An explicit private interface, loopback for a single-host lab, or a wildcard bind (`0.0.0.0` / `::`) |
| `OverviewDb:LocatorListenPort` | Bind port. Default `11991` |
| `OverviewDb:LocatorAdvertisedAddress` | Address other OverviewDB servers use to reach this host. Must be a unicast address or hostname. Wildcard values are rejected |
| `OverviewDb:LocatorAdvertisedPort` | Advertised port. Default `11991` |
| `OverviewDb:LocatorAllowedSources` | Unicast OverviewDB source addresses. Loopback is accepted. A non-loopback listen or advertised address requires this list and a matching firewall |

The catalogue records the advertised `host:port`, not the listen bind. Loopback must not be advertised to remote hosts. A single-host lab may bind and advertise `127.0.0.1:11991`. A multi-host deployment binds a private interface or wildcard and advertises a reachable non-loopback address.

Recommended single-host lab JSON:

```json
"LocatorListenAddress": "127.0.0.1",
"LocatorListenPort": 11991,
"LocatorAdvertisedAddress": "127.0.0.1",
"LocatorAdvertisedPort": 11991,
"LocatorAllowedSources": []
```

Recommended multi-host JSON shape:

```json
"LocatorListenAddress": "10.0.0.12",
"LocatorListenPort": 11991,
"LocatorAdvertisedAddress": "10.0.0.12",
"LocatorAdvertisedPort": 11991,
"LocatorAllowedSources": [ "10.0.0.13", "10.0.0.14" ]
```

Allowlisting is network admission only. It is not cryptographic authentication. TLS and mutual TLS remain out of D6 scope. Operators must not expose the locator port on an untrusted network.

Stage 3 starts the sibling listener and applies allowlisting. It does not implement `OVDL`. Admitted connections are closed without a locator response. The listener must not pretend to serve locator requests before Stage 4.

---

## 15. Decision register

### 15.1 Already accepted architectural decisions

These remain binding:

- Locator entries store `PartitionId`. Current owner and location are resolved from the MySQL primary.
- Locator hash identity is XxHash3 over exact Message-ID octets, seed 0.
- Hash is not identity. Exact Message-ID and newsgroup octets remain authoritative.
- 65,536 virtual buckets map to physical shards by catalogue state.
- Initial physical shard count is 256.
- Locator storage is single-copy and locally durable.
- MySQL remains placement and grant authority.
- Partition writer fencing and locator-shard writer fencing are independent.
- Remote locator updates require the locator-shard owner to independently fence and durably write.
- Membership ACK must wait for both partition membership durability and locator-entry durability. Stage 4 implements that wait.
- A grouped `Present` response is not journal `Committed`.
- Shard unavailability fails lookup and writes closed.
- Rebuild must account for every partition that can still hold authoritative memberships, including sealed predecessors and replacement tails.
- TLS/mTLS remains outside accepted D6 scope.
- No replication, Raft, etcd, consensus, or second authoritative membership copy.

### 15.2 Decisions Stage 1 already settled

- Sibling locator listener, separate from `QueryEndpoint`
- Fence name `overviewdb:l:{shardId}`, timeout 50 seconds
- Schema version 4 tables and seed shape
- Shard states and writable/lookup table
- Startup recovery sequence
- `OVDL` v1 operation numbers, deferred to Stages 4–7
- Default locator port was left to Stage 3

### 15.3 Decisions Stage 3 settled

These decisions were approved with the Stage 3 implementation authorisation.

| Decision | Recommendation | Why |
|---|---|---|
| Default locator port | `11991` | Adjacent to membership `11990`. Binding and advertisement are separate keys |
| Listen versus advertised endpoint | Separate `LocatorListenAddress`/`LocatorListenPort` and `LocatorAdvertisedAddress`/`LocatorAdvertisedPort`. Lab may use loopback for both. Multi-host deployments advertise a reachable non-loopback address | Loopback advertisement is unsuitable for inter-server communication |
| Bind sibling listener in Stage 3 | Bind and admit allowlisted TCP connections. Serve no `OVDL` operations. Close admitted connections. Stage 4 attaches `OVDL` | Stage 3 registers and starts the listener without pretending to serve locator requests |
| Open locally owned shards at host start | Yes | Stage 1 startup sequence and Stage 3 exit require a live owner that can write |
| Damaged recovery action | Mark `Unavailable` in Stage 3. Rebuild remains Stage 6 | R4 requires unavailability before rebuild |
| Missing shard directory | Create an empty local shard only when `store_initialized = 0` and the catalogue records a new empty locally owned `Open` shard. Otherwise mark `Unavailable` | Missing files after initialisation are data loss, not emptiness |
| Initial shard-owner seed | Operator-assigned. Lab and test bootstrap: all 256 shards on server 1 | The catalogue cannot invent owners. A single-server lab must be able to start |
| Production catalogue mutation surface | Stage 3 ships reads, fencing, endpoint registration, and mark-unavailable only | Movement and rebuild transitions belong to later stages |
| Retry policy | Fail closed. No Stage 3 background retry. Callers retry identical identities | Membership-path retry is Stage 4 |
| Fence timeout | 50 seconds | Already selected by Stage 1 to match partition fencing |

### 15.4 Decisions that belong to later stages

- `OVDL` framing, timeouts, and connection reuse
- Membership ACK wait and publisher `Committed`
- Group-less lookup fan-out
- Rebuild parallelism
- Movement drain timeout
- Locator group-commit measurement
- TLS/mTLS, if a later decision authorises it

### 15.5 Approved Stage 3 corrections

The project owner approved these corrections on 2026-12-24:

1. Separate listener binding from the advertised endpoint. Port `11991`. Do not advertise loopback to remote hosts.
2. Hold `overviewdb:l:{shardId}` on the same MySQL connection for the complete authoritative write, with the nine-step confirmation order in section 6.4. Never reconnect and continue under a newly acquired lock.

---

## 16. Internal consistency review

This design was checked against current source and accepted D6 documents:

- Stage 3 scope matches the implementation-plan Stage 3 heading and exit, and Stage 1 section 16 later-stage list.
- Stage 2 store APIs named here exist: `OpenAsync`, `UpsertAsync`, `Lookup`, `LocatorHash`, sidecar recovery, and `writer.ovlk`.
- Current catalogue fence timeout is 50 seconds. Stage 3 raises schema version to 4 and adds partition-list, shard-list, and bucket-map APIs.
- Membership ACK remains D5 until Stage 4.
- Partition and shard fences remain independent.
- Rebuild inventory completeness is preserved as a later-stage requirement. Stage 3 only adds the partition-list read.
- The implemented Stage 3 result is recorded in [`OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md).

The approved corrections in section 15.5 do not reopen D6-1, D6-2, D6-3, or R1–R5.

---

## 17. Approval gate

The project owner authorised D6 Stage 3 implementation on 2026-12-24 after this design was corrected. Stage 4 and later stages remain unauthorised.

Do not begin `OVDL` request handling, distributed locator lookup, publisher integration, membership ACK changes, rebuild, shard movement, or later D6 stages.

# OverviewDB D6 — Locator architecture reassessment and replacement design

**Date:** 2026-12-25
**Status:** Architecture and design assessment. This document does not authorise implementation. It does not reopen accepted D0–D5 decisions, D6-1, D6-2, D6-3, R1, R2, R3, R4, or R5. It does not start D8. Historical Stage 1–8 reports remain unchanged. Production ingest remains gated by the unimplemented backup/restore prerequisite.

This document records a replacement locator storage architecture after inspection of the current working tree. Previous Stage 8 small-scale measurements are cited only as evidence of the existing implementation. They are not scalability evidence.

Evidence classes:

- **Verified implementation:** observed in current source, tests, operator DDL, or accepted documents.
- **Accepted contract:** binding D0–D6 decisions listed above.
- **Calculated estimate:** arithmetic from stated layouts and hardware constants. Not a measurement.
- **Hardware-derived estimate:** arithmetic from published SX295 constants or repository hardware notes.
- **Requires implementation measurement:** a figure that cannot be claimed until the replacement exists and is benchmarked on intended hardware.

---

## 1. Mission and scope

The current D6 locator treats an in-memory `Dictionary` as the serving index. That design cannot meet the billion-record, bounded-memory requirement. This assessment:

1. Inventories the existing locator against source.
2. Explains why the current architecture is unsuitable.
3. Compares disk-backed index structures.
4. Selects one replacement architecture.
5. Specifies physical layout, write/read/recovery/rebuild/movement flows, capacity, and performance.
6. Classifies existing components and proposes a sequenced replacement plan.

This phase does not implement the replacement, does not modify production code, and does not continue optimisation of the in-memory index.

---

## 2. Existing state inventory

### 2.1 Repository baseline inspected

| Item | Observed value |
|---|---|
| Branch | `overviewdb` |
| HEAD | `b953a12` (`Merge pull request #299 from enteriaza/nodns`) |
| Working tree | Dirty. OverviewDB D0–D6 and related Reader/Transit publication work remain uncommitted. |
| Locator production code | `src/VectorNNTPD.OverviewDbService/Locator/` |
| Catalogue and fencing | `src/VectorNNTPD.OverviewDbService/Placement/` |
| Membership ACK path | `src/VectorNNTPD.OverviewDbService/Membership/OverviewMembershipReceiver.cs` |
| Publisher journal | `src/VectorNNTPD.Common/Articles/OverviewDb/OverviewPublisherJournal.cs` |
| Durability primitives | `IDurableStorage`, `PlatformDurableStorage`, `DurableFileStore`, `ExclusiveWriterLock` |
| Stage 8 evidence | [`OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md`](OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md) |

Documentation was not trusted without source verification. Stage 1 selected “local durable append log per shard” and explicitly required a derived in-memory index (`OVERVIEWDB-D6-STAGE-1-DESIGN.md` §6.4 and §7.1). The implementation matches that selection.

### 2.2 What the current locator actually stores

Authoritative durable data is the per-shard append log:

```text
{DataDirectory}/locator/{shardId:x16}/
  writer.ovlk
  log/{segmentId:x16}.ovll
  state.ovls
```

`LocatorRecordCodec` writes one CRC-32C frame per membership reference:

| Field | Size |
|---|---|
| Payload length | 4 |
| CRC-32C | 4 |
| Format version | 2 |
| Kind | 1 |
| Message-ID length | 2 |
| Message-ID octets | 5–250 |
| Newsgroup length | 2 |
| Canonical newsgroup octets | 1–256 |
| `PartitionId` | 8 |
| Article number `ulong` | 8 |

Average planning size with 40-octet Message-ID and 24-octet group: **95 bytes per frame**. The log is durable. It is not the serving index.

The serving index is rebuilt entirely in process memory on every `LocatorShardStore.OpenAsync`:

- `_byMessageId`: `Dictionary<byte[], List<LocatorMembershipReference>>`
- `_byIdentity`: `Dictionary<MembershipIdentity, LocatorMembershipReference>`

`Lookup` never reads the log. `AlreadyPresent` and conflict detection never read the log. Recovery, rebuild, and movement all reconstruct or copy through these maps.

`index.ovli` is named as an optional derived snapshot in Stage 2. The current store never writes it.

### 2.3 Measured heap evidence from Stage 8

Stage 8 recorded open-index managed heap of **12.8 MB for 20,003 memberships**. That is **671 bytes per membership** on that run. The planning figure of approximately **640 bytes per entry** is consistent with that measurement plus dictionary growth and object overhead.

Linear extrapolation, labelled as an estimate and not a measurement:

| Memberships | Heap at 640 B/entry | Heap at 671 B/entry |
|---|---:|---:|
| 1,000,000 | 0.64 GB | 0.67 GB |
| 1,000,000,000 | 640 GB | 671 GB |
| 5,000,000,000 | 3,200 GB | 3,355 GB |
| 10,000,000,000 | 6,400 GB | 6,710 GB |

The intended storage host class discussed below has **256 GB RAM**. The current index exceeds that capacity well before 1 billion memberships.

### 2.4 Dependency map

#### Public and internal interfaces

| Symbol | Role | Depends on in-memory locator index? |
|---|---|---|
| `LocatorShardStore` | Local shard store | Yes. Owns both dictionaries. |
| `LocatorFencedShard` | Fenced facade | Yes. Delegates lookup/upsert/snapshot to the store. |
| `LocatorShardHost` | Opens locally owned shards | Yes. Startup opens each store and therefore rebuilds each full index. |
| `IOverviewLocatorPublisher` / `OverviewLocatorPublisher` | Partition-owner locator write path | Indirectly. Local writes go through the fenced store. |
| `OverviewLocatorReceiver` | OVDL UpsertConfirm / Lookup / export | Yes. Lookup and upsert use the opened store. Export uses `ListMemberships` on partitions. |
| `IOverviewMessageIdLookup` / `OverviewMessageIdLookup` | Group-less Message-ID resolution | Yes. Locator discovery is `LocatorFencedShard.LookupAsync`. |
| `IOverviewLocatorRebuild` / `OverviewLocatorRebuild` | Rebuild from partition inventory | Yes. Reconstructs into `Dictionary<MembershipIdentity, LocatorMembershipReference>`, then opens a staging `LocatorShardStore`. |
| `IOverviewLocatorMovement` / `OverviewLocatorMovement` | Fenced shard movement | Yes. Copies via `SnapshotMemberships()`, which enumerates `_byIdentity`. |
| `OverviewMembershipReceiver` | Membership RPC | Indirectly. ACK waits for locator `Durable` / `AlreadyPresent`. |
| `IDurableStorage` | Flush primitives | No. Reusable durability boundary. |
| MySQL placement catalogue | Ownership, generation, buckets, fences | No as a store of locator rows. Yes as control plane on every write batch and every lookup. |

#### Persistent structures

| Structure | Authority | Current role |
|---|---|---|
| `*.ovll` frames | Durable locator membership references | Authoritative local locator log |
| `state.ovls` | Last committed log sequence | Sidecar watermark |
| `writer.ovlk` | Local exclusive writer | Process lock |
| MySQL `overviewdb_locator_*` | Placement and fencing | Control plane |
| Partition `*.ovlg`, `catalogue.ovct`, `memberships.ovma` | Membership and article numbers | Locator rebuild source |
| Publisher journal | Publisher recovery | Independent of locator storage format |

#### In-memory indexes

| Structure | Location | Bound |
|---|---|---|
| Locator `_byMessageId` / `_byIdentity` | `LocatorShardStore` | Grows with shard membership count |
| Rebuild `Reconstruction.References` | `OverviewLocatorRebuild` | Grows with shard membership count |
| Movement `SnapshotMemberships()` arrays | `OverviewLocatorMovement` | Copies every shard membership |
| Move verifier dictionaries | `LocatorMoveVerifier` | Copies every compared membership |
| Partition `_records`, `_memberships`, `LocalServingIndex` | `OverviewPartition` | Separate from the locator; currently also memory-resident per open partition |

The partition serving indexes are a later D8/D9 capacity problem. They are recorded here because locator rebuild currently depends on `OverviewPartition.ListMemberships()`, which materialises every recovered membership of a partition.

#### Write path

1. Partition owner durably appends membership under the partition fence.
2. Partition fence is released.
3. `OverviewLocatorPublisher` reads MySQL bucket map, shard row, and server endpoint.
4. Local shard: `LocatorFencedShard.UpsertBatchAsync` acquires `overviewdb:l:{shardId}`, re-reads live authority, writes through `LocatorShardStore.UpsertAsync`, then confirms the fence.
5. `LocatorShardStore` consults `_byIdentity`, appends an OVLL frame, `FlushFile(flushToDisk: true)`, rewrites `state.ovls`, then updates both dictionaries.
6. Partition owner reconfirms the partition fence and returns membership `Durable` / `AlreadyPresent`.
7. Publisher journal records `Committed` only after that ACK.

Duplicate detection and conflict detection are dictionary operations. The durable log is not consulted on the live write path after open.

#### Lookup path

1. Group-less lookup hashes the Message-ID, reads MySQL bucket and shard rows, then calls local or remote OVDL lookup.
2. `LocatorFencedShard.LookupAsync` re-reads MySQL shard and bucket mapping.
3. `LocatorShardStore.Lookup` probes `_byMessageId` and returns every exact Message-ID match.
4. Each locator reference is verified against the live partition owner.

A recovered open store with an empty dictionary result is treated as a miss. That is correct only because the dictionary is complete. The same miss rule cannot be used if a required disk page is unavailable.

#### Recovery path

`LocatorShardStore.Recover`:

1. Acquires `writer.ovlk`.
2. Scans every OVLL segment.
3. Loads every complete frame into `LocatorSegmentRecoveryResult.Records`.
4. Inserts every record into both dictionaries.
5. Reopens the last segment for append.

Recovery memory and recovery time both grow with the complete shard membership count. There is no persistent serving index to open.

#### Rebuild path

`OverviewLocatorRebuild` enumerates every catalogue partition, calls `ListMemberships()` or pages `ExportMemberships`, filters by bucket, and accumulates a full in-memory identity dictionary. Staging is another `LocatorShardStore`, which again rebuilds dictionaries on open. Verification snapshots the staging store.

#### Movement path

Source export calls `SnapshotMemberships()`, pages that array over OVDL, and applies each page into destination staging `LocatorShardStore`. `LocatorMoveVerifier.VerifyExact` builds two dictionaries of the full membership sets. Destination activation reopens the staging store, which rebuilds dictionaries again.

#### Catalogue and fencing dependencies

MySQL remains placement authority. Current locator writes acquire a named lock per write batch. Current locator lookups query MySQL for shard state and bucket mapping on each call. That control-plane traffic is independent of the dictionary defect, and it is also incompatible with a 2,400 memberships/s data path if left as per-membership catalogue queries. Batching already exists in `UpsertConfirmBatchAsync`. The replacement must keep MySQL off the per-membership path without trusting stale ownership indefinitely.

#### Reader-facing dependencies

Reader and Transit do not yet issue group-less `OVER <message-id>`. D8 is not started. The current locator APIs that D8 would consume are `IOverviewMessageIdLookup` and OVDL lookup. Those APIs can remain. Their implementation cannot remain dictionary-backed.

---

## 3. Why the current locator is unsuitable

### 3.1 Architectural assumption that fails

Stage 1 selected an append log plus a derived in-memory index because that matched existing partition recovery. The assumption was that the derived index could live in process memory. Stage 8 measured about 12.8 MB at 20,003 memberships and correctly refused to claim a physical record ceiling. Linear growth of a complete in-memory map is still incompatible with the later billion-record requirement.

The defect is architectural:

- Startup loads every locator entry into RAM.
- Normal lookup and duplicate detection require that complete map.
- Recovery reconstructs that complete map.
- Rebuild and movement copy that complete map.
- RAM grows linearly with membership count.

No amount of dictionary tuning, interned Message-ID arrays, or one-million-record benchmarks changes that relationship.

### 3.2 Conflicting assumptions

| Current assumption | Why it conflicts |
|---|---|
| Derived in-memory Message-ID map is the serving index | Index size is proportional to membership count |
| Open recovery may scan every OVLL frame and retain every record | Startup of a billion-record shard cannot complete inside host RAM |
| `AlreadyPresent` is a dictionary probe | Duplicate detection must work when the dataset exceeds RAM |
| `SnapshotMemberships()` is an acceptable export primitive | Movement of a large shard would allocate the whole shard |
| Rebuild may accumulate every mapped membership in a dictionary | Rebuild of a large shard would allocate the whole shard |
| `ListMemberships()` may materialise a whole partition | Rebuild source scan is also unbounded |
| One process-wide store gate serialises lookup with writes | Future Reader queries would stall behind durable ingest |
| Stage 8 20k-membership timings demonstrate the store | Those timings measure a memory-resident map |

The OVLL log, CRC framing, `ulong` article numbers, exact identity checks, named-lock fencing, OVDL statuses, and fail-closed unavailable semantics remain valid. The serving-index architecture does not.

### 3.3 What this assessment refuses to do

This assessment does not resume the stopped performance investigation, does not propose a more compact `Dictionary`, and does not treat a one-million-record run as evidence that the current design scales.

---

## 4. Non-negotiable replacement requirements

The replacement must satisfy all of the following.

1. The authoritative locator index is persistent and disk-backed. RAM is a bounded cache and working area.
2. Record count must not determine required RAM.
3. 1 billion, 5 billion, and 10 billion memberships are design requirements. Further growth must not require a new architecture.
4. Identity remains `(canonical newsgroup octets, exact Message-ID octets)`. Hashes select candidates only.
5. Article numbers remain the full `ulong` domain, including values above `long.MaxValue`.
6. Every operation has an explicit memory budget. No operation may load a whole shard into memory.
7. Membership `Durable` / `AlreadyPresent` still means durable partition membership, durable locator presence, and final fencing checks.
8. Unavailable storage, catalogue, or verification is never reported as `NotFound`.
9. MySQL remains control-plane authority. It must not sit on the per-membership data path.
10. Single authoritative writer/owner remains in force.
11. No replication, consensus, Raft, or etcd is introduced.
12. No external database is introduced as the locator index.

---

## 5. Workload and hardware context

### 5.1 Ingest workload

Initial target stated for this assessment:

- One 14 Gbit/s feed.
- 750 KiB average article size.
- Approximately 2,400 durable membership publications per second.
- Multiple concurrent feeds.
- Cross-posted articles.
- Concurrent Reader queries after later D8 work.

Calculated check: 14 Gbit/s is 1.75 GB/s. 1.75e9 / 768,000 ≈ **2,279 articles/s**. At 1.05–1.20 memberships per article that is about 2,400–2,700 memberships/s. The 2,400/s figure is therefore a realistic single-feed membership rate, not a locator-index microbenchmark.

Locator records are small. At 110 bytes and 2,400 records/s the locator ingest bandwidth is about **264 KB/s**. The locator problem is random index maintenance, durable flush rate, and bounded lookup, not bulk bandwidth.

### 5.2 Intended hardware

Repository Storage documentation currently names the Hetzner SX135 (8 × 22 TB) as the initial Storage target and the SX295 as a larger later platform. This assessment uses the 14-drive configuration named in the request.

Published SX295 constants, used only as a capacity model:

| Resource | Published value |
|---|---|
| CPU | AMD EPYC 7502P, 32 cores |
| RAM | 256 GB DDR4 ECC |
| SATA | 14 × 22 TB |
| NVMe | 2 × 7.68 TB |
| Default NIC | 1 Gbit/s, optional 10 Gbit/s add-on |

Stage 8 measurements were taken on a different machine (32 GB RAM, one NVMe workspace disk). Those numbers describe the development host.

StorageService currently treats article disks as independent JBOD paths. This locator design places random index I/O on NVMe and leaves SATA for bulk article storage. Locator capacity is planned separately from article capacity.

A 14 Gbit/s article feed cannot terminate on the SX295 default 1 Gbit/s NIC. Reader/Transit ingest networking and OverviewDB locator networking are distinct. Locator RPC volume at 2,400 memberships/s remains small even on 1 Gbit/s. Remote locator hops still need a private network with enough packet rate and connection reuse. Stage 8 already showed that connection-per-call RPC exhausts ephemeral ports on the development host.

### 5.3 Article-disk capacity versus locator scale

14 × 22 TB is 308 TB decimal, or 308 TiB if the disks are counted as 22 TiB. Using the repository Storage planning convention of 308 TiB and 750 KiB articles:

- Raw article slots ≈ 441 × 10^6
- After filesystem overhead, reserved space, and operational headroom, usable article capacity is lower
- At 1.2 memberships per article, one filled SX295 holds on the order of 4–5 × 10^8 memberships

The 1B / 5B / 10B locator targets therefore describe fleet and retention scale, Decision 2 logical-group scale, and future growth. They are not a claim that one SX295 holds 10 billion 750 KiB articles. A locator index for 10 billion memberships is still only a few terabytes and can live on NVMe even when article bodies cannot.

---

## 6. Alternatives comparison

Hashes remain routing and candidate filters in every alternative. Exact octet identity is verified after every candidate hit.

### 6.1 Disk-backed B+tree

A paged unique B+tree stores memberships on disk. Internal nodes stay small. Leaves hold exact keys and locator payloads. A bounded page cache retains hot pages.

| Property | Assessment for this workload |
|---|---|
| Random point lookup | 3–4 NVMe page reads for a cold billion-scale tree; less with a warm cache. Suitable for Message-ID lookup. |
| Insert throughput | Random leaf updates. Acceptable on NVMe when durability is provided by a sequential WAL and group commit. |
| Duplicate detection | Unique key lookup with exact comparison. Natural `AlreadyPresent` / conflict path. |
| Write amplification | Leaf dirtying plus later checkpoint. Lower than LSM full-level compaction for an insert-once key set. |
| Recovery | Checkpoint plus bounded WAL replay. No full key scan. |
| Compaction | Page reuse and occasional leaf merge. No full-dataset rewrite required for correctness. |
| Rebuild | Bulk-load leaves in key order from a streamed inventory. Bounded memory. |
| Concurrent readers | Page-cache readers can proceed while the single writer updates a different page, with copy-on-write or per-page latches. |
| Concurrent writers | Not required. One writer per shard. |
| Crash consistency | WAL first, then page apply, then checkpoint. Interrupted apply is replayed. |
| Memory | Page cache, WAL buffer, and write batch. Independent of record count. |
| Storage efficiency | Exact keys stored once in leaves. Internal nodes are a few percent. |
| Operational complexity | Requires a purpose-built pager, checksums, and checkpointing. No external engine. |

### 6.2 LSM-tree

A memtable absorbs writes. Immutable runs are flushed and later compacted.

| Property | Assessment for this workload |
|---|---|
| Random point lookup | Memtable, then one or more runs. Bloom filters help misses. Compaction debt increases read amplification. |
| Insert throughput | Sequential flushes. Strong for write-heavy ingest. |
| Duplicate detection | Requires a read-before-write across memtable and runs, or deferred uniqueness at compaction. `AlreadyPresent` must still be exact and immediate for ACK. |
| Write amplification | Compaction rewrites live keys. At 10 billion memberships that maintenance I/O is large even if ingest itself is sequential. |
| Recovery | WAL replay of the current memtable. Fast if checkpoints exist. |
| Compaction | Needs spare disk, CPU, and I/O. Can interfere with ingest and lookup if unbounded. |
| Rebuild | Can bulk-create runs. Still needs spare space. |
| Concurrent readers | Snapshot of memtable plus run list. Feasible. |
| Concurrent writers | One writer can own the memtable. |
| Crash consistency | WAL plus flushed run manifests. Well understood, but more moving files than a single B+tree. |
| Memory | Memtable and block cache bounded. |
| Storage efficiency | Good sequential packing. Temporary space during compaction is the cost. |
| Operational complexity | Compaction scheduling, run manifests, and read-amp diagnostics. Higher than a unique B+tree for this insert-once catalogue. |

LSM is a credible disk-backed design. It is a weaker fit here because locator memberships are insert-once, lookups are exact point queries, and `AlreadyPresent` must be decided before ACK. A unique B+tree answers that question with one key search. LSM pays compaction write amplification to obtain sequential writes that a WAL already provides.

### 6.3 Immutable sorted index plus append-only delta

A checkpointed sorted file serves historical keys. Recent inserts live in a WAL and a small delta structure. Compaction merges the delta into a new sorted file.

| Property | Assessment for this workload |
|---|---|
| Random point lookup | Binary search of immutable files plus delta probe. Good when deltas stay small. |
| Insert throughput | Sequential WAL. Strong. |
| Duplicate detection | Must search every live delta and immutable generation. |
| Write amplification | Merge rewrites the immutable generation. |
| Recovery | Open last sorted generation and replay WAL. |
| Compaction | Full merge. Temporary space about 2× live data. |
| Rebuild | External sort of streamed records, then write one generation. |
| Concurrent readers | Immutable files are easy to share. |
| Concurrent writers | Delta needs a single writer. |
| Crash consistency | WAL plus atomic generation publish. |
| Memory | Bounded if merge is external. |
| Storage efficiency | Excellent after merge. Poor during large unmerged deltas. |
| Operational complexity | Generation management and merge windows. Lookup cost grows if merges lag ingest. |

This is close to a one-level LSM. It works if merges keep up. At continuous multi-feed ingest, delayed merges make lookup depend on an ever-growing delta. That is an operational hazard the unique B+tree does not have.

### 6.4 Purpose-built append-only log plus bounded lookup structures

This is the current family: keep OVLL as authority and add a lookup aid.

Possible aids:

- Sparse fingerprint table in RAM: 16 bytes × 10^10 = 160 GB. Exceeds SX295 RAM.
- On-disk hash table of variable-length Message-IDs: overflow chains, resize, and crash windows are harder than B+tree pages.
- Persistent page cache in front of a full scan: a scan of a 1 TB log is not a lookup.

An append-only log remains the right durability journal. It is not a serving index. Adding a bounded RAM filter in front of a complete in-memory map does not solve the requirement.

### 6.5 External database

MySQL, SQLite, or another engine could store locator rows. Stage 1 already rejected MySQL as the per-article locator store because MySQL is placement authority. SQLite would add a second OverviewDB storage engine whose pager, locking, and Native AOT behaviour would still need to be owned. The locator’s failure model, fencing, and rebuild lifecycle must remain under OverviewDB control. No measured justification exists for handing that core index to an external database.

### 6.6 Selection

**Selected architecture: purpose-built per-shard WAL plus a unique disk-backed B+tree, with a bounded page cache.**

Reasons specific to this workload:

- Memberships are inserted once. The index is not an update-heavy LSM workload.
- ACK needs immediate exact uniqueness, including `AlreadyPresent`.
- Group-less lookup needs every membership of one Message-ID. A key ordered by fingerprint, Message-ID, and group makes those memberships a contiguous leaf range.
- Sequential WAL group commit preserves the existing durable-flush contract.
- Startup opens a checkpointed tree and replays a bounded WAL.
- Memory is the configured cache, not the key count.
- The engine can live inside OverviewDB and reuse `IDurableStorage`, CRC-32C, `writer.ovlk`, and named-lock fencing.

The WAL is the crash-recovery authority between checkpoints. The B+tree is the serving index. Partition logs remain membership authority. The locator remains derived and rebuildable.

---

## 7. Recommended replacement architecture

### 7.1 Control plane retained

Unchanged accepted contracts:

- 65,536 virtual buckets from the low 16 bits of `Fingerprint.Compute`.
- Catalogue mapping from bucket to physical shard.
- Initial seed of 256 physical shards, with later operator addition of shards permitted as growth, not as a new architecture.
- One writable owner per shard.
- `overviewdb:l:{shardId}` named lock and shard-directory `writer.ovlk`.
- OVDL between partition owners and shard owners.
- Membership ACK waits for partition durability, locator durability, and fencing.
- Rebuild and movement remain fenced, fail closed, and single-owner.
- Locator entries store `PartitionId`. Lookup resolves current partition owner from MySQL.

### 7.2 Data plane replaced

Each shard becomes:

1. **WAL (`wal/*.ovlw`)** — sequential durable journal of membership inserts. ACK waits for the covering WAL flush.
2. **Unique B+tree (`index/`)** — disk-backed serving index. Exact identity is the key. `PartitionId` and `ulong` article number are the payload.
3. **Checkpoint sidecar (`checkpoint.ovlc`)** — durable WAL watermark and tree root.
4. **Bounded memtable / write batch** — uncheckpointed inserts visible to lookup.
5. **Bounded page cache** — hot tree pages.
6. **Optional derived bloom filter** — negative-lookup accelerator. Never identity. Reconstructable.

The current OVLL log and in-memory dictionaries are not retained as the serving path.

### 7.3 Shard counts at target scale

| Memberships | Per shard at 256 shards | Per shard at 1,024 shards |
|---|---:|---:|
| 1 × 10^9 | 3.91 × 10^6 | 9.77 × 10^5 |
| 5 × 10^9 | 1.95 × 10^7 | 4.88 × 10^6 |
| 10 × 10^9 | 3.91 × 10^7 | 9.77 × 10^6 |

256 shards remain sufficient for B+tree depth. More shards reduce movement copy size and per-shard rebuild output. They do not remove the need to scan partition inventory during rebuild, because shard membership is a hash of Message-ID.

A host that owns all 256 shards must still keep RAM independent of those counts. The design does that by paging the trees.

---

## 8. Physical storage specification

All integers are little-endian. Checksums are CRC-32C. There is no requirement to read current OVLL files after a clean replacement.

### 8.1 Directory structure

```text
{LocatorDirectory}/locator/{shardId:x16}/
  writer.ovlk
  checkpoint.ovlc
  checkpoint.ovlc.tmp
  wal/
    {walId:x16}.ovlw
  index/
    tree.ovlb
  tmp/
    rebuild or movement staging files, never authoritative
```

`LocatorDirectory` should be an NVMe path, distinct from SATA article storage. The current `OverviewDb:DataDirectory` may continue to hold partition logs. Locator index files must be configurable onto NVMe.

Staging for rebuild and movement uses sibling directories:

```text
{LocatorDirectory}/locator-rebuild/{shardId:x16}/
{LocatorDirectory}/locator-move/{shardId:x16}/
```

### 8.2 Key encoding

Index key, ordered unsigned-bytewise:

| Offset | Field | Size |
|---|---|---|
| 0 | Fingerprint `u64` | 8 |
| 8 | Message-ID length `u16` | 2 |
| 10 | Exact Message-ID octets | 5–250 |
| 10+M | Newsgroup length `u16` | 2 |
| 12+M | Canonical newsgroup octets | 1–256 |

Maximum key length: 8+2+250+2+256 = **518 bytes**.
Average planning key, 40-octet Message-ID and 24-octet group: **76 bytes**.

The fingerprint clusters candidates and preserves current bucket hashing. Exact Message-ID and group octets follow, so two Message-IDs that share a fingerprint remain distinct keys. Group-less lookup of one Message-ID is a range scan of keys with the same fingerprint and exact Message-ID octets.

Payload stored with the key:

| Field | Size |
|---|---|
| `PartitionId` `u64` | 8 |
| Article number `u64` | 8 |

Payload total: **16 bytes**. Article numbers above `long.MaxValue` and `ulong.MaxValue` are ordinary `u64` values.

Group dictionary encoding is rejected as a required design. Unique groups are few, but dictionary IDs would add a second durable structure that must be updated before ACK. Storing canonical group octets in the key preserves exact identity without a dictionary commit dependency. Prefix compression of Message-IDs is also rejected as a required design: Message-IDs are high-entropy, and compression would complicate exact comparison. Page-local prefix compression may be added later only if measurement shows a storage benefit and exact comparison remains byte-for-byte.

### 8.3 WAL record

WAL file header, 64 bytes, magic `OVLW`:

| Offset | Field | Size |
|---|---|---|
| 0 | Magic `OVLW` | 4 |
| 4 | Version `u16` = 2 | 2 |
| 6 | Reserved | 2 |
| 8 | Shard identity `u64` | 8 |
| 16 | WAL identity `u64` | 8 |
| 24 | First WAL sequence `u64` | 8 |
| 32 | Created Unix seconds `u64` | 8 |
| 40 | Header CRC-32C | 4 |
| 44 | Reserved | 20 |

WAL frame:

| Field | Size |
|---|---|
| Payload length `u32` | 4 |
| CRC-32C | 4 |
| Version `u16` | 2 |
| Kind `u8` = 1 membership insert | 1 |
| WAL sequence `u64` | 8 |
| Fingerprint `u64` | 8 |
| Message-ID length + octets | 2+M |
| Newsgroup length + octets | 2+G |
| `PartitionId` `u64` | 8 |
| Article number `u64` | 8 |

Average planning frame: 4+4+2+1+8+8+2+40+2+24+8+8 = **111 bytes**.
Maximum frame: **521 bytes**.

WAL files roll at 256 MiB, matching the current segment default. Rollover creates the next header, flushes it, and flushes the directory.

### 8.4 B+tree pages

Page size: **8,192 bytes**.

Common page header, 64 bytes:

| Offset | Field | Size |
|---|---|---|
| 0 | Magic `OVLB` | 4 |
| 4 | Version `u16` | 2 |
| 6 | Page kind: 1 internal, 2 leaf | 1 |
| 7 | Reserved | 1 |
| 8 | Shard identity | 8 |
| 16 | Page identity | 8 |
| 24 | Generation / LSN | 8 |
| 32 | Key count `u16` | 2 |
| 34 | Free-start `u16` | 2 |
| 36 | Free-end `u16` | 2 |
| 38 | Flags | 2 |
| 40 | Right sibling page identity (leaf) or reserved | 8 |
| 48 | Page CRC-32C | 4 |
| 52 | Reserved | 12 |

Leaf layout: header, then a slot array growing forward, then key/payload cells growing backward. Fill factor target **0.75**. Average leaf occupancy planning value: 6,144 bytes. Average cell 76+16+2 slot = 94 bytes. Average **65 memberships per leaf**.

Internal node cell: separator key prefix sufficient for routing, plus child page identity `u64`. Planning fan-out **200**. Tree depth:

| Memberships per shard | Leaf pages | Depth including root |
|---|---:|---:|
| 3.91 × 10^6 | ~60,000 | 3 |
| 1.95 × 10^7 | ~300,000 | 3–4 |
| 3.91 × 10^7 | ~600,000 | 4 |

A cold lookup reads one page per level. Four 8 KiB reads is 32 KiB.

Free-space management: a free-list of unused page identities in a dedicated metadata page. Deleted pages are not required for current insert-once memberships. Rebuild and movement write a new tree and replace it atomically at publication.

### 8.5 Checkpoint

`checkpoint.ovlc`, 128 bytes:

| Offset | Field | Size |
|---|---|---|
| 0 | Magic `OVLC` | 4 |
| 4 | Version `u16` | 2 |
| 6 | Reserved | 2 |
| 8 | Shard identity | 8 |
| 16 | Generation observed at last checkpoint | 8 |
| 24 | Last WAL sequence applied to the tree | 8 |
| 32 | Root page identity | 8 |
| 40 | Leaf-page count | 8 |
| 48 | Membership count | 8 |
| 56 | Tree file length | 8 |
| 64 | Checkpoint Unix milliseconds | 8 |
| 72 | CRC-32C of bytes 0–71 | 4 |
| 76 | Reserved | 52 |

Checkpoint publication uses the existing `DurableFileStore.WriteAtomic` pattern: write temp, flush file, replace, flush directory.

### 8.6 Authoritative versus reconstructable

| Structure | Class |
|---|---|
| WAL frames with sequence greater than the checkpoint watermark | Authoritative uncheckpointed locator durability |
| Checkpointed B+tree whose watermark matches the checkpoint | Authoritative locator serving index |
| `checkpoint.ovlc` | Authoritative locator metadata |
| Memtable of WAL records newer than the checkpoint | Reconstructable from WAL |
| Page cache | Reconstructable |
| Bloom filter | Reconstructable derived accelerator |
| Partition logs and catalogues | Membership authority; locator rebuild source |
| MySQL locator tables | Placement authority |

If the tree is missing or corrupt and the WAL is incomplete, the shard is unavailable until rebuild from partition logs. The shard is never treated as empty.

### 8.7 Atomic update boundaries

1. WAL append of one group-commit batch.
2. `FlushFile` of the WAL. **This is the locator durability boundary for ACK**, together with later fence confirmation.
3. Apply the same batch to the memtable and dirty B+tree pages.
4. Periodic checkpoint: flush dirty tree pages, write `checkpoint.ovlc` with the applied WAL sequence, then recycle WAL files whose sequences are fully checkpointed.

A crash after step 2 and before step 4 is recovered by replaying WAL from the checkpoint watermark. A crash during checkpoint leaves the previous checkpoint authoritative. Lookup after recovery always sees WAL replay completed before the shard is advertised readable.

ACK does **not** wait for B+tree checkpoint. ACK **does** wait for WAL durability. After recovery, the tree plus replayed WAL is the same logical set that was acknowledged.

---

## 9. Memory budgets

Budgets are explicit configuration ceilings. They do not grow with membership count.

Proposed SX295 locator budget, leaving the rest of 256 GB for the OS, partition stores, and any co-resident StorageService:

| Area | Ceiling |
|---|---|
| B+tree page cache, process-wide | 64 GiB |
| Per-shard WAL write buffer | 4 MiB |
| Per-shard memtable of uncheckpointed keys | 16 MiB |
| Group-commit batch | 8 MiB or 4,096 records |
| Lookup scratch per concurrent query | 64 KiB |
| Concurrent locator queries | 1,024 |
| Rebuild/move scan buffer | 32 MiB |
| Rebuild/move external-sort run | 256 MiB |
| Optional bloom, if enabled, per open shard | sized from shard membership estimate, capped at 64 MiB |
| Ownership context per open shard | 16 KiB, including the 65,536-bit bucket bitmap |

If a host opens 64 shards, WAL buffers and memtables add about 1.25 GiB. The page cache remains 64 GiB whether the dataset is 1 million or 10 billion memberships. Cache misses become NVMe reads.

When the memtable ceiling is reached, the writer checkpoints or applies and flushes tree pages before admitting more inserts. Ingest waits. It does not grow the memtable without bound.

No operation allocates an array of all shard memberships.

---

## 10. Write path

### 10.1 Ownership context

On shard open the owner:

1. Acquires `writer.ovlk`.
2. Acquires `overviewdb:l:{shardId}` on a dedicated MySQL connection and holds that fence while the shard is writable.
3. Reads owner, generation, writable state, and the complete bucket map for this shard.
4. Builds a local `LocatorOwnershipContext` containing generation, state, and a 65,536-bit bitmap of buckets mapped to this shard.

Each membership write then:

1. Recomputes the bucket from exact Message-ID octets.
2. Tests the local bitmap.
3. Confirms the held fence connection is still alive.
4. Proceeds with WAL append.

MySQL is not queried per membership. The context is invalidated immediately when:

- the fence connection is lost
- `ConfirmHeld` fails
- a background catalogue poll, proposed interval 1 second, observes owner, generation, state, or bucket-map change
- local quiesce, rebuild, or movement begins
- the catalogue becomes unreadable

Unreadable catalogue fails closed. The previous context is not used after invalidation. A 1-second poll bounds stale ownership. Fence loss bounds it further, because ownership change requires the named lock.

Lookups use the same context for local shard serving. If the context is invalid, lookup returns unavailable. After D8, Reader group-less lookup may cache catalogue placement for a similarly bounded interval and must fail closed on invalidation. Partition verification still resolves the live partition owner.

### 10.2 Insert, duplicate, and conflict

For each admitted membership:

1. Search memtable, then B+tree, for the exact key.
2. If the key exists with the same `PartitionId` and article number, complete as `AlreadyPresent` without a second logical insert.
3. If the key exists with a different assignment, fail closed.
4. If absent, append a WAL frame to the current group-commit batch.

Hash collisions only place records near each other. Comparison uses exact octets.

### 10.3 Group commit and durability

Concurrent upserts on one shard join one WAL batch, as the current store already groups flushes. The batch:

1. Appends frames sequentially.
2. Calls `FlushFile(flushToDisk: true)` once.
3. Applies frames to the memtable and tree.
4. Completes waiters only after the later fence confirmation.

Proposed linger: 1–5 ms, measured later. ACK still waits for the covering flush.

At 2,400 memberships/s and a 5 ms linger, a single host sees about 12 memberships per millisecond of wall time, spread across owned shards. Per-shard batches remain small. NVMe sequential WAL write of a few kilobytes plus one flush is well inside datacenter NVMe capability. That statement is a hardware-derived estimate, not a measurement of this code.

### 10.4 Write ordering relative to membership ACK

Preserve the accepted order:

1. Durable partition membership and article-number assignment.
2. Partition-fence confirmation.
3. Durable locator WAL flush.
4. Locator-fence confirmation.
5. Final partition-fence confirmation.
6. Membership `Durable` / `AlreadyPresent`.
7. Publisher journal `Committed`.

The replacement changes locator storage. It does not weaken this sequence.

### 10.5 Backpressure

- Per-shard admission queue bounded by record count and bytes.
- Process-wide locator pending-bytes bound.
- When the bound is reached, partition owners wait. Membership ACK is not issued early.
- Reader lookup uses a separate read queue and the page cache. Lookup does not wait on the WAL flush lock except for a brief page latch.

### 10.6 Per-shard concurrency

One writer thread or writer gate per shard. Many shards write in parallel. The current `MaxConcurrentLocalShardWrites = 16` bound may remain as a fence/MySQL protection; after ownership contexts exist, the remaining bound is disk and CPU.

---

## 11. Read path

### 11.1 Lookup key

Exact Message-ID octets. Routing:

1. `Fingerprint.Compute`
2. `bucketId = fingerprint & 0xFFFF`
3. Catalogue or ownership-context mapping to shard
4. On the shard, B+tree range of `(fingerprint, exact Message-ID, any group)`

### 11.2 Exact verification

Every candidate key is compared with the requested Message-ID octets. A fingerprint match with different octets is ignored. Cross-posts return every exact membership, ordered by canonical group, `PartitionId`, and article number.

### 11.3 Disk and cache

Cold path: root to leaf, 3–4 page reads, then sibling leaves if a Message-ID range spans pages. Warm path: cache hits. Negative lookup may consult an optional bloom; a bloom miss is `NotFound` only after the shard is known available. A bloom hit still performs the exact tree search.

### 11.4 Outcomes

| Condition | Result |
|---|---|
| Shard available, tree searchable, no exact key | Locator miss; group-less lookup may return `NotFound` only after catalogue revalidation |
| Required page CRC failure | Unavailable / indeterminate. Never `NotFound` |
| Shard rebuilding, moving, or unopened | Unavailable |
| Catalogue unreadable | CatalogueUnavailable |
| Partition verification failure | Indeterminate or the existing classified failure |
| Partial membership verification | Never a complete `Found` |

### 11.5 Concurrent readers and ingest

Readers pin cached pages or copy a page image. The writer mutates a private dirty page and publishes it. Lookups continue during WAL flush. Future D8 overview serving uses the locator only to discover memberships; overview field reads remain a partition concern. This locator design does not require overview payloads to enter the locator index.

### 11.6 Corruption

A CRC-invalid page fails the lookup closed and marks the shard unavailable. Background scrub may later confirm the fault. Repair is rebuild from partitions, or restore from backup once backup exists.

---

## 12. Recovery and startup

Three operations remain distinct.

### 12.1 Open a checkpointed shard

1. Acquire locks and ownership context.
2. Read and CRC-check `checkpoint.ovlc`.
3. Open `index/tree.ovlb` and validate the root page.
4. Replay WAL records with sequence greater than the checkpoint watermark, using bounded buffers.
5. Truncate only a torn uncheckpointed WAL tail.
6. Advertise the shard readable.

This path does not scan the B+tree and does not load memberships into a dictionary. Time depends on uncheckpointed WAL length, not on shard size. A proposed checkpoint interval of 1 second or 64 MiB of WAL keeps replay bounded.

### 12.2 Replay uncheckpointed work

WAL replay is sequential and memory-bounded. Each record is applied to the tree. Duplicate identical records collapse. Conflicts fail closed.

### 12.3 Rebuild a missing or corrupt index

If the checkpoint or tree is unusable, the shard stays unavailable. Rebuild is an operator or recovery action, not normal startup. Healthy shards open independently. Process `Running` may occur with some shards unavailable, matching current host behaviour that marks failed shards unavailable rather than inventing emptiness.

### 12.4 Interrupted maintenance

Rebuild and movement staging directories are never authoritative. Startup inspects catalogue rebuild/movement rows. Incomplete staging is discarded or resumed according to the existing fail-closed movement and rebuild state machines. After ownership switch, recovery may only complete destination activation.

### 12.5 Background validation

A scrubber walks tree pages at a configured I/O rate, checks CRCs, and compares sampled keys with WAL/checkpoint watermarks. Scrub failure marks the shard unavailable. Scrub never reports absence.

---

## 13. Rebuild and shard movement

Stage 6 and Stage 7 contracts remain: quiesce, drain, catch-up, catalogue switch, destination activation, no automatic rollback after switch, no dual writers.

The storage operations change.

### 13.1 Rebuild

1. Mark the shard unavailable.
2. Stream every inventoried partition membership. Do not call a method that returns the full partition array.
3. Hash each Message-ID. If the bucket maps to this shard, write the membership to an external sort or directly into a bulk-load B+tree builder with a 256 MiB run budget.
4. Detect identical duplicates and conflicts during the merge.
5. Write the new tree and an empty WAL, fsync, then publish by directory replace under the rebuild fence.
6. Repeat inventory and watermark checks as Stage 6 already requires.
7. Open the new store through the checkpoint path.

Temporary disk: about 1.0–1.2× the rebuilt shard size, plus sort runs.

### 13.2 Movement

Copy the source tree and WAL files, or stream leaf pages in key order, to destination staging. Destination opens the copied checkpointed tree. Catch-up applies source WAL records after the copy watermark. Verification walks both trees in key order with a bounded window, comparing exact keys and payloads. It does not snapshot either shard into RAM.

After the catalogue switch, destination activation opens the copied store. Source files remain until completion, then become non-authoritative.

### 13.3 Scale calculations

Planning membership size on disk: **128 bytes** including tree fill-factor overhead. See §14.

| Scope | 1B | 5B | 10B |
|---|---:|---:|---:|
| Whole locator index | 128 GB | 640 GB | 1.28 TB |
| One of 256 shards | 0.50 GB | 2.50 GB | 5.00 GB |
| Movement transfer of one shard | 0.50 GB | 2.50 GB | 5.00 GB |
| Temporary space for one-shard rebuild or move | ~1.2 GB | ~6 GB | ~12 GB |

Hardware-derived transfer time for one 5 GB shard:

- 1 Gbit/s ≈ 125 MB/s → about 40 s plus destination fsync
- 10 Gbit/s ≈ 1.25 GB/s → about 4 s plus destination fsync

Rebuild of one shard must still read partition inventory for the whole fleet. If partition logs total 2 TB of membership-bearing records, a 1 GB/s sequential scan is about 2,000 s. That duration is a calculated estimate. Concurrent ingest continues on other shards. The rebuilding shard remains unavailable, as R4 requires.

Lookups for Message-IDs mapped to an unavailable shard fail closed.

---

## 14. Capacity model

### 14.1 Bytes per membership

| Component | Average planning bytes |
|---|---:|
| B+tree leaf cell (key 76 + payload 16 + slot 2) | 94 |
| Leaf fill-factor overhead at 0.75 | 31 |
| Internal-node share | 3 |
| WAL bytes retained between checkpoints | amortised near 0 after recycle; peak bounded |
| **Planning on-disk total** | **128** |

Worst-case key uses 250-octet Message-ID and 256-octet group: cell ≈ 8+2+250+2+256+16+2 = 536 bytes, about 715 bytes with fill factor. Capacity planning uses the average. Worst-case admission still stores the full octets.

Current OVLL average frame is 95 bytes, but that format has no serving index. The replacement stores the serving index as the durable locator representation after checkpoint, so 128 bytes is the right capacity unit.

### 14.2 Disk at target scale

| Item | 1B | 5B | 10B |
|---|---:|---:|---:|
| Live index at 128 B | 128 GB | 640 GB | 1.28 TB |
| Rebuild/move scratch, one shard | 1.2 GB | 6 GB | 12 GB |
| Full-locator rebuild scratch | 154 GB | 768 GB | 1.54 TB |
| 20% operational free space on live index | 26 GB | 128 GB | 256 GB |
| **NVMe planning total for live index + free space** | **154 GB** | **768 GB** | **1.54 TB** |

SX295 NVMe is 2 × 7.68 TB. Either volume can hold a 10-billion-membership locator index. SATA article disks are not required for locator capacity.

If NVMe is mirrored for operator durability, usable NVMe is 7.68 TB, still sufficient. Mirroring is an operational backup choice. It is not a second writable locator owner.

### 14.3 SATA placement

SATA remains article storage. Partition logs may remain on the OverviewDB data volume. Locator rebuild reads those logs sequentially. Locator point lookup and WAL flush stay on NVMe so article-disk IOPS are not consumed by Message-ID searches.

14 × 22 TB SATA after JBOD filesystem overhead and 15–20% headroom is article capacity. Locator files must not be planned into that pool except as an emergency sequential rebuild source or backup target.

### 14.4 RAM

| Item | 1B | 5B | 10B |
|---|---:|---:|---:|
| Required locator RAM | 64 GiB cache + ~2 GiB working | same | same |
| Current dictionary design | ~640 GB | ~3.2 TB | ~6.4 TB |
| SX295 installed RAM | 256 GB | 256 GB | 256 GB |

The replacement fits the intended host class. The current design does not.

Partition stores that currently keep every open-partition membership in RAM remain a separate capacity limit for D8/D9. This locator replacement does not by itself make 70-billion-record logical groups fit in partition process memory. It does stop the locator from adding another full copy of every membership to RAM.

---

## 15. Performance model

All figures in this section are calculated or hardware-derived unless marked as existing Stage 8 measurements. None of the replacement figures have been measured.

### 15.1 Existing measurements, for disposition only

Stage 8 on CHRIS-PC, 20,003 memberships, in-memory index:

- Local insert ≈ 457/s, limited by durable flush
- Local lookup millions/s from RAM
- Durable membership ACK ≈ 7.6/s on the full path

Those numbers describe the current architecture on that host. They do not predict billion-record behaviour.

### 15.2 Sequential WAL writes

2,400 × 111 B ≈ 266 KB/s. Even eight feeds remain under 3 MB/s. **Storage-bandwidth bound: no. Flush-rate bound: yes.** Datacenter NVMe can sustain far more than a few hundred flushes per second. Group commit keeps flush rate near the linger frequency, not the membership rate.

### 15.3 Random index maintenance

Each insert dirties one leaf, occasionally a parent. 2,400 dirty 8 KiB pages/s is 19 MB/s of random write plus checkpoint writeback. NVMe random IOPS of 100,000+ make this **storage-IOPS feasible**. Actual latency **requires implementation measurement**.

### 15.4 Point lookups

Cold lookup: 4 × 8 KiB NVMe reads. At 100 µs per random read, about 400 µs plus CPU compare. Warm lookup: memory. Future Reader load of tens of thousands of Message-ID lookups per second is **cache-hit and NVMe-IOPS bound**, not RAM-capacity bound.

Estimated cache coverage: 64 GiB / 8 KiB = 8 million pages. That holds a large fraction of internal nodes plus a working set of leaves. Internal nodes for 10 billion memberships are a few gigabytes and should remain resident. Leaf hit rate depends on Message-ID locality and **requires measurement**.

### 15.5 CPU, memory, network

| Operation | Likely bound |
|---|---|
| WAL append and CRC | CPU, then flush |
| B+tree search | Cache or NVMe latency |
| Exact octet compare | CPU, negligible |
| OVDL RPC | Network and connection reuse |
| Catalogue poll | MySQL, off the per-membership path |
| Rebuild scan | Sequential read of partition logs |
| Movement copy | Disk read + network + disk write |
| Compaction/checkpoint | NVMe writeback |

### 15.6 Recovery, rebuild, movement

- Normal restart: checkpoint open + WAL replay. Target: seconds to a few minutes per host, independent of historical membership count, provided checkpoints are recent. **Requires measurement.**
- Rebuild: dominated by partition inventory scan.
- Movement: dominated by shard byte copy. One 5 GB shard is minutes or less on 1–10 Gbit/s, not hours, unless verification re-reads slowly.

### 15.7 Concurrent Reader workload

Lookups use the page cache and read latches. Ingest uses the WAL writer. They share NVMe. A reserved IOPS budget for lookup prevents checkpoint writeback from starving reads. Exact reservation values **require measurement**.

---

## 16. Existing implementation disposition

| Component | Disposition | Reason |
|---|---|---|
| `LocatorShardStore` | Replace | In-memory dictionaries, full-log recovery, snapshot export |
| `_byMessageId` / `_byIdentity` | Remove | Unbounded RAM |
| OVLL log and `LocatorRecordCodec` v1 | Replace | Format lacks a disk index; WAL v2 is a new family |
| `state.ovls` | Replace | Checkpoint sidecar carries tree root and WAL watermark |
| `LocatorSegmentRecovery` | Replace | Full-frame materialisation |
| `LocatorLogCodec` / OVLL headers | Replace | New WAL and tree magics |
| `LocatorHash` / fingerprint / 65,536 buckets | Reusable without change | Routing contract remains valid |
| `LocatorMembershipReference` | Reusable with modification | Keep identity fields; stop using it as a heap-resident index value for every membership |
| `LocatorLimits` | Reusable with modification | Keep identity bounds; add page and WAL constants |
| `LocatorFencedShard` | Reusable with modification | Keep fencing and status mapping; point it at the new store; hold ownership context |
| `LocatorShardHost` | Reusable with modification | Independent per-shard open; checkpoint recovery |
| OVDL protocol and RPC | Reusable with modification | Keep operations and statuses; add persistent connections; replace full-snapshot export with paged tree/WAL export |
| Catalogue and fencing | Reusable with modification | Keep MySQL authority; add ownership-context lifetime and invalidation |
| `IOverviewLocatorPublisher` | Reusable with modification | Keep batch publish; use ownership context |
| `IOverviewMessageIdLookup` | Reusable with modification | Keep fail-closed statuses; shard lookup becomes disk-backed |
| `OverviewLocatorRebuild` | Replace internals | Stream inventory; bounded reconstruction |
| `OverviewLocatorMovement` | Replace internals | Stream copy and key-order verify |
| `LocatorMoveVerifier` | Replace | Must not build full dictionaries |
| `IDurableStorage` / `DurableFileStore` / `ExclusiveWriterLock` | Reusable without change | Durability and local exclusion remain valid |
| Membership ACK sequence | Reusable without change | Durability contract preserved |
| Publisher journal | Reusable without change | Independent of locator file format |
| Existing locator tests | Retain as behavioural specifications where the observable contract remains | Do not preserve dictionary internals |
| `index.ovli` unused snapshot idea | Remove | Replaced by the authoritative B+tree |
| Stage 8 `--bench-d6` small sizes | Retain as regression only | Not scalability evidence |
| Partition `ListMemberships()` as rebuild source | Replace for rebuild | Unbounded partition snapshot |

---

## 17. Replacement implementation plan

Implementation starts only after this design is reviewed. VectorNNTP does not require locator-format backward compatibility. A clean fresh start is acceptable.

### 17.1 Sequence

1. Specify WAL v2, B+tree pages, and checkpoint codecs with golden vectors.
2. Implement a single-shard pager, page cache, WAL, checkpoint, insert, exact lookup, recovery, and crash-window tests.
3. Replace `LocatorShardStore` behind the fenced facade.
4. Add ownership-context acquisition, invalidation, and catalogue-poll fail-closed tests.
5. Convert OVDL lookup and upsert to the new store. Keep wire statuses.
6. Convert rebuild to streamed inventory and bulk load.
7. Convert movement to file/page copy and key-order verification.
8. Replace `SnapshotMemberships()` and full `ListMemberships()` rebuild use.
9. Add scale tests that prove RAM stays under the configured ceiling as record count grows. Use datasets larger than the configured cache. Do not treat one million in-memory records as success.
10. Measure ingest, lookup, recovery, rebuild, and movement on NVMe hardware.
11. Fresh-start procedure: stop OverviewDB, remove old `locator/` OVLL trees, initialise empty checkpointed shards, rebuild from partitions if membership already exists, then open serving.

### 17.2 Interfaces to preserve

- Membership identity and `ulong` article numbers
- Bucket hash and catalogue map
- Named-lock fencing and `writer.ovlk`
- OVDL operation set and fail-closed statuses
- Membership ACK durability sequence
- Rebuild and movement catalogue state machines
- Group-less lookup result classes, including “unavailable is not absence”

### 17.3 Tests required

- Exact identity, collision, `AlreadyPresent`, conflict
- `ulong` values above `long.MaxValue` and `ulong.MaxValue`
- WAL torn tail versus CRC-invalid complete frame
- Crash after WAL flush and before checkpoint
- Crash during checkpoint replace
- Lookup during ingest
- Cache smaller than dataset
- Unavailable page is not `NotFound`
- Ownership-context invalidation on generation, bucket, fence, and catalogue loss
- Rebuild and movement without full-shard snapshots
- Independent shard open while another shard rebuilds
- Reader/Transit publication still waits for locator durability

### 17.4 Fresh-start migration

No in-place OVLL conversion is required. If production memberships already exist, rebuild each shard from partition inventory into the new format while the shard is unavailable. If the deployment is still pre-ingest, create empty checkpointed shards.

### 17.5 Acceptance criteria for the later implementation

The replacement implementation is acceptable only when:

1. A shard larger than RAM opens, serves exact lookups, and ingests without loading the index into a dictionary or equivalent.
2. Process RAM remains under the configured budget as membership count grows.
3. `Durable` / `AlreadyPresent` still follows WAL flush and fence confirmation.
4. Normal restart uses checkpoint plus bounded WAL replay.
5. Rebuild and movement complete with bounded memory.
6. Unavailable shards and corrupt pages fail closed.
7. Measured ingest can sustain the 2,400 memberships/s target on intended hardware without per-membership MySQL queries.

---

## 18. Answers to the phase acceptance questions

1. **Can it support at least 10 billion memberships without requiring the full index in RAM?**  
   Yes. The B+tree is disk-backed. RAM is a configured page cache. 10 billion memberships are about 1.28 TB on NVMe and 64 GiB of locator cache.

2. **Is memory usage explicitly bounded?**  
   Yes. §9 lists ceilings for cache, WAL buffers, memtables, rebuild, and concurrent readers.

3. **Can it perform efficient exact Message-ID lookups against data larger than RAM?**  
   Yes. Lookup is a 3–4 page B+tree search plus exact octet comparison. Cross-posts are a contiguous key range.

4. **Can it sustain approximately 2,400 durable publications/s without per-membership MySQL catalogue queries?**  
   The design places ownership in a fenced local context and group-commits WAL flushes. Calculated locator bandwidth is a few hundred KB/s. The 2,400/s claim remains **unmeasured** until the replacement is implemented and benchmarked. The architecture does not require per-membership catalogue queries.

5. **Can it serve concurrent Reader queries without starving ingestion?**  
   Yes by design: separate read latches, page cache, and a lookup IOPS reservation. Fairness **requires measurement**.

6. **Can it recover from a normal restart without rebuilding the entire index?**  
   Yes. Checkpointed trees open directly. Only uncheckpointed WAL is replayed.

7. **Can it rebuild and move shards at realistic scale without loading them into memory?**  
   Yes. Rebuild streams partitions into a bounded bulk loader. Movement copies files or leaf pages and verifies in key order.

8. **Does it preserve exact identity, durability, ownership fencing and fail-closed semantics?**  
   Yes. Keys store exact octets. ACK still waits for WAL durability and fences. Unavailable verification is never absence.

9. **Does it have a credible physical capacity and performance model for the intended hardware?**  
   Yes as a calculated and hardware-derived model: SX295 256 GB RAM, 2 × 7.68 TB NVMe, 14 × 22 TB SATA. Replacement throughput and latency remain to be measured after implementation.

This design is ready for review. It is not an implementation authorisation.

---

## 19. Files and behaviour

This assessment created only this document. Production code, tests, historical stage reports, and accepted D0–D5 decisions were not modified. No benchmark was run for this phase. The dirty working tree was left intact.

# OverviewDB — Complete requirements-first architecture and implementation audit

**Date:** 2026-12-25  
**Revision:** Scale requirements corrected to trillion-record overview storage. Capacity model rebuilt from the current OverviewDB formats.  
**Status:** Independent source-level audit and capacity model. This document does not authorise implementation. It does not start D8. It does not enable production ingest. Historical stage reports remain unchanged. Accepted D0–D6 product contracts remain in force unless a conflict is identified below as requiring an explicit decision.

**Overall verdict: UNACCEPTABLE.** The current OverviewDB architecture cannot store, index, recover, or serve trillions of overview records. It does not meet the 4,000 durable memberships/s floor, the 8,000/s growth target, or the bounded-memory requirement. Fundamental redesign is required before production implementation continues.

Evidence classes:

- **Verified in source:** observed in the current working tree.
- **Previously measured:** recorded by an earlier executed run on a named machine. This revision did not rerun those measurements.
- **Newly measured:** none. This revision did not run a benchmark.
- **Calculated:** arithmetic from stated layouts, field-length assumptions, or hardware constants.
- **Inferred:** a conclusion drawn from source and measurements, not itself a measurement.
- **Proposed:** a replacement design awaiting review.
- **Unverified:** a claim that this audit could not establish.

The unaccepted locator reassessment [`OVERVIEWDB-D6-LOCATOR-ARCHITECTURE-REASSESSMENT.md`](OVERVIEWDB-D6-LOCATOR-ARCHITECTURE-REASSESSMENT.md) is design input only. This audit does not treat it as architecture. The earlier 1B/5B/10B capacity sketch in this document is superseded by the OverviewDB-only model below. Historical findings that remain accurate are retained.

---

## 0. Scope, terminology, and frozen requirements

### 0.1 What OverviewDB stores

OverviewDB is an NNTP overview database. It stores overview records and the membership, identity, article-number, locator, journal, log, checkpoint, and recovery structures required to publish, locate, recover, and query those records.

The durable partition log payload, **Verified in source** (`LogPayload` / `LogCodec`), stores:

| Field | Stored form |
|---|---|
| Source kind | Live or Historical |
| Date mode | Canonical or Raw |
| `log_seq` | `ulong` |
| `group_id` | `uint` |
| Canonical UTC | signed Unix seconds |
| `:bytes` | `uint` |
| `:lines` | `uint` |
| Subject | exact overview octets |
| From | exact overview octets |
| Message-ID | exact identity octets, 5–250 bytes including brackets |
| References | exact overview octets |
| Raw Date | historical octets only; empty for live canonical Date |

A serving query reconstructs the tab-separated overview line Subject, From, Date, Message-ID, References, `:bytes`, `:lines`. Live records regenerate the 31-byte canonical Date from the stored timestamp. Historical records may preserve original Date octets. **Verified in source** (`ServingCodec.TryBuildOverview`, `OverviewPartition.ToHit`).

`OverviewArticleV1` also carries a 32-byte ArticleId derived from the canonical Message-ID. That field is a publisher-journal handoff field. It is not stored in the partition `OVLG` payload. **Verified in source.**

Compressed serving blocks (`OVBL`) and sparse serving indexes exist in codecs and are not published by the current establishment. Current serving reads overview payloads from the partition log. **Verified in source** and [`OVERVIEWDB-STORAGE-FORMAT.md`](OVERVIEWDB-STORAGE-FORMAT.md).

Article bodies are outside this model. This document does not estimate OverviewDB capacity from article-body size, does not calculate how many articles fit on SATA, and does not include article-body storage in per-record or per-index byte estimates.

### 0.2 Scale vocabulary

These four quantities are distinct:

| Quantity | Meaning |
|---|---|
| Logical newsgroup records | Overview memberships of one NNTP group, with one article-number space |
| Physical partition records | Overview memberships stored in one partition log and its indexes |
| Node records | Overview memberships, locator references, and indexes owned by one OverviewDB process/host |
| Fleet records | Overview memberships across every OverviewDB node |

A very large logical newsgroup may span many sealed partitions and a writable tail, and those partitions may have different owners. Distributing records across a fleet does not by itself solve indexing, `OVER`/`XOVER` range queries, Message-ID lookup, or recovery for that logical group.

### 0.3 Frozen requirements

| Requirement | Target |
|---|---|
| Total OverviewDB dataset | Trillions of overview records |
| Known existing scale | Approximately 70 billion records in `alt.binaries.boneless` |
| Live durable publication | Minimum 4,000 overview memberships/records per second |
| Growth target | 8,000 per second |
| Memory | Bounded independently of historical record count |
| Recovery | Bounded startup and recovery; no mandatory full historical scan |
| Rebuild and movement | Streaming, bounded-memory operations |
| Queries | Concurrent NNTP overview queries without starving ingestion |
| Control plane | MySQL must not be in ordinary publication or lookup hot paths |
| Identity | Exact existing Message-ID and newsgroup identity semantics |
| Counts and addressing | No 32-bit record, membership, sequence, or index-count ceilings |

The 70-billion-record group is evidence of scale already encountered. It is not the maximum size of a group, partition, node, or fleet. Decision 2 already requires one logical newsgroup to support approximately 70 billion records or more, without splitting that logical group into multiple NNTP groups. **Accepted contract.** The trillion-record requirement is a fleet and retention scale that can include many such groups.

Capacity-model milestones used below are 70 billion, 100 billion, 1 trillion, 2 trillion, and 5 trillion overview records. They are milestones, not maximum supported values.

---

## Gate 0 — Repository and requirements inventory

### Working tree

| Item | Value | Class |
|---|---|---|
| Branch | `overviewdb` | Verified in source |
| HEAD | `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c` | Verified in source |
| Working tree | Dirty. OverviewDB D0–D6 sources, Reader/Transit publication, schema, and related docs remain uncommitted. | Verified in source |
| This revision | Updated only this document. Production code and tests were not modified. Dirty files were not staged, reset, cleaned, or committed. | Verified in source |

### Service boundaries and dependencies

| Boundary | Implementation | Class |
|---|---|---|
| Host | `VectorNNTPD.OverviewDbService` worker, Common lifecycle | Verified in source |
| Solution | `VectorNNTPD.slnx` includes OverviewDbService and its tests | Verified in source |
| Project dependency | OverviewDbService references only `VectorNNTPD.Common` | Verified in source |
| Reader / Transit | Duplicated publisher journal, sink, and pool; membership completion uses RPC | Verified in source |
| Placement | MySQL primary catalogue, schema version 5 operator DDL | Verified in source |
| Production configuration | localhost endpoints, 5 ms commit linger, 256 MiB segments, grant size 100,000,000 | Verified in source |

Startup order: NntpDB, placement catalogue, optional RabbitMQ logging, partition store recovery, locator shard host, rebuild operator, locator listener, movement operator, membership listener. **Verified in source.**

RabbitMQ confirmation is not OverviewDB durability. Production membership completion uses the journal and membership RPC. **Verified in source.**

### Runtime storage formats

| Structure | Format | Authority | Current serving representation |
|---|---|---|---|
| Partition log | `OVLG` segments | Overview-record and membership authority | Payloads read from disk by `log_seq` |
| Partition catalogue | `catalogue.ovct` plus `catalogue.ovcj` | Article-number assignments | Rebuilt into RAM |
| Membership assignments | `memberships.ovma` plus `memberships.ovmj` | Producer identity of a membership | Hex-string RAM map |
| Identity snapshot | `identity.ovix` | Derived fingerprint index | Rebuilt into RAM; exact Message-ID verified from the log payload |
| Article-number snapshot | `articles.ovan` | Derived | Rebuilt into RAM |
| Locator log | `*.ovll` | Derived Message-ID references | Full in-memory dictionaries |
| Locator sidecar | `state.ovls` | Commit watermark | Open rebuilds dictionaries from the log |
| Publisher journal | `journal.ovdj` | Logical submit and membership state | In-memory pending maps |

### Existing instrumentation and tests

| Item | What exists | Class |
|---|---|---|
| `--bench-d6` | Stage 8 locator, OVDL, publication, lookup, rebuild, movement bench | Verified in source |
| `--bench-d6-profile` | Step timings on the production path | Verified in source |
| `--scale-d6` | Genuine persist/recover harness; refuses counts above `int.MaxValue` | Verified in source |
| `--soak-d6` | Process soak | Verified in source |
| OverviewDB tests | 82 test files | Verified in source |
| Allocation traces this audit | Not collected | Unverified |
| 4,000/s attempt this audit | Not run | Unverified |
| 70-billion to 5-trillion scale tiers | Not run | Unverified |

Stage 8 CONDITIONAL PASS is small-scale correctness and loopback measurement evidence. It is not evidence that the architecture meets trillion-record, 4,000/s, or bounded-memory requirements.

### Requirements matrix against the corrected scale

| Requirement | Current result | Class |
|---|---|---|
| ≥ 4,000 durable memberships/s sustained | Stage 8 measured **7.61/s** one-group durable ACK on CHRIS-PC | Previously measured |
| 8,000/s growth target | Four concurrent producers measured **15.6/s** | Previously measured |
| Trillions of overview records, RAM independent of record count | Locator and partition indexes are memory-resident; several counts are 32-bit | Verified in source |
| 70-billion-record logical group | Current `int` counts and in-memory indexes cannot represent it | Verified in source |
| MySQL off the per-membership hot path | Catalogue reads, named locks, sequence assignment, and grants occur on ordinary publication and lookup | Verified in source |
| No unbounded materialisation | `ListMemberships`, `SnapshotMemberships`, serving-index copies, catalogue snapshots, recovery lists | Verified in source |
| Restart without full historical scan | Partition open scans every log frame; locator open rebuilds dictionaries from every frame | Verified in source |
| Rebuild/movement bounded memory | Both accumulate full membership arrays or dictionaries | Verified in source |
| Ingest vs Reader fairness | D8 unimplemented; current query APIs share writer structures and can return unbounded ranges | Verified in source |
| Crash-safe ACK | Durability sequence exists and is tested at small scale | Verified in source; trillion-record crash behaviour unverified |
| Backup/restore before production ingest | Still unimplemented | Verified in docs |

---

## 1. Executive findings

1. **Throughput.** Ordinary durable publication currently completes at single-digit to low-double-digit memberships per second on the Stage 8 host. **Previously measured** 7.61/s versus **required** 4,000/s.

2. **Memory.** Locator dictionaries, partition `_records`, `IdentityTable`, hex `_memberships`, `LocalServingIndex` snapshots, and `DurableAppendLog._locators` all grow with historical overview-record count. **Verified in source.**

3. **32-bit ceilings.** `LocatorShardStore.MembershipCount`, `OverviewPartition.RecordCount`, and `DurableAppendLog.RecordCount` are `int`. Payload reads index `_locators` with `(int)logSeq`. Current `OVIX`, `OVAN`, `OVCT`, and `OVMA` snapshots encode entry counts as `u32`. A 70-billion-record group already exceeds those ceilings. **Verified in source.**

4. **MySQL.** Publisher sequence assignment, partition ownership validation, partition append fencing, locator resolution, locator fencing, grant persist, and group-less lookup all query MySQL on ordinary paths. **Verified in source.**

5. **Rebuild and movement.** Rebuild calls `ListMemberships()`. Movement calls `SnapshotMemberships()`. Both materialise the full set. **Verified in source.**

6. **Capacity.** At the planning overview-record size derived below, 70 billion records already require tens of terabytes of OverviewDB logs and indexes. One planning node cannot hold a trillion-record OverviewDB dataset. A trillion-record fleet is a multi-node placement problem **and** a per-logical-group query problem.

7. **Replacing only the locator is insufficient.** Partition indexes, 32-bit counts, publisher serialization, MySQL hot-path traffic, serving-snapshot copies, logical-group range queries, and unbounded enumeration remain.

8. **The B+tree proposal remains unaccepted.** Partition identity, article-number, and range-query indexes must be solved as well. A 64 GiB locator cache is not a complete memory model.

9. **Verdict: UNACCEPTABLE.**

---

## 2. Verified current architecture

```text
Reader/Transit session
  -> IncomingSpoolWriterService.EnqueueOverviewWorkAsync
  -> OverviewPublisherJournal.Append                 durable journal flush
  -> OverviewDbPublisherPool                         one worker
  -> OverviewMembershipPublication.PublishPendingAsync
       freeze: MySQL newsgroup + partition, window 64
       assign: MySQL GET_LOCK + producer-stream transaction
       publish: OVDM to partition owner
OverviewMembershipReceiver
  -> ValidateOwnership: live GetPartition
  -> OverviewPartition.IngestAsync
       admit, unbounded ingest channel, commit group
       MySQL GET_LOCK overviewdb:p:{id}
       OVLG append + FlushFile
       article-number assignment, MySQL grant persist
       membership/catalogue journals + serving snapshot copy
  -> OverviewLocatorPublisher
       live MySQL bucket, shard, server
       local LocatorFencedShard or OVDL
         MySQL GET_LOCK overviewdb:l:{id} per write batch
         dictionary duplicate check
         OVLL append + FlushFile + state.ovls
         dictionary update
         fence confirm and release
  -> MySQL partition fence reconfirm
  -> membership Durable
  -> journal Committed / LogicalCompleted
```

Partition logs remain overview-record authority. The locator is a derived Message-ID reference index. MySQL remains placement authority. Identity remains `(canonical newsgroup octets, exact Message-ID octets)`. Fingerprint and 65,536 buckets are routing only. Article numbers are `ulong`. Unavailable is not converted to absence. **Verified in source.**

A logical newsgroup is represented as a chain of physical partitions: sealed predecessors plus one writable tail. Article numbers are unique within the logical group, not merely within one partition. **Accepted contract** (Decision 2 / Decision 3). Current serving primitives query one open local partition. Cross-partition logical-group aggregation is not implemented. **Verified in source.**

---

## 3. End-to-end publication flow

| Step | Class / method | Allocations / copies | Sync | I/O | MySQL | Network | Persistence | Class |
|---|---|---|---|---|---|---|---|---|
| 1. Article reception | Reader/Transit spool writer | Article buffers | Session queues | Disk spool | No | NNTP | Spool, not OverviewDB ACK | Verified in source |
| 2–4. Canonicalise and expand | `OverviewArticleCanonicaliser`; journal `FreezeGroups` | New arrays per overview field and group | None until journal lock | No | No | No | None yet | Verified in source |
| 5. Journal admission | `OverviewPublisherJournal.Append` | Protobuf encode; membership freeze | Global `_gate` | Append + `Flush(flushToDisk: true)` | No | No | `journal.ovdj` | Verified in source |
| 6. Frozen assignment | `FreezeWindowAsync` / `ResolveTargetAsync` | Hex group keys; Message-ID copies | Publication window 64 | No | Newsgroup + partition reads | Later RPC | Journal membership resolved | Verified in source |
| 7–8. Placement and ownership | Remote sink; `ValidateOwnershipAsync` | Catalogue DTOs | None local | No | Live partition read | No | Catalogue read | Verified in source |
| 9–10. Partition append/durability | `IngestAsync` / `CommitGroupAsync` | Encoded batch; hex duplicate keys; `StoredRecord`; serving merge; one `Task` per expanded record | `_commitLock`; unbounded ingest channel | Prepare sidecar; OVLG write+flush; membership and catalogue journals | `GET_LOCK`; `GetPartition`; grant persist | No | Log + sidecars | Verified in source |
| 11–12. Locator placement/ownership | `OverviewLocatorPublisher`; `LocatorFencedShard` | Batch arrays; copied Message-IDs | Per-shard write queue | No until store | Bucket, shard, server, `GET_LOCK` | OVDL if remote | Catalogue + fence | Verified in source |
| 13–14. Locator duplicate/append | `LocatorShardStore.UpsertAsync` | Dictionary keys; frame bytes | Store `_gate` held across flush | OVLL write + flush + `state.ovls` | Fence confirm after | No | OVLL | Verified in source |
| 15. Final fencing | `ReconfirmPartitionFenceAsync` | None significant | Fence connection | No | `GET_LOCK` + `IS_USED_LOCK` | No | Fence | Verified in source |
| 16. Journal completion | membership committed; `MarkLogicalCompleted` | Journal records | Journal lock | Journal flush | No | No | Journal | Verified in source |
| 17. Retry | reconciliation by lookup | Decode + RPC | Publisher worker | Journal | Catalogue + RPC | OVDM | Journal | Verified in source |
| 18–19. Group-less lookup | `OverviewMessageIdLookup` | Copies; RPC frames | Shard lookup MySQL checks | Locator dictionary; partition payload read | Bucket, shard, server, then per-reference partition reads | OVDL + OVDM | None | Verified in source |
| 20. Rebuild | `OverviewLocatorRebuild` | Full `ListMemberships`; identity dictionary | Rebuild fence | Partition logs; staging store | Inventory + fence | Export RPC | Staging then publish | Verified in source |
| 21. Movement | `OverviewLocatorMovement` | `SnapshotMemberships` arrays | Movement fence | Staging store | Movement row + fence | Export/apply RPC | Staging then switch | Verified in source |
| 22. Startup | `RecoverExistingPartitionsAsync`; `LocatorShardHost.StartAsync` | Full in-memory indexes; recovery payload lists | Store gate serialises first opens | Full log scans | Registration; owned-shard list | Listeners after recovery | Recovery | Verified in source |
| 23. Maintenance | Drain evaluation; checkpoint every 8,192 records | Full snapshots | Commit lock | Sidecar rewrite | Drain/grant reads | No | Sidecars | Verified in source |

Error paths fail closed. Retry of an identical membership is `AlreadyPresent` after locator confirmation. **Verified in source.**

---

## 4. Component and method inventory

### Publisher

| Component | Role | Scale issue |
|---|---|---|
| `OverviewPublisherJournal` | Durable logical submit and membership state | One lock; flush on admission; pending maps retained; `GetPending` uses `OrderBy` |
| `OverviewMembershipPublication` | Freeze, assign, publish, complete | Window 64; MySQL placement; hex group keys |
| `OverviewDbPublisherPool` | Drains journal | One ordered worker; 250 ms delay when the head remains incomplete |
| `OverviewDbRemoteMembershipSink` | Placement + OVDM | Live MySQL on every resolve, assign, and lookup |
| `OverviewPersistentRpc` | Bounded connection pool | One in-flight request per connection; 32 connections per endpoint |

### Partition

| Component | Role | Scale issue |
|---|---|---|
| `DurableAppendLog` | OVLG append and recovery | `_locators` grows with frames; `RecordCount` is `int`; recovery loads payloads |
| `SegmentRecovery.Recover` | Segment scan | Materialises every payload of the segment |
| `OverviewPartition._records` | All overview memberships | Unbounded list; `StoredRecord` retains Message-ID bytes |
| `IdentityTable` | Fingerprint → records | Unbounded dictionary |
| `_memberships` | Hex-string assignment map | Unbounded |
| `LocalServingIndex` | Article-number arrays + identity array | Unbounded; `Append` copies snapshot dictionaries and merges arrays |
| `ListMemberships` | Rebuild export | Materialises every membership |
| `QueryRange(..., int.MaxValue)` | Unbounded range default | Can return an entire local group range |
| Sidecar snapshots | `u32` entry counts | Cannot encode 70 billion records |

### Locator

| Component | Role | Scale issue |
|---|---|---|
| `LocatorShardStore` | OVLL + dictionaries | Full in-memory index; `MembershipCount` is `int` |
| `LocatorFencedShard` | Fencing facade | Per-batch MySQL fence |
| Rebuild / movement / verifier | Inventory and copy | Full dictionaries and snapshots |

---

## 5. Allocation and GC analysis

This audit did **not** collect new allocation traces. Stage 8 locator-store measurements remain **Previously measured** on CHRIS-PC at 20,000 memberships: insert 6,006 B; AlreadyPresent 176 B; lookup one 208 B; lookup cross-post 480 B. Those figures describe the local locator store, not the complete durable publication path.

Source-level allocation inventory remains **Verified in source**: canonicaliser field copies, journal protobuf encode, hex group keys, RPC framing arrays, partition hex duplicate keys, retained `StoredRecord` Message-IDs, hex `MembershipKey` strings, O(N) serving-snapshot copies, full checkpoint snapshots, locator lookup clones, and rebuild/movement arrays.

**Inferred:** at 4,000 records/s these copies would create substantial Gen0 pressure even after storage replacement. A measured allocation budget is still required after redesign. No production allocation budget currently exists.

---

## 6. MySQL query inventory

| Operation | Caller | Frequency | Purpose | Hot path? |
|---|---|---|---|---|
| `GetNewsgroupByName` | Publisher sink; partition grant | Per distinct unresolved group; per grant miss | Tail placement / grant | Yes |
| `GetPartition` | Publisher, receiver, commit, drain, lookup | Per batch, request, commit, or reference | Owner, generation, state | Yes |
| `AssignProducerSequence(Range)` | Publisher | Per partition per window | Frozen producer sequences | Yes |
| `GET_LOCK overviewdb:p:{id}` | Partition commit; post-locator reconfirm | Per commit group; again after locator write | Single writer | Yes |
| `IS_USED_LOCK` | Fence confirm | With each fence | Fence proof | Yes |
| `EnsureGrant` / persist next article number | Partition numbering | When grant window advances | Article numbers | Yes, amortised |
| Locator bucket/shard/server reads | Locator publisher/lookup | Per batch or lookup | Routing and owner | Yes |
| `GET_LOCK overviewdb:l:{id}` | Locator write/rebuild/move | Per locator write batch | Single shard writer | Yes |

Ordinary publication and lookup therefore issue MySQL operations on the data path. **Verified in source.** The proposed held-fence ownership context remains **Proposed** and still requires explicit acceptance. Polling alone is not fencing.

---

## 7. Lock and concurrency analysis

Journal admission, one publisher worker, partition commit lock, locator shard gate held across flush, unbounded ingest and log channels, 32-connection RPC pools, and sequential listener frames remain **Verified in source**. Wait time and contention were not measured in this revision.

A future large `XOVER` that walks `QueryRange` and reads every overview payload can occupy disk and allocate a large hit array. Ingest and query fairness does not exist as an explicit resource model.

Stage 8 median durable ACK was 128 ms. **Previously measured.** One publisher worker cannot reach 4,000/s at that latency. **Inferred.**

---

## 8. Disk I/O and durability analysis

Per successful new overview membership, current durable operations still include journal flush, partition prepare sidecar, OVLG flush, membership and catalogue journals, locator log flush, locator sidecar replace, and later journal completion flushes. Every 8,192 partition records, current code rewrites full membership, catalogue, identity, and article-index snapshots. **Verified in source.**

The current path is flush-frequency and MySQL bound at the previously measured scale, not overview-log bandwidth bound. **Inferred** from previous measurements and record sizes calculated below.

Crash boundaries implemented and tested at small scale remain: torn-tail truncation, CRC fail-closed, sidecar watermark fail-closed, and ACK after partition durability, locator durability, and fence confirmation. Trillion-record crash safety is **Unverified**.

---

## 9. Partition storage assessment

**Verified in source:**

- Durable authority is the OVLG log plus catalogue and assignment journals.
- Open recovery reads every frame and builds `_records`, `IdentityTable`, `_memberships`, and serving snapshots in RAM.
- `identity.ovix` stores fingerprint, `group_id`, and article number. Exact Message-ID verification reads the log payload.
- `articles.ovan` stores `group_id`, article number, and `log_seq`.
- Serving lookup after publication uses in-memory snapshots, then reads payloads from disk.
- `LocalServingIndex.Append` copies historical snapshot structures.
- `RecordCount` is `int`. `DurableAppendLog` indexes frames with `(int)logSeq`.
- `OVIX` / `OVAN` / `OVCT` / `OVMA` entry counts are `u32`.

Partition serving indexes are memory-resident. A 70-billion-record logical group cannot be represented by the current in-memory partition corpus or by `u32` snapshot counts.

**Proposed partition architecture:** keep OVLG as overview-record authority; add disk-backed exact-identity and article-number indexes with `ulong` counts; recover by checkpoint plus bounded journal replay; enumerate by streaming cursors; bound range queries; represent a logical group as an ordered partition chain with a merge reader.

---

## 10. Locator assessment

Current locator: durable OVLL log, in-memory dictionaries, full-log recovery. **Verified in source.** Unsuitable for bounded memory at billions or trillions of references.

The previous B+tree proposal remains unaccepted. Challenges that still apply: WAL uniqueness before ACK, crash-consistent checkpoint, overflow pages for keys up to 256 + 250 octets, concurrent readers, bounded cache, streaming rebuild/movement, and fence-backed ownership rather than a one-second poll.

A disk-backed unique locator index is required. A B+tree is only a candidate. Partition indexes and the complete query path must be designed with it.

---

## 11. RPC assessment

Current clients use `OverviewPersistentRpc`. Version-1 frames have no request correlation identifier. Default bound is 32 connections per endpoint. Listeners handle frames sequentially on each connection. No TLS. Loopback sources are always accepted; a non-loopback membership endpoint requires an allow-list. **Verified in source.**

4,000 records/s with batch size 64 is about 63 batch RPCs/s plus locator RPCs. That rate does not need thousands of connections. Pool throughput at 4,000/s is **Unverified**.

---

## 12. Reader concurrency and query requirements

D8 is not implemented and is not started by this task. Storage and query requirements only:

| Query | Required behaviour |
|---|---|
| `OVER` / `XOVER` range | Windowed article-number walk; never materialise a logical group or partition |
| `OVER <message-id>` | Locator lookup, then partition verification; unavailable is not absence |
| `NEXT` / `LAST` | Article-number index successor/predecessor on the logical group |
| Cross-partition logical group | Merge ordered partition ranges by article number |
| Large windows | Caller- or server-bounded hit count; continue tokens or repeated windows |
| Concurrent clients | Query I/O budget separate from ingest flush |
| Cold lookup | Disk index pages; bounded cache miss path |
| Warm lookup | Page-cache hit; still exact identity verification |

No query may materialise an entire logical group or partition into RAM. Current `QueryRange` default `int.MaxValue` violates that requirement. **Verified in source.**

**Proposed fairness:** separate ingest and query I/O queues; maximum hits per window; reserved ingest flush budget; reserved query read budget; fail closed rather than returning a partial range as complete.

---

## 13. OverviewDB-only storage capacity model

### 13.1 Current format sizes

These sizes are **Verified in source** unless marked as a planning assumption.

**OVLG overview frame**

- Frame prefix: 8 bytes (`u32` length + `u32` CRC-32C).
- Payload fixed part: 42 bytes.
- Payload variable part: Subject + From + Message-ID + References + DateRaw.
- Frame size = `50 + Subject + From + Message-ID + References + DateRaw`.
- Minimum accepted payload 47 bytes when Message-ID is 5 bytes and other overview fields are empty and DateRaw is empty.
- Maximum payload 1,048,576 bytes.
- Subject, From, and References have no independent length ceiling other than the payload maximum and the prohibition on TAB, CR, LF, and NUL.
- Message-ID: 5–250 bytes.
- Historical DateRaw: 1–998 bytes.
- Segment header: 64 bytes. Configured maximum segment size: 256 MiB.

**Planning live overview record.** Average field lengths in production are **Unverified**. Capacity arithmetic uses this stated planning record, not a measurement:

| Field | Planning length |
|---|---:|
| Subject | 64 B |
| From | 48 B |
| Message-ID | 40 B |
| References | 0 B |
| DateRaw | 0 B (live) |
| Frame | 50 + 64 + 48 + 40 = **202 B** |

A threaded planning variant with 80-byte References is 282 B/frame. Capacity tables below use 202 B unless noted.

**Current derived and membership sidecars**

| Structure | Bytes per overview record | Class |
|---|---|---|
| `catalogue.ovct` assignment | 20 (`group_id`, `log_seq`, article number) | Verified format |
| Catalogue journal assignment | 20 plus 8-byte frame overhead amortised per batch | Verified format |
| `memberships.ovma` assignment | 22 + Message-ID length = **62 B** at 40-byte Message-ID | Verified format |
| Membership journal assignment | 22 + Message-ID length, plus frame overhead | Verified format |
| `identity.ovix` | 20-byte entries; 204 entries per 4096-byte page; full-page cost **20.078 B**/record | Verified format |
| `articles.ovan` | 20 B/entry plus 14-byte file header amortised | Verified format |

Identity pages are fully packed: 16-byte page header + 204 × 20 = 4096. Last-page slack is negligible at these scales.

**Current locator frame**

- Payload size = `23 + Message-ID length + newsgroup length`.
- Frame size = `31 + Message-ID length + newsgroup length`.
- Planning: Message-ID 40, newsgroup `alt.binaries.boneless` = 21 octets → **92 B**/frame.
- Maximum payload 529 bytes; maximum frame 537 bytes.
- `state.ovls` is 26 bytes per shard, not per record.

**Publisher journal**, per logical article rather than per membership:

- Record header 44 bytes + CRC 4 bytes.
- Logical submit payload contains frozen group names plus the `OverviewArticleV1` protobuf of overview fields.
- Each membership then writes resolved/attempted/committed state records.
- Journal size is bounded by retention/compaction policy. Current code retains completed history until a later operational policy exists. Retention policy is **Unverified**.

### 13.2 Current durable footprint at the planning record

Per overview membership, current durable OverviewDB bytes, excluding RAM:

| Component | Bytes |
|---|---:|
| OVLG frame | 202 |
| Catalogue assignment | 20 |
| Membership assignment | 62 |
| Identity snapshot | 20.078 |
| Article-number snapshot | 20 |
| Locator frame | 92 |
| **Total** | **416.078** |

**Calculated.** Checkpoint journals add temporary amplification until truncated. Current checkpoint rewrites full snapshots, so peak space during checkpoint is approximately one extra copy of memberships, catalogue, identity, and article index for that partition.

### 13.3 Replacement durable footprint

Replacement formats are **Proposed**. Arithmetic uses explicit proposed cells rather than a guessed 128-byte index entry.

Proposed partition exact-identity leaf cell:

- `u16` key length
- key = `group_id` (4) + exact Message-ID
- value = `log_seq` (8) + article number (8)
- planning key 44 B; cell 2 + 44 + 16 = **62 B**
- 8 KiB pages at 0.75 fill: usable 6,144 B; cells/leaf = 6,144 / 62 ≈ 99.10
- disk bytes/record = 8,192 / 99.10 ≈ **82.7 B**
- internal pages add about 0.7% and are omitted from the first-order total

Proposed article-number index: packed 20-byte entries at 0.90 sequential occupancy ≈ **22.2 B**/record.

Proposed locator unique-index cell:

- key = canonical newsgroup + exact Message-ID
- value = partition id (8) + article number (8)
- planning key 21 + 40 = 61 B; cell 2 + 61 + 16 = **79 B**
- 8 KiB pages at 0.75 fill: cells/leaf ≈ 77.77
- disk bytes/record ≈ **105.3 B**

Steady-state replacement bytes per overview membership:

| Component | Bytes |
|---|---:|
| OVLG frame | 202 |
| Membership assignment | 62 |
| Catalogue assignment | 20 |
| Exact-identity index | 82.7 |
| Article-number index | 22.2 |
| Locator index | 105.3 |
| **Total** | **494.2** |

Locator and partition WALs are bounded by checkpoint interval, not by historical record count. Rebuild/compaction staging is sized per physical unit, not per fleet.

If overview field lengths are larger, log bytes scale linearly. Index bytes scale with key length. The planning record is an assumption.

### 13.4 Milestone capacity, OverviewDB data only

Replacement steady-state totals at 494.2 B/record, **Calculated**:

| Records | Overview logs at 202 B | All OverviewDB durable structures at 494.2 B | Current format at 416.078 B |
|---|---:|---:|---:|
| 70 billion | 14.14 TB | 34.59 TB | 29.13 TB |
| 100 billion | 20.20 TB | 49.42 TB | 41.61 TB |
| 1 trillion | 202.0 TB | 494.2 TB | 416.1 TB |
| 2 trillion | 404.0 TB | 988.4 TB | 832.2 TB |
| 5 trillion | 1,010 TB | 2,471 TB | 2,080 TB |

TB here means 10^12 bytes. These totals are fleet totals. They are not a claim that one node stores them.

Index-only replacement totals, **Calculated**:

| Records | Partition identity + article index (104.9 B) | Locator index (105.3 B) | Combined indexes |
|---|---:|---:|---:|
| 70 billion | 7.34 TB | 7.37 TB | 14.71 TB |
| 100 billion | 10.49 TB | 10.53 TB | 21.02 TB |
| 1 trillion | 104.9 TB | 105.3 TB | 210.2 TB |
| 2 trillion | 209.8 TB | 210.6 TB | 420.4 TB |
| 5 trillion | 524.5 TB | 526.5 TB | 1,051 TB |

### 13.5 Hardware placement

Planning hardware: 256 GB RAM, 2 × 7.68 TB NVMe, 14 × 22 TB SATA, high-core-count CPU, 10 Gbit/s where provisioned.

Raw capacities, using decimal TB:

| Media | Raw |
|---|---:|
| NVMe | 15.36 TB |
| SATA | 308 TB |

**Proposed operational reserve:** 20% of each volume after filesystem overhead, covering WAL, checkpoint, compaction, rebuild staging, and free space. Filesystem overhead itself is **Unverified**. Usable planning capacities: NVMe 12.29 TB, SATA 246.4 TB. If the two NVMe devices are mirrored, usable NVMe falls to 6.14 TB after the same reserve.

| Structure | Media | Why |
|---|---|---|
| Partition and locator page caches | RAM | Bounded working set |
| WAL / journals | NVMe | Sequential flush latency and recovery replay |
| Exact-identity index | NVMe | Random point lookup and uniqueness |
| Article-number index | NVMe | Range seek and NEXT/LAST |
| Locator index | NVMe | Random Message-ID lookup |
| OVLG overview logs | SATA acceptable | Append and sequential rebuild scans; query hits still need the log offset, so a node that serves many cold overview reads may keep hot partition logs on NVMe |
| Membership and catalogue journals | NVMe | Durability metadata |
| Checkpoints | Same media as the index they compact | Compaction I/O |
| Rebuild/movement staging | SATA or spare NVMe | Sequential copy; must fit beside live data |

When indexes exceed available NVMe capacity, the node must refuse additional ownership or the fleet must place those partitions/shards elsewhere. Putting random index I/O on SATA is not the default design. It would be a separately justified exception and is not assumed here.

### 13.6 Can one node own a very large logical group?

One planning node, after reserve:

- SATA can hold 70-billion-record overview logs (14.14 TB) and 100-billion-record logs (20.20 TB).
- Combined replacement indexes for 70 billion records are 14.71 TB, which exceeds the 12.29 TB usable unmirrored NVMe budget and far exceeds a mirrored 6.14 TB budget.
- Therefore one planning node cannot keep the indexes of a 70-billion-record corpus on NVMe, even though the overview logs themselves can fit on SATA.

A 70-billion-record logical group must be divided across independently managed physical partitions, and those partitions must be placed so that each node’s owned index set fits that node’s NVMe budget. The logical NNTP group remains one group. Query aggregation walks the partition chain.

A node may own many smaller partitions whose combined index bytes fit NVMe. A node must not be assigned ownership merely because SATA still has log space.

### 13.7 Fleet size sketch

Minimum nodes if every node is filled to the planning usable capacities and indexes live on NVMe, **Calculated**:

| Fleet records | Nodes limited by NVMe indexes at 210.2 B/record and 12.29 TB usable | Nodes limited by SATA logs+sidecars if logs stay on SATA |
|---|---:|---:|
| 70 billion | 2 | 1 |
| 100 billion | 2 | 1 |
| 1 trillion | 18 | 2 |
| 2 trillion | 35 | 3 |
| 5 trillion | 86 | 6 |

Index placement dominates node count. These are lower bounds. Spare capacity, mirrored NVMe, rebuild staging, and uneven group sizes increase the fleet.

---

## 14. Per-node memory budget

The replacement must not retain one permanent RAM object, dictionary entry, string key, or array entry per historical overview record. Memory remains bounded because every cache and buffer below has a configured maximum. Record-count growth changes disk size and cache miss rate, not the RAM ceiling.

**Proposed** per-node budget for 256 GB RAM:

| Component | Budget |
|---|---:|
| Operating system and host reserve | 32 GiB |
| Process runtime, GC, and fragmentation reserve | 16 GiB |
| Partition overview-log page cache | 24 GiB |
| Partition exact-identity index cache | 40 GiB |
| Partition article-number index cache | 24 GiB |
| Locator index cache | 40 GiB |
| WAL / journal buffers and memtables | 8 GiB |
| Live ingest encode and commit buffers | 4 GiB |
| Concurrent query result windows | 8 GiB |
| Rebuild and movement streaming buffers | 8 GiB |
| RPC and connection buffers | 2 GiB |
| Compaction and checkpoint buffers | 8 GiB |
| MySQL client and control-plane working set | 2 GiB |
| Unallocated safety margin | 40 GiB |
| **Total** | **256 GiB** |

A 64 GiB locator cache alone is not a complete memory model. The budget above accounts for partition indexes, locator indexes, caches, WAL, queries, ingest, rebuild, RPC, and maintenance together.

As record counts grow from billions to trillions:

- configured cache sizes stay constant;
- cold lookups become disk reads;
- query windows remain bounded;
- recovery replays a bounded WAL after the last checkpoint;
- rebuild and movement stream fixed-size buffers.

Current Stage 8 measured 12.8 MB managed heap for 20,003 locator memberships, about 640 B/entry. **Previously measured.** Linear growth of that structure cannot be the trillion-record design.

---

## 15. Throughput model

### Live publication

The complete durable path must sustain at least 4,000 overview memberships/records per second, with 8,000/s as the growth target. The measurement must include journal durability, partition record durability, identity and article-number index updates, locator durability, ownership/fencing checks, RPC, and final acknowledgement.

| Path | Current | Required | Class |
|---|---|---|---|
| Durable ACK, one group | 7.61/s | 4,000/s floor | Previously measured vs requirement |
| Two-group fan-out | 3.88/s | same floor, membership count not article count | Previously measured |
| Four concurrent producers | 15.6/s | multiple producers | Previously measured |
| Local locator insert | ~457/s | must exceed membership rate | Previously measured |
| Soak publication | 6.95/s over 180 s | sustained | Previously measured |

Isolated WAL throughput or local index insertion speed is not complete-path evidence. The current architecture is two orders of magnitude below the floor. **Inferred** from the previous measurements and the single-worker, MySQL, and flush path.

Calculated live overview-log bandwidth at 4,000 × 202 B is 808 KB/s. Bandwidth is not the current limiter.

### Historical bulk ingestion

Historical bulk ingestion is a separate workload. A bulk loader should not pay per-record live RPC and per-batch MySQL catalogue resolution. It must still preserve exact identity, uniqueness, durability, and recovery.

**Proposed** historical target: 20,000 durable overview records per second per node. Assumptions:

- planning node hardware above;
- sequential OVLG append of 202-byte frames = 4.04 MB/s, well below SATA sequential bandwidth;
- sorted bulk construction of identity, article-number, and locator indexes;
- ownership fence held for the load, not reacquired per record;
- uniqueness checked against the disk index or a bounded bulk memtable;
- durability remains ACK after durable log and index checkpoint rules for the bulk unit.

This target is **Proposed**, not measured. At 20,000 records/s, one node needs about 40.5 days to load 70 billion records. A fleet loads in parallel by partition and locator shard. Live 4,000/s remains the production ingest floor after the historical corpus exists.

Time-to-load and achieved bulk rate remain **Unverified** until a replacement exists and is measured.

---

## 16. Logical-group, fleet, recovery, rebuild, and movement requirements

### Logical group representation

A logical group is a catalogue-ordered chain of physical partitions. Each partition owns a contiguous article-number grant range. `OVER`/`XOVER` for a range:

1. Resolve the partitions whose article-number ranges overlap the request.
2. For each partition, seek the article-number index and read at most the remaining window.
3. Read overview payloads by `log_seq`.
4. Merge hits in article-number order.
5. Stop when the window is full.

`OVER <message-id>` uses the locator to find every membership, then verifies each partition. Cross-posts return multiple groups. A missing Message-ID is confirmed only when every required locator shard is available.

### Recovery

A trillion-record node restart must:

- open the last durable checkpoint for each owned partition and locator shard;
- replay a bounded WAL or journal after that checkpoint;
- reject or truncate only unacknowledged torn tails;
- fail closed on CRC, identity conflict, or checkpoint/log mismatch;
- report ready only after owned units recover.

Recovery time must be measured against WAL length and checkpoint age, not against historical record count. Current full-log recovery fails this requirement. **Verified in source.**

### Rebuild and movement

Rebuild reconstructs locator references from partition logs. Movement copies one shard. Both must stream fixed-size buffers, bulk-load the destination index, and verify in key order without building a full in-memory dictionary. Verification memory is bounded by the compare window. Interruption leaves the unit unavailable. Catalogue phases can remain; the copy implementation cannot.

When RAM is unchanged and the dataset is trillions of records, rebuild duration grows with the streamed byte count of the unit being rebuilt. Memory does not.

---

## 17. Architectural defects

Retained findings that still match the working tree:

1. Memory-resident locator dictionaries.
2. Memory-resident partition record, identity, assignment, and serving indexes.
3. Serving-index append copies historical snapshots.
4. Full-scan startup recovery.
5. Unbounded `ListMemberships` / `SnapshotMemberships`.
6. MySQL on ordinary publication and lookup.
7. Producer-sequence assignment as a MySQL transaction on the publish path.
8. Single publisher worker per Reader/Transit process.
9. Locator shard lock held across durable flush.
10. Hex-string identity keys and per-request hex logging.
11. Unbounded channels behind separately bounded admission.
12. `QueryRange` default `int.MaxValue`.
13. 32-bit membership, record, and log-locator counts; `(int)logSeq` indexing.
14. `u32` entry counts in current identity, article-number, catalogue, and membership snapshots.
15. RPC without request correlation.
16. Journal global lock and admission flushes.
17. Checkpoint every 8,192 records rewrites full sidecars.
18. Per-record append tasks inside a commit group.
19. Small-scale tests treated as completion evidence.
20. Locator-only replacement leaving partition indexes and logical-group queries unsolved.
21. Backup/restore still absent.

Corrected scale finding: the previous 1B/5B/10B model was inadequate. The known `alt.binaries.boneless` scale is approximately 70 billion records, and the design requirement is trillions of overview records.

---

## 18. Reusable components, redesign, and replacement

Reusable: exact identity, `ulong` article numbers, fingerprint and 65,536-bucket routing, MySQL placement schema as control plane, named locks, `IDurableStorage`, CRC-32C, torn-tail rules, ACK ordering, journal completion ordering, OVDL/OVDM status vocabularies, rebuild/movement catalogue state machines, allow-list listeners, Common lifecycle.

Redesign: publisher concurrency, ownership contexts, RPC correlation, partition recovery and query APIs, lookup catalogue traffic, ingest/query isolation, attribution instrumentation, checkpointing.

Replace: in-memory locator and partition indexes, full-corpus enumeration APIs, snapshot rebuild/movement copies, 32-bit counts, `u32` snapshot counts, and `--scale-d6` as a trillion-record strategy.

---

## 19. Recommended end-to-end architecture

**Proposed.** Not implemented.

1. Publisher journal with group commit; workers sharded by target partition; frozen assignments unchanged.
2. Fence-backed placement contexts; MySQL unreadability fails closed.
3. Partition owner holds `overviewdb:p:{id}`; data-path ingest does not re-resolve placement per record.
4. Partition store: OVLG overview-record authority; disk exact-identity index; disk article-number index; `ulong` counts; checkpoint plus bounded recovery; windowed range reads.
5. Locator owner holds `overviewdb:l:{id}`; disk unique index; exact keys; overflow pages; `AlreadyPresent` before ACK.
6. ACK sequence unchanged, with fences confirmed on held connections.
7. Logical-group queries merge partition windows by article number.
8. Rebuild and movement stream, bulk-load, and verify with bounded memory.
9. NVMe for journals and indexes; SATA for overview logs unless a node’s query workload requires otherwise.
10. Fleet placement by owned index bytes on NVMe and owned log bytes on SATA.
11. Fresh start or rebuild from partition logs is acceptable. Compatibility layers for unsuitable formats are not required.

A credible path to trillions of overview records exists only if indexes are disk-backed, counts are 64-bit, recovery is checkpoint-based, logical-group queries are merged windows, and the fleet is sized by NVMe index capacity. The current implementation has no such path. The proposed design has a credible path on paper. That path is **Proposed** and **Unverified** until implementation and measurement.

---

## 20. Implementation sequence

Do not start until this audit is reviewed.

1. Freeze the corrected requirements in this document.
2. Specify ownership-context and fence-lifetime decisions.
3. Specify 64-bit disk formats for partition identity, article-number, and locator indexes.
4. Implement disk-backed partition indexes and bounded recovery.
5. Implement disk-backed locator store.
6. Implement held-fence ownership contexts.
7. Implement publisher parallelism and journal group commit.
8. Implement persistent, bounded, preferably multiplexed RPC.
9. Implement logical-group windowed query primitives, still without D8 command handling until separately authorised.
10. Replace rebuild/movement enumeration.
11. Add attribution instrumentation.
12. Execute scale tiers on real persistence.
13. Keep production ingest disabled until backup/restore exists.

---

## 21. Component-by-component test matrix

| Component | Must prove |
|---|---|
| Canonicaliser | Exact Message-ID; group lowercasing; length bounds; invalid octets |
| Journal | Durable submit; frozen groups; retry immutability; failed membership does not complete the logical article; `ulong` sequences including values above `long.MaxValue` and `ulong.MaxValue` |
| Partition ingest | Duplicate; conflict; group commit; flush failure; `ulong` article numbers |
| Partition indexes | Exact Message-ID; fingerprint collision; range windows; `ulong` counts above `uint.MaxValue` and `int.MaxValue` |
| Partition recovery | Checkpoint open; bounded replay; corrupt page fail closed; RAM independent of count |
| Locator store | Exact identity; AlreadyPresent; conflict; disk lookup with cache smaller than dataset |
| Logical-group query | Range spanning sealed partition and tail; window bound; no full-group materialisation |
| Fencing | Stale owner rejected; fence loss fails closed; MySQL drop fails closed |
| Lookup | Cross-post; missing only when shard available; unavailable otherwise |
| Rebuild / movement | Streamed inventory; bounded memory; interrupt leaves unavailable |
| Query isolation | Large range does not stop ingest; ingest does not stop lookup |
| Bulk load | Same uniqueness and durability as live path; restart recovers the loaded corpus |

Tests must assert contracts. Existing small-scale tests remain useful. They do not replace the scale matrix.

---

## 22. Scale-test plan

Harness rules: write genuine overview records through production persistence; reopen; recover; query; record disk bytes and RSS. The dataset must exceed the configured memory cache.

| Tier | Role |
|---|---|
| 1e6 / 1e7 / 1e8 | First executable tiers if disk allows |
| 1e9 / 5e9 / 1e10 | Intermediate architecture tiers |
| 7e10 | Known-group milestone, approximately 70 billion |
| 1e11 | 100 billion |
| 1e12 / 2e12 / 5e12 | Trillion-record architecture milestones |

A tier passes only when records are persisted, reopened, recovered, indexed, and queried. If hardware prevents a tier, report that honestly. This revision executed none of these tiers.

Live 4,000/s and 8,000/s tests use the complete durable path. Historical bulk tests use the bulk loader and the same recovery/query checks. A 24-hour soak remains an eventual acceptance target and has not been run.

Retain every failed run.

---

## 23. Acceptance criteria

OverviewDB is acceptable only when all of the following are demonstrated:

1. Sustained ≥ 4,000 durable overview memberships/s on the complete path.
2. Measured headroom toward 8,000/s, or an explicit remaining-bottleneck statement.
3. RSS remains within the configured per-node budget as record count grows past cache size.
4. Ordinary publication and lookup do not issue per-membership MySQL catalogue queries.
5. MySQL outage fails closed without stale ownership.
6. Restart opens checkpoints and replays bounded journals.
7. Rebuild and movement run with bounded memory.
8. Crash at each persistence boundary preserves ACK meaning.
9. Exact identity, `ulong` article numbers, fencing, and fail-closed lookup hold.
10. Logical-group queries spanning partitions return windowed overview records.
11. Ingest and queries have explicit fairness.
12. Scale tiers that hardware can run have actually run, including a corpus larger than cache.
13. Backup/restore exists before production ingest.
14. No 32-bit record, membership, sequence, or index-count ceiling remains.
15. No operation silently materialises an entire shard, partition, logical group, or dataset.

---

## 24. Unresolved decisions and risks

| Item | Status |
|---|---|
| Held named-lock lifetime versus per-batch acquire | Requires decision |
| Fence-backed local ownership contexts | Requires decision |
| Locator index structure after overflow-page and uniqueness proofs | Requires design closure |
| Partition exact-identity and article-number index formats | Requires design |
| Overview-log media: SATA versus NVMe per node role | Requires operator design |
| NVMe mirroring versus independent index volumes | Requires operator design |
| Maximum owned index bytes per node | Requires capacity decision |
| Physical partition size for a 70-billion-record logical group | Requires design |
| RPC request correlation / version bump | Requires decision |
| Publisher parallelism versus per-partition producer-sequence order | Requires design |
| Historical bulk-load target of 20,000 records/s per node | Proposed; unmeasured |
| Planning overview field lengths | Unverified against a production corpus |
| Backup/restore | Still required before production ingest |
| D8 command implementation | Not authorised |
| Allocation/GC on the current complete path | Unverified |
| Target-server 4,000/s capability of a future implementation | Unverified |
| Trillion-record recovery time | Unverified |

---

## Final engineering judgement

1. **Can the current architecture sustain 4,000 durable memberships/s?** No. Previously measured 7.61/s.
2. **Can it scale to 8,000/s with headroom?** No.
3. **Can it store and serve trillions of overview records without RAM growing linearly?** No.
4. **Does any current subsystem require an unbounded in-memory index?** Yes.
5. **Is MySQL completely absent from ordinary publication and lookup?** No.
6. **Can a MySQL outage fail safely without stale ownership?** Yes for the current live-read design. The replacement must keep that behaviour.
7. **Can ingestion and concurrent overview queries operate without starving one another?** Not demonstrated. D8 is unimplemented.
8. **Can normal restart avoid scanning the entire historical dataset?** No.
9. **Can rebuild and movement operate with bounded memory?** No.
10. **Are persistence and ACK boundaries crash-safe?** Small-scale tests exist. Trillion-record crash safety is unverified.
11. **What must be replaced?** Memory-resident partition and locator indexes, 32-bit and `u32` counts, unbounded enumeration, MySQL data-path usage, single-worker publication, snapshot rebuild/movement, and single-partition query primitives that cannot represent a large logical group.
12. **What is the minimum sequence?** Freeze the corrected requirements; decide ownership contexts and disk formats; implement disk-backed partition and locator stores; held-fence contexts; parallel publishers; windowed logical-group queries; streamed rebuild/movement; real scale measurement.

**Overall verdict: UNACCEPTABLE.**

The existing contracts for exact identity, unsigned article numbers, single-copy overview durability, fail-closed lookup, and MySQL placement authority can be preserved. The current storage, indexing, counting, publication, recovery, and query execution cannot carry trillions of overview records.

This revision updated only this document. Production code and tests were not changed. No new benchmark was run. The dirty working tree was left intact. Replacement implementation is not started.

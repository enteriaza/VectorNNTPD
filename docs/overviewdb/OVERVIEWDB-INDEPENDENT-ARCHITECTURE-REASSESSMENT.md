# OverviewDB — Independent architecture challenge and requirements reassessment

**Date:** 2026-12-25  
**Status:** Architecture investigation and design assessment only. This document does not authorise implementation. It does not start D8. It does not enable production ingest. It does not modify the existing audit or the unaccepted locator proposal.  
**Question answered:** Is MySQL, or an OverviewDB-owned storage and index design, sustainable at multi-trillion overview-record counts?

**Overall verdict:** Current D0–D6 OverviewDB is **not sustainable** at the required scale. MySQL **is** sustainable as a placement and grant control plane, and **is not** sustainable as a per-membership store or hot-path coordinator. An OverviewDB-owned append-log plus disk-backed indexes **can** be sustainable at trillions of overview records if the fleet is sized to index media, memory stays bounded, and uniqueness is enforced for the whole logical newsgroup. The current storage, indexes, recovery, and publication path **cannot**. Replacing RAM dictionaries with a B+tree does not by itself make the present model sound.

Evidence classes used throughout:

- **Verified in source:** observed in the current working tree.
- **Measured:** recorded by an earlier executed run on a named machine. This reassessment did not rerun those measurements.
- **Calculated:** arithmetic from stated layouts, field-length assumptions, or hardware constants.
- **Inferred:** a conclusion drawn from source and measurements, not itself a measurement.
- **Proposed:** a design recommendation awaiting review.
- **Unverified:** a claim this investigation could not establish.

The complete audit [`OVERVIEWDB-COMPLETE-ARCHITECTURE-AUDIT.md`](OVERVIEWDB-COMPLETE-ARCHITECTURE-AUDIT.md) and the locator proposal [`OVERVIEWDB-D6-LOCATOR-ARCHITECTURE-REASSESSMENT.md`](OVERVIEWDB-D6-LOCATOR-ARCHITECTURE-REASSESSMENT.md) were read as input. Neither was treated as unquestionable truth. Production code, tests, schemas, configuration, and those documents were left unchanged.

---

## 1. Executive verdict

### 1.1 Direct answers

**Is MySQL sustainable at this scale?**  
Yes, if it remains the placement, ownership, grant, and tail-identity authority and is kept off the per-membership data path. No, if ordinary publication, uniqueness, lookup, or numbering continues to issue catalogue queries, named locks, or producer-sequence transactions for each membership or small window. Trillion-row overview storage does not belong in MySQL. **Inferred** from the current schema, the accepted control-plane role, and the current hot-path usage.

**Is an OverviewDB-owned storage system sustainable at this scale?**  
Yes in principle: a sharded, single-copy, append-authoritative overview log with disk-backed derived indexes, bounded caches, group-wide uniqueness, and MySQL-fenced ownership. No for the system as implemented: every historical membership currently occupies RAM, several counts are 32-bit, recovery scans complete logs, and ordinary publication serialises on one publisher worker plus repeated MySQL fences. **Verified in source** for the implementation defects. **Inferred** for the sustainability of a redesigned owned store. **Unverified** by any measurement at 70 billion records or 4,000 durable memberships per second.

**Are the current storage, indexes, and partitioning scalable to multiple trillion records?**  
No. Current partition indexes, locator dictionaries, frame-locator lists, serving snapshots, and several durable count fields cannot represent a 70-billion-record logical group, let alone a trillion-record fleet. **Verified in source.**

**Is the unaccepted B+tree replacement fundamentally sound?**  
Disk-backed indexes are necessary. A B+tree is a plausible structure for variable-length exact-identity keys. The proposal is **not** a complete or accepted architecture. It assumes 75% leaf occupancy, omits internal-node cost, does not specify overflow for worst-case keys, does not solve partition identity and article-number indexes, and does not fix group-wide uniqueness, MySQL hot-path fencing, or logical-group queries. **Proposed** conclusion. Occupancy, overflow, and crash proofs remain **Unverified**.

**Must the architectural model itself change?**  
Yes, in three places that faster dictionaries or more workers will not repair:

1. Uniqueness of `(canonical newsgroup, exact Message-ID)` is currently local to one physical partition. A logical group that spans sealed partitions and a writable tail cannot rely on tail-local identity. **Verified in source.**
2. The locator is derived, yet membership ACK waits for locator durability, while publication uniqueness looks up only the frozen tail. Those two rules do not compose into a group-wide uniqueness proof after a tail advance. **Verified in source.**
3. Several durable copies of identity and article number exist beside the overview log. Some of that duplication is recoverability; some of it is write amplification. **Verified in source.** The minimum authoritative set is analysed in section 3.

The separation between group-ordered partition storage and a fleet-wide Message-ID locator remains justified by the two query shapes. The current implementation of that separation does not.

### 1.2 What this reassessment refuses to assume

This investigation does not assume that adding a B+tree, more publisher workers, larger caches, or more servers solves the problem. It does not treat 494.2 bytes per record, 75% B+tree occupancy, negligible internal-node overhead, or the earlier 1/2/18/35/86 node sketch as established facts. It does not invent production field-length averages. It does not treat Stage 8 loopback rates as scale evidence.

### 1.3 Repository baseline

| Item | Value | Class |
|---|---|---|
| Branch | `overviewdb` | Verified in source |
| HEAD | `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c` | Verified in source |
| Working tree at investigation start | Dirty. 114 `git status --short` entries. `docs/overviewdb/` untracked as a directory. OverviewDB, Reader, Transit, Common, schema, tests, and related docs remain uncommitted. | Verified in source |
| Production corpus percentiles for Subject, From, References, Message-ID, newsgroup | Not present in the repository | Unverified |
| Benchmarks or tests executed by this reassessment | None | Verified in source |

---

## 2. Verified current architecture and defects

### 2.1 Distinctions that must stay separate

| Term | Meaning in the current system | Class |
|---|---|---|
| Logical newsgroup | One NNTP group with one article-number space. Schema `overviewdb_newsgroups`. | Verified in source |
| Physical partition | One `OverviewPartition` directory and one `OVLG` log. Hosted partitions accept only their catalogue newsgroup. | Verified in source |
| Partition owner | The OverviewDB server recorded for that partition, with a generation. | Verified in source |
| Writable tail | Exactly one `Open` partition per newsgroup (`open_newsgroup_id` unique). | Verified in source |
| Locator shard | A hash-sharded derived Message-ID index. Seed mapping assigns 65,536 buckets to 256 shards. | Verified in source |
| Storage node | One OverviewDB process/host, `server_id` 1 through 255. | Verified in source |
| Fleet-wide dataset | All partitions and locator shards across all registered servers. | Verified in source |

A logical newsgroup of 70 billion memberships is a chain of physical partitions, not one partition and not one server. **Accepted contract** (D0 Decision 2). Current serving primitives query one local partition. Cross-partition aggregation is not implemented. **Verified in source.**

### 2.2 Current publication path

```text
Reader/Transit admission (NNTP 240 / TAKETHIS 239 is queue admission, not OverviewDB durability)
  -> OverviewPublisherJournal append and durable flush
  -> OverviewDbPublisherPool: configured min/max cannot create a second worker
  -> OverviewMembershipPublication window 64
       MySQL freeze of current tail
       lookup on that frozen partition only
       MySQL producer-sequence assignment
       OVDM publish to the partition owner
OverviewMembershipReceiver
  -> live partition ownership
  -> OverviewPartition ingest
       MySQL GET_LOCK overviewdb:p:{id} per commit
       OVLG append + FlushFile
       article-number assignment from local next + MySQL grant
       membership/catalogue journals
       serving snapshot merge
  -> locator upsert, local or OVDL
       MySQL GET_LOCK overviewdb:l:{id} per write batch
       OVLL append + FlushFile
  -> partition fence reconfirm
  -> membership Durable
```

NNTP admission, journal admission, partition durability, locator durability, and membership ACK are distinct. **Verified in source** and D0 Decision D6-2.

### 2.3 Audit findings checked against source

| Audit claim | Result | Class |
|---|---|---|
| Memory-resident partition and locator indexes | Confirmed. Locator `_byMessageId` / `_byIdentity`; partition `_records`, `IdentityTable` retaining Message-ID bytes, hex `_memberships`, `LocalServingIndex` arrays and `logSeqByNumber`; `DurableAppendLog._locators`. | Verified in source |
| 32-bit record-count limitations | Confirmed. `OverviewPartition.RecordCount`, `LocatorShardStore.MembershipCount`, `DurableAppendLog.RecordCount` are `int`. Payload reads use `(int)logSeq`. `OVIX`, `OVAN`, `OVCT`, `OVMA` counts are `u32`. `ShouldCheckpoint` takes `int`. Catalogue decode casts `u32` counts to `int`. `--scale-d6` refuses counts above `int.MaxValue`. | Verified in source |
| Unbounded snapshots and enumeration | Confirmed. `ListMemberships`, `SnapshotMemberships`, `QueryRange` default `int.MaxValue`, serving `Append` copies and merges the previous snapshot. | Verified in source |
| MySQL queries and named locks on ordinary publication | Confirmed. Freeze, producer-sequence assignment, partition `GET_LOCK`, grant persist, locator owner resolution, locator `GET_LOCK`, final fence confirm. | Verified in source |
| Single-worker publisher constraint | Confirmed. `TryAddWorker` returns false when one worker exists. JSON `OverviewDbMaxPublisherWorkers` 32 cannot create a second worker. Idle delay 250 ms. | Verified in source |
| Full-history reconstruction during recovery | Confirmed. Partition open recovers every `OVLG` frame and rebuilds RAM indexes. Locator open rebuilds dictionaries from every `OVLL` frame. | Verified in source |
| Unbounded rebuild and movement | Confirmed. Rebuild calls `ListMemberships()`. Movement calls `SnapshotMemberships()`. | Verified in source |
| Unmeasured disk-index proposals | Confirmed. No disk-backed OverviewDB index exists. Occupancy and crash behaviour of the B+tree proposal are unmeasured. | Verified in source |
| Insufficient throughput | Confirmed as previously measured: 7.61/s one-group durable ACK, 15.6/s four producers, locator insert about 457/s, on CHRIS-PC. Not rerun here. | Measured, previously |
| Article numbers stored as `ulong` / `MaxArticleNumber = ulong.MaxValue` | Confirmed. D0 48-bit findings are historical. | Verified in source |
| Persistent RPC, 32 connections, one in-flight request, no correlation id | Confirmed. Stage 8 connection-per-call findings are stale relative to current source. | Verified in source |
| 494.2 bytes per record as a capacity fact | Incorrect if read as measured. It is a planning total from unverified field lengths, retained sidecars, 0.75 occupancy, and omitted internal pages. | Calculated / Unverified inputs |
| 256 GB RAM budget summed as 256 GiB | Incorrect mixing of units. See section 12. | Calculated |
| Node-count sketch 70B→2, 1T→18 | Arithmetic from the unaccepted 494.2 model and a 12.29 TB usable NVMe assumption. Not a verified fleet plan. | Calculated |
| Checkpoint every 8,192 records rewrites full snapshots | Confirmed. | Verified in source |

### 2.4 Defects the earlier audit did not elevate far enough

**Group-wide uniqueness is not enforced by the current publication lookup.** Publication freezes the current tail and looks up `(newsgroup, Message-ID)` on that partition only. Tail-local `_identity.Find` then decides whether a record is new. After a sealed-tail advance, a previously stored Message-ID is absent from the new tail. A later feed of that Message-ID would be treated as new on the tail. The locator refuses to overwrite a conflicting `(PartitionId, article number)`, so the partition write and locator write can diverge, and ACK fails after a duplicate partition record may already exist. D9 split and seal are implemented as placement operations; the uniqueness hole is already present in the publication lookup. **Verified in source.** **Inferred** operational consequence.

**One hosted partition is bound to one logical newsgroup.** Schema `overviewdb_partitions.newsgroup_id` and hosted-group ingest rejection confirm this. A physical partition is not a multi-group container. **Verified in source.**

**Fleet size is capped at 255 servers.** `overviewdb_servers.server_id` is constrained to 1..255. **Verified in source.** That cap is above the node counts calculated later for 5 trillion records on unmirrored NVMe, and it becomes a real constraint if index bytes, mirroring, or spare capacity grow.

**Article number is not in the `OVLG` payload.** Assignment lives in `catalogue.ovct`. Recovery needs the log plus the catalogue. **Verified in source.**

**Producer identity is not in the `OVLG` payload.** Idempotent retry uses `memberships.ovma`. **Verified in source.**

### 2.5 What remains correct in the current contracts

These contracts are still the right product rules, independent of the failed storage implementation:

- Exact identity is canonical newsgroup octets plus exact Message-ID octets. Fingerprints and 65,536 buckets route candidates only.
- Article numbers are unsigned 64-bit, unique within a logical group, never reused, and stable across movement.
- One writable tail per logical group assigns numbers from catalogue grants.
- MySQL primary is placement authority. Unavailability fails closed. Last-known-good ownership is forbidden.
- One writable owner per partition or locator shard. No replication, Raft, or second authoritative copy.
- Unavailable is not NotFound.
- Locator is derived from partition logs and is not a numbering authority.
- After D6, membership ACK waits for partition durability and locator durability.

**Accepted contracts.** Whether every one of those contracts should survive unchanged is assessed below. D6-2 ACK semantics are not silently changed by this document.

---

## 3. Explicit workload and data-model analysis

### 3.1 Access patterns

OverviewDB has two dominant read shapes and one dominant write shape.

| Access | Needs | Does not need |
|---|---|---|
| Publish membership | Exact uniqueness, article-number assignment, durable overview payload, durable identity reference | Article body |
| `GROUP` / watermarks | Logical-group low/high and estimated count | Locator |
| `OVER`/`XOVER` range, `NEXT`, `LAST`, `LISTGROUP`, numeric `ARTICLE` | Article-number order within the logical group, windowed | Locator. D0 Decision 7. |
| `OVER <message-id>` | Fleet-wide exact Message-ID, every membership of that Message-ID | Article-number order |
| Recovery / rebuild / movement | Streaming scan of authoritative logs, rebuild of derived indexes | Full RAM materialisation |

Cross-posts are separate memberships. One article may create up to 256 memberships. **Verified in source** (`MaxNewsgroupCount`). Each membership consumes one article number in its own logical group and one locator entry. **Accepted contract.**

A single hot logical group is a first-class workload. `alt.binaries.boneless` at about 70 billion records is known existing scale, not a ceiling. **Requirement.**

### 3.2 Minimum authoritative information per membership

The minimum facts that must survive crash, rebuild, and movement are:

| Fact | Why it is authoritative |
|---|---|
| Exact Message-ID octets | Identity |
| Canonical newsgroup identity | Identity; membership belongs to one logical group |
| Overview fields: Subject, From, Date or DateRaw, References, `:bytes`, `:lines` | The overview record |
| Article number | NNTP identity inside the logical group |
| Partition identity and stable location of the payload | Serving and locator reconstruction |
| Producer identity and producer sequence | Idempotent retry and drain |
| Source kind and Date mode | Serving reconstruction |

Everything else is derived: fingerprint indexes, article-number indexes, frame-offset lists, locator references, serving snapshots.

**Verified current split of authority:**

- `OVLG` stores overview fields, Message-ID, `group_id`, `log_seq`. It does not store article number or producer assignment.
- `catalogue.ovct` stores article-number assignments.
- `memberships.ovma` stores producer assignment keyed by Message-ID.
- Locator log stores `(Message-ID, newsgroup, PartitionId, article number)`.
- `identity.ovix` and `articles.ovan` are derived snapshots.

That is more durable copies than the minimum. The extra copies exist because numbering and producer assignment were added beside a log that was originally an overview payload store. A clean replacement may put article number and producer assignment into the authoritative membership record so those sidecars become rebuildable. Backward compatibility is not required. **Proposed.**

### 3.3 Is the partition/locator split necessary?

Yes, for the accepted query set.

Article-number queries want storage ordered by `(logical group, article number)`. Group-less Message-ID lookup wants storage keyed by exact Message-ID across the fleet. Those orders are different. One structure cannot serve both without a secondary index.

Scatter-gather of group-less Message-ID lookup to every partition is impossible at fleet scale. A derived fleet-wide identity index is therefore necessary if `OVER <message-id>` remains a requirement. **Inferred** from the access patterns and fleet size.

The locator must not become a second membership database. It may store only the reference needed to find the authoritative partition record. **Proposed**, consistent with D6-1.

### 3.4 Does the locator introduce avoidable write amplification and coordination?

The locator introduces one extra durable write domain and usually one cross-node RPC, because locator shards are hashed by Message-ID while partitions are placed by logical group and article-number range. **Verified in source** for the two placement domains. **Inferred** that co-location is accidental, not designed.

That cost is required by D6-2 if ACK must mean “later group-less lookup can find this membership, unless the shard later becomes unavailable.” It is avoidable only if the product accepts delayed locator visibility and fail-closed lookup while the derived index catches up. That would be a contract change. This document does not make that change.

What is avoidable is the current cost of that second domain: RAM dictionaries, per-batch MySQL locks, full-log recovery, and snapshot movement.

### 3.5 Is article-number assignment coupled too tightly to persistence?

Numbering is correctly owned by the unique writable tail. The coupling problems are elsewhere:

- Numbering happens after `OVLG` append, so the authoritative payload lacks the article number. **Verified in source.**
- Grant coverage is checked against MySQL when the local grant cache misses or exhausts. Default grant size 100,000,000 makes that rare if the cache is held. **Verified in source.**
- Producer-sequence assignment still hits MySQL for ordinary windows. **Verified in source.**
- Publication lookup before assign is tail-local. **Verified in source.**

Assignment itself can remain a local tail counter inside a granted range. The persistence coupling should be inverted: assign first, then write one authoritative record that already contains the number. **Proposed.**

### 3.6 Is the physical partition model appropriate for extremely large logical groups?

Range partitioning of one logical group is appropriate for `OVER` windows, sealed history, and bounded per-node index sets. Treating a 70-billion-record group as a small object with a few partitions is not.

The model is incomplete until it specifies:

- group-wide uniqueness across sealed partitions;
- partition size so typical `OVER` windows touch few partitions;
- a partition-boundary catalogue that queries can walk without scanning history;
- immutable sealed partitions;
- a writable tail that can ingest the hot-group rate.

Those are first-class design items, not later tuning.

### 3.7 Does one writable tail create an inherent throughput bottleneck?

One tail serialises article-number assignment for that logical group. That is required if numbers are unique and never reused.

Serial assignment of 4,000 or 8,000 numbers per second is not inherently too slow. Sequential append of planning 202-byte frames at 8,000/s is about 1.6 MB/s. **Calculated.** The current bottlenecks are locks, MySQL, flushes, RPC, and snapshot copies, not the existence of one tail. **Inferred.** A future rate far above 8,000/s on one group would still have one numbering owner; that is acceptable at the stated targets.

The uniqueness check, not the counter, is the hard part of a hot group. Uniqueness must consult the whole logical group, including sealed partitions.

### 3.8 Is partition ownership unnecessarily complicated?

The accepted rules are simple: one owner, live generation, fail closed. The current implementation is more complicated than those rules: per-commit `GET_LOCK`, live catalogue reads, and a second locator fence, with the partition fence released during the locator write. **Verified in source.**

Decision 4 already allows “an equivalent exclusive fence that the switch waits to acquire.” A held owner-lifetime fence plus generation check can satisfy fail-closed ownership without a MySQL round trip per membership. **Accepted contract.** **Proposed** implementation direction.

Ownership itself should not be discarded. Ownership domains should be fewer and longer-lived.

### 3.9 Can durable write domains per membership be reduced?

Today a durable ACK waits for at least:

1. publisher journal flush;
2. partition `OVLG` flush;
3. membership and catalogue journal flushes;
4. locator log flush;
5. several MySQL confirmations.

The journal is a publisher-side admission record. It is not OverviewDB membership authority. Partition overview durability plus assignment durability plus locator durability are the OverviewDB facts.

If the authoritative membership record includes overview, identity, article number, and producer assignment, OverviewDB can reduce to:

1. one durable authoritative membership write on the tail;
2. one durable locator write, required by D6-2;
3. derived index updates that may be recovered from those two logs or from checkpoints plus WAL.

That is two OverviewDB durable domains, plus the publisher journal. Further reduction requires changing D6-2. **Proposed** minimum under current ACK semantics.

### 3.10 Can ordinary publication avoid synchronous cross-node coordination?

Partition placement and Message-ID hash placement are independent. A membership’s locator shard is usually remote. One locator RPC is inherent if the locator is sharded by Message-ID. MySQL on that path is not inherent. **Inferred.**

### 3.11 Can uniqueness be guaranteed locally without consulting MySQL?

Yes. Uniqueness is a data-plane property of the uniqueness owner’s durable index. MySQL is needed to know who that owner is, not to compare Message-ID octets. The uniqueness owner must be the logical group as a whole, not the current tail alone. **Inferred.**

### 3.12 Can lookup be efficient without several overlapping indexes?

A partition needs:

- exact identity → membership, for uniqueness and group-scoped Message-ID lookup;
- article number → payload location, for numeric serving.

A locator needs:

- exact Message-ID → membership references.

Current overlap is larger: RAM identity table, hex membership map, fingerprint serving array, article-number arrays, `logSeqByNumber` dictionary, locator two-dictionary index, plus durable sidecars of the same facts. Two partition indexes plus one locator index are enough. **Proposed.**

---

## 4. Independent candidate architecture comparison

Candidates are judged against this workload: insert-once unique memberships, sequential overview payloads, point identity lookup, ordered article-number ranges, hash-distributed Message-ID lookup, bounded memory, bounded recovery, and dataset sizes far above RAM.

### 4.1 Append-only log with disk-backed indexes

The log is the authority. Indexes are derived and checkpointed. Recovery replays from the last checkpoint.

| Criterion | Assessment |
|---|---|
| Insert throughput | Sequential log writes plus index updates. Matches ingest. |
| Exact uniqueness | Requires a disk identity index consulted before append. |
| Article-number assignment | Local tail counter; number stored with the membership. |
| Point lookup | Index probe, then log read. |
| Ordered range queries | Article-number index walk, then sequential or random log reads depending on whether payloads are also stored in number order. |
| Cross-posts | One log record per membership, or one article record plus membership records. Either works. |
| I/O | Log sequential; indexes random unless batched. |
| Write amplification | Low on the log; moderate on mutable indexes. |
| Read amplification | One index path plus one payload read. |
| Cache | Bounded page cache. Miss rate rises as working set exceeds RAM. |
| Fragmentation | Log segments roll; index pages split or compact. |
| Checkpoint / recovery | Bounded if checkpoint interval is bounded. |
| Compaction | Optional for the log; required if indexes are LSM. |
| Rebuild / movement | Sequential scan of the partition log; copy files plus fence switch. |
| Memory | Independent of historical count. |
| Operational complexity | Moderate. Matches the current authority model. |
| Failure modes | Torn log tail; stale index; checkpoint interrupt. |

**Fit:** best authority model for this workload. **Proposed.**

### 4.2 B+tree-based primary storage

Store memberships as B+tree records keyed by identity or by article number.

| Criterion | Assessment |
|---|---|
| Insert throughput | Random leaf writes and splits. Weaker than sequential log append for the overview payload. |
| Exact uniqueness | Natural unique-key insert. |
| Article-number assignment | Easy if the tree is ordered by number; then identity lookup needs a second tree. |
| Point lookup | Good. |
| Ordered range queries | Good if keyed by article number. |
| I/O | Random, payload-sized. |
| Write amplification | Page splits and WAL. |
| Crash consistency | Requires WAL and careful split recovery. |
| Cache | Poor once payload-bearing leaves exceed RAM. |
| Complexity | High if the tree is both payload store and index. |

**Fit:** good as an index. Poor as the primary store of variable-length overview payloads. A B+tree primary store would mix large values with uniqueness keys and force random writes of 200-byte to kilobyte records. **Inferred.**

### 4.3 LSM-based storage

| Criterion | Assessment |
|---|---|
| Insert throughput | Excellent sequential writes. |
| Exact uniqueness | Insert must check memtable and every overlapping run, or uniqueness is deferred to compaction. Deferred uniqueness is unacceptable for ACK. |
| Point lookup | Bloom filters help; read amplification grows with run count. |
| Ordered ranges | Possible; merge cost grows. |
| Compaction | At tens of billions of keys, compaction write amplification is the dominant operational cost. |
| Recovery | WAL replay of the memtable; runs are immutable. |
| Memory | Bounded memtables. |
| Failure modes | Compaction stall, write stall, uniqueness races. |

**Fit:** attractive for ingest-only systems. Weak for immediate uniqueness and for range serving of a huge sorted group unless compaction is carefully bounded. Not the first choice for the identity uniqueness index. **Inferred.** Unmeasured in this repository.

### 4.4 Immutable sorted segments with bounded mutable indexes

Sealed partitions become immutable files sorted by article number, with a compact identity index. The tail remains a mutable log plus bounded mutable indexes.

| Criterion | Assessment |
|---|---|
| Insert throughput | Tail only. Sealed data is never rewritten on ingest. |
| Uniqueness | Tail checks the group-wide identity structure. |
| Range queries | Sequential scan of the sealed segment covering the window. |
| Rebuild / movement | Copy immutable files. |
| Compaction | Not required for sealed history. |
| Memory | Bounded. |
| Complexity | Requires a seal-time rewrite or a guarantee that the tail log is already in article-number order. |

If the tail assigns numbers in append order, the log is already in article-number order except for gaps. Seal can freeze the log and write compact indexes without rewriting overview payloads. **Proposed.** This is a strong fit for OverviewDB history.

### 4.5 Ordered per-newsgroup storage

This is the logical model already accepted: one number space per group, physically split into partitions. It fits `OVER` ranges. It does not solve fleet-wide Message-ID lookup. It must be combined with a locator.

### 4.6 Hash-partitioned exact-identity indexes

This is the locator model. It fits group-less Message-ID lookup and local uniqueness for `(newsgroup, Message-ID)` if that pair is stored on the hashed shard. It does not fit article-number ranges.

If the locator is the uniqueness authority, publication must reserve identity on the locator before or atomically with the partition write. That changes locator authority. If the locator remains derived, uniqueness must live in a group-wide partition-side identity structure, and the locator remains a reconstructible reference index.

### 4.7 Range-partitioned article-number indexes

Already the partition model. Necessary. Insufficient alone.

### 4.8 Hybrid design

**Proposed hybrid, not selected by reputation:**

- Authoritative storage: per-partition append log of overview memberships.
- Tail: mutable, group-commit, disk-backed identity and article-number indexes.
- Sealed partitions: immutable, article-number ordered, compact identity index.
- Locator: hash-sharded derived identity index, disk-backed, reconstructible from partition logs.
- Uniqueness: group-wide, not tail-local.
- MySQL: placement and grants only.

Different structures for different indexes are justified:

| Index | Structure | Why |
|---|---|---|
| Tail identity | Disk B+tree or disk hash file | Variable-length exact keys, point lookup, unique insert |
| Sealed identity | Immutable hash or packed sorted file | No further inserts; rebuildable |
| Article-number | Packed ordered array or B+tree with sequential inserts | Keys are dense `ulong`s; ranges are sequential |
| Locator | Disk B+tree or partitioned hash file keyed by exact Message-ID and newsgroup | Variable keys, point lookup, cross-post list |

Consistency rule: the authoritative log is durable before any derived index is trusted. Derived indexes may lag only if queries fail closed until the index watermark catches the log. D6-2 currently forbids locator lag at ACK. Partition derived indexes may lag only if serving fails closed for the missing window. **Proposed.**

LSM remains a candidate only if a later experiment shows unique-insert latency and compaction stalls meet the ACK and query objectives. That evidence does not exist. **Unverified.**

---

## 5. Assessment of whether the proposed architecture is fundamentally sound

The unaccepted proposal keeps partition logs as authority, replaces the locator dictionary with a WAL plus 8 KiB B+tree, and leaves partition indexes, uniqueness scope, and query aggregation largely unsolved.

### 5.1 What is sound

- Moving historical indexes off the managed heap is necessary.
- Exact octets remain identity; fingerprints remain routing.
- Locator remains derived.
- WAL plus checkpoint is the right recovery shape.
- Rebuild by writing a new tree is operationally simple.

### 5.2 What is not established

**Exact key encoding.** The proposal key is fingerprint `u64`, Message-ID length and octets, newsgroup length and octets. Maximum 518 bytes. Planning average 76 bytes if Message-ID is 40 and group is 24. Production averages are **Unverified**. Current planning in the complete audit used group `alt.binaries.boneless` at 21 octets. The two documents do not even share one planning key length.

**Overflow pages.** Maximum locator payload today is 529 bytes. A 518-byte key plus value and slot fits in an 8 KiB page, but two worst-case keys leave little room. Internal-node separators of 518 bytes collapse fanout. Overflow pages are required unless the design forbids storing full worst-case separators in internal nodes. The proposal does not close that design. **Inferred.**

**Internal-node fanout.** Planning fanout 200 assumes short separators. Full-key separators at 518+8 bytes give fanout about 15 on an 8 KiB page with a 64-byte header. **Calculated.** Depth then grows. Omitting internal nodes as 0.7% is unjustified until separator encoding is fixed.

**Leaf occupancy.** 0.75 is a fill-factor target, not a measured steady state. Random Message-ID inserts behave like random B+tree inserts. Packed sequential occupancy does not apply to the locator. Capacity must be shown as a range. **Proposed** method.

**Page splits under concurrent insertion.** One shard has one writer today. Concurrent readers plus one writer is the real case. Split interruption must be WAL-recovered. Unproven. **Unverified.**

**Random writes.** Locator and identity indexes are random-key structures. They belong on NVMe. This part of the proposal is sound. **Inferred.**

**WAL ordering and group commit.** Necessary. Unspecified interaction with D6-2 ACK and partition group commit. **Unverified.**

**Immediate uniqueness.** A B+tree unique key can provide it on one shard. It does not provide group-wide uniqueness across partitions. **Verified** current uniqueness hole remains.

**Crash consistency during splits, checkpoint interruption, unclean shutdown.** Standard B+tree problems. The proposal sketches them. No implementation or crash test exists. **Unverified.**

**Cache effectiveness when the dataset exceeds RAM.** A 64 GiB locator cache cannot hold a shard whose keys are terabytes. Point lookup becomes random NVMe I/O. That can still meet latency if IOPS suffice. It must be measured. **Unverified.**

**Concurrent readers and writers, background checkpoint interference.** Unmeasured. **Unverified.**

**Per-record calculations.** The complete audit’s 82.7 B identity cell and 105.3 B locator cell follow from 0.75 occupancy and omitted internals. They are not verified costs. **Calculated** under those assumptions only.

### 5.3 Verdict on the proposal

The proposal is a plausible locator index replacement. It is not a fundamentally complete OverviewDB architecture. Selecting a B+tree first treats the visible RAM dictionary as the whole problem. The deeper problems are group-wide uniqueness, redundant durable state, MySQL on the data path, one ordered publisher, tail-local serving, and unbounded recovery. **Inferred.**

---

## 6. Recommended architecture

A complete production architecture cannot be frozen without the experiments in section 16. The following can be justified now as the model OverviewDB should become. Every item is **Proposed** unless marked otherwise.

### 6.1 Retain

- Exact `(canonical newsgroup, Message-ID)` identity.
- Unsigned 64-bit article numbers.
- One logical group, many physical partitions, one writable tail.
- Partition log as overview and membership authority.
- Derived fleet-wide locator for group-less Message-ID lookup.
- MySQL primary as placement, grant, and ownership authority.
- Fail-closed MySQL unavailability.
- One writable owner; no replication or consensus system.
- D6-2 ACK semantics, unless the product later changes them explicitly.
- Single-copy disk-loss model and backup/restore before production ingest.

### 6.2 Redesign

- Group-wide uniqueness before a new article number is assigned.
- Authoritative membership record containing overview fields, identity, article number, and producer assignment.
- Disk-backed partition identity and article-number indexes.
- Disk-backed locator index.
- Held ownership fences; MySQL off the per-membership path.
- Parallel publication across partitions and producer streams, preserving per-stream order.
- Immutable sealed partitions.
- Windowed logical-group queries across the partition chain.
- Checkpoint plus bounded WAL replay.
- Streaming rebuild and movement.
- 64-bit counts and file offsets everywhere.

### 6.3 Combine

- `OVLG` payload, catalogue assignment, and membership assignment into one authoritative membership record, with sidecars rebuilt rather than treated as a second authority.
- Serving identity and uniqueness identity into one partition identity index.
- Article-number serving and numeric lookup into one ordered index.

### 6.4 Discard

- RAM-resident historical indexes and frame-locator lists.
- Full-snapshot checkpoints every 8,192 records.
- Per-commit MySQL `GET_LOCK` as the ordinary fence.
- Single publisher worker.
- Tail-local uniqueness as the group uniqueness rule.
- `u32` durable counts.
- Unbounded `ListMemberships` / `SnapshotMemberships` / default `QueryRange`.
- Treating the B+tree proposal or the 494.2-byte model as accepted architecture.

### 6.5 Uniqueness authority — decision required

Two sound options exist. This reassessment does not pretend the choice is already made.

**Option U1 — group-wide identity index owned with the logical group.**  
The tail owner consults a durable identity structure covering every partition of that group, including sealed predecessors. The locator remains derived and is written after partition durability.  
Advantage: locator authority stays unchanged.  
Cost: a 70-billion-key group identity structure must itself be partitioned and disk-backed. Its owner must follow the tail or be independently sharded.

**Option U2 — locator-first uniqueness reservation.**  
The locator shard is the uniqueness owner for `(newsgroup, Message-ID)`. Publication reserves the identity, then writes the partition, then confirms the locator reference.  
Advantage: uniqueness is local to the Message-ID shard and already fleet-wide.  
Cost: the locator becomes a uniqueness authority, which conflicts with the current “derived only” rule. Crash recovery must complete or release reservations. This is a contract change.

U1 preserves accepted locator authority. U2 is operationally simpler for uniqueness. Either is acceptable only after an explicit product decision. Tail-local uniqueness is not acceptable.

### 6.6 Why this is not “add a B+tree”

The recommended model can use B+trees for variable-length identity indexes. Sealed article-number data may be better as immutable ordered segments. The authority model, uniqueness scope, ACK domains, and partition immutability matter more than the tree brand.

---

## 7. Data structures and authoritative ownership boundaries

**Proposed** unless marked otherwise.

| Structure | Authority | Owner | Media intent |
|---|---|---|---|
| MySQL placement catalogue | Ownership, generations, grants, tail identity, locator bucket map | MySQL primary | MySQL storage, not OverviewDB membership media |
| Partition membership log | Overview payload, identity, article number, producer assignment | Partition owner at current generation | Sequential durable writes; SATA acceptable for cold history, NVMe for hot tails |
| Partition identity index | Derived uniqueness and group-scoped Message-ID lookup | Same partition owner, or group identity owner if U1 shards it | NVMe |
| Partition article-number index | Derived numeric serving | Partition owner | NVMe |
| Group partition map | `PartitionId`, `range_low`, `range_high`, state, owner | MySQL catalogue, cached only under a live fence or fail-closed read | Control plane |
| Locator shard log and index | Derived Message-ID references; uniqueness owner only if U2 is accepted | Locator shard owner | NVMe |
| Publisher journal | Logical submit and membership completion state | Reader/Transit producer | Producer-local durable disk |
| Checkpoints | Compact derived-index state plus log watermark | Same owner as the index | Same media as the index |

Ownership rules:

- One writable owner per partition and per locator shard. **Accepted.**
- Sealed partitions are readable and not writable, except for movement staging. **Accepted Decision 3.**
- A stale owner must not append. **Accepted Decision 4.**
- Locator entries name stable `PartitionId`. Movement that preserves `PartitionId` does not rewrite locator keys. **Accepted D6-3.**
- MySQL unavailability fails writes closed. Reads that need placement also fail closed if the live owner cannot be established. **Accepted.**

`server_id` 1..255 is a current schema ceiling. **Verified in source.** Raising it is a required decision before a fleet that needs more than 255 OverviewDB servers.

---

## 8. Publication and durability sequence

### 8.1 Current acknowledgement layers

These meanings must not be silently changed:

| Layer | Current meaning | Class |
|---|---|---|
| NNTP POST `240` | In-memory queue admission | Accepted D6-2 |
| TAKETHIS `239` | Ingestion admission | Accepted D6-2 |
| Publisher journal logical submit | Journal durable | Verified in source |
| Partition membership durable | `OVLG` and assignment durable, fencing confirmed | Verified in source |
| Locator durable | Locator entry durable on the shard | Verified in source |
| Membership ACK `Durable` / `AlreadyPresent` | Partition durability plus locator durability plus final fence confirm | Accepted D6-2 |
| Journal `Committed` / `LogicalCompleted` | After membership ACK | Accepted D6-2 |

### 8.2 Minimum durable work under current ACK semantics

**Proposed** sequence:

1. Live ownership of the tail is established by a held fence or an equivalent live generation check. MySQL failure fails closed.
2. Group-wide uniqueness is checked. AlreadyPresent repairs or confirms the locator, then ACKs.
3. Article number is assigned from the tail’s granted range.
4. One authoritative membership record is appended and flushed.
5. Locator reference is durably written.
6. Fences are confirmed.
7. Membership ACK is returned.
8. Derived partition indexes may be updated before or after ACK only if a miss cannot be reported as confirmed absence.

### 8.3 Crash behaviour at each boundary

| Crash point | Recoverable state | ACK meaning |
|---|---|---|
| After NNTP/TAKETHIS admission, before journal | Work may be lost at the admission layer. Not OverviewDB durable. | No OverviewDB ACK |
| After journal flush, before partition write | Publisher retries. | No membership ACK |
| After partition flush, before locator write | Membership exists. Retry must complete or repair the locator. Lookup must not treat locator miss as absence if the shard is rebuilding. | No membership ACK yet |
| After locator flush, before ACK | Retry observes AlreadyPresent and confirms locator. | ACK may be lost; membership is recoverable |
| After ACK | Membership and locator must both recover. | ACK claimed only what was flushed |
| During checkpoint | Previous checkpoint plus WAL must recover. | Unaffected if WAL was flushed before ACK |
| During uniqueness reservation, if U2 | Reservation must complete or expire without creating two memberships. | No ACK until both domains are durable |

An acknowledgement must never claim durability that recovery cannot reconstruct. **Requirement.**

### 8.4 Whether one authoritative record plus derived indexes is enough

Yes for recoverability, if derived indexes can be rebuilt and queries fail closed while they are incomplete. No for D6-2 lookup-after-ACK, unless the locator is durable before ACK. Derived does not mean “may be missing after ACK.” **Inferred** from D6-2.

---

## 9. Query and indexing strategy

**Proposed.**

### 9.1 Numeric and range queries

1. Resolve the logical group’s partition chain from the catalogue.
2. Select partitions whose `[range_low, range_high]` overlap the requested window.
3. On each partition, seek the article-number index and read at most the requested window.
4. Read overview payloads by stored location.
5. Return a bounded window. Never materialise a partition or a logical group.

A typical `XOVER` window of a few thousand articles should touch one partition if partitions are large relative to the window. A query from article 1 to 70 billion must be refused or windowed by the NNTP command layer. D8 is not authorised here; the storage API must still be windowed.

### 9.2 Group-scoped Message-ID lookup

Use the partition or group identity index. After a tail advance, this lookup must search sealed predecessors or the group-wide identity structure. Tail-only lookup is insufficient. **Verified** current gap.

### 9.3 Group-less Message-ID lookup

1. Hash exact Message-ID octets to a bucket, then to a locator shard.
2. Read every membership reference for those exact octets.
3. Resolve each `PartitionId` to a live owner.
4. Verify the overview record on the partition.
5. Fail closed if the shard, owner, or partition is unavailable.

Hashes select candidates. Exact octets decide identity. **Accepted.**

### 9.4 Isolation

Queries observe a durable watermark. A membership that is not yet ACKed may be invisible. A membership that is ACKed must not disappear because a derived index is mid-update. Snapshot isolation of the current serving arrays copies the world; the replacement must use page-level or watermark isolation with bounded memory.

### 9.5 Fairness

Ingest and queries need separate I/O budgets. Checkpoint and rebuild must not starve either. Exact budgets are an unresolved decision.

---

## 10. Partitioning and large logical-group strategy

### 10.1 Ordering model

Article numbers increase in one space per logical group. Gaps are allowed. Numbers are never reused. Sealed partitions own closed ranges. The tail owns the open range from its first assigned number upward. **Accepted contracts.**

### 10.2 Allocation without a per-membership control-plane operation

MySQL issues a contiguous grant, default 100,000,000 numbers. The tail assigns locally inside that grant. At 8,000 memberships/s on one group, one grant lasts 100,000,000 / 8,000 = 12,500 seconds, about 3.5 hours. **Calculated.** Grant refresh is a control-plane event, not a per-membership event.

### 10.3 How a logical group spans partitions

```text
logical group G
  sealed P1 [1 .. a]
  sealed P2 [a+1 .. b]
  ...
  tail  Pn [c .. open]
```

Each partition has one owner. Owners may differ. Query aggregation walks the catalogue chain. **Accepted model.** Current serving does not implement the walk. **Verified in source.**

### 10.4 Sealed immutability

After drain completes, a sealed partition’s memberships and article numbers do not change. Indexes can be compacted once and then treated as read-mostly. Movement copies files and switches ownership. **Proposed** operational form of Decision 3.

### 10.5 Writable tail

One tail writer assigns numbers and appends. Seal, drain, and successor publication remain MySQL catalogue transitions. The successor must not become writable until drain is complete. **Accepted Decision 3.**

### 10.6 Partition boundaries

Boundaries are catalogue `range_low` / `range_high`, not inferred from local file size. Queries that cannot read the live catalogue fail closed. **Proposed**, consistent with Decision 6.

### 10.7 Ownership changes

Copy-then-switch, generation increment, source writes stopped, destination writes rejected until owner. No dual writers. **Accepted.**

### 10.8 Range queries across many segments

Partition size is a required decision. If a partition holds 100 million memberships, a 70-billion-record group has about 700 partitions. **Calculated.** A 10,000-article window usually touches one partition. A full-group scan is an operator rebuild, not an NNTP query.

### 10.9 Hidden serialization points

| Point | Current | Required |
|---|---|---|
| One publisher worker per Reader/Transit process | Present | Remove; keep per-stream order |
| One tail writer per logical group | Present and required for numbering | Keep; make it efficient |
| Partition commit lock | Present | Keep one writer; allow group commit |
| MySQL `GET_LOCK` per commit | Present | Replace with held fence |
| Locator shard `_gate` across flush | Present | Group commit without holding lookup lock across disk flush |
| Publisher journal `_gate` | Present | Bound and flush in groups |
| Producer-sequence MySQL transaction per window | Present | Replace with granted sequence ranges or partition-local sequence authority fenced by ownership |

A hot logical group of 8,000/s is then limited by tail fsync group-commit, group-wide uniqueness IOPS, and locator fan-out, not by MySQL row updates.

### 10.10 Locator sharding

Routing by exact Message-ID is correct for group-less lookup: every membership of one Message-ID lands on one shard. Cross-posts of one article share a shard. Hash distribution of Message-IDs is expected to be even; production skew is **Unverified**.

65,536 buckets and 256 seed shards are routing conveniences. Shard count must grow with locator bytes and IOPS, not remain 256 forever. **Proposed.**

A hot locator shard is possible if Message-ID hashes skew or if one shard’s disk index is too large for its node. Split by bucket range. Do not split by newsgroup; that would scatter one Message-ID.

If the locator is derived, it is reconstructed by streaming every authoritative partition that maps buckets to that shard, or by streaming all partitions and routing each membership. During reconstruction the shard is Unavailable, not empty. Rebuild time is sequential read of the source memberships plus sequential write of the new index. At 70 billion fleet memberships this is a fleet operation measured in hours to days, depending on node count and disk bandwidth. Exact time is **Unverified**.

---

## 11. Full capacity model

### 11.1 Actual formats and constraints

**OVLG frame.** Prefix 8 bytes. Payload fixed part 42 bytes. Variable part Subject + From + Message-ID + References + DateRaw. Frame size = `50 + Subject + From + Message-ID + References + DateRaw`. **Verified in source.**

| Field | Constraint | Class |
|---|---|---|
| Message-ID | 5–250 bytes including brackets | Verified in source |
| Newsgroup name | 1–256 bytes, ASCII lowercase canonical | Verified in source |
| Historical DateRaw | 1–998 bytes | Verified in source |
| Live Date | Canonical UTC stored as `int64`; DateRaw empty | Verified in source |
| Subject, From, References | No independent ceiling other than payload maximum 1,048,576 and forbidden octets | Verified in source |
| `:bytes`, `:lines` | `uint` | Verified in source |
| Article number | Not in `OVLG` | Verified in source |

**Current sidecars.** Catalogue assignment 20 bytes. Membership assignment 22 + Message-ID. Identity entry 20 bytes, 204 per 4096-byte page. Article-number entry 20 bytes. **Verified in source.**

**Locator frame.** `31 + Message-ID + newsgroup`. Maximum frame 537 bytes. **Verified in source.**

**Publisher journal.** 44-byte header plus payload; per logical article, not per membership. Retention policy **Unverified**.

### 11.2 Production field lengths

No production overview corpus with average, median, p95, p99, or maximum Subject, From, References, Message-ID, or newsgroup lengths is in this repository. **Unverified.** Capacity arithmetic below uses explicit planning lengths, not measurements.

Planning live record used for comparison with the earlier audit:

| Field | Planning length |
|---|---:|
| Subject | 64 B |
| From | 48 B |
| Message-ID | 40 B |
| References | 0 B |
| DateRaw | 0 B |
| Newsgroup | 21 B (`alt.binaries.boneless`) |
| Frame | **202 B** |

A threaded planning variant with 80-byte References is 282 B per frame. If production fields are longer, log bytes scale linearly. Index bytes scale with key length.

### 11.3 Current durable footprint at the planning record

| Component | Bytes | Class |
|---|---:|---|
| OVLG frame | 202 | Calculated from planning lengths |
| Catalogue assignment | 20 | Verified format |
| Membership assignment | 62 | Calculated at 40-byte Message-ID |
| Identity snapshot | 20.078 | Calculated |
| Article-number snapshot | 20 | Verified format |
| Locator frame | 92 | Calculated |
| **Total** | **416.078** | Calculated |

Checkpoint currently rewrites full snapshots, so peak space during checkpoint is about one extra copy of those sidecars. Journals add temporary amplification until truncated.

### 11.4 Unaccepted replacement footprint

The earlier 494.2 B total is:

202 + 62 + 20 + 82.7 + 22.2 + 105.3.

82.7 and 105.3 assume 8 KiB pages at 0.75 fill and omit internal pages. 62 and 20 retain duplicate assignment sidecars. This total is a planning model of an unaccepted design. It is not a measured per-record cost. **Calculated** under stated assumptions.

### 11.5 Recommended planning footprint

**Proposed** authoritative record: current live frame plus article number `u64` plus producer identity `u64` plus producer sequence `u64` = 202 + 24 = **226 B**, if those fields are added to the membership log. Exact encoding is not frozen.

Derived indexes, planning keys, 8 KiB pages, 64-byte header, payload 8,128 B:

Partition identity cell: key `group_id` 4 + Message-ID 40 = 44; cell 2+44+16 = 62 B.  
Locator cell: key newsgroup 21 + Message-ID 40 = 61; cell 2+61+16 = 79 B.  
Article-number entry: 20 B packed.

| Occupancy of payload | Identity B/record | Locator B/record |
|---|---:|---:|
| Packed 1.00 | 62.5 | 79.6 |
| 0.75 | 82.7 | 105.3 |
| 0.67 | 93.3 | 118.8 |

**Calculated.** Internal pages add a small extra fraction that cannot be fixed until separator length is chosen. Worst-case locator key 518 B makes leaf and internal occupancy much worse and may require overflow pages or larger pages.

Recommended planning totals at the planning record, **Calculated**:

| Model | Authoritative | Identity | Article index | Locator | Total B/record |
|---|---:|---:|---:|---:|---:|
| Conservative random 0.67, extended log | 226 | 93.3 | 20.2 | 118.8 | 458.3 |
| 0.75 occupancy, extended log | 226 | 82.7 | 20.2 | 105.3 | 434.2 |
| Current formats | 202+20+62 | 20.078 | 20 | 92 | 416.078 |

Journals and checkpoints are bounded by checkpoint interval, not by historical count, if checkpoints compact. Rebuild and movement need temporary space for the unit being rebuilt, not for the whole fleet at once.

### 11.6 Milestone totals

TB means 10^12 bytes. Fleet totals. **Calculated** from planning lengths.

**Overview logs only, 202 B planning frame:**

| Memberships | Log TB |
|---:|---:|
| 70 billion | 14.14 |
| 100 billion | 20.20 |
| 1 trillion | 202.0 |
| 2 trillion | 404.0 |
| 5 trillion | 1,010 |

**Recommended conservative 458.3 B/record:**

| Memberships | Fleet OverviewDB TB |
|---:|---:|
| 70 billion | 32.08 |
| 100 billion | 45.83 |
| 1 trillion | 458.3 |
| 2 trillion | 916.6 |
| 5 trillion | 2,291.5 |

**Current format 416.078 B and unaccepted 494.2 B, for comparison:**

| Memberships | Current TB | Unaccepted replacement TB |
|---:|---:|---:|
| 70 billion | 29.13 | 34.59 |
| 100 billion | 41.61 | 49.42 |
| 1 trillion | 416.1 | 494.2 |
| 2 trillion | 832.2 | 988.4 |
| 5 trillion | 2,080 | 2,471 |

### 11.7 Separate structure totals at the conservative recommended model

| Memberships | Logs 226 B | Identity 93.3 B | Article 20.2 B | Locator 118.8 B |
|---:|---:|---:|---:|---:|
| 70 billion | 15.82 TB | 6.53 TB | 1.41 TB | 8.32 TB |
| 100 billion | 22.60 TB | 9.33 TB | 2.02 TB | 11.88 TB |
| 1 trillion | 226.0 TB | 93.3 TB | 20.2 TB | 118.8 TB |
| 2 trillion | 452.0 TB | 186.6 TB | 40.4 TB | 237.6 TB |
| 5 trillion | 1,130 TB | 466.5 TB | 101.0 TB | 594.0 TB |

Index-only conservative total: 232.3 B/record. 70 billion → 16.26 TB. 1 trillion → 232.3 TB.

### 11.8 Logical-group, partition, node, and fleet

| Scope | Capacity meaning |
|---|---|
| Logical group | Sum of its partitions’ logs and indexes, plus its share of locator references |
| Partition | One log, its identity index, its article-number index; must fit the owner node |
| Node | All owned partitions and locator shards; RAM bounded; NVMe holds owned indexes |
| Fleet | Sum of nodes; MySQL holds placement rows, not memberships |

A 70-billion-record group’s logs at 202 B are 14.14 TB and can fit on one planning node’s SATA. Its indexes cannot fit on one planning node’s NVMe. The group must span partitions placed on multiple nodes. **Calculated** from the media model below.

---

## 12. RAM and storage-media model

### 12.1 GB versus GiB

Planning hardware named in earlier OverviewDB documents: 256 GB RAM, 2 × 7.68 TB NVMe, 14 × 22 TB SATA. **Previously recorded**, not remeasured here.

Two interpretations exist:

| Label | Bytes | GiB |
|---|---:|---:|
| 256 GB decimal | 256,000,000,000 | 238.42 |
| 256 GiB | 274,877,906,944 | 256 |

The complete audit summed a **256 GiB** budget against a **256 GB** hardware label. That budget does not fit if the installed memory is 256 decimal GB. Installed bytes on the target server are **Unverified**. Conservative planning uses 238 GiB until the target is measured.

NVMe 2 × 7.68 TB = 15.36 TB if TB is decimal. Whether the devices are 7.68 TB or 7.68 TiB is **Unverified**. SATA 14 × 22 TB = 308 TB under the same assumption.

### 12.2 Conservative RAM budget

**Proposed** budget against 238 GiB usable planning RAM, leaving the decimal/GiB ambiguity unresolved until measurement:

| Component | Budget |
|---|---:|
| Operating system and host reserve | 32 GiB |
| Process runtime, GC, fragmentation | 16 GiB |
| Partition overview-log page cache | 20 GiB |
| Partition identity index cache | 32 GiB |
| Partition article-number index cache | 16 GiB |
| Locator index cache | 32 GiB |
| WAL / journal / memtable buffers | 8 GiB |
| Ingest encode and commit buffers | 4 GiB |
| Query windows | 8 GiB |
| Rebuild and movement streaming buffers | 8 GiB |
| RPC and connection buffers | 2 GiB |
| Checkpoint buffers | 8 GiB |
| MySQL client working set | 2 GiB |
| Unallocated margin | 50 GiB |
| **Total** | **238 GiB** |

Caches are ceilings. Historical record count changes miss rate, not these ceilings. A 64 GiB locator-only cache is not a complete memory model. Current Stage 8 evidence, 12.8 MB managed heap for 20,003 locator memberships, extrapolates to about 640 B RAM per locator membership if the dictionary design were kept. 70 billion memberships would then want tens of petabytes of RAM. **Calculated** extrapolation, not a measurement at that size. That design is discarded.

### 12.3 Media placement

20% operational reserve is a **Proposed** planning factor. Filesystem overhead is **Unverified**. Usable planning capacities: NVMe 12.29 TB, SATA 246.4 TB. Mirrored NVMe after the same reserve: 6.14 TB.

| Structure | Media | Reason |
|---|---|---|
| WAL and journals | NVMe | Flush latency and replay |
| Partition identity index | NVMe | Random unique lookup |
| Article-number index | NVMe | Seek plus sequential window |
| Locator index | NVMe | Random Message-ID lookup |
| Hot tail logs | NVMe preferred | Flush latency on the ACK path |
| Cold sealed overview logs | SATA acceptable | Sequential append and rebuild scans |
| Checkpoints | Same media as the index | Compaction I/O |
| Rebuild staging | Spare SATA or NVMe | Sequential copy; must fit beside live data |
| Indexes on SATA | Not the default | Random IOPS would dominate; exception only after measurement |

Putting every durable structure on NVMe wastes NVMe capacity on sequential logs. Putting random indexes on SATA makes point lookup and uniqueness checks SATA-IOPS bound. Both mistakes are avoidable.

### 12.4 Node counts

Node counts are lower bounds after the storage model. They assume even fill, unmirrored NVMe, 20% reserve, and conservative index bytes of 232.3 B/record. Spare capacity, mirroring, rebuild staging, and uneven groups increase the fleet. **Calculated.**

| Fleet memberships | Index TB at 232.3 B | Nodes limited by 12.29 TB NVMe | Nodes limited by SATA logs at 226 B | Nodes if NVMe mirrored at 6.14 TB |
|---:|---:|---:|---:|---:|
| 70 billion | 16.26 | 2 | 1 | 3 |
| 100 billion | 23.23 | 2 | 1 | 4 |
| 1 trillion | 232.3 | 19 | 1 | 38 |
| 2 trillion | 464.6 | 38 | 2 | 76 |
| 5 trillion | 1,161.5 | 95 | 5 | 190 |

Index placement dominates. The 255-server schema ceiling still contains these lower bounds, with less margin in the mirrored 5-trillion case. These numbers replace the earlier 18/35/86 sketch only as a different planning model. Neither sketch is a measured fleet.

One node cannot own the indexes of a 70-billion-record corpus on the planning NVMe budget. **Calculated.**

---

## 13. Throughput and concurrency model

The 4,000/s requirement is durable membership ACK rate. Queue admission, journal append, and in-memory locator insert are not that rate.

### 13.1 Measured evidence

All figures below are **Measured**, previously, on CHRIS-PC, not on the planning server. This reassessment did not rerun them.

| Workload | Result |
|---|---|
| Durable ACK, one group | 7.61/s |
| Four concurrent producers | 15.6/s |
| Locator store insert | about 457/s |
| Locator RAM index | 12.8 MB / 20,003 memberships |
| Group-less lookup, one membership | 63.1/s including catalogue and RPC |

These measurements prove the current path is far below 4,000/s. They do not prove that a redesigned path can reach 4,000/s. Target-server capability is **Unverified**.

### 13.2 Calculated physical headroom

| Quantity | Value | Class |
|---|---|---|
| 8,000 planning frames/s × 202 B | 1.616 MB/s sequential | Calculated |
| 8,000 locator planning frames/s × 92 B | 0.736 MB/s | Calculated |
| One grant of 100,000,000 at 8,000/s | about 3.5 hours | Calculated |
| 8,000 uniqueness probes/s × 4 cold 8 KiB pages | 32,000 page reads/s, 256 MB/s | Calculated hypothetical |

Disk bandwidth is not the limiter. Flush latency, random index IOPS, RPC, locks, and MySQL are the candidate limiters. **Inferred.**

### 13.3 Workload-by-workload limiting resources

Limits for the **current** implementation are inferred from source and Stage 8 measurements. Limits for a **redesigned** path are hypotheses until measured.

| Workload | Current limiter | Redesign limiter hypothesis |
|---|---|---|
| 4,000/s across many groups | Publisher single worker, MySQL, per-commit fences, 7.61/s measured | Tail group-commit flush, uniqueness IOPS, locator RPC |
| 4,000/s on one group | Same, plus one tail | One tail writer can be enough; uniqueness must be group-wide |
| 8,000/s across many groups | Same | Same as 4,000/s with less margin |
| 8,000/s on one hot group | Same; one tail | Tail fsync and group uniqueness IOPS |
| Mixed new and AlreadyPresent | Partition lookup plus locator confirm | Identity index hit plus locator confirm |
| Cross-post-heavy | Per-membership serial publication; up to 256 memberships per article | Fan-out to many tails; locator still one shard per Message-ID |
| Concurrent Message-ID lookups | MySQL owner resolution plus locator RPC; locator `_gate` | Locator NVMe IOPS and RPC |
| Concurrent range queries | RAM serving snapshot; unbounded default range; D8 absent | Partition index I/O and payload reads; windowing |
| Concurrent checkpoint | Full snapshot rewrite of sidecars | WAL checkpoint I/O versus ingest flush |
| Rebuild/movement during ingest | Full membership arrays; current movement quiesces locator writes | Streaming copy; ingest continues on other partitions; moved unit quiesced |

CPU, allocation, and GC on the complete path were not measured here. **Unverified.**

RPC without correlation ids allows one in-flight request per connection and 32 connections per endpoint. At 8,000 memberships/s that pool can work if each call carries a batch, and cannot work if each membership is a separate round trip. **Inferred.**

### 13.4 What must not be extrapolated

Do not extrapolate 7.61/s or 457/s to 70 billion records. Do not extrapolate in-memory AlreadyPresent rates of millions per second to durable disk indexes. Do not treat loopback as remote locator latency.

---

## 14. Recovery, rebuild, and maintenance model

Where an objective is not already accepted, this section records it as a decision required.

| Operation | Memory bound | I/O | Scaling | Ingest | Queries | Unavailable when |
|---|---|---|---|---|---|---|
| Normal startup | Configured caches and WAL replay buffers | Read checkpoint, replay WAL | Proportional to WAL since checkpoint, not history | After owned units recover and fences are live | After units are published ready | Catalogue unreachable; checkpoint missing and WAL insufficient; fence lost |
| Unclean restart | Same | Same, plus torn-tail truncate | Same | Same | Same | Corrupt complete record; watermark ahead of log |
| WAL replay | Bounded by WAL size | Sequential | WAL length | Blocked on that unit | Blocked or fail closed on that unit | Replay cannot reach a consistent watermark |
| Checkpoint creation | Bounded buffers | Sequential write of compact index or snapshot | Index size of that unit | Should continue | Should continue | Disk full; checkpoint I/O error |
| Checkpoint interruption | Same | Discard incomplete checkpoint | — | Continues from previous checkpoint | Continues | Neither checkpoint nor WAL is consistent |
| Corrupt index detection | Bounded | Checksum or generation mismatch | Index size if verified fully | May continue if authority is intact | Fail closed for affected keys or rebuild | Authority ambiguous |
| Index reconstruction | Streaming | Sequential log scan, sequential index write | Partition or shard size | Other units continue; this unit fail closed or ingest-paused | Fail closed for this unit | Authority log unreadable |
| Full partition rebuild | Streaming | Sequential | Partition size | Partition ingest paused | Partition queries fail closed | Log unreadable |
| Locator rebuild | Streaming | Read source partitions, write shard | Shard membership count | Locator writes fail closed | Group-less lookup fail closed | Rebuild incomplete or unverified |
| Partition movement | Streaming copy buffers | Sequential copy | Partition size | Source ingest paused at switch | Source or destination unavailable during switch | Switch cannot fence |
| Disk exhaustion | — | Writes fail | — | Fail closed | Reads may continue | No durable space for ACK |
| Node loss | — | — | Partitions and shards on that node | Tails on that node stop | Ranges on that node fail closed | Until restore; no replica exists |
| Ownership/fence loss | — | — | That unit | Writes fail closed | Reads fail closed if owner unknown | Fence not live |
| MySQL outage | — | — | Fleet writes | Fail closed | Placement-dependent reads fail closed | Primary unreachable |

**Accepted:** no last-known-good ownership; no replica promotion; backup/restore required before production ingest.

**Decision required:** numeric recovery-time objectives for startup, unclean restart, partition rebuild, locator rebuild, and movement. This document does not invent approved minute targets.

Ordinary restart must not scan the entire historical dataset. Current open does scan it. **Verified in source.**

---

## 15. Failure-mode analysis

| Failure | Required behaviour | Current behaviour | Class |
|---|---|---|---|
| MySQL primary down | Writes fail closed; no stale owner | Live reads; fail closed | Verified in source |
| Stale partition owner after generation switch | Append rejected | Fence and generation checks exist; per-commit lock | Verified in source |
| Locator shard unavailable | Membership ACK fails; lookup is not NotFound | Fail closed | Verified in source |
| Duplicate Message-ID on the same tail | AlreadyPresent or conflict | Tail-local identity | Verified in source |
| Duplicate Message-ID after tail advance | Must not assign a second number | Publication lookup is tail-local | Verified in source |
| Locator conflict after duplicate partition write | Fail closed; no silent overwrite | Locator throws conflict | Verified in source |
| Torn log tail | Truncate unacknowledged suffix | Implemented | Verified in source |
| Complete corrupt frame | Fail closed | Implemented | Verified in source |
| Disk loss of one node | Those intervals unavailable | No replica | Accepted Decision 5 |
| Query of unavailable range | Fail closed, not empty success | Serving of missing local data fails; D8 aggregation absent | Verified in source |
| Checkpoint crash | Recover previous checkpoint + WAL | Current checkpoint rewrites snapshots | Verified in source |
| Rebuild during lookup | Unavailable, not empty | Rebuild exists at small scale | Verified in source |
| Hash collision | Candidates verified by exact octets | Fingerprint is a filter | Verified in source |
| Article number above 2^32 or 2^48 | Stored and compared as `ulong` | OverviewDB limits now `ulong.MaxValue` | Verified in source |
| `server_id` above 255 | Cannot register | Schema rejects | Verified in source |
| Count above `int.MaxValue` or `u32` | Must not wrap | Current counts wrap or cannot represent | Verified in source |
| Publisher crash after partition write, before locator | Retry repairs locator | Designed; small-scale tests | Verified in source; scale Unverified |

---

## 16. Unresolved decisions

| Decision | Why it is open |
|---|---|
| Uniqueness option U1 or U2 | Group-wide uniqueness is required; authority of the locator is an accepted contract |
| Whether D6-2 remains membership-plus-locator before ACK | Changing it changes lookup-after-ACK |
| Held fence lifetime versus per-commit `GET_LOCK` | Decision 4 allows an equivalent fence; implementation is open |
| Authoritative membership encoding, including article number and producer fields | Current log omits them |
| Partition identity index structure | B+tree versus disk hash; overflow and uniqueness unproven |
| Article-number index structure | Packed file versus B+tree |
| Locator index structure | B+tree proposal unaccepted; hash-file alternative unmeasured |
| Page size, separator encoding, overflow | Worst-case keys are 518 bytes in the proposal |
| Physical partition size | Controls query fan-out and node placement |
| Locator shard count and growth rule | 256 seed shards will not hold trillions of references |
| `server_id` ceiling of 255 | Schema limit |
| NVMe mirroring versus independent index volumes | Changes usable capacity by about half |
| Overview-log media by node role | Hot tail versus cold sealed |
| Recovery-time objectives | Not specified |
| Query/ingest fairness budgets | Not specified |
| Publisher parallelism versus producer-sequence order | Current pool is one worker |
| RPC correlation identifiers | Current protocol has none |
| Production corpus field lengths | No measurements |
| Backup/restore | Still required before production ingest |
| Target-server 4,000/s and 8,000/s | Unmeasured |
| D8 | Not authorised |

### Smallest experiments needed before freezing storage engines

1. Measure target-server installed RAM bytes, NVMe and SATA capacities, and flush latency.
2. Measure production overview field-length percentiles, or adopt explicit worst-case planning lengths.
3. On the target NVMe, insert unique variable-length keys at 8,000/s into a B+tree and into a disk hash file, with the dataset larger than RAM, and record p99 latency, occupancy, and crash recovery.
4. Measure group-commit durable ACK of one authoritative membership write plus one locator write, without MySQL per membership.
5. Measure windowed article-number range reads from an immutable sealed segment.

Until those exist, B+tree versus hash file is not a closed choice. Append-log authority, disk-backed indexes, group-wide uniqueness, and MySQL-off-the-data-path are closed by the requirements and the source defects.

---

## 17. Implementation sequence

Implementation is not authorised by this document. If a later decision accepts a replacement, the safe order is:

1. Freeze requirements, uniqueness option, ACK semantics, and recovery objectives.
2. Define authoritative membership encoding and 64-bit formats.
3. Implement disk-backed partition authority, identity index, and article-number index, with checkpoint recovery.
4. Implement disk-backed locator index and streaming rebuild.
5. Move uniqueness to the chosen group-wide rule.
6. Replace per-commit MySQL fences with held ownership contexts that still fail closed.
7. Parallelise publishers without breaking per-stream order.
8. Implement windowed logical-group query primitives. D8 commands remain a later authorised phase.
9. Implement streaming movement.
10. Implement backup/restore.
11. Measure the workloads in section 13 on the target server.
12. Only then consider production ingest.

D8 remains untouched. Production ingest remains gated.

---

## 18. Objective acceptance criteria

OverviewDB is acceptable for the stated requirements only when all of the following are demonstrated on intended hardware, not inferred from this document:

1. Sustained durable membership ACK rate of at least 4,000/s, including the hot-group workload.
2. Measured headroom toward 8,000/s, or a written remaining-bottleneck statement.
3. Process memory stays inside the configured node budget as record count grows past cache size.
4. Ordinary publication and lookup issue no per-membership MySQL queries.
5. MySQL outage fails closed and never authorises a write from stale ownership.
6. Restart opens checkpoints and replays bounded journals.
7. Rebuild and movement run with bounded memory and streaming I/O.
8. Crash at each persistence boundary preserves the accepted ACK meaning.
9. Exact identity, `ulong` article numbers, fencing, and fail-closed lookup hold.
10. A Message-ID already stored in a sealed partition of the same logical group cannot receive a second article number.
11. Logical-group queries spanning partitions return windowed overview records.
12. Ingest and queries have explicit fairness.
13. No 32-bit record, membership, sequence, offset, or index-count ceiling remains.
14. No operation silently materialises an entire shard, partition, logical group, or dataset.
15. Scale tiers that the available hardware can run have actually run, including a corpus larger than cache.
16. Backup/restore exists before production ingest.
17. Capacity planning uses measured field lengths or explicitly accepted worst-case lengths, and uses a measured RAM size.
18. Node placement keeps random indexes on media whose IOPS have been measured at the target rate.

---

## Final engineering judgement

1. **Can current OverviewDB store and serve trillions of overview records?** No.
2. **Can current indexes remain memory-resident at 70 billion records?** No.
3. **Is MySQL sustainable?** Yes as the placement control plane. No as a membership database or per-membership coordinator.
4. **Is an OverviewDB-owned store sustainable?** Yes in a redesigned, sharded, disk-indexed form. No in the current form.
5. **Is the partition-plus-locator model fundamentally wrong?** The split matches the query shapes. Tail-local uniqueness, redundant durable copies, and RAM indexes make the current realisation wrong.
6. **Is the B+tree proposal the architecture?** No. It is an unaccepted index sketch.
7. **What must happen before more implementation?** Decide uniqueness authority, freeze durable formats, and measure the smallest disk-index experiments. Do not continue D8. Do not treat capacity sketches as proof.

The current working tree was preserved. This reassessment created only this file. Production code, tests, schemas, configuration, and existing OverviewDB documents were not modified. No benchmark or test was executed. Production corpus percentiles, target-server memory size, and target-server durable throughput could not be obtained.

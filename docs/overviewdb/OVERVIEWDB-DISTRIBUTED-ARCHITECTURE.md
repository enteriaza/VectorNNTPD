# OverviewDB distributed architecture

**Date:** 2026-12-24
**Status:** Accepted architecture baseline. D0 Decisions 1–7 were explicitly approved on 2026-12-24. The review record is [`OVERVIEWDB-D0-ARCHITECTURE-ACCEPTANCE.md`](OVERVIEWDB-D0-ARCHITECTURE-ACCEPTANCE.md). The accepted decisions are in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md). D1 local serving indexes are authorised. D2 and later phases are not authorised by that acceptance. No protobuf contract, journal format, or OverviewDB consumer is changed by D0 acceptance.

**D6 contract note, 2026-12-24.** Accepted decisions D6-1, D6-2, D6-3, R1, R2, R3, R4, and R5 govern locator scope and D6 implementation topology. D6 implements the locator and group-less Message-ID resolution. D8 implements NNTP `OVER <message-id>`. Membership ACK waits for the durable locator entry, including remote shard-owner confirmation when required. Locator entries store `PartitionId`. Partition and locator fencing are independent. Shard movement quiesces the source before catch-up and switch. Rebuild covers every authoritative historical partition and fails closed while incomplete. Grouped `Present` is not journal `Committed` after D6. D9 owns partition movement and split-driven locator-reference updates. Where this draft still describes RabbitMQ queue completion, unimplemented locator shards, or `OVER <message-id>` as current Reader behaviour, the D0 register, D6 decisions, and D1–D5 phase documents govern. This draft is not rewritten here.

This document is the target architecture for a horizontally scalable OverviewDB. It supersedes the implemented assumption that every newsgroup belongs to one ownership partition on one local store. Current local storage, publisher journal, and host behaviour remain described by [`OVERVIEWDB-ARCHITECTURE.md`](OVERVIEWDB-ARCHITECTURE.md), [`OVERVIEWDB-INGESTION-CONTRACT.md`](OVERVIEWDB-INGESTION-CONTRACT.md), and [`OVERVIEWDB-STORAGE-FORMAT.md`](OVERVIEWDB-STORAGE-FORMAT.md). Retention of Phase E1 work is assessed in [`OVERVIEWDB-PHASE-E1-ASSESSMENT.md`](OVERVIEWDB-PHASE-E1-ASSESSMENT.md). Decisions are recorded in [`OVERVIEWDB-DISTRIBUTED-DECISIONS.md`](OVERVIEWDB-DISTRIBUTED-DECISIONS.md). The ordered implementation plan is in [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md).

## 1. Purpose and scale

OverviewDB stores overview catalogue records used by NNTP `GROUP`, `LISTGROUP`, `NEXT`, `LAST`, `OVER`, `XOVER`, `HDR`, and `XHDR`, and it resolves article numbers to Message-IDs so ReaderService can fetch article bodies from the Storage fleet.

The design must operate when one logical newsgroup, for example `alt.binaries.boneless`, contains on the order of 70 billion overview records. That cardinality cannot live on one server, in one local partition, or in one in-memory catalogue.

The architecture keeps these concepts separate:

- a logical NNTP newsgroup
- a logical storage partition
- a physical OverviewDB server

A newsgroup may span many partitions. A partition has one stable identity and a location that can change. A server hosts many partitions. NNTP clients continue to see one newsgroup.

Replication is outside this architecture. Each accepted membership has one locally durable copy. Backup and restore remain operational recovery, as in the current single-copy design.

## 2. Current implementation inventory

Inspection of branch `overviewdb` at commit `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c` and the uncommitted OverviewDB working tree established the following.

### 2.1 Implemented and usable as local building blocks

| Area | Current behaviour |
|---|---|
| Local partition log | `DurableAppendLog` is a single-writer durable append log with 256 MiB default segments, torn-tail truncation, and fail-closed complete-frame corruption. |
| Local ingest | `OverviewPartition.IngestAsync` admits a batch, group-commits, validates producer sequences, expands each article to one record per newsgroup, recognises exact `(group_id, Message-ID)` duplicates, and acknowledges after local durability. |
| Producer sequences | `producers.ovps` stores last accepted sequence and last batch CRC per producer. A new producer starts at 1. Gaps, regressions, and mismatched last-range retries are rejected. |
| Article numbers | Historical `FinaliseAsync` assigns chronological numbers. After publication, `NumberAppendedRecords` assigns the next number in log order. Numbers are never reused. D1 stores and serves the accepted unsigned 64-bit range through `ulong.MaxValue`. |
| Identity | Exact Message-ID octets plus local `group_id`. XxHash3 fingerprint is a filter only. Identity pages are 20-byte entries and store an unsigned 64-bit article number. After publication, lookup uses the rebuilt identity index and exact Message-ID verification. |
| Local layout | `partitions/{partitionId:x16}/` holds `log/*.ovlg` and sidecars. `OverviewStore` opens partitions on first use and recovers existing local directories. |
| Publisher journal | Common `OverviewPublisherJournal` persists `producer.id` and append-only `journal.ovdj`. Sequence assignment and payload persistence are one durable append. Recovery republishes pending submits. |
| Schema version 2 | `OverviewArticleV1` carries `producer_id` and `producer_seq`. Canonicalisation is explicit. Expiration is omitted. |
| Reader/Transit handoff | After spool acceptance, both hosts journal the article and publish to `overviewdb.queue` with an ordered single stream. |
| OverviewDB host | Lifecycle, MySQL shared RabbitMQ configuration, Common connection, and `overviewdb.queue` declaration are implemented. The host does not consume. |

### 2.2 Documented, partially implemented, or placeholder

| Area | State |
|---|---|
| Compressed `OVBL` serving blocks | Codec exists. This establishment does not publish compressed serving segments. |
| Identity snapshot `identity.ovix` | Written after publication. Recovery rebuilds the identity index from the log and catalogue, then rewrites the snapshot. Published lookup uses that index. |
| `TryGetByArticleNumber` / `QueryRange` | Ordered article-number index lookup and bounded inclusive window walk. Overview fields are loaded from the log for each hit. |
| Reader `GROUP` | Uses the MySQL `nntpgroups` snapshot watermarks. It does not query OverviewDB. |
| Reader `ARTICLE`/`HEAD`/`BODY`/`STAT` by Message-ID | Fetches bodies from Storage or BackFiller. Numeric and omitted forms do not resolve through OverviewDB. |
| Reader `OVER`, `LISTGROUP`, `NEXT`, `LAST`, `HDR` | Placeholders that return `500 Command not implemented`. |
| Reader `XOVER`, `XHDR` | Advertised in HELP. `NntpVerbClassifier` does not recognise these verbs. |

### 2.3 Hypothetical or unimplemented

- OverviewDB RabbitMQ consumer, ingest ACK, poison topology
- Multi-partition routing beyond publisher partition `1`
- Cross-machine ownership, fencing, split, and migration
- Distributed range aggregation
- Global Message-ID locator
- Reader overview query client
- Numbered serving over a partition larger than process memory

### 2.4 Assumptions that no longer hold

The current architecture and E1 publisher treat these as true:

1. Each newsgroup belongs to one ownership partition.
2. Every newsgroup belongs to partition `1`.
3. One logical article is one producer sequence and one payload, expanded inside that one partition.
4. One OverviewDB process owns every local partition directory under one data root.
5. The in-memory record list is an adequate catalogue for lookup and range query.
6. Article numbers can be assigned independently by whichever local partition first sees the group.

Those assumptions fail the scale requirements in this document.

## 3. Logical data model

The logical model is independent of servers and of RabbitMQ.

### 3.1 Identities

| Concept | Identity | Notes |
|---|---|---|
| Logical article | Exact canonical Message-ID octets. `ArticleId` remains the 32-byte BLAKE3 of those octets. | One article has one Message-ID on every membership. |
| Newsgroup | Canonical lowercase name octets. A stable `NewsgroupId` is allocated once in the placement catalogue. | Partition-local sequential `group_id` values are a local encoding only. |
| Membership | `(NewsgroupId, Message-ID)` | RFC 3977: one number per article per newsgroup; the same article may have different numbers in different newsgroups. |
| Article number | Unsigned integer unique within one newsgroup | Increasing, never reused. Gaps are allowed. |
| Physical overview record | One membership stored on one partition | Carries overview fields needed to answer `OVER` without contacting another partition. |
| Logical partition | Stable 64-bit `PartitionId` | Directory name remains `{partitionId:x16}`. Identity does not change when the hosting server changes. |
| Physical server | OverviewDB host identity and query endpoint | Hosts zero or more partitions. |
| Producer identity | Persistent non-zero 64-bit `ProducerId` of one Reader or Transit installation | Unchanged from E1. |
| Producer sequence | Contiguous `uint64` on one `(ProducerId, PartitionId)` stream | Starts at 1 on each partition stream. |
| Ownership | `(PartitionId, Generation, ServerId)` | Generation fences stale writers. |

### 3.2 Relationships

```text
Logical article 1 ──< membership >── 1 Newsgroup
Membership     1 ──  1 article number in that newsgroup
Membership     1 ──  1 physical overview record
Newsgroup      1 ──< partition covering a contiguous article-number interval
Partition      1 ──  1 current owner server, generation N
Producer       1 ──< partition stream >── sequences
Logical submission 1 ──< membership operation >── partition streams
```

A logical article that lists three newsgroups creates three memberships. Those memberships may reside on three partitions and three servers. The Message-ID is the join key. There is no requirement that the three newsgroups share a server.

### 3.3 Where metadata lives

Each physical overview record stores the overview fields required by RFC 3977 `OVER`: Subject, From, Date, Message-ID, References, `:bytes`, `:lines`. Cross-posted articles therefore duplicate those fields once per membership.

That duplication is required. A range query for one newsgroup must be answerable from the partitions that cover that newsgroup. A global article table consulted on every `OVER` line would create a second distributed lookup proportional to result size.

The article body remains outside OverviewDB. Reader retrieval by Message-ID continues to use the Storage fleet and BackFiller path already implemented in `Article`.

A Message-ID locator stores only `(Message-ID → list of memberships)`. It does not store overview text.

### 3.4 Suitability of the current `IngestionRecord`

Current `IngestionRecord` is article-level and carries `Newsgroups[]`. `OverviewPartition.ExpandNewRecords` then writes one log frame per newsgroup **inside one partition**.

That expansion remains correct only while every named newsgroup is owned by the receiving partition. After groups are split across partitions, expansion belongs at fan-out time:

1. The publisher still accepts one logical article.
2. Routing produces one membership operation per newsgroup.
3. Each receiving partition stores one membership record for the one newsgroup it owns, or for a colocated set of small newsgroups if that later packing is adopted.

The first distributed increment keeps **one partition = one newsgroup + one article-number interval**. Small newsgroups occupy one partition each. A server hosts many such partitions. Packing many tiny groups into one partition is an operational optimisation, not a scale requirement.

## 4. Partitioning within a newsgroup

### 4.1 Selected strategy: article-number range partitions, with a Message-ID locator hashed only for lookup

Each logical partition of a large newsgroup owns a contiguous inclusive article-number interval `[RangeLow, RangeHigh]`.

- The **tail** partition is the unique open writer for that newsgroup. It accepts new memberships and allocates the next article numbers from its current grant.
- **Sealed** partitions cover earlier intervals. They serve reads. They do not allocate new numbers.
- Late-arriving articles receive numbers from the current tail. They are not inserted into sealed intervals. RFC 3977 requires later arrivals to receive higher numbers than earlier arrivals; tail allocation preserves that rule.

NNTP range queries map onto the partitions whose intervals overlap the requested range. Query fan-out is proportional to the number of overlapping partitions, not to the size of the newsgroup.

A Message-ID locator is sharded by hash of the Message-ID. Hashing is used only for that locator. Overview records themselves stay range-partitioned so `OVER 1-` and `LISTGROUP` remain ordered scans.

### 4.2 Why range partitioning is the primary key

NNTP overview access is dominated by article-number order: `GROUP` watermarks, `LISTGROUP`, `NEXT`, `LAST`, `OVER range`, and numeric `ARTICLE`. Article-number intervals make those operations local to the covering partitions.

Hash placement of overview records by Message-ID would spread one `OVER` range across every partition of the group. A 70-billion-record group would then require a bounded merge of an unbounded number of sources, or a full gather. Adding servers would also relocate a large fraction of existing records.

Hybrid placement is used only where the access key is different: Message-ID lookup without a selected group, and `OVER <message-id>`.

### 4.3 Range lifecycle

| Event | Behaviour |
|---|---|
| Range allocation | The catalogue grants the tail a contiguous block, for example 100 million numbers. Grant size is an operational parameter, not a measured optimum. |
| Local allocation | The tail assigns `next_article_number` and persists it with the membership. |
| Range exhaustion | The tail requests a further grant, or the catalogue seals the tail and opens a new tail with the next block. |
| Capacity exhaustion | The catalogue seals the tail even if unused numbers remain. Unused granted numbers become gaps. |
| Split of a sealed interval | The interval is divided at an article-number boundary. Records keep their numbers. Two child partitions replace the parent after copy and fence. |
| Out-of-order or late arrival | The membership is appended to the current tail and numbered in durable log order. |
| Gaps | Abandoned grants, sealed unused tails, and later retention holes are skipped by `NEXT`/`LAST`/`LISTGROUP`. |
| Ownership change | `PartitionId` stays the same. `Generation` increments. The new owner serves the same interval. |

A partition interval may be larger than one grant. Grants are an allocation device. The partition interval is the read-coverage device. After a tail is sealed, its `RangeHigh` becomes the highest number it actually assigned, and unused grant space is not advertised as belonging to a later partition.

## 5. Global article-number allocation

### 5.1 RFC constraints used by this design

From local RFC 3977:

- Article numbers are unique within a newsgroup on one server.
- An article must not have two numbers in the same newsgroup.
- Numbers must be issued in arrival order: later arrivals receive higher numbers.
- The server should allocate the next sequential unused number.
- `GROUP` reports the first and last existing article numbers and an estimate that is at least the true count and at most `high - low + 1`.
- After `GROUP`, new articles may appear only with numbers greater than the reported high water mark.

RFC 3977 also states that article numbers MUST lie between 1 and 2,147,483,647, that servers MUST NOT send larger values, and that article-number tokens MUST NOT exceed 16 digits (`article-number = 1*16DIGIT`). Those are distinct constraints. A server that emits article numbers above 2,147,483,647 is not strictly conformant to the current RFC numeric limit. A server that emits 17-to-20-digit tokens is not strictly conformant to the current RFC token grammar. The RFC also notes that the 31-bit limit is likely to be raised later and advises wider internal types.

Internal representation and NNTP wire representation are separate. The architecture uses unsigned 64-bit internally. Full unsigned 64-bit values require up to 20 decimal digits on the wire.

The 31-bit limit is not treated as a practical architectural ceiling for VectorNNTP. Commercial providers have historically emitted larger article numbers. Astraweb `GROUP` responses for `alt.binaries.boneless` include high-water marks `2211137611` (2009), `4804959971` (2011), and `10237407092` (2013). A 2009 readers-list report states that Giganews had already crossed `2^31-1` on that group; a recovered Giganews `GROUP` transcript with a high-water mark above five billion was not available. Apache Commons Net NET-298 records a `LIST` high-water mark of `2705422467` and the need to use `LONG` rather than `INT`. That evidence is historical only. Evidence and caveats are in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md).

**Accepted decision, explicit product approval 2026-12-24.** Use full unsigned 64-bit article numbers, canonical `.NET` type `ulong`, maximum `ulong.MaxValue` (`18,446,744,073,709,551,615`). Allocation, grants, partition boundaries, watermarks, indexes, queries, APIs, and durable storage preserve that full range. On the NNTP wire, VectorNNTP supports that same range as an explicit protocol extension, including tokens of up to 20 decimal digits. Full 64-bit wire support is not strict RFC 3977 conformance.

D1 implements the OverviewDB storage and serving side of that accepted decision. Reader and Transit `NntpArticleNumber.IsSyntax` still accept `1*16DIGIT`. `NntpArticleTxFraming.ArticleNumber` is signed `long`. `NewsgroupRecord` watermarks are already `ulong`. Numeric overview commands are not implemented. Live `nntpgroups.count_high` / `count_low` column types are undeclared in checked-in DDL. Those remaining gaps belong to later phases.

Clients that store article numbers in signed 32-bit integers can still fail. Clients that accept only 16-digit tokens will reject 17-to-20-digit article numbers. Historical provider behaviour does not establish universal client compatibility. Splitting one logical group into multiple NNTP groups merely to remain inside 31 bits is not part of this proposal. No 48-bit architectural ceiling is retained.

### 5.2 Contiguity

Article numbers must be unique and strictly increasing in allocation order. They need not be contiguous. Gaps from abandoned grants are acceptable and already occur in production NNTP servers after cancellation or failed allocation.

### 5.3 Allocation protocol

There is one catalogue row per newsgroup:

- `NewsgroupId`
- `TailPartitionId`
- `NextUnallocated` — first number not yet granted
- `GrantSize`

There is one catalogue row per partition, including:

- `PartitionId`, `NewsgroupId`
- `RangeLow`, `RangeHigh` (sealed) or open tail marker
- `GrantLow`, `GrantHigh`, `NextArticleNumber`
- `ServerId`, `Generation`, `State`

**Protocol**

1. Only `TailPartitionId` may allocate new numbers for the newsgroup.
2. The tail allocates locally while `NextArticleNumber <= GrantHigh` and local capacity remains.
3. Each assignment is durable on the partition log and catalogue sidecar before ingest acknowledgement.
4. When remaining grant or capacity falls below a configured threshold, the tail asks the catalogue to extend or advance.
5. The catalogue performs one atomic update:
   - confirm the requester is the current tail at the current generation
   - if the same partition continues, grant `[NextUnallocated, NextUnallocated + GrantSize - 1]` and add `GrantSize` to `NextUnallocated`
   - if the partition must seal, set `RangeHigh` to the last assigned number, mark the partition sealed, create a new tail `PartitionId`, grant the next block, and set `TailPartitionId` to the new partition
6. Numbers in a grant that are never assigned are never reused.
7. A crash after the catalogue grant and before the tail persists the new grant is recovered by the tail reading its catalogue row. A crash after local assignment recovers `NextArticleNumber` from the partition sidecar, as `catalogue.ovct` already does locally.

No per-article catalogue write is required.

### 5.4 High and low water marks

- Low water mark: lowest existing article number in the newsgroup. With no retention deletion, this is the first assigned number still present, normally `1` unless early grants were entirely abandoned.
- High water mark: highest existing article number. This equals the last number assigned by the current or most recent tail, unless that last article has been removed.
- Estimate: `high - low + 1`, matching current `NewsgroupRecord` behaviour and RFC 3977’s permitted estimate. An exact count would require summing partition counts and is optional later.

`GROUP` reads these values from a cached newsgroup summary maintained by the catalogue from partition summaries. It does not scan 70 billion records.

### 5.5 Interaction with split and migration

Split and migration copy records and preserve article numbers. Allocation state stays with the current tail. A sealed partition split does not allocate numbers. Moving the tail copies the open partition, fences the old generation, and continues `NextArticleNumber` on the new owner.

## 6. Multi-newsgroup fan-out

### 6.1 Model

A logical article is journalled once. Fan-out then creates one membership operation per canonical newsgroup.

Recommended path:

1. Reader or Transit accepts the article and journals the logical submission, as E1 does today.
2. The publisher resolves each newsgroup’s current tail from a cached placement map. Fan-out stays on the publisher so ingest throughput can grow with partition streams.
3. For each tail partition, the journal assigns the next sequence on that `(ProducerId, PartitionId)` stream and durably records a membership operation.
4. Each membership is published to that partition’s durable queue.
5. The owning partition allocates the article number at durable ingest, unless the membership already exists.
6. Retry of the same membership uses the same producer identity, partition, sequence, and payload. Exact Message-ID recognition returns the original number and does not allocate a second number.
7. The logical submission is complete when every frozen membership is durable on its owning partition or confirmed already present. RabbitMQ confirmation is not OverviewDB membership durability. D5 records this production rule in [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md).

Article numbers are assigned **after** fan-out, by the tail partition. The publisher does not pre-allocate numbers. Pre-allocation would require a second durable map and a second recovery path for numbers that the partition must still honour on retry.

A separate global coordination record per article is unnecessary. The publisher journal is the durable fan-out record. The partition log is the durable membership record.

### 6.2 Partial multi-newsgroup ingestion

Example: partition A commits, partition B is unavailable, the publisher restarts.

- A’s membership is durable. Retry of A is an identity duplicate and keeps A’s article number.
- B’s membership remains pending in the journal, or remains on B’s durable queue if already confirmed.
- Recovery republishes B with B’s original sequence and payload.
- A is not asked to allocate a new number.

If B’s partition moved while B was unavailable, placement refresh routes the retry to the new owner of that same `PartitionId`. The membership identity is `(newsgroup, Message-ID)`, so the new owner still recognises a duplicate if the old owner had already committed.

**Accepted Decision 3, explicit product approval 2026-12-24.** Tail seal-and-advance creates a new `PartitionId`. A membership already journalled to the old tail must still be ingestible on that old partition after seal, or the frozen retry is lost. Move and seal are different operations. The accepted drain rule is Decision 3 in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md).

### 6.3 Independent partition streams

E1 uses one sequence stream and one ordered publisher because every article targeted partition `1`. Distributed ingest uses one sequence stream per partition. Streams progress concurrently. Order is required only within one partition stream, because `OverviewPartition` rejects sequence gaps.

## 7. Durable ingestion and producer sequencing

The delivery model remains at-least-once with idempotent ingest.

Publisher acceptance is a durable journal append. RabbitMQ confirmation means the broker accepted the bytes. OverviewDB acknowledgement means the membership is durable on the owning partition.

Required extensions:

- Journal format version that permits more than one `PartitionId` and more than one sequence cursor.
- Logical submission identity linking membership operations to one Message-ID.
- Membership payload that names exactly one newsgroup, or a later schema that carries partition and membership identity.
- Per-partition publisher queues so competing consumers cannot break sequence order.
- Consumer ACK only after successful `IngestAsync` on the current generation.

Until ingest ACK exists, E1’s rule still holds: a publisher confirm is not OverviewDB ingestion. Durable quorum queues plus consumer redelivery cover broker-accepted memberships after the publisher has compacted a confirm. The journal remains the recovery source until confirm.

## 8. Distributed read architecture

ReaderService is the NNTP aggregator. OverviewDB servers answer partition queries. Clients never see partition identities.

### 8.1 Placement cache

Each Reader caches:

- newsgroup summary: existence, posting status, low, high, estimate
- ordered partition list for the group: `PartitionId`, interval, server endpoint, generation
- locator shard map

The cache is refreshed from the placement catalogue. A generation or location change invalidates affected entries.

### 8.2 Command paths

| Command | Resolution | Routing | Merge / result |
|---|---|---|---|
| `GROUP` | Newsgroup summary | None, or a summary RPC if the cache is cold | `211` with low, high, estimate. Select the group. |
| `LISTGROUP` | Selected or named group; range or `1-` | Partitions overlapping the range, in interval order | Stream article numbers in ascending order. Gaps omitted. |
| `OVER` / `XOVER` range | Selected group and range | Same covering partitions | Stream overview lines in article-number order. |
| `OVER <message-id>` | Locator shard | The partitions named by the locator memberships, or the selected group’s membership | One overview line, or `430`. |
| `HDR` / `XHDR` | Same as `OVER` | Same covering partitions | Same order, selected header. |
| `ARTICLE` / `HEAD` / `BODY` / `STAT` by number | Covering partition for that number | One partition lookup to Message-ID, then existing Storage/BackFiller body fetch | Numeric miss is `423`. |
| Same commands by Message-ID | Existing Storage lookup may remain the body path | OverviewDB is required when a group-relative number must be shown | Message-ID miss remains `430`. |
| `NEXT` / `LAST` | Current number in selected group | Current partition, then the adjacent partition in interval order | Next or previous existing number. `421` at the ends. |
| Message-ID lookup without a group | Locator shard | Locator, then optional membership fetch | Used by `ARTICLE <message-id>` and `OVER <message-id>`. |

Range queries are paginated. A Reader requests a bounded window, for example a serving-block or a configured maximum line count, then continues. A partition returns at most that window. The Reader never loads a newsgroup, and never asks every partition for every record.

Unbounded `LISTGROUP` with no range is equivalent to `1-` in RFC 3977. At 70 billion articles the server must stream and the client must be prepared for a long multi-line response. Internal execution remains windowed.

### 8.3 Ordering, gaps, and unavailability

Each partition returns records in article-number order. Because intervals do not overlap, the Reader concatenates partition windows in interval order.

Missing numbers are omitted. They are not invented.

If a covering partition is unavailable, the command fails closed with a temporary failure (`400` or the existing Reader temporary-failure code). The Reader does not skip the partition and return a partial range as if it were complete.

### 8.4 Consistency while partitions move

During copy, readers continue to use the source generation. After the catalogue switches location and increments generation, readers use the destination. Dual serving is unnecessary if the source remains readable until the switch and the destination is complete before the switch.

Writes during move are fenced by generation. A write that arrives at the old owner after the switch is rejected and retried against the new owner.

### 8.5 Current storage API

D1 replaced the local linear scans:

- `TryGetByArticleNumber` uses the article-number index.
- `QueryRange` walks a bounded inclusive window in article-number order. The three-argument overload still returns the full requested local range; the four-argument overload caps the window.
- `TryGetByMessageId` requires a group name and, after publication, uses the identity index with exact Message-ID verification.
- There is still no distributed pagination, interval metadata, or generation check. Those belong to later phases.

The local log, identity definition, and serving codec remain valid. Compact locators stay in memory. Overview payloads are read from the log.

## 9. Placement, ownership, and fencing

### 9.1 Catalogue

A placement catalogue, stored in MySQL beside the existing NntpDB dependency, records:

- servers and query endpoints
- newsgroups and tail partition
- partitions: identity, newsgroup, interval, grant, next number, server, generation, state, capacity counters
- locator shard assignment
- migration and split jobs

MySQL is already mandatory for OverviewDB startup. The catalogue is placement metadata. It is not on the per-article commit path.

A distributed consensus service is not required for this single-copy design. Fencing needs a single durable generation authority and fail-closed writes when that authority cannot be read. MySQL provides that authority. etcd or Raft would add a second coordination system without changing the single-copy durability rule.

### 9.2 States

`Creating`, `Open` (tail), `Sealed`, `Copying`, `Switching`, `Retired`.

Only `Open` accepts new memberships. `Sealed` serves reads. `Copying` still serves reads from the source.

### 9.3 Fencing

Every ingest request carries `PartitionId` and `Generation`. The owner accepts the write only when both match the catalogue and the local open generation.

If the catalogue is unreachable, the owner fails closed for writes.

A stale process that continues after ownership change fails the generation check and cannot append. Operators still stop the old process; fencing is the safety net.

Two active writers for one `PartitionId` are prevented by: one catalogue generation, one open owner, and generation checks on ingest.

**Accepted Decision 4, explicit product approval 2026-12-24.** Fencing is guaranteed only if every durable append re-validates the live MySQL primary generation, catalogue unreadability rejects writes, last-known-good ownership caches are forbidden, and copy-then-switch pauses source ingest before the generation increment. A cached generation check can allow a stale owner to append after a switch. Current OverviewDB shared-configuration refresh keeps a last known-good snapshot; that pattern must not be reused for ownership. These conditions are Decision 4 in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md).

### 9.4 Failure cases

| Event | Result |
|---|---|
| Server unavailable | Partitions on that server are unavailable. Reads covering those intervals fail closed. Writes to an open tail on that server wait or fail until restore. There is no replica promotion. |
| Partition moved | Copy, verify, increment generation, switch `ServerId`, fence source, retire source files after a hold period. |
| Partition split | Copy two child intervals, create two new `PartitionId` values, switch catalogue coverage, fence and retire the parent. Article numbers stay the same. |
| Server added | New server registers. Sealed partitions are moved onto it. The logical newsgroup is unchanged. |
| Server removed | Move every partition off the server first. Then retire the server. |
| Stale writer | Generation mismatch rejects ingest. |

## 10. Scaling and migration

### Stage 1 — one server, many partitions

One OverviewDB server hosts every partition. A large newsgroup already has a tail and sealed range partitions. This is the first production topology and the test topology for split and local recovery.

### Stage 2 — add a second server

Selected sealed partitions are copied to server 2. After generation switch, readers use server 2 for those intervals. Article numbers, Message-IDs, and the logical newsgroup stay the same. Clients do not reconnect because of the move; they remain connected to ReaderService.

### Stage 3 — split a full partition

A sealed interval that exceeds capacity is split at an article-number boundary. The tail is never split in place; it is sealed and a new tail is opened. Existing numbers are not rewritten.

### Stage 4 — further servers and rebalance

Moves continue until capacity and ingest load are distributed. Adding a server never renumbers articles, never rebuilds the newsgroup, and never requires clients to learn partition maps.

### Migration sequence

1. Catalogue marks the partition `Copying` and names the destination.
2. Destination copies log segments, sidecars, and derived indexes. It does not accept writes.
3. Source continues to serve reads and, if it is the tail, writes at the current generation.
4. Source pauses ingest admission, flushes, and records a copy watermark.
5. Destination catches the remaining suffix and verifies identity.
6. Catalogue increments generation and sets `ServerId` to the destination. State becomes `Open` or `Sealed` as before.
7. Destination opens as owner. Source rejects writes for the old generation.
8. Readers refresh placement and query the destination.
9. After a hold period, source files are removed.

Old and new locations coexist only during steps 2–7. Ownership switches at step 6. Stale writes are fenced at step 7.

## 11. Failure and recovery

| Failure | Recovery |
|---|---|
| Publisher crash | Journal recovery republishes pending logical and membership operations with original identities. |
| Broker confirm without ingest | Durable queue redelivers. Partition ingest is idempotent on last-range retry and on Message-ID. |
| Partition process crash | Local log recovery, sidecar recovery, and number repair already specified in [`OVERVIEWDB-RECOVERY.md`](OVERVIEWDB-RECOVERY.md). |
| Tail crash after allocating a number | Recovered membership keeps that number. Retry does not allocate again. |
| Catalogue grant crash | Tail reloads grant from the catalogue. Unassigned numbers in a lost local grant are not reused if the catalogue already advanced; that creates a gap. |
| Partial fan-out | Pending memberships retry independently. Committed memberships stay committed. |
| Server disk loss | Restore that server’s partitions from backup. Other partitions of the same newsgroup remain readable only for commands whose covering intervals are still available. Commands that need a missing interval fail closed. There is no replica promotion. |
| Stale owner after move | Generation fence rejects writes. |

No accepted membership is discarded to make a retry convenient.

## 12. Capacity and performance model

All figures in this section are estimates or theoretical sizes unless labelled as measured.

### 12.1 Measured values already in the repository

From [`OVERVIEWDB-LINGER.md`](OVERVIEWDB-LINGER.md), single-partition local ingest on CHRIS-PC, Release x64, `CommitInterval = 5 ms`, measurement close threshold `MaxPendingRecords = 32`:

- Windows default 32-producer throughput: 8,158 rec/s
- Windows 1 ms timer request, 32-producer throughput: 8,464 rec/s
- WSL2 ext4 32-producer throughput: 5,106 rec/s

Those measurements are one local partition on one machine. They are not a distributed ingest capacity and not a production SLO. Production `MaxPendingRecords` remains 20,000.

### 12.2 Record-size assumptions

These are planning assumptions, not measurements:

| Component | Assumption |
|---|---|
| Log frame prefix | 8 bytes, from the storage format |
| Typical log payload | 400 bytes (Message-ID, subject, from, references, metadata) |
| Identity entry | 18 bytes, from `OverviewDbLimits` |
| Identity page | 4096 bytes |
| Serving overview line | payload fields plus six tabs; often similar order of magnitude to the log payload |
| Segment size | 256 MiB default |

Under the 400-byte payload assumption, 70 billion records are about 28 PB of log payload before indexes, filesystem overhead, and serving copies. Identity entries alone are `70e9 * 18 = 1.26 TB`.

A 256 MiB segment holds on the order of 670,000 records at 400 bytes. One partition of 100 million records is on the order of 150 segments.

### 12.3 Partition counts for one 70-billion-record group

| Target records per partition | Partitions for 70 billion records |
|---|---:|
| 50 million | 1,400 |
| 100 million | 700 |
| 500 million | 140 |
| 1 billion | 70 |

The current in-memory `StoredRecord` holds every overview field. At 100 million records, that catalogue cannot be the serving representation. Partition size must be chosen from disk, recovery time, and index memory, after the in-memory catalogue is replaced.

A practical first target is 50–100 million records per sealed partition, subject to later measurement of recovery and range-query latency.

### 12.4 Query fan-out

If partitions cover 100 million numbers:

- `OVER` of a few hundred consecutive articles usually touches 1 partition, or 2 at a boundary.
- `LISTGROUP` of a 10,000-number window usually touches 1 partition.
- `GROUP` touches 0 partitions if the summary cache is warm.
- Message-ID lookup touches 1 locator shard and then 1 partition per membership.

Fan-out grows with the requested range width divided by partition span, not with 70 billion.

### 12.5 Allocator overhead

One catalogue grant per 100 million articles is 700 grants over the life of a 70-billion-record group, plus extra grants when a tail seals early for capacity. That is negligible compared with per-article ingest.

### 12.6 Movement cost

Moving a 100-million-record partition copies on the order of 40 GB of assumed 400-byte payloads, plus identity and sidecars. Time is a function of disk and network, which have not been measured for this path. Split of that partition copies the same bytes into two children.

### 12.7 Ingest throughput

Each tail partition is one writer. A newsgroup’s live ingest rate is therefore bounded by one tail writer, while sealed partitions add read capacity and storage capacity. Cross-posted articles add one membership write per newsgroup, each on that group’s tail.

Cluster ingest throughput grows by adding newsgroups’ tails onto additional servers, and by sealing and placing those tails independently. One extremely large newsgroup still has one live tail writer. That is a consequence of ordered article-number allocation. Read and storage capacity for that group still scale by adding sealed partitions and servers.

If a single group’s arrival rate later exceeds one partition writer, the remedy is a faster local writer or a measured group-commit improvement, not independent number allocation on two tails.

### 12.8 Recovery time

Local recovery currently rebuilds the in-memory catalogue from the log. Recovery time therefore grows with partition record count. After serving indexes are durable, recovery should replay only the uncheckpointed suffix. That change is required before partitions reach tens of millions of records.

### 12.9 Bottlenecks proportional to the whole newsgroup

The following current or rejected designs scale with the whole group and are excluded:

- one partition for the whole group
- in-memory scan of every record for `QueryRange`
- hash placement that makes every range query contact every partition
- loading every overview record into the Reader to sort
- a MySQL row per article on the ingest path
- rebuilding the entire newsgroup to add a server

## 13. Diagrams

### 13.1 Logical article ingestion

```mermaid
sequenceDiagram
    participant Client
    participant Reader as ReaderOrTransit
    participant Journal as PublisherJournal
    participant Broker as RabbitMQ
    participant Tail as TailPartition

    Client->>Reader: accepted article
    Reader->>Journal: durable logical submission
    Journal-->>Reader: producer identity and payload
    Reader->>Broker: publish memberships after fan-out
    Broker->>Tail: deliver membership
    Tail->>Tail: dedup, append, allocate number
    Tail-->>Broker: ingest ACK after local durability
```

### 13.2 Multi-partition fan-out

```mermaid
flowchart TD
    A[Logical article Message-ID M] --> B[Newsgroups G1 G2 G3]
    B --> C1[Resolve tail of G1]
    B --> C2[Resolve tail of G2]
    B --> C3[Resolve tail of G3]
    C1 --> D1[Membership op stream P1 seq]
    C2 --> D2[Membership op stream P2 seq]
    C3 --> D3[Membership op stream P3 seq]
    D1 --> E1[Partition P1 assigns number in G1]
    D2 --> E2[Partition P2 assigns number in G2]
    D3 --> E3[Partition P3 assigns number in G3]
    E1 --> F[Same Message-ID on every membership]
    E2 --> F
    E3 --> F
```

### 13.3 Global article-number allocation

```mermaid
sequenceDiagram
    participant Tail as TailPartition
    participant Cat as PlacementCatalogue

    Tail->>Tail: assign NextArticleNumber locally
    Tail->>Tail: durable membership and sidecar
    alt grant remaining and capacity remaining
        Tail->>Tail: continue local allocation
    else grant or capacity low
        Tail->>Cat: request extend or seal-and-advance
        Cat->>Cat: atomic grant from NextUnallocated
        Cat-->>Tail: new GrantLow GrantHigh or new tail
        Tail->>Tail: persist grant and continue or seal
    end
```

### 13.4 Distributed NNTP range query

```mermaid
sequenceDiagram
    participant NntpClient
    participant Reader
    participant Cache as PlacementCache
    participant P1 as Partition covering low range
    participant P2 as Partition covering high range

    NntpClient->>Reader: OVER 100000000-100000200
    Reader->>Cache: covering partitions for selected group
    Cache-->>Reader: P1 and P2 if the range crosses a boundary
    Reader->>P1: windowed range read
    Reader->>P2: windowed range read
    P1-->>Reader: lines in article-number order
    P2-->>Reader: lines in article-number order
    Reader-->>NntpClient: concatenated 224 multi-line
```

### 13.5 Partition split

```mermaid
flowchart TD
    S[Sealed partition P Range 1 to 200000000] --> C1[Copy 1 to 100000000 to child A]
    S --> C2[Copy 100000001 to 200000000 to child B]
    C1 --> V[Verify counts and identity]
    C2 --> V
    V --> F[Catalogue replaces P with A and B]
    F --> X[Fence and retire P]
    X --> R[Article numbers unchanged]
```

### 13.6 Partition migration

```mermaid
sequenceDiagram
    participant Cat as PlacementCatalogue
    participant Src as SourceServer
    participant Dst as DestinationServer
    participant Reader

    Cat->>Src: state Copying
    Src->>Dst: copy segments and sidecars
    Src->>Src: pause writes, flush watermark
    Src->>Dst: copy suffix
    Dst->>Dst: verify
    Cat->>Cat: Generation plus 1, ServerId equals destination
    Dst->>Dst: open as owner
    Src->>Src: reject old generation
    Reader->>Cat: refresh placement
    Reader->>Dst: subsequent queries
```

### 13.7 Failure and recovery

```mermaid
flowchart TD
    Crash[Publisher or partition crash] --> J[Journal recovers pending memberships]
    J --> R[Republish original partition sequence and payload]
    R --> I[Partition ingest]
    I --> D{Membership already present?}
    D -->|yes| K[Keep original article number]
    D -->|no| N[Append and allocate next number]
    K --> A[Idempotent ACK]
    N --> A
    Move[Ownership changed during retry] --> G{Generation matches?}
    G -->|no| F[Reject stale write]
    F --> P[Refresh placement and retry new owner]
    G -->|yes| I
```

## 14. Operational responsibilities

| Role | Responsibility |
|---|---|
| ReaderService / TransitService | Accept articles, journal logical submissions, fan out membership operations, publish per-partition streams. Reader aggregates overview queries. |
| OverviewDB server | Host assigned partitions, enforce generation, ingest, allocate tail numbers, serve windowed queries. |
| Placement catalogue | Newsgroup tails, grants, partition location, generation, migration jobs, locator shards. |
| RabbitMQ | Durable per-partition queues, confirms, redelivery. |
| Operator | Add and remove servers, start split and move jobs, restore a lost server from backup, monitor tail capacity and unavailable partitions. |

`LIST ACTIVE` and posting policy remain on the existing newsgroup catalogue. OverviewDB becomes the source of article-number watermarks once distributed summaries exist. Until then, current MySQL `nntpgroups` watermarks remain the Reader `GROUP` source.

## 15. Consistency of ingest and read paths

Ingest and read use the same map:

- a membership is written only to the current tail partition of its newsgroup
- that partition owns a known article-number interval after seal
- reads resolve a number to the partition whose interval contains it
- Message-ID lookup uses the locator written from those same memberships
- generation identifies the only writer and the current reader location

A client `OVER` range therefore observes the same numbers that ingest allocated. A retry cannot create a second number. A move cannot change a number. A split cannot change a number.

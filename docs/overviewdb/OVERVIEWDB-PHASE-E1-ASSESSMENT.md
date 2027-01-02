# OverviewDB Phase E1 assessment for distributed architecture

**Date:** 2026-12-24
**Status:** Assessment only. D0 re-verified these classifications against current source. See [`OVERVIEWDB-D0-ARCHITECTURE-ACCEPTANCE.md`](OVERVIEWDB-D0-ARCHITECTURE-ACCEPTANCE.md) §4 and [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md). No production code, protobuf contract, or journal format was modified.

This assessment evaluates Phase E1 and the current local OverviewDB store against the distributed architecture in [`OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md`](OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md). Classifications:

- **Retain unchanged**
- **Retain with extension**
- **Refactor**
- **Replace**
- **Not yet determined**

## 1. Repository state inspected

| Item | Value |
|---|---|
| Branch | `overviewdb` |
| HEAD | `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c` (`Merge pull request #299 from enteriaza/nodns`) |
| Working tree | Dirty. OverviewDB host, storage, Phase E1 publisher journal, tests, and docs are uncommitted and were preserved. |

## 2. What Phase E1 actually implemented

Verified in source, not only in documentation:

- Common `OverviewPublisherJournal` with `producer.id`, `journal.ovdj`, IEEE CRC-32, torn-tail truncation, and fail-closed complete corruption.
- Persistent non-zero `ProducerId` per journal directory.
- Schema version 2 fields `producer_id` and `producer_seq`.
- Publisher partition constant `InitialPartitionId = 1`. Recovery rejects any other partition identity.
- One `_nextSeq` cursor for the whole journal.
- Reader and Transit spool writers open the journal, append after canonicalisation, and drain through one ordered `OverviewDbPublisherPool` worker.
- RabbitMQ confirm marks the journal entry published. That confirm is not OverviewDB ingestion.
- AMQP expiration omitted.
- OverviewDB host still declares `overviewdb.queue` and does not consume.

## 3. Component assessment

| Existing component | Classification | Assessment |
|---|---|---|
| `OverviewPublisherJournal` durability, CRC, torn-tail, fail-closed recovery | Retain with extension | The crash-consistency model is the right publisher foundation. The format currently requires `PartitionId == 1` and one contiguous sequence. It must grow logical submissions, membership operations, and per-partition cursors. |
| `ProducerId` persistence | Retain unchanged | Installation-scoped identity remains correct. Reader and Transit still must not share a sequence stream. |
| `ProducerSeq` | Retain with extension | Contiguous per-producer sequences remain the ingest idempotency key. The scope changes from one installation stream to one `(ProducerId, PartitionId)` stream. |
| `PartitionId` representation | Retain with extension | 64-bit identity and `partitions/{id:x16}` layout remain suitable. Allocation, coverage, and location metadata do not exist yet. Hardcoded `1` is replaced by catalogue-assigned identities. |
| Schema version 2 | Retain with extension | Fields 1–12 remain the logical article envelope. Production fan-out needs membership identity, target partition, and a membership sequence. That is a later contract version, not an E1 rewrite today. |
| One article / one sequence | Replace | A multi-newsgroup article becomes one logical submission and one membership sequence per target partition. |
| Ordered publisher | Retain with extension | Order remains required inside one partition stream. Independent partition streams publish concurrently. The current single-worker pool is the one-stream case. |
| Journal recovery | Retain with extension | Pending republish, original payload reuse, and fail-closed corruption remain. Recovery must restore every partition cursor and every incomplete membership of a logical submission. |
| ReaderService publisher integration | Retain with extension | Journal-then-publish remains. Reader later adds placement-aware fan-out and overview aggregation. |
| TransitService publisher integration | Retain with extension | Same ingest-side change as Reader. Transit does not serve `OVER`. |
| Canonicalisation and `ArticleId` | Retain unchanged | Message-ID identity, BLAKE3 `ArticleId`, and newsgroup canonicalisation remain the logical article identity. |
| Expiration omission and quorum `overviewdb.queue` | Retain with extension | Durability without TTL remains required. Topology later adds per-partition routing. The current single queue cannot preserve per-partition sequence under competing consumers. |
| `OverviewStore` local directories | Retain with extension | Local open, recover, and dispose of many partitions on one server remain valid. Cross-machine ownership is added beside the store, not inside the log writer. |
| `DurableAppendLog` | Retain unchanged | Single-writer durable log, segment headers, and torn-tail recovery remain the local source of truth. |
| `OverviewPartition` ingest, prepare sidecar, producer CRC retry | Retain with extension | Local acknowledgement, duplicate recognition, and last-range retry remain. Ingest must check ownership generation. Expansion of many newsgroups inside one partition is no longer the distributed ingest shape. |
| `producers.ovps` | Retain unchanged | Per-partition producer sequence state is already the correct local structure. |
| Article-number sidecar `catalogue.ovct` | Retain with extension | Local next-number persistence remains and already stores `uint64`. Identity pages and `MaxArticleNumber` are still 48-bit. Grants, interval bounds, and sealed/open state are added. Independent numbering of a whole group inside one partition is replaced by tail grants. Unsigned 64-bit NNTP wire emission, including 20-digit tokens, is not implemented. |
| `FinaliseAsync` chronological numbering | Retain with extension | Historical publication of one partition remains useful. A multi-partition historical import must number in a defined group-wide order and is later work. |
| Identity `(group, Message-ID)` | Retain unchanged | This remains the membership identity. |
| In-memory `IdentityTable` and `_records` catalogue | Refactor | Correct for the current establishment, insufficient for large partitions. Lookup and range query must use durable indexes. |
| `TryGetByArticleNumber` / `QueryRange` | Refactor | The query contracts remain. Linear scan and in-memory sort are replaced by windowed indexed reads. |
| `groups.ovgd` local sequential `group_id` | Retain with extension | Local encoding can remain inside a one-group partition. Catalogue `NewsgroupId` becomes the cluster identity. |
| Serving codec `TryBuildOverview` | Retain unchanged | Overview line construction remains valid. |
| Compressed `OVBL` serving | Not yet determined | Still unpublished. Windowed reads can start from uncompressed indexed records. Compression is a later capacity optimisation. |
| OverviewDB RabbitMQ consumer | Not yet determined | Unimplemented. Production consume waits for the distributed ingest contract. See decision D17. |
| Reader `GROUP` via MySQL snapshot | Retain with extension | Session selection stays. Watermarks later come from OverviewDB summaries for groups whose overview store is authoritative. |
| Reader `ARTICLE` by Message-ID | Retain with extension | Body fetch stays on Storage/BackFiller. Numeric forms later resolve through OverviewDB. |
| Reader `OVER` / `LISTGROUP` / `NEXT` / `LAST` / `HDR` | Replace | Current handlers return `500 Command not implemented`. They are not overview implementations. |
| Reader `XOVER` / `XHDR` | Not yet determined | HELP advertises both. `NntpVerbClassifier` does not recognise either verb. |
| Single-copy, no replica commit | Retain unchanged | Distribution adds placement and fencing. It does not add replication. |
| “Each newsgroup belongs to one ownership partition” | Replace | This documented rule is the invalid scale assumption. |

## 4. What E1 got right and must be kept

E1 solved durable publisher submission:

- sequence assignment is local and durable before publish
- retries reuse identity and payload
- restart republishes unconfirmed work
- OverviewDB, once a consumer exists, can reject gaps and honour last-range retries
- publisher confirm is not treated as ingest

Those properties remain necessary after fan-out. Each membership stream needs the same properties.

## 5. Where E1 assumptions stop

| E1 assumption | Distributed requirement |
|---|---|
| Partition `1` for every newsgroup | Many partitions; a large group spans partitions and servers |
| One sequence per article | One sequence per membership stream |
| One ordered publisher | Concurrent streams, ordered per partition |
| Journal recovery accepts only partition `1` | Recovery accepts catalogue-known partitions and rejects unknown identities fail-closed |
| Schema v2 payload is the unit of ingest | Membership operation is the unit of partition ingest |
| Future consumer maps to partition `1` | Consumer is bound to owned partitions and current generation |
| OverviewDB expands newsgroups inside one partition | Fan-out happens before partition ingest |

## 6. Reader and Transit consequences

ReaderService currently:

- selects groups from the MySQL catalogue
- retrieves bodies by Message-ID from Storage or BackFiller
- returns `423`/`412` for numeric article forms
- leaves `OVER`, `LISTGROUP`, `NEXT`, `LAST`, and `HDR` as `500` placeholders
- advertises `XOVER` and `XHDR` in HELP without classifying those verbs

Distributed OverviewDB changes Reader in two layers: publisher fan-out, and query aggregation. Transit needs only the publisher fan-out.

Numeric `ARTICLE` cannot be implemented correctly until OverviewDB can resolve `(group, article number)` to a Message-ID on the covering partition.

## 7. Local storage that remains the kernel

The following local kernel is the right building block for one partition on one server:

- durable append log
- prepare sidecar
- producer sequence sidecar
- exact Message-ID duplicate recognition
- local number assignment after durable append
- fail-closed recovery

The distributed system is a placement, allocation, fan-out, and aggregation layer around that kernel, plus a serving-index refactor so one kernel instance can hold tens of millions of records.

## 8. Explicit non-changes in this assessment

- No production code was modified.
- No tests or builds were run for this assessment.
- No protobuf or journal contract was changed.
- No OverviewDB consumer was implemented.

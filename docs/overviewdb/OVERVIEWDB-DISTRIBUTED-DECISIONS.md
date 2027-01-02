# OverviewDB distributed architecture decisions

**Date:** 2026-12-24
**Status:** D0 Decisions 1–7 were explicitly approved on 2026-12-24. These decisions accompany [`OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md`](OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md). D0 review marks are in [`OVERVIEWDB-D0-ARCHITECTURE-ACCEPTANCE.md`](OVERVIEWDB-D0-ARCHITECTURE-ACCEPTANCE.md). The seven accepted D0 closure decisions are in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md). Remaining decisions in this file that were not part of that seven-decision closure keep their earlier D0 marks unless restated as accepted below. D1 is authorised. D2 and later phases are not authorised.

Each decision records the problem, alternatives, selection, reasoning, trade-offs, consequences, and remaining risk.

## D1. Separate newsgroup, partition, and server

**Problem.** The implemented design assigns every newsgroup to one ownership partition and currently maps every newsgroup to partition `1`. A 70-billion-record newsgroup cannot live on one server or in one local partition.

**Alternatives.**

1. Keep one partition per newsgroup and scale by placing different groups on different servers.
2. Treat a server as the partition.
3. Separate logical newsgroup, logical partition, and physical server.

**Selected.** Alternative 3.

**Reasoning.** Only alternative 3 lets one logical newsgroup occupy many independently movable storage units. NNTP clients continue to address one group name.

**Trade-offs.** Placement, routing, and aggregation become explicit. Small deployments still run every partition on one server.

**Consequences.** Publisher partition `1`, `OverviewStore` as a single-machine directory of all groups, and “newsgroup belongs to one partition” are no longer the target model.

**Remaining risks.** Operator tooling for thousands of partitions per large group must exist before that group reaches those sizes.

## D2. One partition covers one newsgroup and one article-number interval

**Problem.** A partition needs a coverage rule that makes NNTP range queries local.

**Alternatives.**

1. Partition contains many newsgroups, as the current local store does.
2. Partition contains one newsgroup and one contiguous article-number interval.
3. Partition contains a hash bucket of Message-IDs.

**Selected.** Alternative 2 for the first distributed architecture. Packing many tiny newsgroups into one partition remains a later operational optimisation.

**Reasoning.** One group per partition makes interval metadata, watermarks, and writer ownership straightforward. Tiny groups still scale by hosting many partitions on one server.

**Trade-offs.** Partition count equals the number of newsgroups plus extra ranges of large groups. Opening thousands of small partitions on one server needs parallel recovery.

**Consequences.** Current in-partition expansion of one article into many groups is replaced by fan-out before ingest.

**Remaining risks.** Very large numbers of empty or tiny partitions may later justify packing. That packing must not put a large group back onto one partition.

## D3. Article-number range partitioning for overview records

**Problem.** A single newsgroup must be divided into independently manageable storage units that still support ordered NNTP reads.

**Alternatives.**

1. Article-number range partitioning.
2. Hash partitioning by Message-ID or `ArticleId`.
3. Hybrid: hash placement of records, with a secondary article-number index.

**Selected.** Alternative 1 for overview records.

**Reasoning.** `GROUP`, `LISTGROUP`, `NEXT`, `LAST`, `OVER range`, and numeric `ARTICLE` are article-number operations. Ranges make query fan-out proportional to the requested window. Hash placement makes every range query contact every partition of the group. Adding servers under hash placement relocates a large fraction of existing records.

**Trade-offs.** Live ingest for one newsgroup has one tail writer. Late articles go to the tail and receive higher numbers, which matches RFC 3977 arrival order.

**Consequences.** Sealed range partitions can move without renumbering. Split is an article-number boundary copy.

**Remaining risks.** A single group’s arrival rate cannot exceed one tail writer. That limit must be measured before claiming a per-group ingest SLO.

## D4. Hash only the Message-ID locator

**Problem.** `ARTICLE <message-id>` and optional `OVER <message-id>` need lookup without scanning every partition of every group.

**Alternatives.**

1. Query every partition.
2. Store a global Message-ID table on one server.
3. Shard a locator by hash of the Message-ID.

**Selected.** Alternative 3.

**Reasoning.** Querying every partition does not scale. A single global table recreates a capacity ceiling. Hash shards grow by adding locator servers or moving shards.

**Trade-offs.** Locator writes are a second durable update after, or with, membership ingest. Locator lag must not acknowledge ingest if Message-ID lookup is required to be complete.

**Consequences.** Hashing is confined to lookup. Overview records stay range-partitioned.

**Remaining risks.** Locator rebuild from partition logs must be specified before production Message-ID overview lookup.

## D5. Tail-only article-number allocation with catalogue grants

**Problem.** Article numbers must be unique and increasing within a newsgroup without a central write per article.

**Alternatives.**

1. Central database transaction per article.
2. Independent allocators on every partition.
3. One tail allocator per newsgroup, with catalogue grants of number blocks.

**Selected.** Alternative 3.

**Reasoning.** Per-article central writes do not scale to tens of billions of records. Independent allocators create duplicate numbers. A tail allocator preserves uniqueness, arrival order, and local assignment. Grants keep catalogue traffic proportional to grant size.

**Trade-offs.** One live writer per newsgroup. Abandoned grant remainders become gaps. Gaps are acceptable: RFC 3977 requires uniqueness and arrival order, and permits missing numbers in `LISTGROUP` and `OVER` ranges.

**Consequences.** Sealed partitions never allocate. Split and move copy numbers. `GROUP` high water is the highest existing number, published through a summary rather than a full scan.

**Remaining risks.** Catalogue grant atomicity and tail recovery after a grant must be tested under crash injection. MySQL availability becomes a write-availability dependency for grant extension, not for every article.

## D6. Unsigned 64-bit article numbers

**Problem.** The product requirement is one logical newsgroup of about 70 billion records. RFC 3977 currently limits article numbers to 2,147,483,647 and limits article-number tokens to 16 digits. The current store uses in-memory `ulong` article numbers and a 48-bit identity encoding with `MaxArticleNumber = 0xFFFF_FFFF_FFFF`.

**Accepted selection.** Full unsigned 64-bit article numbers throughout OverviewDB and the NNTP stack, with NNTP wire tokens of up to 20 decimal digits as an explicit protocol extension. Status: `Accepted — explicit product approval 2026-12-24`. See Decision 1 in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md).

**Reasoning.** Internal representation and NNTP wire syntax are separate. Canonical internal article numbers are `ulong`, maximum `18,446,744,073,709,551,615`. Strict RFC 3977 conformance and practical NNTP interoperability are also distinct. Commercial providers have historically emitted article numbers above the 31-bit limit. Astraweb `GROUP` responses for `alt.binaries.boneless` include high-water marks above five billion. A 2009 report states that Giganews had already crossed the 31-bit limit on that group; a recovered Giganews `GROUP` transcript above five billion was not available. Apache Commons Net NET-298 records an article number above `2^31-1` and the need to use `LONG` rather than `INT`. That evidence is historical only. The 31-bit limit is therefore not treated as a VectorNNTP architectural ceiling. A 48-bit maximum is not retained, because it would force another representation migration later. Full unsigned 64-bit values require up to 20 decimal digits and therefore exceed both RFC 3977 numeric and token-width constraints.

**Trade-offs.** Emitting values above 2,147,483,647, or tokens longer than 16 digits, is not strict RFC 3977 conformance. Clients that store article numbers in signed 32-bit integers can overflow or fail. Clients limited to 16-digit tokens will reject 17-to-20-digit numbers. Historical provider behaviour does not prove universal client compatibility.

**Consequences.** If accepted, every internal layer must preserve the full unsigned 64-bit value. Wire parsers and formatters must accept and emit up to 20 digits without signed truncation. Splitting a logical group into multiple NNTP groups merely to remain inside 31 bits is not proposed.

**Remaining risks.** Current identity pages, `MaxArticleNumber`, and serving validation still cap article numbers at 48 bits. Current NNTP article-number syntax accepts 16 digits. `NntpArticleTxFraming.ArticleNumber` is signed `long`. Live `nntpgroups` watermark column types are not declared in checked-in DDL, and provider mapping of `BIGINT UNSIGNED` is unverified. Representative client interoperability still needs later tests.

**D0 mark.** Accepted — explicit product approval 2026-12-24.

## D7. Duplicate overview metadata on each membership

**Problem.** A cross-posted article may have memberships on different partitions. `OVER` for one group must not fetch metadata from another group’s servers on every line.

**Alternatives.**

1. Store metadata once in a global article table and store only numbers on partitions.
2. Store full overview fields on every membership record.

**Selected.** Alternative 2.

**Reasoning.** Range reads stay partition-local. The extra bytes are the overview fields, not the article body. A global article table would add a distributed lookup to every overview line.

**Trade-offs.** Storage is multiplied by membership count. Typical cross-post cardinality is small compared with body storage.

**Consequences.** Current log payload shape remains appropriate: one frame is one membership with overview fields.

**Remaining risks.** Pathologically large `Newsgroups` lists, already capped at 256 by the codec, multiply ingest writes.

## D8. Assign article numbers at the tail, after fan-out

**Problem.** Multi-newsgroup ingest must not permanently diverge when one partition commits and another is unavailable.

**Alternatives.**

1. Allocate every group’s number at the publisher before fan-out.
2. Allocate at each tail during durable ingest.
3. Allocate in a central coordinator after all memberships exist.

**Selected.** Alternative 2.

**Reasoning.** The tail is already the unique allocator. Retry of a committed membership finds the Message-ID and returns the original number. Publisher-side allocation needs another durable map and a rule for numbers assigned to memberships that have not yet committed.

**Trade-offs.** The publisher journal tracks membership delivery, not article numbers. Number visibility to NNTP happens after ingest, which is already true.

**Consequences.** Fan-out completion means every membership is durably submitted. Partition ingest remains independently retryable.

**Remaining risks.** A membership that is acknowledged by the publisher but not yet ingested is invisible to `OVER` until the consumer commits. That is the existing at-least-once window.

## D9. Publisher journal as the durable fan-out record

**Problem.** Partial fan-out must survive publisher restart without losing a membership or allocating a second sequence.

**Alternatives.**

1. Rely on RabbitMQ alone after the first publish attempt.
2. Journal the logical article only, and recompute fan-out after restart.
3. Journal the logical article and every membership operation, including partition identity and per-partition sequence.

**Selected.** Alternative 3.

**Reasoning.** Recomputing fan-out after a tail move could send a retry to a different partition stream and break sequence continuity. The journal must freeze partition, sequence, and payload. E1 already froze those values for partition `1`.

**Trade-offs.** Journal format version must change. Recovery becomes multi-stream.

**Consequences.** E1 journal durability, CRC, torn-tail, and fail-closed rules are retained and extended.

**Remaining risks.** Journal compaction, still unimplemented in E1, becomes more important as membership operations multiply.

**D0 finding.** Recovery of a logical submission that was only partly expanded into membership operations is unspecified. Already-journalled memberships must keep their frozen partition. Unjournalled memberships may see a later tail. That rule needs approval before D5.

## D10. Per-partition producer sequences and queues

**Problem.** Current storage requires contiguous sequences per producer and partition. E1 uses one global sequence and one queue because every article targets partition `1`.

**Alternatives.**

1. Keep one sequence and one queue; a single consumer fans out.
2. Keep one sequence; partitions ignore sequence continuity.
3. Independent sequences and queues per partition.

**Selected.** Alternative 3.

**Reasoning.** A single fan-out consumer is a cluster ingest ceiling. Ignoring sequence continuity discards a working idempotency and gap detector. Independent streams match the existing `producers.ovps` model, which is already per partition.

**Trade-offs.** Publishers cache placement and maintain many sequence cursors. Topology grows with partition count.

**Consequences.** Ordered publication remains required inside one partition stream. Streams run concurrently.

**Remaining risks.** Queue-per-partition at 1,400 partitions for one large group, plus other groups, needs broker capacity planning. Queue-per-server with partition headers is a possible later topology if queue count becomes the limit; sequence continuity must still be per partition.

## D11. ReaderService aggregates; OverviewDB serves partitions

**Problem.** NNTP clients must see one newsgroup. Overview records will live on many servers.

**Alternatives.**

1. Clients connect to OverviewDB servers directly.
2. A dedicated overview query proxy.
3. ReaderService resolves placement and aggregates partition replies.

**Selected.** Alternative 3.

**Reasoning.** ReaderService already owns NNTP sessions, `GROUP`, and article retrieval. Clients already reconnect only to Reader. Partition movement then does not affect client configuration.

**Trade-offs.** Reader needs a placement cache, windowed query client, and fail-closed merge.

**Consequences.** Current Reader `OVER`/`LISTGROUP` placeholders become the aggregation site. Numeric `ARTICLE` resolves number to Message-ID, then uses the existing Storage body path.

**Remaining risks.** Reader memory and outbound concurrency must be bounded. Window size needs measurement.

## D12. Fail closed when a covering partition is unavailable

**Problem.** A range query that skipped an unavailable partition would omit articles and lie about `LISTGROUP`/`OVER` contents.

**Alternatives.**

1. Return the available subset.
2. Fail the command with a temporary error.

**Selected.** Alternative 2.

**Reasoning.** RFC 3977 range responses list the articles that exist. Omitting an unavailable interval is indistinguishable from absence. Temporary failure is the honest result.

**Trade-offs.** One unavailable sealed partition makes some ranges of a large group unavailable. Other ranges continue to work.

**Consequences.** Single-copy storage means server loss is interval unavailability until restore. Replication is still not added by default.

**Remaining risks.** Operators need monitoring of partition availability as a first-class signal.

## D13. MySQL placement catalogue and generation fencing

**Problem.** Partition location can change. Two writers must not accept ingest for one partition. The design must avoid introducing consensus software unless required.

**Alternatives.**

1. etcd or Raft leases.
2. Static configuration files.
3. MySQL catalogue with a generation on every ownership change, checked on every ingest.

**Selected.** Alternative 3.

**Reasoning.** OverviewDB already requires MySQL for shared RabbitMQ configuration. Placement changes are rare compared with ingest. A generation check fences stale writers without a per-article consensus round. Static files cannot fence a process that missed a move.

**Trade-offs.** Catalogue unavailability fails writes closed. MySQL HA is an existing operational dependency.

**Consequences.** Ingest requests carry generation. Moves increment generation before the new owner writes.

**Remaining risks.** Catalogue schema, backup, and operator procedures are unimplemented. If MySQL cannot provide the required atomic grant and generation update, that failure would reopen the coordination choice. That has not been demonstrated.

**D0 mark.** Accepted — explicit product approval 2026-12-24. Fencing requires primary reads on every durable append, fail-closed catalogue unavailability, no last-known-good ownership cache, and paused source writes before generation switch. A cached generation check is not sufficient.

## D14. Copy-then-switch migration without dual writers

**Problem.** Partitions must move and split without renumbering, duplicate writers, or client reconnects.

**Alternatives.**

1. Stop the world, copy, restart.
2. Dual-write to source and destination.
3. Copy while the source remains the owner, then switch generation.

**Selected.** Alternative 3.

**Reasoning.** Dual-write creates two copies and a reconciliation problem, which this single-copy design avoids. Stop-the-world is acceptable for a first manual move, but copy-then-switch is the target because a large partition copy is long.

**Trade-offs.** The source continues to serve during copy. The destination must catch a suffix before the switch. Readers switch after the catalogue update.

**Consequences.** Partition identity stays stable on move. Split creates new child identities because coverage changes.

**Remaining risks.** Copy verification and hold-period deletion need operator procedures and tests.

## D15. Keep single-copy local durability

**Problem.** Distribution is sometimes treated as a reason to replicate.

**Alternatives.**

1. Reintroduce primary/replica pairs.
2. Keep one durable copy per partition.

**Selected.** Alternative 2.

**Reasoning.** The earlier OverviewDB reassessment discarded replication because it was never a requirement. Horizontal capacity is achieved by placing more partitions on more servers. Replication would add promotion, fencing complexity, and a second copy without helping a 70-billion-record capacity problem by itself.

**Trade-offs.** Loss of a server’s disk makes that server’s partitions unavailable until restore.

**Consequences.** Backup and restore remain operational requirements. They are still outside the commit protocol.

**Remaining risks.** Restore time for a large partition is unmeasured.

## D16. Replace in-memory full-catalogue serving before large partitions exist

**Problem.** Current lookup and `QueryRange` scan every in-memory record. Identity lookup uses an in-memory table. That design cannot hold a 50-million-record partition.

**Alternatives.**

1. Keep the in-memory catalogue and rely on many tiny partitions.
2. Add durable article-number and identity indexes and windowed range reads.

**Selected.** Alternative 2, before any large-group production ingest.

**Reasoning.** Tiny partitions would explode partition count and still fail if one partition grew. The storage format already defines identity pages and serving blocks. Serving must use indexes derived from the log.

**Trade-offs.** Local storage work precedes distributed routing.

**Consequences.** `OverviewPartition` query methods are retained as contracts and refactored in implementation.

**Remaining risks.** Index rebuild and checkpoint design need their own tests. Compressed serving remains unimplemented and is not required to start windowed reads.

## D17. Do not start the E1 consumer against partition `1`

**Problem.** Phase E2 was previously defined as a consumer that maps schema version 2 to partition `1`.

**Alternatives.**

1. Implement the single-partition consumer, then distribute later.
2. Freeze consumer work until the distributed ingest contract is accepted.

**Selected.** Alternative 2 for production ingest. A single-partition consumer may still be used as a throwaway local test harness, provided it is not treated as the production topology.

**Reasoning.** A production consumer for partition `1` would ingest every group onto one partition and create a data set that later distribution must split under load.

**Trade-offs.** End-to-end RabbitMQ ingest waits for fan-out, per-partition queues, and membership operations.

**Consequences.** E1 publisher durability remains valuable. E1 routing and one-sequence-per-article rules are extended before production consume.

**Remaining risks.** Delay of any consumer increases the time messages sit on `overviewdb.queue`. That queue currently has no consumer, which is already the E1 state.

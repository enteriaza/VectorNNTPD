# OverviewDB D0 decision register

**Date:** 2026-12-24
**Acceptance date:** 2026-12-24
**Status:** Accepted. D0 Decisions 1–7 were explicitly approved by the product owner on 2026-12-24. This is formal product approval. The original decision wording and rationale below are preserved. D1 local serving indexes are implemented. D2 was authorised separately on 2026-12-24. D6 architectural decisions D6-1, D6-2, and D6-3 were accepted on 2026-12-24. D6 implementation decisions R1, R2, R3, R4, and R5 were accepted on 2026-12-24. D6 implementation remains unauthorised.

This register is the D0 decision-closure record. Architecture rationale remains in [`OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md`](OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md) and [`OVERVIEWDB-DISTRIBUTED-DECISIONS.md`](OVERVIEWDB-DISTRIBUTED-DECISIONS.md). Review findings remain in [`OVERVIEWDB-D0-ARCHITECTURE-ACCEPTANCE.md`](OVERVIEWDB-D0-ARCHITECTURE-ACCEPTANCE.md).

## Distinctions used throughout

1. **Strict RFC 3977 conformance.** Current RFC 3977 requires article numbers in `1..2,147,483,647` and says servers MUST NOT send larger values. RFC 3977 also requires `article-number = 1*16DIGIT`.
2. **Established commercial NNTP behaviour.** Major providers have historically emitted article numbers above that 31-bit limit.
3. **Accepted VectorNNTP unsigned 64-bit representation.** Canonical internal article numbers are unsigned 64-bit (`.NET ulong`). Maximum `18,446,744,073,709,551,615` (`ulong.MaxValue`).
4. **Accepted NNTP wire extension.** Full unsigned 64-bit values require up to 20 decimal digits. Supporting that range on the wire exceeds both RFC 3977 article-number constraints.
5. **Actual implementation capability.** D1 updates OverviewDB serving indexes and identity encoding. Reader/Transit article-number syntax currently accepts 16-digit tokens. Numeric overview commands are not implemented. Those wire changes belong to later phases.
6. **Accepted.** Every decision below is `Accepted — explicit product approval 2026-12-24`.

Internal numeric type and NNTP wire syntax are separate. The 31-bit RFC limit is a conformance constraint. It is not treated as a practical architectural ceiling for VectorNNTP. Splitting one logical newsgroup into multiple NNTP groups merely to remain inside 31 bits is not a proposed design. A 48-bit maximum is not retained.

---

## Decision 1 — Article-number representation

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted decision.** Use full unsigned 64-bit article numbers throughout the VectorNNTP architecture, and support that full unsigned 64-bit range on the NNTP wire as an explicit protocol extension, including tokens of up to 20 decimal digits.

The purpose is a native, consistent 64-bit representation across the system, so a later representation migration is unnecessary.

### Internal representation

| Layer | Representation |
|---|---|
| .NET article number | `ulong` |
| Allocation and grants | Unsigned 64-bit |
| Partition range boundaries | Unsigned 64-bit |
| Watermarks and high-water marks | Unsigned 64-bit |
| Durable indexes and sidecars | Unsigned 64-bit |
| Internal APIs and contracts | Unsigned 64-bit |
| MySQL numeric storage | `BIGINT UNSIGNED`, where supported |

Canonical properties:

- article numbers are positive
- article numbers are unique within a logical newsgroup
- article numbers are never reused
- article numbers remain stable across partition movement
- gaps are permitted
- allocation remains at the unique writable tail using catalogue-issued grants
- partition boundaries, watermarks, indexes, queries, APIs, and durable storage preserve the full unsigned 64-bit value

The architecture must support the complete unsigned 64-bit range. No artificial lower architectural ceiling is proposed.

### NNTP wire representation

Full unsigned 64-bit values require up to 20 decimal digits. `ulong.MaxValue` is `18446744073709551615`.

RFC 3977 has two separate constraints (`docs/standards/rfcs/rfc3977.txt` lines 1949–1968 and grammar line 5420):

1. Article numbers MUST lie between 1 and 2,147,483,647 inclusive. Servers MUST NOT send article numbers greater than that current limit.
2. Article-number tokens MUST NOT exceed 16 decimal digits. The grammar is `article-number = 1*16DIGIT`.

Supporting the full unsigned 64-bit range on the wire therefore exceeds both the RFC numeric limit and the RFC 16-digit token grammar. Full 64-bit wire support is **not** strict RFC 3977 conformance. This register does not claim otherwise.

The proposed wire extension requires:

- NNTP parsers accept up to 20 decimal digits
- NNTP formatters emit the full unsigned 64-bit range
- numeric comparisons and range handling do not use signed arithmetic
- overflow and invalid values are rejected explicitly
- every relevant numeric command uses the same representation
- values are never silently truncated, wrapped, clamped, or converted to signed 32-bit or signed 64-bit representations

The RFC also notes that the 2,147,483,647 limit is likely to be increased later and advises wider internal types.

### Established real-world NNTP interoperability

Historical evidence recovered for this register:

| Date | Source | Observation |
|---|---|---|
| 2007-03-26 | [Apache Commons Net NET-155](https://issues.apache.org/jira/browse/NET-155) | `LIST` line `alt.atheism 2147485259 2147483647 y` from `news.icm.edu.pl`. `Integer.parseInt` failed. |
| 2009-04-24 | [news.software.readers capture](https://news.software.readers.narkive.com/qnYES0RU/xnews-error-bits-index-out-of-range) | Astraweb `GROUP alt.binaries.boneless` returned `211 515555119 1695582493 2211137611 alt.binaries.boneless`. High-water mark `2211137611`. Same thread reports that Giganews had already crossed `2^31-1` on that group and had published a 64-bit article-number notice. The cited Giganews URL was not recoverable in this review. |
| 2009-11-08 | [Apache Commons Net NET-298](https://issues.apache.org/jira/browse/NET-298) | Server `LIST` line `alt.binaries.boneless 2705422467 1662764743 y`. Issue title: article numbers should be treated as `LONG` instead of `INT`. Provider not named in the issue text. |
| 2011-03-15 | [Newsbin log, Astraweb](https://forums.newsbin.com/viewtopic.php?f=44&t=27685) | `GROUP alt.binaries.boneless` on `ssl.astraweb.com` returned `211 266723044 4538236928 4804959971 alt.binaries.boneless`. High-water mark `4804959971`. The same session then issued `XOVER 4538544133-4538844133`. |
| 2011-02-04 | Same Newsbin thread | Newsbin developer reported downloading `alt.binaries.boneless` headers from Giganews and Astraweb in a discussion of groups with more than 4 billion posts. That statement is operational, not a captured Giganews `GROUP` transcript. |
| 2013-10-11 | [Newsbin log, Astraweb](https://forums.newsbin.com/viewtopic.php?f=43&t=32920) | `ssl.astraweb.com` `GROUP alt.binaries.boneless` returned `211 7980871541 2256535552 10237407092 alt.binaries.boneless`. High-water mark `10237407092`. |

These records are historical evidence only. They show that commercial NNTP servers have emitted article numbers above 2,147,483,647, including `alt.binaries.boneless` high-water marks above five billion on Astraweb. They do **not** establish current 2026 provider behaviour, 20-digit token support, or universal client compatibility.

A captured counter-example from the same 2013 thread: TweakNews returned `211 1 2147483647 2147483647 alt.binaries.boneless`, which is 31-bit clamping rather than a usable large-group response.

A Giganews `GROUP` transcript with a high-water mark above five billion was not recovered in this review. Giganews evidence here is the 2009 report that the group had crossed the 31-bit limit on Giganews, plus the 2011 report of Giganews header download for that group.

### Numeric limits

| Constraint | Value |
|---|---|
| RFC 3977 numeric conformance maximum | 2,147,483,647 |
| RFC 3977 token-width maximum | 16 decimal digits |
| Accepted internal maximum | `18,446,744,073,709,551,615` (`ulong.MaxValue`) |
| Accepted wire token maximum | 20 decimal digits |
| D0 storage constant at review time | `OverviewDbLimits.MaxArticleNumber = 0xFFFF_FFFF_FFFF` (implemented 48-bit ceiling; not the architecture maximum) |

### Client compatibility

- Clients that store article numbers in signed 32-bit integers can overflow or fail above 2,147,483,647. Xnews `bits index out of range` in 2009 and Apache Commons Net `int` parsing are documented examples.
- Clients that use signed 64-bit integers can represent values through `9,223,372,036,854,775,807` and fail above that value.
- Clients that use unsigned 64-bit integers or decimal parsing of up to 20 digits can support the extension.
- Clients that accept only RFC 3977 `1*16DIGIT` tokens will reject 17-to-20-digit article numbers.
- Numeric parsing, formatting, range handling, watermarks, and response status lines must all preserve the full unsigned 64-bit value.
- A client that can display a large `GROUP` high-water mark must also be tested for subsequent numeric commands such as `ARTICLE`, `OVER`, `LISTGROUP`, `NEXT`, and `LAST`.

This decision does not claim that all existing NNTP clients support 64-bit article numbers or 20-digit tokens.

### Product requirements attached to this proposal

- One logical NNTP newsgroup may contain approximately 70 billion articles or more. See Decision 2.
- Maximum supported article number: `ulong.MaxValue` (`18,446,744,073,709,551,615`)
- Article numbers unique within one logical newsgroup
- Article numbers never reused
- Partitioning and movement do not renumber existing articles
- The same article number is presented regardless of which partition or server stores the membership
- Internal representation is unsigned 64-bit
- Wire tokens may use up to 20 decimal digits as an explicit protocol extension

### Current implementation limitations

These are verified current-code findings. They do not weaken the proposed architecture decision.

| Component | Current limitation |
|---|---|
| `OverviewDbLimits.MaxArticleNumber` | `0xFFFF_FFFF_FFFF`. Allocation in `OverviewPartition` rejects numbers above that 48-bit ceiling. |
| Identity pages | 18-byte entries store the article number with `LittleEndian.WriteUInt48` / `ReadUInt48`. Values above 48 bits cannot be stored. |
| `IndexCodec.IsArticleNumber` and `ServingCodec` | Reject article numbers above the 48-bit maximum. Serving `FirstArticleNumber` is already encoded as `uint64`, then validated against the 48-bit ceiling. |
| `catalogue.ovct` | Next numbers and assignments are already stored as little-endian `uint64`. |
| In-memory `OverviewRecord.ArticleNumber` and query APIs | Already `ulong`. |
| `NntpArticleNumber.IsSyntax` | Reader and Transit accept `1*16DIGIT` only. Tokens of 17 to 20 digits are currently rejected. |
| `NntpArticleTxFraming.ArticleNumber` | `long`. Values above `long.MaxValue` cannot be represented. Negative values are rejected. |
| `NewsgroupRecord` watermarks | Already `ulong`. `NewsgroupSnapshot` formats them with `Utf8Formatter` into 20-byte digit buffers, so `GROUP`/`LIST` emission can already produce up to 20 digits if the database supplies those values. |
| `MySqlNntpDbConnection.ConvertUnsignedCount` | Accepts CLR `ulong` through `ulong.MaxValue`. A signed `long` is accepted only when non-negative, so values above `long.MaxValue` cannot round-trip through a signed provider mapping. |
| `nntpgroups.count_high` / `count_low` | Live column types are not declared in checked-in DDL. Existing `nntpgroups` tables have no checked-in `CREATE TABLE`. `BIGINT UNSIGNED` support is unverified. |
| Numeric overview commands | Reader `OVER`/`LISTGROUP`/`NEXT`/`LAST`/`HDR` return `500`. Numeric `ARTICLE`/`HEAD`/`BODY`/`STAT` return `423`/`412`. |

MySQL DDL and provider mapping must be verified before claiming that existing watermark columns can store the full unsigned 64-bit range. That verification is an explicit remaining risk.

**D1 implementation note, 2026-12-24.** OverviewDB identity pages, `MaxArticleNumber`, allocation, serving codecs, and local indexes now preserve the accepted unsigned 64-bit range. The table above remains the D0 review finding. Reader/Transit wire parsers, signed `long` framing, MySQL watermark DDL, and numeric overview commands remain later-phase work.

### Required future tests

These are future acceptance criteria. They are not authorised by this documentation task.

- values immediately below and above 2,147,483,647
- values above five billion
- values above 50 billion
- values immediately below and above `long.MaxValue`
- 16-digit tokens at the RFC grammar boundary
- 17-digit through 20-digit tokens
- the maximum unsigned 64-bit value
- rejection of values that overflow unsigned 64-bit parsing
- rejection of tokens longer than 20 digits
- correct formatting and parsing across every relevant NNTP command
- no signed/unsigned truncation, wrapping, or clamping
- database watermark round-trips for the full unsigned 64-bit range, after DDL verification
- partition-boundary and range-query behaviour above 32-bit and above 48-bit values
- integration tests against representative real-world NNTP clients

---

## Decision 2 — Logical newsgroup cardinality

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted decision.** One logical NNTP newsgroup must support approximately 70 billion records or more.

This is an explicit product requirement. It is not worked around by splitting the logical group into multiple NNTP groups.

This requirement depends on Decision 1. Seventy billion exceeds both the RFC 3977 31-bit maximum and a signed 32-bit client integer. It fits in unsigned 64-bit space, including gaps from abandoned grants.

Article numbers remain globally unique within that logical group. Physical partitions and servers do not create separate NNTP groups.

---

## Decision 3 — Sealed-tail drain semantics

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted decision.** Retain the D0 recommendation:

- Sealing prevents new publisher fan-out to the old tail.
- Already-journalled memberships remain valid for that partition’s stream.
- The sealed owner drains those existing sequences.
- New memberships target the new tail.
- A retry never silently changes its frozen partition or sequence.

Move remains different: `PartitionId` stays the same, so retry goes to the new owner of that identity.

### Drain lifecycle accepted with this decision

The old partition may finally reject ingest only when drain is complete. Accepted completion rule:

1. Catalogue marks the old tail `Sealed` and publishes the new tail.
2. Publishers stop assigning new memberships to the old `PartitionId`.
3. The sealed owner continues to accept only sequences that were already assigned on its producer streams, including retries of those sequences.
4. Drain is complete when every producer stream that targeted the sealed partition has no pending journalled sequence for that partition, and the sealed log contains every accepted sequence through the last assigned sequence of each such stream.
5. After drain completion, the sealed partition rejects further ingest. Reads continue.
6. A membership journalled after seal to the old partition is a publisher defect. It is not silently rerouted to the new tail.

D4/D5 implement the sealed-tail drain lifecycle against this accepted decision. Replacement Open tail publication is implemented and verified after durable drain completion. Decision 3 is complete. D6 locator work is not authorised by this completion.

### Drain lifecycle implementation notes

A producer sequence is assigned when `overviewdb_producer_streams.last_assigned_seq` advances to that sequence while the partition is Open. Reader and Transit record that assignment on the MySQL primary before the journal freeze. The named partition fence serialises assignment against seal. Arrival time and a publisher-claimed sequence are not eligibility evidence.

Seal acquires the same named fence, increments generation, sets `state = Sealed` and `drain_state = Draining`, and freezes the producer-stream high-waters. After that durable boundary, a new sequence cannot become eligible for the sealed partition. A sequence already assigned remains eligible for drain, including retries.

Drain is complete only when every snapshotted producer stream has a durable committed sequence at least as high as its last assigned sequence, no prepare sidecar or missing membership assignment remains, remaining grant is not blocking eligible work, and `drain_state = Complete` is persisted. Completion is not inferred from idle RPC, an empty process, a timeout, a missing next sequence, or unused grant.

After durable completion the sealed partition rejects further ingest with `DrainComplete`. Existing memberships remain lookupable. A sealed partition never receives a new grant. If eligible work cannot be numbered within the remaining grant, drain stays incomplete and the frozen assignment is preserved.

### Replacement Open tail publication

The replacement writable tail is published only after the previous tail is `Sealed` and `drain_state = Complete`. Publication fails closed when drain is incomplete, a producer sequence remains outstanding, local durable state is ambiguous, the owner is unregistered or unreachable, or article-number allocation is exhausted. Drain completion is not inferred from process idleness, elapsed time, unused grant, or missing RPC.

The MySQL primary records the transition in two catalogue steps that publishers cannot observe as a writable tail until the second step commits:

1. `BeginReplacementTail` allocates a never-reused partition identity, inserts a `Creating` partition with generation 1 and no grant, and records `overviewdb_tail_successors`. The previous tail remains the newsgroup tail. A retry returns the same replacement identity.
2. The recorded owner opens the Creating partition under `writer.ovlk` and proves the catalogue `QueryEndpoint` accepts TCP. `CompleteReplacementTail` then issues the initial grant, marks the replacement `Open`, updates `tail_partition_id`, and sets `published_utc` in one transaction.

A crash before the Complete commit leaves the previous sealed drain-complete tail and at most an unpublished Creating successor. A crash after that commit leaves exactly one Open tail. Recovery does not reopen the old partition or create a second replacement. Concurrent publishers serialize on the predecessor named fence and the successor primary key.

The new tail starts with empty producer-stream state. The first assignment on each producer is sequence 1. The old tail keeps its frozen high-water. New memberships resolve the current Open tail. Frozen memberships keep their original partition, generation, and sequence, including retries after replacement.

Operator publication uses `--publish-replacement-tail` against the owner data directory while the owner membership endpoint is listening. If the operation is indeterminate, read `overviewdb_newsgroups.tail_partition_id`, `overviewdb_tail_successors`, and the replacement partition state. A Creating successor is unpublished: retry the same predecessor. An Open successor that is the recorded tail is the published replacement. Do not reopen the sealed predecessor or allocate a second partition identity for the same predecessor.

---

## Decision 4 — Ownership fencing

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted decision.** Retain the five D0 fencing conditions:

1. Catalogue writes and fencing reads use the MySQL primary.
2. Every durable ingest validates the live ownership generation immediately before append, or uses an equivalent exclusive fence that the switch waits to acquire.
3. Catalogue unavailability rejects writes. Last-known-good ownership is forbidden.
4. Copy-then-switch pauses source ingest before generation increment.
5. Destination writes are rejected until it is the recorded owner at the new generation.

### Why last-known-good shared-configuration refresh cannot be reused

**Verified repository fact.** `OverviewDbSharedConfigurationService` keeps the last known-good `nntpsharedconfig` snapshot after a later refresh failure. That behaviour is appropriate for RabbitMQ connectivity settings that should not flap the process on a transient MySQL read error.

Ownership is different. After a generation switch, a stale owner that continues from a cached generation can append records the new owner also believes it owns. Fencing therefore requires a live primary observation, or fail-closed refusal, on every durable write. Last-known-good ownership would convert a MySQL outage into a possible dual-writer window.

Under the five conditions, a stale owner cannot append after it observes the new generation or loses the catalogue. An implementation that writes from a cached generation would fail this decision.

---

## Decision 5 — Single-copy disk-loss model

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted decision.** Keep single-copy local durability. Do not add replication, replica promotion, or automatic failover.

Consequences:

- Loss of a server’s disks makes every interval hosted on that server unavailable.
- Range commands covering those intervals fail closed.
- Other intervals of the same logical newsgroup remain readable when their partitions are available.
- The affected tail cannot accept new memberships until controlled recovery or replacement from backup.
- Recovery depends on backup and restore of the lost partitions.
- Backup and restore must be operational before production ingest begins.

There is no replica to promote. Restore time for a large partition remains unmeasured.

---

## Decision 6 — MySQL placement authority

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted decision.** The MySQL primary is the placement and grant authority.

Responsibilities:

- partition placement
- ownership generations
- article-number grants
- tail identity and state
- migration and split transitions

No etcd, Raft, or other consensus system is introduced.

Availability and fail-closed requirements:

- Catalogue writes and fencing reads use the primary.
- If the primary is unreachable, writes fail closed.
- Grant and generation updates are atomic on the primary.
- OverviewDB already requires `ConnectionStrings:NntpDB`. Catalogue HA, backup, and failover procedures are still unspecified.
- Last-known-good ownership caches are forbidden. See Decision 4.
- Article-number grant and watermark columns must be verified as unsigned 64-bit storage before production use. Live `nntpgroups` DDL is not checked in.

---

## Decision 7 — Roadmap corrections

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted recommendations.** These sequencing corrections are accepted. D1 does not implement D2 or later phases.

| Recommendation | Justification |
|---|---|
| Split D8 into range aggregation and Message-ID lookup | `LISTGROUP`, `OVER` range, `NEXT`, `LAST`, and numeric `ARTICLE` do not need the locator. `OVER <message-id>` does. |
| Keep D5 test stubs separate from production readiness | Fan-out unit tests may stub placement. Production publish needs real tail identities from D3/D4. |
| Move backup/restore before first production ingest | Single-copy disk loss is otherwise unrecoverable. D10 is too late if D6 starts production ingest. |
| Require sealed-tail drain and fencing decisions before their implementation dependencies | D2 cannot implement fencing without Decision 4. D4/D5/D6 cannot implement seal-and-advance without Decision 3. |
| Preserve D1 and D2 as independently developable prerequisites that converge at D3 | D1 is local serving indexes. D2 is catalogue fencing. They meet when one server hosts many range partitions. |

D1 remains the correct first storage implementation phase after D0 acceptance. D1 does not emit NNTP article numbers, but it must use types and indexes that preserve the full unsigned 64-bit representation. Current 48-bit identity encoding is an implementation gap for that requirement.

No production consumer may be started against the existing partition-`1` topology.

---

## Decision D6-1 — Message-ID locator and NNTP command scope

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted option.** Option 1A from [`OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md`](OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md).

**Accepted contract.** D6 implements the hash-sharded Message-ID locator, durable locator updates integrated with membership publication, rebuild from authoritative partition logs, and group-less Message-ID resolution that returns every durable membership. Lookup must work across newsgroups, partitions, servers, and sealed predecessor partitions. Locator entries and lookup results preserve the full unsigned 64-bit article-number range.

D6 does not implement NNTP `OVER`, NNTP `OVER <message-id>`, `XOVER`, `CAPABILITIES` `OVER` advertisement, range aggregation, or other D8 Reader serving functionality.

**Scope boundaries.** Decision 7 already separated Message-ID lookup from range aggregation. D6 delivers the locator that later Message-ID overview serving needs. D8 owns the NNTP commands.

**Consequences for D8.** D8 implements `OVER <message-id>`, range `OVER`, `XOVER`, RFC 3977 capability advertisement, Reader aggregation, and serving. D8 must follow RFC 3977 for `OVER <message-id>`, including support without a selected group, unless the project owner later accepts an explicit product deviation.

**Consequences for D9.** D9 consumes the D6 locator model. Partition movement and split remain D9 work.

This acceptance does not authorise D6 implementation.

---

## Decision D6-2 — Locator durability and membership ACK

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted option.** Option 2A from [`OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md`](OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md).

**Accepted contract.** The OverviewDB membership ACK (`Durable` / `AlreadyPresent`) waits for both:

1. Membership data and article-number assignment durably appended to the owning partition, with the existing producer assignment and fencing confirmation.
2. The corresponding locator entry durably written to the authoritative locator shard.

The ordering remains:

1. Membership append and fencing confirmation.
2. Locator durable update.
3. Membership ACK.
4. Journal membership `Committed`.
5. Logical `LogicalCompleted` after every frozen membership is complete.

NNTP POST `240` remains in-memory queue admission. It does not wait for journal, membership, or locator durability. Journal logical-submit durability retains its current meaning. TAKETHIS `239` remains ingestion admission.

An `AlreadyPresent` result must also confirm or repair the locator entry before returning success. Locator unavailability fails membership completion closed. It is never interpreted as confirmed absence.

**Scope boundaries.** Before D6, membership ACK confirms durable partition membership and fencing. After D6, membership ACK additionally confirms durable locator presence. D5 did not implement locator functionality. The locator remains derived from authoritative partition logs and is not a membership or numbering authority.

**Consequences for D8.** After a membership ACK, later `OVER <message-id>` serving can rely on locator presence for that membership, unless the locator shard later becomes unavailable.

**Consequences for D9.** Partition movement and split must preserve the same membership-plus-locator ACK rule.

This acceptance does not authorise D6 implementation.

---

## Decision D6-3 — Locator ownership and D9 partition movement

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted option.** Option 3C, including the useful abstraction from Option 3B, from [`OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md`](OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md).

**Accepted contract.** D6 stores stable `PartitionId` values in locator entries and resolves the current partition owner, generation, and endpoint from the MySQL primary. D6 records locator-shard placement in the catalogue, implements fenced locator-shard ownership changes, preserves lookup through and after shard movement, rejects stale writes from a previous shard owner, recovers interrupted shard movement without losing entries or creating dual writers, and provides locator update and rebuild APIs suitable for later D9 split operations.

D6 does not move partition logs, switch partition `ServerId`, create split children, implement partition copy-then-switch, or implement D9 tail movement.

**Single-authoritative-owner constraint.** Staged destination copying is allowed. There must never be two concurrently writable authoritative owners of a locator shard. The catalogue ownership switch and fencing protocol must establish exactly one authoritative owner.

**Scope boundaries.** Locator shard ownership-change is distinct from partition movement. Locator entries name `PartitionId`. A later D9 move that preserves `PartitionId` does not rewrite locator entries. D9 split updates locator references through the D6 API.

**Consequences for D8.** Reader serving resolves current partition location from the catalogue after a locator hit. D8 does not own shard movement.

**Consequences for D9.** D9 owns partition copy-then-switch, partition split, partition movement, and split-driven locator-reference updates through the D6 API. D10 owns later operational rebalance and backup/restore.

This acceptance does not authorise D6 implementation.

---

## Decision R1 — Remote locator-write topology

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted architecture.**

- The partition owner coordinates the locator update.
- If the locator shard is remote, the partition owner sends an internal OverviewDB locator RPC to the current shard owner.
- The locator-shard owner validates current ownership and generation, enforces its own fencing, and durably writes the locator entry.
- The locator-shard owner returns success only after durable completion and fence confirmation.
- The partition owner does not return membership `Durable` or `AlreadyPresent` until it receives that confirmation.
- Ambiguous RPC outcomes are resolved idempotently using the stable membership identity and original partition/article assignment.
- A remote locator failure must never be treated as confirmed absence.

The partition's MySQL named lock does not fence a remote locator shard. Both ownership domains must independently enforce their respective fencing.

**Implementation consequences.** Publishers continue to send membership RPCs to the partition `QueryEndpoint`. The partition fence is released before the locator write. A local shard write still uses independent shard fencing. The source analysis of this topology is [`OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md`](OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md).

This acceptance does not authorise D6 implementation.

---

## Decision R2 — Inter-server locator trust boundary

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted architecture.**

- D6 supports internal OverviewDB-to-OverviewDB locator RPC.
- Existing source-IP allowlisting is extended to admit authorised OverviewDB servers.
- RPC TLS and mutual TLS are explicitly out of D6 scope.
- The RPC must not be exposed on an untrusted network.
- Source-IP allowlisting is network admission only; it is not cryptographic authentication.

**Security limitation.** This path is not authenticated inter-server communication. A remote process that can reach the port and present an allowed source address can submit locator fields. The shard owner still independently validates live ownership, generation, and fences. TLS and mutual TLS may be later security work. They are not a D6 implementation prerequisite.

**Operational requirement.** Operators must keep the locator RPC on a trusted network and admit only authorised OverviewDB, Reader, and Transit source addresses.

This acceptance does not authorise D6 implementation.

---

## Decision R3 — Quiesced locator-shard movement

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted architecture.** The source must stop accepting locator writes before final destination catch-up and catalogue ownership switch.

The movement sequence must:

1. Verify source ownership and generation.
2. Prepare the destination without making it authoritative or writable.
3. Mark the shard as moving/quiescing in the catalogue using a fenced transition.
4. Stop admitting new writes at the source.
5. Drain or safely reject/retry all outstanding writes.
6. Complete destination catch-up.
7. Verify destination completeness and durability.
8. Perform the catalogue ownership and generation switch atomically.
9. Activate the destination as the sole authoritative writable owner.
10. Keep the source permanently fenced from further writes.
11. Recover interrupted transitions to exactly one authoritative owner.

The previous proposal that allowed the source to keep writing until the ownership switch is not accepted.

**Linearisation point.** The MySQL primary commit that increments shard generation and sets the destination `server_id` is the ownership-change linearisation point.

No membership update may be acknowledged against a destination that is not yet authoritative. Temporary staged copying is allowed. There must never be two concurrently writable authoritative owners.

This acceptance does not authorise D6 implementation.

---

## Decision R4 — Quiesced locator-shard rebuild

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted architecture.**

- A missing or damaged locator shard is marked unavailable.
- Locator lookup fails closed for that shard.
- Locator writes fail closed for that shard.
- Rebuild reads authoritative partition logs.
- The shard remains unavailable while reconstruction is incomplete.
- The shard returns to service only after the rebuilt data and recovery metadata are durably complete and verified.

**Historical membership coverage.** Rebuild must include every authoritative partition that can contain a membership for the affected locator shard, including:

- Current open partitions.
- Sealed predecessor partitions.
- Draining partitions.
- Drained partitions.
- Replacement tails.
- Any other partition still authoritative for previously assigned memberships.

Scanning only current open tails is not sufficient. Rebuild must not omit durable historical memberships because a partition is sealed or no longer the current tail.

If any relevant authoritative partition cannot be enumerated or verified, rebuild must not declare the shard complete. Partial lookup results must not masquerade as complete group-less Message-ID resolution.

This acceptance does not authorise D6 implementation.

---

## Decision R5 — Publisher recovery and grouped Present

**Status:** `Accepted — explicit product approval 2026-12-24`

**Accepted architecture.** After D6, a grouped `Present` response from the partition is not sufficient to record journal membership `Committed`. Publisher recovery must obtain locator-confirmed membership completion.

Required semantics:

- Grouped `Present` establishes that the partition already contains the membership.
- The partition owner must ensure the corresponding locator entry is durably present.
- If the locator entry is missing, it must be repaired using the original membership identity and immutable partition/article assignment.
- The locator update must be fenced and durably confirmed.
- Only after locator confirmation may the publisher record journal membership `Committed`.
- `LogicalCompleted` remains conditional on every frozen membership being complete.

No retry may allocate a different article number, change the frozen target, or advance the producer sequence.

NNTP `240` and TAKETHIS `239` remain in-memory queue admission.

This acceptance does not authorise D6 implementation.

---

## Future unsigned 64-bit preservation requirements

If Decision 1 is accepted, every relevant layer must preserve the full unsigned 64-bit value:

- OverviewDB storage and indexes
- article-number allocation and grants
- partition interval metadata
- MySQL watermarks and associated schema
- Reader and Transit parsing
- NNTP range parsing
- `GROUP` and `LIST` output
- `LISTGROUP` and `OVER` output
- numeric `ARTICLE`, `HEAD`, `BODY`, and `STAT` responses
- `NEXT` and `LAST`
- Message-ID lookup results
- logging, metrics, and diagnostics

Wire phases must additionally implement the 20-digit token extension. Internal `ulong` storage does not by itself make current 16-digit parsers sufficient.

## Register outcome

D0 Decisions 1–7 are **accepted** as explicit product approval dated 2026-12-24. The accepted architecture is the governing design baseline. D1 is authorised. D2 and later phases remain unauthorised until a later explicit task.

D6 decisions D6-1, D6-2, and D6-3 are **accepted** as explicit product approval dated 2026-12-24. D6 implementation decisions R1, R2, R3, R4, and R5 are **accepted** as explicit product approval dated 2026-12-24. The accepted D6 contract is recorded above and in [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md). D6 implementation remains unauthorised until a later explicit task. Production ingest remains gated by the unimplemented backup/restore requirement.

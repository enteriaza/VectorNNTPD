# OverviewDB D0 architecture acceptance review

**Date:** 2026-12-24
**Status:** Review complete. D0 Decisions 1–7 were **accepted** on 2026-12-24 as explicit product approval. This review document preserves the original findings. D1 local serving indexes are authorised. D2 and later phases are not authorised by that acceptance.

This review evaluates the distributed architecture against the actual repository. The original review was not permission to start D1. Product approval on 2026-12-24 accepted Decisions 1–7 and authorised D1.

This document was revised for D0 decision closure. The decisions themselves are recorded in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md). D0 is **accepted**.

Evidence labels used below:

- **Verified repository fact**
- **Existing documented decision** (still proposed; not accepted by this review)
- **Technical inference**
- **Unresolved assumption**

## 1. Repository state

| Item | Observed value |
|---|---|
| Branch | `overviewdb` |
| HEAD | `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c` |
| HEAD subject | `Merge pull request #299 from enteriaza/nodns` |
| Working tree | Dirty. Uncommitted OverviewDB host/storage, Phase E1 publisher journal, tests, and docs remain present. |

**Verified repository fact.** The previously recorded baseline still matches at this decision-closure revision. Existing work was preserved. Nothing was reset, cleaned, stashed, overwritten, discarded, or committed.

Documents reviewed:

- [`OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md`](OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md)
- [`OVERVIEWDB-DISTRIBUTED-DECISIONS.md`](OVERVIEWDB-DISTRIBUTED-DECISIONS.md)
- [`OVERVIEWDB-PHASE-E1-ASSESSMENT.md`](OVERVIEWDB-PHASE-E1-ASSESSMENT.md)
- [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md)
- [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md)
- Local RFC 3977 article-number text in `docs/standards/rfcs/rfc3977.txt`

## 2. Architecture assessment

D0 marks below are review judgements. They are not product acceptance.

| Decision | D0 mark | Why |
|---|---|---|
| A. Logical newsgroup partitioning | Accepted with conditions | Range intervals, one tail, sealed older partitions, and late arrivals numbered on the tail fit NNTP order and scale. Conditions: one live writer per group; sealed partitions must still drain already-journalled memberships; packing of tiny groups stays deferred. |
| B. Article-number allocation | Accepted with conditions | Tail-only allocation with never-reused grants is the right uniqueness protocol. The unsigned 64-bit representation is Decision 1 in the register and was accepted on 2026-12-24. |
| C. Cross-posting and publisher fan-out | Accepted with conditions | Membership fan-out, per-partition sequences, and a durable journal are required. Conditions: freeze partition/sequence/payload before first publish; define recovery when a logical submission is only partly expanded; distinguish broker confirm from ingest. |
| D. MySQL catalogue and fencing | Accepted with conditions | MySQL can be the generation authority without etcd/Raft. Fencing is not yet guaranteed by the written protocol. Every durable append must re-validate the live primary generation and fail closed. Cached last-known-good generation is insufficient. |
| E. Distributed reads | Accepted with conditions | Reader aggregation, covering-partition routing, bounded windows, and fail-closed unavailability are sound. Current storage cannot serve that path. `XOVER`/`XHDR` are HELP-only today. |
| F. Message-ID locator | Accepted with conditions | Hash-sharded locator is the scalable Message-ID map. Durability, rebuild, and unavailability behaviour must be specified before production Message-ID overview lookup. |
| G. Partition movement and splitting | Accepted with conditions | Copy-then-switch can preserve numbers and avoid dual writers if pause, suffix catch-up, generation switch, and fence are ordered as specified. Split must replace coverage atomically. |
| H. Single-copy durability | Accepted with conditions | Matches the earlier reassessment and the stated requirements. Disk loss is interval unavailability until restore. Backup/restore cannot wait until D10 if production ingest starts earlier. |

## 3. Technical findings

### F1. Current implementation still assumes one partition

**Verified repository fact.** [`OVERVIEWDB-ARCHITECTURE.md`](OVERVIEWDB-ARCHITECTURE.md) still states that each newsgroup belongs to one ownership partition. `OverviewPublisherJournal.InitialPartitionId` is `1`, and recovery rejects any other partition identity (`OverviewPublisherJournal.cs`). `OverviewPartition.ExpandNewRecords` expands one article into every named newsgroup inside one partition. `OverviewStore` opens local directories only and does not coordinate machines.

This contradicts the target scale model. It does not contradict the review: the distributed documents already treat those assumptions as invalid. Production consume against partition `1` remains out of scope.

### F2. Range partitioning is suitable; one tail is a capacity limit, not a uniqueness bug

**Existing documented decision.** Architecture §§4–5 and decisions D1–D3/D5.

**Technical inference.** Article-number intervals make `LISTGROUP`, `OVER range`, `NEXT`, `LAST`, and numeric `ARTICLE` contact only covering partitions. Hash placement of overview records would make those commands contact every partition of a 70-billion-record group.

**Technical inference.** One writable tail means one live ingest writer per newsgroup. That preserves uniqueness and RFC 3977 arrival order. It also means one huge group cannot increase live ingest throughput by adding servers. Storage and read capacity still grow by sealing and moving older intervals.

**Unresolved assumption.** The acceptable live ingest rate of one tail writer has not been measured for production `MaxPendingRecords = 20000`. Existing linger numbers in [`OVERVIEWDB-LINGER.md`](OVERVIEWDB-LINGER.md) are single-partition local measurements with a 32-record close threshold.

### F3. Sealed-tail retry is underspecified

**Existing documented decision.** Retries reuse the original partition, sequence, and payload. Sealed partitions reject new memberships. Tail advance creates a new `PartitionId`.

**Technical inference.** These rules collide unless a sealed partition continues to ingest memberships that were already journalled to its stream.

Scenario:

1. Publisher journals membership to tail `P1`, sequence `N`.
2. Catalogue seals `P1` and opens tail `P2`.
3. Publisher or queue retries the frozen operation for `P1`.

If `P1` now rejects all new memberships, the membership is lost or stuck. If the publisher recomputes the tail and sends the article to `P2`, the frozen `P1` sequence stream breaks and `P2` may allocate a number for a membership that `P1` might still commit.

**Recommendation awaiting approval.** Seal stops new fan-out to that partition. The sealed owner continues to accept already-journalled sequences for its own stream until that stream is drained. Those in-flight memberships keep numbers from the sealed partition’s remaining grant. New articles after the seal go only to the new tail.

Move is different: `PartitionId` stays the same, so retry to the new owner of that identity is correct.

Architecture §6.2 currently describes only the move case.

### F4. Allocation crash and concurrency rules are plausible, not yet proven

**Existing documented decision.** Architecture §5.3: one catalogue grant, local assignment, never reuse abandoned numbers, recover grant from catalogue, recover `NextArticleNumber` from `catalogue.ovct`.

**Verified repository fact.** Current numbering is local to one partition. After publication, `OverviewPartition.NumberAppendedRecords` assigns the next number in log order. `catalogue.ovct` stores next numbers and assignments as `ulong`. There is no grant, tail, or generation field.

**Technical inference.** Tail-only allocation avoids duplicate numbers if and only if:

- only the current tail at the current generation may assign
- grant updates are atomic on the MySQL primary
- a sealed partition cannot assign numbers for newly fanned-out articles
- recovery never rewinds `NextArticleNumber`

**Unresolved assumption.** Grant size, seal threshold, and concurrent grant-request behaviour are untested because they are unimplemented.

### F5. Unsigned 64-bit article numbers are an accepted product decision

See §5. The previous D0 review treated the RFC 31-bit limit as a practical interoperability ceiling and listed strict RFC 3977 as an equal alternative. A later D0 revision proposed 48-bit article numbers so that wire tokens could remain inside the RFC 16-digit grammar. This revision replaces that 48-bit proposal. The VectorNNTP decision is full unsigned 64-bit article numbers internally, with a separate NNTP wire extension for up to 20 decimal digits. Status: `Accepted — explicit product approval 2026-12-24`. Strict RFC 3977 remains a distinct conformance constraint.

### F6. Fan-out recovery needs a complete journal expansion rule

**Verified repository fact.** E1 journals one schema-v2 payload and one sequence per article. Recovery republishes pending submits with the original payload. Publisher confirm is not ingest.

**Existing documented decision.** D8/D9/D10: allocate numbers at the tail; journal every membership with frozen partition, sequence, and payload; independent streams.

**Technical inference.** Partial failure is recoverable if every membership is durable in the journal before its first publish. If the publisher journals the logical article and then crashes after journalling only some memberships, recovery must either:

- finish expanding the remaining memberships, or
- treat the logical submission as incomplete and refuse to mark it done.

If remaining memberships are expanded after a tail change, those not-yet-journalled memberships may target the new tail. Already-journalled memberships must keep their frozen partition. That split is correct only if it is explicit.

**Technical inference.** After RabbitMQ confirm, recovery of a lost ingest depends on durable queues and consumer redelivery, not on the publisher journal. E1 already documents that confirm is not ingest. Fan-out does not change that boundary.

**Verified repository fact.** Current `OverviewPartition` recognises exact `(group_id, Message-ID)` duplicates and does not append them again. A retried committed membership therefore keeps its number, once ingest exists.

### F7. MySQL can fence writers only under stricter rules than current shared-config refresh

**Verified repository fact.** OverviewDB already requires MySQL and `nntpsharedconfig`. `OverviewDbSharedConfigurationService` keeps the last known-good snapshot after a later refresh failure.

**Existing documented decision.** D13: MySQL catalogue, generation on ingest, fail closed if the catalogue is unreachable. etcd/Raft are not introduced.

**Technical inference.** MySQL InnoDB can provide atomic grant and generation updates on a single primary. That is sufficient for this single-copy design. It is not sufficient if writers cache generation the way shared configuration caches RabbitMQ settings.

Stale owner append after generation change is possible if any of these hold:

- ingest checks only a local cached generation
- ingest uses a last-known-good catalogue snapshot after MySQL becomes unreachable
- ingest reads a replica that has not yet applied the switch
- a write is admitted, then the generation changes, then the append commits without a second check
- source writes continue during copy-then-switch because admission was not paused

**Recommendation awaiting approval.** Fencing holds only when all of the following are true:

1. Catalogue writes and fencing reads use the MySQL primary.
2. Every durable ingest re-reads `(PartitionId, ServerId, Generation, State)` immediately before append, or holds an equivalent exclusive fence that the switch waits to acquire.
3. Catalogue unreadability rejects writes. Last-known-good is forbidden for ownership.
4. Copy-then-switch pauses source ingest before the generation increment.
5. The destination does not accept writes until it is the recorded owner at the new generation.

Under those conditions, a stale owner cannot append after it observes the new generation or loses the catalogue. A stale owner that never observes the change and is allowed to keep writing from cache **can** append. That implementation would fail D0.

**Unresolved assumption.** MySQL primary HA, failover, and backup are operational dependencies. They are not specified in the current OverviewDB host beyond `ConnectionStrings:NntpDB`.

### F8. Current serving path cannot support distributed reads at scale

**Verified repository fact.**

- `OverviewPartition` keeps every record in `_records`.
- `TryGetByArticleNumber` scans that list (`OverviewPartition.cs` lines 233–249).
- `QueryRange` scans, then sorts (`OverviewPartition.cs` lines 272–292).
- `TryGetByMessageId` uses an in-memory `IdentityTable`.
- `identity.ovix` is written and not used for lookup ([`OVERVIEWDB-STORAGE-FORMAT.md`](OVERVIEWDB-STORAGE-FORMAT.md)).
- Reader `GROUP` uses MySQL `nntpgroups` watermarks (`Group.cs`, `NntpGroupQueries.SelectNewsgroups`).
- Reader `ARTICLE`/`HEAD`/`BODY`/`STAT` by Message-ID fetch bodies from Storage or BackFiller. Numeric forms return `412`/`423` without OverviewDB lookup (`Article.cs`).
- `OVER`, `LISTGROUP`, `NEXT`, `LAST`, and `HDR` return `500 Command not implemented`.
- `NntpVerbClassifier` recognises `OVER` and `HDR`. It does not recognise `XOVER` or `XHDR`. HELP advertises both.

**Technical inference.** Decision D16 is a prerequisite for any large partition. D1 is the correct first storage phase. Distributed aggregation cannot be honest on top of the current linear scans.

**Existing documented decision.** D11/D12: Reader aggregates; unavailable covering partitions fail closed.

**Technical inference.** Range commands must stream windows. RFC 3977 `LISTGROUP` with no range means `1-`. At 70 billion articles the server may stream a long response, but it must not materialise the group. Architecture §8.2 already requires windowed execution.

### F9. Locator requirements are incomplete

**Existing documented decision.** D4: hash-sharded locator stores memberships, not overview text.

**Technical inference.** The locator is required for `ARTICLE <message-id>` number reporting and optional `OVER <message-id>`. Range commands do not need it.

Required rules that are still only partly written:

- Ingest ACK waits for the locator update if Message-ID lookup must be complete.
- Locator shard unavailability fails Message-ID overview/number lookup closed. It must not invent `430` for a stored article.
- Range commands continue if the covering range partitions are available.
- Rebuild from partition logs is the recovery path. Rebuild cost grows with membership count and must be operable per shard.
- Locator lag after a successful range-visible ingest is a consistency bug if `OVER <message-id>` is advertised.

**Unresolved assumption.** Locator shard count, hash function, and storage engine are unspecified.

**D6 decision closure, 2026-12-24.** Accepted D6-1, D6-2, and D6-3 close the F9 scope questions: D6 implements the locator and group-less resolution; membership ACK waits for the durable locator entry; locator unavailability fails closed; rebuild is per shard from partition logs. Hash function, shard count, and storage engine remain engineering choices. See [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md) and [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md).

### F10. Copy-then-switch is viable; split coverage must be atomic

**Existing documented decision.** D14 and architecture §§9–10.

**Technical inference.** During copy, the source remains the only writer. After suffix catch-up and verification, one catalogue transaction increments generation and switches `ServerId`. The source then rejects the old generation. Readers refresh after the switch. This preserves `PartitionId` and article numbers.

Split creates two new identities because coverage changes. The catalogue must replace the parent interval with two child intervals in one atomic update. Until that update, only the parent serves. After it, only the children serve. Dual serving of the same number is forbidden.

**Technical inference.** Readers with a stale placement cache may query the old location after a move. That is a temporary failure or a redirect, not a silent miss. Architecture §8.4 says readers use the destination after the switch. Cache invalidation latency must fail closed rather than return `423` for a moved article.

### F11. Single-copy disk loss is interval unavailability

**Existing documented decision.** D15. Replication was discarded earlier in [`OVERVIEWDB-REASSESSMENT.md`](OVERVIEWDB-REASSESSMENT.md).

**Technical inference.** If a server’s disks are lost:

- every partition on that server is unavailable
- range commands covering those intervals fail closed
- other intervals of the same newsgroup can still be read
- the tail, if it lived on that server, cannot accept new memberships until restore or a controlled replacement from backup
- there is no replica promotion

Backup and restore of one partition are production requirements as soon as that partition holds accepted memberships. They are currently listed only in D10.

## 4. E1 implementation assessment

Classifications below use the D0 labels. They refine [`OVERVIEWDB-PHASE-E1-ASSESSMENT.md`](OVERVIEWDB-PHASE-E1-ASSESSMENT.md). A placeholder is not treated as a capability.

| Component | D0 class | Evidence |
|---|---|---|
| `DurableAppendLog` | Retain | Single-writer durable log, torn-tail recovery, fail-closed complete corruption. |
| `OverviewStore` | Extend | Local multi-partition directories work. No ownership, generation, or remote placement. |
| `OverviewPartition` ingest / sequences / dedup | Extend | Durable local ingest works. No generation check. Multi-group expansion is the current single-partition shape. |
| `IngestionRecord` | Extend | Article-level record with `Newsgroups[]`. Distributed ingest needs membership-level operations. |
| Identity `(group, Message-ID)` | Retain | Still the membership identity. |
| In-memory `IdentityTable` and `_records` | Refactor | Working local lookup. Unusable at target partition size. |
| `identity.ovix` / serving indexes | Not yet implemented | Snapshot write exists. Indexed serving does not. `QueryRange` is a linear scan. |
| Local article-number allocation | Extend | Local next-number assignment exists. In-memory numbers and `catalogue.ovct` use `ulong` / `uint64`. Identity pages and `MaxArticleNumber` remain 48-bit. Grants, tails, and sealed intervals do not exist. Unsigned 64-bit NNTP wire emission is not implemented. |
| `producers.ovps` | Retain | Already per partition. |
| E1 publisher journal | Extend | Durability, CRC, torn tail, and retry identity work. Format is single-partition, single-cursor. |
| Schema v2 | Extend | Logical article envelope with producer identity and sequence. No membership or partition fields. |
| Reader/Transit publishers | Extend | Journal-then-publish to `overviewdb.queue` exists. Fan-out does not. |
| Queue topology | Extend | One durable quorum queue, no TTL. Per-partition routing does not exist. |
| OverviewDB consumer | Not yet implemented | Host declares the queue and does not consume. |
| Reader `GROUP` | Extend | Implemented from MySQL snapshot. Not from OverviewDB. |
| Reader Message-ID `ARTICLE`/`HEAD`/`BODY`/`STAT` | Extend | Body fetch works. Overview number reporting does not. |
| Reader numeric article commands | Not yet implemented | Parser currently accepts 1–16 digit tokens. Handler returns `423`/`412`. The proposed extension requires up to 20 digits. |
| Reader `OVER`/`LISTGROUP`/`NEXT`/`LAST`/`HDR` | Not yet implemented | `500` placeholders. |
| Reader `XOVER`/`XHDR` | Not yet implemented | HELP only. Verbs are not classified. |
| Placement catalogue, locator, split, move | Not yet implemented | Documented only. |

**Verified repository fact.** E1 did implement durable publisher submission. It did not implement OverviewDB ingest, distributed routing, or overview reads.

## 5. Unsigned 64-bit article-number assessment

**Accepted Decision 1. Explicit product approval 2026-12-24.**

This revision separates internal unsigned 64-bit representation, NNTP wire representation, strict RFC 3977 conformance, historical commercial behaviour, and current implementation capability.

### 5.1 Internal representation

**Accepted decision, explicit product approval 2026-12-24.** Canonical article numbers are unsigned 64-bit. The `.NET` type is `ulong`. Maximum: `18,446,744,073,709,551,615` (`ulong.MaxValue`).

Expected representations:

| Layer | Representation |
|---|---|
| .NET article number | `ulong` |
| Allocation and grants | Unsigned 64-bit |
| Partition range boundaries | Unsigned 64-bit |
| Watermarks and high-water marks | Unsigned 64-bit |
| Durable indexes and sidecars | Unsigned 64-bit |
| Internal APIs and contracts | Unsigned 64-bit |
| MySQL numeric storage | `BIGINT UNSIGNED`, where supported |

Article numbers remain positive, unique within a logical newsgroup, never reused, and stable across partition movement. Gaps are permitted. Allocation remains at the unique writable tail using catalogue-issued grants.

### 5.2 Strict RFC 3977 conformance

**Verified repository fact.** RFC 3977 §6, local text `docs/standards/rfcs/rfc3977.txt` lines 1949–1968, and grammar line 5420:

- article numbers MUST lie between 1 and 2,147,483,647
- servers MUST NOT send article numbers greater than that limit
- article-number tokens MUST NOT use more than 16 digits
- `article-number = 1*16DIGIT`
- the RFC notes the 31-bit limit is likely to be raised later and advises wider internal types

These are distinct constraints. A server that emits article numbers above 2,147,483,647 is not strictly conformant to the current RFC 3977 numeric limit. A server that emits 17-to-20-digit tokens is not strictly conformant to the current RFC 3977 token grammar. This review does not claim otherwise.

Full unsigned 64-bit values require up to 20 decimal digits. Supporting that range on the wire therefore exceeds both RFC 3977 constraints. Full 64-bit wire support is not described as RFC-conformant.

### 5.3 Established real-world NNTP interoperability

**Historical evidence, not current 2026 provider claims.** Commercial NNTP servers have emitted article numbers above 2,147,483,647.

Recovered evidence is tabulated in Decision 1 of the register. The principal records are:

- Astraweb `GROUP alt.binaries.boneless` high-water marks `2211137611` (2009), `4804959971` (2011), and `10237407092` (2013)
- a 2009 readers-list report that Giganews had already crossed `2^31-1` on that group, plus a 2011 report of Giganews header download for the same group
- Apache Commons Net NET-298, recording `LIST` high-water mark `2705422467` and the need to treat article numbers as `LONG` rather than `INT`

A Giganews `GROUP` transcript with a high-water mark above five billion was not recovered. These records do **not** establish current provider behaviour, 20-digit token support, or universal client compatibility.

The 31-bit RFC limit is therefore a conformance constraint. It is not treated as a practical architectural ceiling for VectorNNTP. Seventy billion records cannot be represented inside the current RFC 3977 numeric range. That fact does not make a 70-billion-record logical group technically impossible to implement.

### 5.4 Accepted VectorNNTP unsigned 64-bit decision

**Accepted decision, explicit product approval 2026-12-24.** Use full unsigned 64-bit article numbers throughout the architecture, and support that full range on the NNTP wire as an explicit protocol extension, including tokens of up to 20 decimal digits.

Intended product requirements attached to that proposal:

- one logical NNTP newsgroup may contain approximately 70 billion articles or more
- article numbers remain globally unique within that logical newsgroup
- article numbers are never reused
- partitioning and movement do not renumber existing articles
- the same article number is presented regardless of which physical partition or server stores the membership
- internal storage and APIs preserve the full unsigned 64-bit value
- NNTP parsers accept up to 20 decimal digits and formatters emit the full unsigned 64-bit range
- values are never silently truncated, wrapped, clamped, or converted to signed representations

Strict RFC 3977 is recorded as a conformance fact. It is not an equally weighted architectural alternative. Splitting a logical group into multiple NNTP groups merely to remain inside 31 bits is not proposed. A 48-bit maximum is not retained.

### 5.5 Actual implementation capability

**Verified repository fact.** Current OverviewDB article-number handling is mixed:

- in-memory `OverviewRecord.ArticleNumber`, query APIs, and `catalogue.ovct` already use `ulong` / `uint64`
- `OverviewDbLimits.MaxArticleNumber = 0xFFFF_FFFF_FFFF`
- identity pages are 18-byte entries and store the article number with `LittleEndian.WriteUInt48`
- `IndexCodec` and `ServingCodec` reject article numbers above that 48-bit ceiling
- `OverviewPartition` rejects numbering above `MaxArticleNumber`

**Verified repository fact.** Current NNTP handling is also mixed:

- `NntpArticleNumber.IsSyntax` accepts `1*16DIGIT` and does not enforce the 31-bit maximum. Tokens of 17 to 20 digits are currently rejected (`NntpArticleNumber.cs` in Reader and Transit).
- `NewsgroupRecord` watermarks are `ulong`. `NewsgroupSnapshot` formats those values with `Utf8Formatter` into 20-byte digit buffers.
- `MySqlNntpDbConnection.ConvertUnsignedCount` accepts CLR `ulong` through `ulong.MaxValue`. A signed `long` mapping cannot carry values above `long.MaxValue`. The live MySQL column types of `nntpgroups.count_high` / `count_low` are not declared in checked-in DDL (`docs/reference/upstream-nntpd/postfilter.md`).
- `NntpArticleTxFraming.ArticleNumber` is `long` and cannot represent values above `long.MaxValue`.
- Reader `OVER`, `LISTGROUP`, `NEXT`, `LAST`, and `HDR` return `500`. Numeric `ARTICLE`/`HEAD`/`BODY`/`STAT` return `423`/`412` without OverviewDB lookup.

**Technical inference.** Current `GROUP`/`LIST` formatting can already emit unsigned values wider than 16 digits if the snapshot supplies them. Current article-number command parsers cannot accept 17-to-20-digit tokens. Current identity encoding cannot store the full unsigned 64-bit range. None of this is completed 64-bit NNTP support, and none of it is strict RFC 3977 conformance for values outside the RFC range or token grammar.

### 5.6 Client compatibility

Unsigned 64-bit article numbers and 20-digit tokens are **not** universally compatible.

- Clients that store article numbers in signed 32-bit integers can overflow or fail above 2,147,483,647.
- Clients that store article numbers in signed 64-bit integers can fail above `9,223,372,036,854,775,807`.
- Clients that accept only RFC 3977 `1*16DIGIT` tokens will reject 17-to-20-digit article numbers.
- Clients that use unsigned 64-bit integers or decimal parsing of up to 20 digits can support the extension.
- Numeric parsing, formatting, range handling, watermarks, and response status lines must all preserve the full unsigned 64-bit value.
- A client that supports a large `GROUP` high-water mark must also be tested for subsequent numeric commands.

Historical provider behaviour does not establish that all existing NNTP clients support 64-bit article numbers or 20-digit tokens.

### 5.7 Required future unsigned 64-bit tests

These tests are future acceptance criteria. They are not authorised or created by this documentation task. The full list is in the register. Minimum later evidence includes:

- values immediately below and above 2,147,483,647
- values above five billion and above 50 billion
- values immediately below and above `long.MaxValue`
- 16-digit, 17-digit, and 20-digit tokens
- the maximum unsigned 64-bit value, overflow rejection, and rejection of tokens longer than 20 digits
- formatting and parsing across every relevant NNTP command
- no signed/unsigned truncation, wrapping, or clamping
- database watermark round-trips after MySQL DDL and provider verification
- partition-boundary and range-query behaviour above 32-bit and above 48-bit values
- integration tests against representative real-world NNTP clients

## 6. Roadmap assessment

The D1–D10 sequence is technically coherent. D0 acceptance on 2026-12-24 authorised D1. D2 and later phases remain unauthorised.

### 6.1 What is sound

- D1 before large partitions: current scans cannot serve target sizes.
- D2 fencing before multi-owner movement.
- D3 local range partitions before cluster move.
- D4 grants before a group needs a second interval.
- D6 consumer after membership fan-out and per-partition queues.
- D9 split/move after ingest and reads exist.
- D17: do not production-consume into partition `1`.

### 6.2 Missing prerequisites

- **Backup/restore of a partition** must exist before that partition holds production memberships. D10 is too late if D6 starts production ingest.
- **Sealed-partition drain rule** (F3 / Decision 3) must be decided before D4/D5/D6.
- **Fencing read rules** (F7 / Decision 4) must be decided before D2 implementation.
- **Unsigned 64-bit representation** (Decision 1) is proposed for D0 acceptance. D1 does not emit NNTP article numbers, but D1 indexes must preserve the full unsigned 64-bit value. Later wire phases must preserve that value and the 20-digit token extension on every command listed in the register.
- **MySQL primary read/write rule** (Decision 6) must be explicit in D2.
- **No production consumer** may start against the existing partition-`1` topology.
- **Operator handling of `overviewdb.queue` backlog** remains necessary while no consumer exists. This is already the E1 state.

### 6.3 Dependency corrections recommended, not applied

These are recommendations. The roadmap file was not rewritten to adopt them.

| Item | Recommendation | Justification |
|---|---|---|
| D5 depends only on D2, with a test stub | Keep test stubs. Do not treat D5 as production-ready before D3/D4. | Fan-out needs real tail identities before production publish. |
| D8 depends on D7 | Split D8 into range aggregation and Message-ID lookup. | `LISTGROUP`/`OVER range`/`NEXT`/`LAST`/numeric `ARTICLE` do not need the locator. `OVER <message-id>` does. |
| D9 depends on D8 | Keep for client-visible move tests. Local move tests can start after D6. | Reader cache refresh is part of the client contract, not of the copy itself. |
| D10 owns backup/restore | Move partition backup/restore earlier, at latest beside first production consume. | Single-copy disk loss is otherwise unrecoverable. |
| D1 parallel with D2 | Keep. | D1 is local storage. D2 is catalogue fencing. They meet at D3. |

### 6.4 Premature scope

Premature until later accepted phases:

- production consumer
- per-partition queue rollout
- Reader overview commands
- locator
- split/move
- replication, etcd, Raft
- compressed serving, unless D1 measurement requires it
- historical multi-partition import

### 6.5 Risks requiring explicit acceptance before implementation

- One tail writer per newsgroup
- Proposed unsigned 64-bit representation, 20-digit wire extension, and the 70-billion logical-group requirement
- Single-copy unavailability after disk loss
- MySQL primary as fencing authority
- Queue-per-partition broker cost
- Journal growth and missing compaction

## 7. Outstanding decisions

The seven closure decisions are recorded in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md). Every entry is `Accepted — explicit product approval 2026-12-24`. The original review wording of those decisions is preserved in the register.

1. **Article-number representation.** Adopt full unsigned 64-bit article numbers internally, and support that range on the NNTP wire as a 20-digit protocol extension. Strict RFC 3977 remains the conformance constraint for both the 31-bit numeric limit and the 16-digit token grammar. Historical commercial servers have emitted larger numbers. Client compatibility is not universal.
2. **Logical newsgroup cardinality.** One logical NNTP group must support approximately 70 billion records. This depends on Decision 1 and is not worked around by splitting the logical group.
3. **Sealed-tail drain rule.** Approve or replace the recommendation in F3 and Decision 3, including when the old partition may finally reject ingest.
4. **Fencing implementation conditions.** Approve or replace the five conditions in F7 and Decision 4.
5. **Single-copy operational consequences.** Accept interval unavailability and backup/restore as the disk-loss model. Do not reintroduce replication.
6. **MySQL catalogue.** Accept MySQL primary as the placement and grant authority, with no last-known-good ownership cache and no etcd/Raft.
7. **Roadmap corrections.** Accept or reject the dependency recommendations in §6.3 and Decision 7, especially splitting D8 and moving backup earlier.

Range partitioning, tail allocation, publisher fan-out, Reader aggregation, locator hashing, copy-then-switch, and local serving-index work were review-accepted **with conditions**. D0 product acceptance on 2026-12-24 authorised D1 local serving indexes. Later phases remain unauthorised.

## 8. D0 recommendation

**D0 is accepted** as explicit product approval dated 2026-12-24.

The original review concluded that D0 was not yet accepted. That conclusion is preserved as review history. Product approval subsequently accepted Decisions 1–7, including fencing conditions, sealed-tail drain rules, and Decision 7 roadmap corrections.

D1 is the correct first storage phase after that acceptance. D1 does not need the 20-digit wire decision to be implemented first, because it does not emit NNTP article numbers. D1 still must use types and indexes that preserve the full unsigned 64-bit representation.

Remain out of scope for D1:

- protobuf or journal changes
- OverviewDB consumer against `overviewdb.queue` or partition `1`
- D2 through D10 implementation
- replication, replica promotion, automatic failover
- etcd, Raft, or another consensus service

## 9. Document updates made by this review

This decision-closure pass updated [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md) and the architecture, decisions, roadmap, E1 assessment, and this review so that they:

- distinguish strict RFC 3977 conformance, historical commercial NNTP behaviour, proposed unsigned 64-bit internal representation, proposed 20-digit NNTP wire extension, actual implementation capability, and decisions still awaiting approval
- replace the previous 48-bit proposal with full unsigned 64-bit article numbers without marking that decision user-approved
- preserve the other D0 findings, including partition-`1` assumptions, in-memory scans, missing indexes and consumer, single-cursor journal, fan-out expansion, sealed-tail retry, fail-closed fencing, locator rules, atomic split/move, and single-copy disk loss
- leave D0 **not accepted** at the time of that review

A later product-approval pass on 2026-12-24 recorded explicit acceptance of Decisions 1–7. The original review findings above remain the historical D0 assessment. No protobuf contract, journal format, or queue topology was changed by D0 acceptance.

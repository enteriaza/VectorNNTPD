# OverviewDB D6 architectural decision analysis

**Date:** 2026-12-24
**Status:** Analysis preserved. The project owner accepted D6-1 Option 1A, D6-2 Option 2A, and D6-3 Option 3C on 2026-12-24. After the later implementation-readiness review, the project owner accepted R1, R2, R3, R4, and R5 on 2026-12-24. Those later decisions are recorded in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md). D6 implementation remains unauthorised and unimplemented. This document is not an implementation report.

This analysis prepared three unresolved D6 scope decisions identified in [`OVERVIEWDB-D0-D5-ARCHITECTURAL-CHECKPOINT.md`](OVERVIEWDB-D0-D5-ARCHITECTURAL-CHECKPOINT.md). The accepted contracts are recorded in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md). The implementation plan is [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md).

## Acceptance record

**Acceptance date:** 2026-12-24
**Authority:** explicit project-owner acceptance of all three recommendations in this analysis.

| Decision | Accepted option | Accepted contract |
|---|---|---|
| D6-1 | Option 1A | D6 implements the hash-sharded locator, durable locator updates, rebuild from partition logs, and group-less Message-ID resolution that returns every durable membership. D6 does not implement NNTP `OVER`, `OVER <message-id>`, `XOVER`, `CAPABILITIES` `OVER` advertisement, or D8 Reader serving. D8 follows RFC 3977 for `OVER <message-id>`, including support without a selected group, unless the owner later accepts an explicit product deviation. |
| D6-2 | Option 2A | Membership ACK (`Durable` / `AlreadyPresent`) waits for durable partition membership, article-number assignment, producer assignment, fencing confirmation, and the durable locator entry. Ordering is membership append, locator update, membership ACK, journal `Committed`, then `LogicalCompleted`. NNTP `240` remains queue admission. `AlreadyPresent` confirms or repairs the locator entry. Locator unavailability fails closed and is never confirmed absence. |
| D6-3 | Option 3C, including Option 3B | Locator entries store stable `PartitionId` values. Lookup resolves current partition owner, generation, and endpoint from the MySQL primary. D6 records locator-shard placement, implements fenced shard ownership change, preserves lookup, rejects stale shard writes, recovers interrupted shard movement, and provides locator update and rebuild APIs for later D9 split. D6 does not move partitions. There is never more than one concurrently writable authoritative owner of a locator shard. |

The original analysis, alternatives, and recommendations below are preserved unchanged except for this acceptance record and the status line.

Claims below are classified as:

- **Verified implementation:** observed in current source, tests, or operator DDL.
- **Documented intended behaviour:** recorded in accepted or draft OverviewDB documents.
- **Inference:** a conclusion drawn from those sources, not an implemented or accepted contract.
- **Proposed future behaviour:** a recommendation awaiting owner acceptance.

## 1. Executive summary

### Current D6 readiness

D0–D5 membership publication is implemented on this working tree. A D6 locator does not exist. The D0–D5 checkpoint concluded that D6 can begin once three scope questions are decided. This analysis confirms that conclusion against the current code.

**Verified implementation relevant to D6:**

- Membership identity is `(canonical newsgroup, Message-ID octets)`.
- Grouped Message-ID lookup is local to one partition: `OverviewPartition.TryGetByMessageId`.
- Production lookup and publish require a newsgroup and a partition identity.
- Reader and Transit `OVER` return the unimplemented placeholder `500`.
- `CAPABILITIES` does not advertise `OVER` or `OVER MSGID`.
- `XOVER` is listed in the static `HELP` inventory and is not a registered verb.
- Placement DDL schema version 3 has no locator tables.

**Documented intended D6 work** from [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md):

- Hash-sharded locator written as part of membership durability.
- Rebuild from partition logs.
- `OVER <message-id>` and group-less Message-ID resolution find every membership.
- Locator shard move preserves lookup.
- Ingest ACK is not issued before the locator update required by the durability rule.

Those completion criteria name NNTP command success, an unnamed ACK, and shard movement without defining the protocol. D6 therefore needs owner decisions before implementation.

### Three decisions requiring owner acceptance

1. **Message-ID lookup and NNTP OVER scope.** Whether D6 implements only the locator and lookup APIs, or also NNTP `OVER <message-id>`, group-less resolution, and/or range `OVER`/`XOVER`.
2. **Locator durability and acknowledgement boundary.** Which existing ACK waits for the durable locator write.
3. **Locator shard movement versus D9 partition movement.** Whether D6 implements locator rebalancing, only a locator model that can survive a later D9 move, or a minimal ownership-change mechanism.

### Recommended decisions in brief

1. **D6 implements the hash-sharded locator, rebuild, and group-less Message-ID resolution that returns every membership. D6 does not implement NNTP `OVER`, `OVER <message-id>`, or `XOVER`. Those commands remain D8 Reader work.**
2. **Membership ACK (`Durable` / `AlreadyPresent`) waits until that membership is locally durable and its locator entry is durable. Journal membership `Committed` and logical `LogicalCompleted` remain downstream of that ACK. NNTP `240` and journal logical-submit durability keep their current meanings.**
3. **D6 implements a locator model whose entries name stable `PartitionId` values, plus a fenced locator-shard ownership-change that preserves lookup. D6 does not copy, switch, or split partition logs. D9 owns partition movement, split, and any locator-reference update required by a split.**

These recommendations preserve unsigned 64-bit article numbers, independent memberships, frozen assignments, MySQL primary placement authority, named-lock and `writer.ovlk` fencing, fail-closed behaviour, and single-copy local durability. The locator remains a lookup mechanism reconstructable from authoritative partition data.

### RFC note on `OVER <message-id>` and a selected group

A later instruction stated that a client MUST be in an active group to use `OVER <message-id>` as an RFC requirement. Local RFC 3977 text does not support that reading.

**Verified standard** in [`docs/standards/rfcs/rfc3977.txt`](../standards/rfcs/rfc3977.txt) §8.3:

- The first form is `OVER message-id`. Listed responses are `224` and `430`. `412 No newsgroup selected` is listed only for the range and omitted forms.
- §8.3.2: if the argument is a message-id and no such article exists, `430` MUST be returned. If the argument is a range or is omitted and the currently selected newsgroup is invalid, `412` MUST be returned.
- For the message-id form, the article number MUST be replaced with zero, except that if there is a currently selected newsgroup and the article is present in that group, the server MAY use that group's article number.
- The RFC example issues `OVER <45223423@example.com>` immediately after `CAPABILITIES`, with no `GROUP`, and the server returns article number `0`.

RFC 2980 §2.8 `XOVER` does require a selected newsgroup and has no message-id form.

D8 command work must follow RFC 3977 unless the owner later accepts an explicit product deviation. D6 locator work does not need that product choice, because this analysis recommends leaving the NNTP command to D8. A product rule that required `GROUP` before `OVER <message-id>` would be a VectorNNTP deviation from RFC 3977, and it would still need group-less locator resolution if later `ARTICLE <message-id>` number reporting is implemented as documented.

## 2. Verified current architecture

### 2.1 Repository baseline

| Item | Observed value |
|---|---|
| Branch | `overviewdb` |
| HEAD | `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c` (`Merge pull request #299 from enteriaza/nodns`) |
| Working tree | Dirty. D1–D5 and D0 Decision 3 remain uncommitted. This analysis created only this file. |
| D6 implementation | Absent |

### 2.2 Components and interfaces

| Component | Role today | Evidence class |
|---|---|---|
| `OverviewPartition.TryGetByMessageId(group, messageId)` | Grouped local identity lookup on one partition | Verified implementation |
| `OverviewPartition.TryGetByArticleNumber` / `QueryRange` | Local article-number lookup and windowed range reads | Verified implementation |
| `ServingCodec.TryBuildOverview` | Builds RFC 3977 overview octets, including field tabs; current partition hit path uses it | Verified implementation |
| `IOverviewDbMembershipSink.TryGetMembershipAsync` | Publisher lookup by newsgroup, Message-ID, optional partition and generation | Verified implementation |
| `OverviewDbRemoteMembershipSink.TryGetMembershipAsync` | Resolves live tail when `partitionId == 0`, then queries the catalogue owner endpoint | Verified implementation |
| `OverviewMembershipRpc` | `OVDM` v1 lookup (`1`) and frozen publish (`2`). Lookup frames carry partition, server, generation, newsgroup, and Message-ID | Verified implementation |
| `OverviewMembershipReceiver` | Validates live owner, then looks up or ingests on a locally owned partition | Verified implementation |
| `OverviewMembershipPublication.PublishLogicalAsync` | Publishes unfinished frozen memberships; writes `LogicalCompleted` only when every membership is complete | Verified implementation |
| `OverviewPublisherJournal` | Durable logical submit, membership snapshots, and logical completion | Verified implementation |
| Reader/Transit `Over.HandleAsync` | `NntpCommandNotImplemented` → `500 Command not implemented` | Verified implementation |
| Reader `Article` Message-ID path | Storage/BackFiller body lookup; reports article number `0` | Verified implementation |
| Reader `GROUP` | Selects a group from a catalogue snapshot; does not query OverviewDB article numbers | Verified implementation |
| Hash-sharded Message-ID locator | Documented target only | Documented intended behaviour |
| Reader query aggregation / serving RPC | Documented D8 target only | Documented intended behaviour |

Current grouped lookup cannot answer a Message-ID without a newsgroup. After Decision 3, one logical newsgroup can already span sealed predecessor partitions and one Open tail. Frozen retries stay on the predecessor. Live-tail lookup is therefore insufficient even for grouped identity of older memberships. **Inference:** a locator, or an exhaustive scan of every partition of every group, is required for group-less Message-ID resolution. Scanning every partition is the alternative rejected by accepted distributed decision D4.

`QueryEndpoint` in D5 is the membership RPC endpoint. **Verified implementation:** OverviewDB listens for lookup and frozen publish. There is no implemented Reader serving RPC for `QueryRange` or overview fetch.

### 2.3 Actual publication and acknowledgement sequence

**Verified implementation:**

1. Reader or Transit POST admits the article with `TryAdmit`. After admission, history is remembered and `NntpResponses.ArticleReceivedOk` (`240`) is written. See `src/VectorNNTPD.ReaderService/Session/Commands/Post.cs` and the Transit counterpart.
2. The spool worker later calls `IncomingSpoolWriterService.EnqueueOverviewWorkAsync`, which canonicalises and durably appends the version-2 logical submit through `OverviewPublisherJournal.Append`, then enqueues publication work. Workers do not make NNTP `240` wait for membership durability.
3. `OverviewMembershipPublication.PublishMembershipAsync` looks up `(newsgroup, Message-ID)` before retry. Only `ConfirmedAbsent` permits a new ingest. Other lookup failures fail closed or remain pending.
4. The receiver `PublishAsync` returns `Durable` only after local ingest, a visible non-zero article number, a matching original producer assignment, and drain evaluation. `IngestAsync` holds `writer.ovlk`, acquires `GET_LOCK('overviewdb:p:{partitionId}')`, appends, and `ConfirmHeldAsync` confirms the fencing connection still holds the lock.
5. `AlreadyPresent` is returned when the identity is already durable and the original producer assignment matches.
6. The publisher records journal membership `Committed` only after a durable or already-present outcome.
7. `PublishLogicalAsync` writes `LogicalCompleted` only after every frozen membership is complete.

The D0–D5 checkpoint records four client or publisher acknowledgements:

| Boundary | Current meaning |
|---|---|
| NNTP `240` | In-memory queue admission |
| Journal durability | Durable logical submit |
| Membership ACK | Local durable append, article-number assignment, membership assignment, and fencing confirmation |
| Logical completion | Every frozen membership durable or already present |

**Inference:** none of those four boundaries currently mention a locator, because no locator write exists.

TAKETHIS uses `239` for ingestion admission. That transit acknowledgement is outside the four POST/`240` boundaries named in the checkpoint. D6 should leave `239` unchanged unless the owner later expands ingest-ACK scope.

### 2.4 Current locator-related capabilities and gaps

**Present today:**

- Per-partition identity index and exact Message-ID verification.
- Compact in-memory `_records` locators inside one open partition. Those are D1 serving locators, not the D6 hash-sharded Message-ID locator.
- Fail-closed grouped lookup outcomes on the membership RPC: Present, ConfirmedAbsent, CatalogueUnavailable, PartitionUnavailable, OwnershipMismatch, GenerationMismatch, Indeterminate, AssignmentConflict.
- Partition logs from which a future locator can be rebuilt.

**Absent today:**

- Hash function, shard count, shard store, and shard map.
- Group-less lookup API.
- Locator write on the membership path.
- Locator rebuild, locator fencing, and locator shard movement.
- Reader serving path that fetches overview fields for `OVER`.
- Tests that a Message-ID lookup finds every membership of a cross-post without naming a group.
- Tests of NNTP `OVER` beyond verb parsing and RX logging. Current command handling is the `500` placeholder.

Checkpoint compact-locator language refers to D1 in-memory partition serving state. D6 locator work is a separate global map from Message-ID to membership list.

### 2.5 Documentation, roadmap, and implementation discrepancies

These discrepancies are recorded. This analysis does not silently resolve them.

| Topic | Documentation or roadmap | Current implementation or other documents |
|---|---|---|
| Architecture draft status | `OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md` still says D2 and later phases are not authorised by D0 acceptance | D1–D5 are implemented on this branch. Phase documents govern implemented contracts. |
| Architecture completion | Draft still describes RabbitMQ per-partition queue completion and consumer ACK after `IngestAsync` | D5 replaced broker confirmation with membership RPC durability. RabbitMQ confirmation is not OverviewDB durability. |
| Catalogue on the commit path | Architecture §9.1: catalogue is not on the per-article commit path | D5 ingest reads live owner/generation from the MySQL primary and holds the named fence across the append. |
| D5 ingest ACK wording | D5 pipeline text: “NNTP acceptance of the article remains the durable journal append” | Client-visible POST `240` precedes journal append. Journal append is publisher durability. |
| D5 out-of-scope label | D5 lists “D7 partition movement or splitting” | Current roadmap D9 owns move and split. There is no D7 phase. |
| D6 completion versus D8 | D6 names `OVER <message-id>`. D8 lists `OVER`/`XOVER` | Decision 7 split Message-ID lookup from range aggregation. Current `OVER` is unimplemented. |
| Architecture command table | `OVER <message-id>` and group-less lookup are Reader command paths | Reader `OVER` returns `500`. `CAPABILITIES` does not advertise `OVER`. |
| Locator store | Checkpoint lists an unverified concern: MySQL, local disk, or both | No locator storage exists. Architecture stores only the shard map in the catalogue. |
| Local architecture status | `OVERVIEWDB-ARCHITECTURE.md` still says the ACK boundary, consumer, and poison topology remain future work | D5 implemented membership ACK. The remaining future ACK is D6 locator durability. |
| RFC group requirement | Later instruction: client MUST be in an active group for `OVER <message-id>` | RFC 3977 §8.3 allows the message-id form without a selected group. Range `OVER` and `XOVER` require a selected group. |
| Partition move states | Catalogue DDL allows `Copying` and `Switching` | Those states are reserved. Copy-then-switch is unimplemented. |

## 3. Decision 1 — OVER and Message-ID scope

### 3.1 Current behaviour

**Verified implementation:**

- Reader and Transit register `OVER` with `RequiresAuthentication | RequiresReader`. Transit therefore rejects reader `OVER` by role. Both trees currently return `500`.
- `NntpVerbClassifier` recognises `OVER`. It does not recognise `XOVER`. An `XOVER` command is an unknown verb.
- `HELP` lists `OVER [range / message-id]` and `XOVER [range]` as static inventory on both roles. `CAPABILITIES` is the authoritative advertisement and currently omits `OVER`.
- `LIST OVERVIEW.FMT` is registered. Overview command serving is still unimplemented.
- `OverviewMembershipRpc` lookup requires newsgroup and partition. There is no group-less RPC.
- `ARTICLE <message-id>` already retrieves the body from the Storage/BackFiller path and reports article number `0`. RFC 3977 allows that. Architecture §8.2 says OverviewDB is required when a group-relative number must be shown.

**Documented intended behaviour:**

- Architecture §3.3: a Message-ID locator stores only `Message-ID → list of memberships`. It does not store overview text.
- Architecture §4.1 and §8.2: hash shards are used for Message-ID lookup without a selected group and for `OVER <message-id>`. Range `OVER`/`XOVER` map onto covering partitions.
- Decision 7: `LISTGROUP`, `OVER` range, `NEXT`, `LAST`, and numeric `ARTICLE` do not need the locator. `OVER <message-id>` does.
- D8 depends on D1, D3, and D6. Overview serving is Reader work. Transit session trees stay role-correct.
- D0 acceptance F9: locator shard unavailability fails Message-ID overview/number lookup closed and must not invent `430`. Locator lag after a successful ingest is a consistency bug if `OVER <message-id>` is advertised.

**Inference:** “find every membership” is a locator completeness requirement. RFC 3977 `OVER <message-id>` returns one overview line for the article, with article number `0` unless the selected group MAY supply that group's number. Completeness of the membership list is still required so existence (`430` versus `224`) and optional selected-group numbering are correct, and so later group-less consumers can see every independent membership.

### 3.2 Four distinct capabilities

| Capability | What it is | Needs locator? | Needs D8 aggregation? |
|---|---|---|---|
| 1. Locator and lookup APIs | Hash-sharded map, durable write, rebuild, lookup by Message-ID | Yes | No |
| 2. NNTP `OVER <message-id>` | Reader command, `OVER MSGID` capability, `224`/`430`, overview line, fail-closed unavailability | Yes | Indirectly: advertising `OVER` also advertises range `OVER` |
| 3. Group-less Message-ID resolution | Internal API that returns every membership of one Message-ID | Yes | No |
| 4. Range `OVER` and `XOVER` | Selected-group range commands, `412`/`423`/`224`, ordered overview lines | No | Yes, once a group spans partitions |

Implementing capability 1 does not implement capabilities 2 or 4.

RFC 3977 capability rules make capability 2 larger than a locator consumer:

- If `OVER` is implemented, `CAPABILITIES` MUST include `OVER`.
- If the message-id form is supported, the line MUST include `MSGID`.
- If the message-id form is unsupported, the line MUST NOT include `MSGID`, and that form MUST return `503`.
- There is no `MSGID`-only capability. A server that advertises `OVER MSGID` also advertises range `OVER`.

Decision 3 already allows one logical newsgroup to span sealed predecessors and one Open tail. **Inference:** once D8-quality range `OVER` exists, a selected group's range can already cross partition boundaries. That aggregation is D8 work. D6 cannot implement RFC-complete `OVER` without taking on range handling or advertising a capability whose range forms remain `500`.

### 3.3 Options

#### Option 1A — Locator APIs and group-less resolution in D6; all NNTP overview commands in D8

**Capabilities delivered by D6:**

- Hash-sharded locator written as part of membership durability.
- Rebuild from authoritative partition logs.
- Lookup and group-less resolution that return every membership of a Message-ID, including cross-posts and memberships on sealed predecessors.
- Fail-closed outcomes when a locator shard, catalogue, or named partition cannot be verified.
- Locator entries that store membership identity, `PartitionId`, and article number as `ulong`.

**Capabilities deferred:**

- Reader `OVER`, including `OVER <message-id>`.
- `XOVER`.
- `CAPABILITIES` advertisement of `OVER` / `OVER MSGID`.
- Range aggregation, `LISTGROUP`, `NEXT`, `LAST`, numeric `ARTICLE`/`HEAD`/`BODY`/`STAT`, and `HDR`/`XHDR`.
- Decision 1 20-digit NNTP wire tokens.

**Dependencies and consequences:**

- D6 tests exercise lookup APIs, not NNTP sessions.
- D8 implements `OVER <message-id>` against the D6 locator and implements range commands against D1/D3 partition queries.
- D6 completion text must stop naming the NNTP command as a D6 success criterion. The lookup completeness criterion remains.

**D8 impact:** D8 remains the Reader aggregation and overview-command phase. D8 still depends on D6 for Message-ID forms. Range work remains independent of locator completeness, matching Decision 7.

**Tests:** D6 needs locator, rebuild, cross-partition, multi-newsgroup, fail-closed, and `ulong` article-number lookup tests. D8 needs RFC `OVER`/`XOVER` session tests, including the RFC 3977 message-id example with no `GROUP`.

#### Option 1B — D6 also implements Reader `OVER <message-id>` only

**Capabilities delivered by D6:** everything in 1A, plus Reader `OVER <message-id>`.

**Capabilities deferred:** range `OVER`, `XOVER`, and the rest of D8.

**Dependencies and consequences:**

- D6 must decide `CAPABILITIES` behaviour. Advertising `OVER MSGID` while range `OVER` still returns `500` is an RFC 3977 capability defect.
- Leaving `OVER` unadvertised while implementing the message-id form would hide a working command from conforming clients.
- D6 would take on overview-line formatting, `224`/`430`, fail-closed temporary failure, and the RFC article-number rule (`0`, or MAY selected-group number).
- If the MAY path returns a group number above `9999999999999999`, D6 would also need the Decision 1 20-digit wire, which the D0 register and D8 currently assign to later wire phases.
- Returning `0` on the message-id form is RFC-legal and would avoid 20-digit work, but range `OVER` would still be unimplemented.

**D8 impact:** D8 would inherit a partially implemented `OVER` command and a capability advertisement problem.

**Tests:** D6 would need Reader RFC session tests in addition to locator tests. Transit `OVER` would remain role-gated.

#### Option 1C — D6 implements locator, group-less resolution, and all `OVER`/`XOVER` commands

This option pulls D8 aggregation into D6. Range commands do not need the locator. They do need covering-partition queries, ordered merge, fail-closed unavailability, and, for D8 completion, 20-digit tokens if Decision 1 wire support is in force. D6 currently depends on D5 only. D8 depends on D1, D3, and D6.

This option is technically possible and is a poor phase boundary. It is recorded so the owner can reject it explicitly.

### 3.4 Trade-offs

| Concern | Option 1A | Option 1B | Option 1C |
|---|---|---|---|
| Matches Decision 7 split | Yes: D6 builds the lookup D8 Message-ID command needs | Partially: D6 also builds the command | No: D6 absorbs range aggregation |
| RFC `OVER` capability | Unchanged until D8 implements the command | Difficult without range `OVER` | Implementable, but it is D8 |
| Reader/Transit role rule | Preserved; D8 owns Reader serving | D6 changes Reader session behaviour | D6 changes Reader session behaviour |
| D6 size | Locator, durability, rebuild, shard movement | Locator plus NNTP serving | Locator plus full overview serving |
| Current D6 completion text | Requires a wording change | Matches the current `OVER <message-id>` phrase | Exceeds D6 and consumes D8 |

### 3.5 Recommendation

**Recommend Option 1A.**

D6 should implement the locator, rebuild, lookup APIs, and group-less Message-ID resolution that finds every membership. D6 should leave NNTP `OVER <message-id>`, range `OVER`, and `XOVER` to D8.

Reasons:

- Decision 7 already separated Message-ID lookup from range aggregation. The locator is the D6 deliverable that makes `OVER <message-id>` possible.
- D8 already owns Reader overview serving and depends on D6.
- RFC 3977 does not allow a clean `OVER MSGID`-only advertisement.
- Range `OVER` already needs multi-partition aggregation after Decision 3 sealed predecessors.
- Current Reader and Transit `OVER` placeholders are consistent with later command work.
- Group-less resolution still belongs in D6 because architecture uses it for `ARTICLE <message-id>` number reporting and `OVER <message-id>`, and because D6 completion already requires it.

If the owner wants D6 to include the NNTP command, Option 1B is viable only together with an explicit decision to implement range `OVER` in the same phase or to accept a temporary RFC capability deviation. Option 1C should be rejected unless the owner also rewrites D8.

### 3.6 Explicit in-scope and out-of-scope capabilities for the recommended option

**D6 in scope:**

- Hash-sharded locator and catalogue shard map.
- Durable locator update integrated with membership publication, under the Decision 2 contract.
- Rebuild from partition logs.
- Group-less Message-ID resolution returning every membership.
- Grouped membership lookup that can find a membership on a sealed predecessor, using the locator or an equivalent complete lookup.
- Locator shard ownership-change, under the Decision 3 contract.
- Fail-closed lookup when authority, shard, or partition cannot be verified.
- Full unsigned 64-bit article numbers in locator entries and lookup results.

**D6 out of scope:**

- NNTP `OVER`, `OVER <message-id>`, and `XOVER`.
- `CAPABILITIES` `OVER` / `OVER MSGID`.
- Range aggregation, `LISTGROUP`, `NEXT`, `LAST`, numeric retrieval, `HDR`/`XHDR`.
- Changing `ARTICLE <message-id>` to report a group-relative number.
- Decision 1 20-digit NNTP wire tokens.
- D9 partition copy-then-switch, split, and tail seal-and-advance onto another server.
- Replication, replica promotion, Raft, etcd, or a second authoritative membership copy.

## 4. Decision 2 — Locator durability boundary

### 4.1 Current acknowledgement semantics

**Verified implementation**, as listed in §2.3:

| ACK | Wait condition today | Consumer-safe assumption today |
|---|---|---|
| NNTP `240` | `TryAdmit` accepted the article | The article is in the in-memory ingestion queue. Journal, membership, and logical completion may still be pending. A crash before journal append can lose the article. |
| Journal durability | `OverviewPublisherJournal.Append` of the logical submit | Publisher recovery can republish that logical article after restart. Memberships may still be unpublished. |
| Membership ACK | Receiver returned `Durable` or `AlreadyPresent` after local append, article number, assignment, and fence confirmation | That one membership exists on the owning partition with its original assignment. Other memberships of the same article may still be pending. Group-less lookup does not exist. |
| Logical completion | Every frozen membership is complete; journal `LogicalCompleted` | Every frozen membership of that logical article is durable or already present. |

D3 documents the same membership and logical boundaries. Publication across partitions is not atomic. A successful membership stays committed if a later membership fails.

D6 must name which of these ACKs waits for the locator. D0 acceptance F9 and distributed decision D4 say locator lag must not acknowledge ingest if Message-ID lookup is required to be complete.

### 4.2 Distinguishing the four data classes

| Class | Authority | Durability | Rebuildable? |
|---|---|---|---|
| Durable membership data | Partition log, `catalogue.ovct`, `memberships.ovma` | Local durable append on the owning partition | No. This is the membership authority. |
| Durable locator data | One local durable copy of a locator shard | Required if lookup must be complete after ACK | Yes, from partition logs. Rebuildability does not make a successful ACK optional. |
| Derived/rebuildable locator state | In-memory shard indexes, caches, stale Reader placement caches | May be reconstructed after restart | Yes. Derived state is not a second membership authority. |
| Logical publication completion | Publisher journal `LogicalCompleted` | After every frozen membership ACK | Recovered from the journal |

The locator must not become a new authority for membership existence, article numbering, or placement. A locator hit that cannot be confirmed against the named partition, or a locator miss that cannot be trusted because the shard is unavailable, fails closed.

Single-copy durability still applies: each membership has one local durable partition copy; each locator shard has one local durable copy; disk loss of a shard is lookup unavailability until rebuild or restore. There is no replica promotion.

### 4.3 Crash and recovery analysis of the current pipeline

**Verified implementation, before any locator exists:**

- Crash after `240` and before journal append can lose an article that existed only in memory.
- Crash after journal append recovers unpublished logical articles.
- Crash after local membership append and before the RPC response is an ambiguous outcome. Recovery looks up `(newsgroup, Message-ID)` on the frozen partition before retry.
- Crash after membership ACK leaves that membership durable. Retry does not allocate a second article number.
- Crash after some memberships are committed and others are not recovers the unfinished memberships only.

A future locator write introduces two additional crash windows:

1. Membership durable, locator entry missing.
2. Locator entry durable, membership ACK or journal `Committed` not yet recorded.

Grouped lookup-before-retry can still repair window 1, because publication recovery already uses partition identity. Group-less lookup cannot see the membership until the locator entry exists or a rebuild runs.

### 4.4 Options

#### Option 2A — Locator durability before membership ACK

The receiver, or a coordinator acting for that membership, writes the locator entry after the local membership append and returns `Durable` / `AlreadyPresent` only after the locator entry is durable.

**Successful membership ACK guarantees:**

- The membership is durable on the owning partition with its original article number and producer assignment.
- The locator entry for that membership is durable on the owning locator shard.
- A subsequent group-less lookup can find at least that membership, unless the locator shard is later lost and not yet rebuilt.

**What can be lost after crash or machine failure:**

- After `240` and before journal append: the article, unchanged from today.
- After journal append and before membership ACK: the unpublished membership, recovered from the journal.
- After membership append and before locator durability: the membership remains on the partition log. Lookup-before-retry finds it. The membership is not yet ACKed. Recovery must complete the locator write before ACK.
- After membership ACK: that membership and its locator entry survive process crash if their local durable copies survive. Disk loss of the partition is membership unavailability. Disk loss of the locator shard is lookup unavailability until rebuild.

**Retries and ambiguous outcomes:**

- Lost membership ACK after both writes: retry looks up the grouped identity, observes Present, repairs the locator if needed, and returns success without a new article number.
- Lost membership ACK after membership append and before locator write: same grouped lookup, then locator write, then ACK.
- Locator shard unavailability: membership ACK fails closed. The frozen assignment stays. The membership remains retryable.
- `AlreadyPresent` must also ensure the locator entry before success. Otherwise a retry could ACK a membership that group-less lookup still cannot see.

**Locator recovery:**

- Partition logs remain authoritative. Rebuild reconstructs shard entries from every recovered membership.
- Rebuild must be operable per shard, as F9 requires.
- After rebuild, consistency verification compares locator entries with partition memberships.

**Incomplete lookup:**

- After membership ACK, that membership is locatable.
- During partial fan-out, lookup may return only the memberships already ACKed. That matches independent memberships and the absence of cross-partition atomicity.
- After `LogicalCompleted`, every frozen membership is locatable.

**D3/D4/D5 semantics:**

- Frozen assignment, producer sequence, grouped lookup-before-retry, and fail-closed lookup remain.
- Membership ACK becomes stronger: durable membership plus durable locator entry.
- NNTP `240` and journal logical-submit meanings stay unchanged.
- Logical completion stays downstream of membership ACKs.

**Performance and operations:**

- Each membership ACK waits for a second durable write, possibly on another server if the locator shard is not local to the partition owner.
- Locator unavailability stalls membership completion even when the partition append succeeded.
- Operators need shard rebuild and consistency checks.

#### Option 2B — Locator durability before logical completion; membership ACK keeps its current meaning

Membership ACK continues to mean local durable membership. The publisher writes locator entries, or waits for them, before `LogicalCompleted`.

**Successful membership ACK guarantees:** the current D5 meaning only. Group-less lookup may still miss that membership.

**Successful logical completion guarantees:** every frozen membership is durable and locatable, if the publisher waited for every locator write.

**Crash behaviour:**

- A membership can be journal-`Committed` and range-visible while its locator entry is missing.
- Retry of a committed membership currently skips publication. D6 would need a new repair step: committed memberships still require locator confirmation before logical completion.
- Crash after all membership ACKs and before locator writes leaves grouped recovery intact and group-less lookup incomplete.

**Incomplete lookup:** yes, between membership ACK and logical completion, and after a crash in that window.

**D3/D4/D5 semantics:** membership ACK meaning stays. Logical completion becomes stronger. Journal `Committed` would no longer imply locator presence unless `Committed` is also redefined.

**Performance:** membership RPC latency stays closer to D5. Logical completion waits for locator writes. Partial fan-out remains visible to grouped publication lookup and invisible to group-less lookup until later repair.

F9 treats locator lag after a successful ingest as a consistency bug if `OVER <message-id>` is advertised. Option 2B recreates that lag unless “ingest ACK” is defined as logical completion only, and D8 later refuses to answer `OVER <message-id>` until logical completion. Readers do not observe publisher logical completion today. **Inference:** Option 2B cannot make client Message-ID lookup complete at the membership durability boundary.

#### Option 2C — Locator durability before journal membership `Committed`, while the membership RPC keeps the D5 meaning

The receiver still ACKs local membership durability. The publisher writes or confirms the locator, then records journal `Committed`.

This is a publisher-side variant of Option 2B. It keeps the D5 RPC meaning and still allows a durable membership to exist without a locator entry between RPC success and publisher locator write. Recovery must treat `Committed` as requiring locator presence, and uncommitted Present memberships as requiring locator repair.

It is technically justified only if the owner wants the membership RPC to remain a partition-local ACK. It does not give a remote membership ACK consumer a complete Message-ID lookup guarantee.

#### Option 2D — Locator durability before NNTP `240`

This would make client-visible POST success wait for journal, every membership, and every locator write. That would change the current `240` contract, couple NNTP session latency to OverviewDB, and exceed the D6 durability-rule wording. It is rejected unless the owner separately reopens NNTP acceptance semantics.

### 4.5 Trade-offs

| Concern | Option 2A | Option 2B | Option 2C |
|---|---|---|---|
| Membership ACK meaning | Strengthened | Unchanged | Unchanged |
| Lookup complete after membership ACK | Yes, for that membership | No | No |
| Lookup complete after logical completion | Yes | Yes, if implemented | Yes, if `Committed` waits |
| D5 RPC contract | Extended | Preserved | Preserved |
| Partial-fan-out lookup | Returns ACKed memberships | May omit durable memberships | May omit durable memberships |
| Ambiguous retry | Grouped lookup plus locator repair before ACK | Grouped lookup can commit without locator | Publisher must repair before `Committed` |
| Latency | Membership ACK slower | Logical completion slower | Journal commit slower |

### 4.6 Recommended exact durability contract

**Recommend Option 2A.**

Exact contract:

1. **NNTP `240` remains queue admission.** D6 does not make `240` wait for journal, membership, locator, or logical completion.
2. **Journal logical-submit durability remains publisher recovery durability.** D6 does not change that boundary.
3. **Membership ACK waits for locator durability.** OverviewDB returns `Durable` or `AlreadyPresent` only after:
   - the membership is durable on the owning partition, with article-number assignment, original producer assignment, and fencing confirmation; and
   - the locator entry for that membership is durable on the owning locator shard.
4. **Journal membership `Committed` remains downstream of that membership ACK.** The publisher records `Committed` only after the strengthened membership ACK.
5. **Logical completion remains downstream of every membership ACK.** After `LogicalCompleted`, every frozen membership is durable and locatable.
6. **A consumer that receives membership ACK may assume** that this membership exists on the named partition with the returned article number and producer sequence, and that group-less Message-ID lookup can find this membership unless the locator shard later becomes unavailable.
7. **A consumer that receives membership ACK may not assume** that other frozen memberships of the same article are complete, that NNTP `240` implied OverviewDB durability, or that the locator is an authority independent of the partition log.
8. **Locator unavailability fails closed.** Lookup must not invent absence or `430`. Publication must not ACK.
9. **Rebuild from partition logs remains the recovery path** for a damaged or empty locator shard. Rebuild does not allocate article numbers and does not rewrite frozen assignments.
10. **The locator remains single-copy and derived.** Partition logs remain membership authority. MySQL primary remains placement and grant authority.

This contract identifies the D6 “ingest ACK” as the membership ACK, with logical completion inheriting the locator guarantee. It preserves D3 independent memberships, D4 frozen retry, and D5 fail-closed lookup. It adds a locator durability condition to the existing membership ACK.

## 5. Decision 3 — Locator movement and D9

### 5.1 Current ownership and fencing model

**Verified implementation:**

- MySQL primary owns servers, newsgroups, tails, partitions, grants, generations, drain state, and replacement successors.
- A partition has a stable `partition_id`, a `server_id`, and a generation. Partition identity is independent of server identity.
- Durable ingest holds `writer.ovlk` and `GET_LOCK('overviewdb:p:{partitionId}')`, re-reads live owner and generation, appends, and confirms the named lock.
- Catalogue unreadability fails writes closed. Last-known-good ownership caches are unused.
- Decision 3 seal increments generation and later publishes a new replacement `PartitionId`. Frozen retries stay on the sealed predecessor.
- DDL already lists `Copying` and `Switching`. No copy-then-switch implementation uses them.
- There is no locator shard table, locator fence, or locator writer lock.

**Documented intended behaviour:**

- Architecture §9.1: the catalogue records locator shard assignment.
- Architecture §10: partition move copies logs, then one catalogue transaction increments generation and switches `ServerId`. `PartitionId` and article numbers stay the same.
- Split creates new identities because coverage changes. Coverage replacement is atomic.
- D9 completion: move preserves `PartitionId`, article numbers, and Message-ID lookup. Split preserves article numbers and replaces coverage atomically.
- Distributed decision D4: hash shards grow by adding locator servers or moving shards.
- D6 completion: locator shard move preserves lookup.
- D9 depends on D5, D6, and D8.

**Inference:** locator shard ownership and partition ownership are different authorities over different data. A locator entry points at a membership. A partition owns the membership bytes and article number.

### 5.2 Four distinct operations

| Operation | What moves | What stays | Lookup requirement |
|---|---|---|---|
| Locator shard ownership change | Locator entries and the shard's recorded owner | Partition logs, `PartitionId`, article numbers, membership ownership | Message-ID lookup continues to find the same memberships |
| Partition move | Authoritative partition files and membership write ownership | `PartitionId`, article numbers, membership identity | Lookup still names the same `PartitionId`; catalogue location changes |
| Split | Coverage of one interval onto new `PartitionId` values | Article numbers | Locator references to the parent `PartitionId` must become references to the child that now covers that number |
| Locator reference update | The `PartitionId` stored in locator entries | Message-ID and membership identity | Required after split; unnecessary after a `PartitionId`-preserving move if lookup resolves location from the catalogue |

D6 shard movement is the first row. D9 owns the second and third rows. The fourth row is a D9 split consequence that uses a D6 locator update API.

### 5.3 Options

#### Option 3A — D6 implements locator shard rebalancing independently of partition movement

D6 delivers shard map changes, shard copy, fenced ownership switch, lookup during and after the switch, and interrupted-move recovery.

Partition logs stay where they are. D9 later moves partitions.

This matches the current D6 completion criterion. It is independent D6 work. It does not implement D9.

#### Option 3B — D6 provides only a locator abstraction that can survive a later D9 partition move

D6 stores `PartitionId` in locator entries and resolves current server, generation, and endpoint from the MySQL primary at lookup time. D6 does not implement shard copy or shard ownership switch.

A later D9 move that preserves `PartitionId` would then keep lookup working without rewriting locator entries. D6 completion currently also requires shard move to preserve lookup. Option 3B leaves that criterion unmet unless the roadmap is rewritten.

#### Option 3C — D6 implements a minimal locator ownership-change mechanism; full operational rebalancing is deferred

D6 implements a correctness protocol: pause or fence shard writes, copy entries, switch the catalogue shard owner in one primary transaction, reject stale shard writes, recover after interruption, and preserve lookup. D10 later adds operator procedures, capacity accounting, and cluster-wide rebalance.

This is Option 3A with operational automation deferred. It still satisfies “shard move preserves lookup.”

### 5.4 Effects of each option

| Concern | Option 3A / 3C | Option 3B |
|---|---|---|
| Lookup correctness after shard move | Tested in D6 | Untested until a later phase |
| Lookup correctness after D9 partition move | Preserved if entries store `PartitionId` and lookup uses live catalogue location | Same, if that abstraction is implemented |
| Generation fencing | Shard writes need their own fail-closed owner check. Partition generation fencing stays D2/D9 | Partition fencing unchanged. Shard fencing deferred |
| In-flight membership publication | Membership ACK waits for the live shard owner. A stale shard owner fails closed and retries | No shard move in D6, so this case is deferred |
| Recovery after interruption | D6 must recover a half-copied shard without dual writers or lost entries | Deferred |
| MySQL catalogue | Shard map is placement metadata. Shard switch is a primary transaction. Catalogue remains off the membership-authority path | D6 may add only the shard map needed for initial placement |
| D9 complexity | D9 can move a partition without rewriting locator entries that store `PartitionId`. D9 split must update locator references | D9 still needs that abstraction, and must also invent shard movement if D6 skipped it |
| D6 implementing D9 | Avoided | Avoided |

### 5.5 Recommended separation of responsibilities

**Recommend Option 3C**, which includes the useful part of Option 3B.

D6 responsibilities:

- Define locator entries as membership references: Message-ID, canonical newsgroup, `PartitionId`, and `ulong` article number. Entries store `PartitionId` rather than a cached `ServerId` as the durable location key.
- Resolve current partition location from the MySQL primary at lookup time. A later D9 move that preserves `PartitionId` then needs no locator rewrite.
- Record the locator shard map in the MySQL catalogue.
- Fence locator shard writes with live primary ownership checks, fail-closed unreadability, and single-writer exclusivity analogous to partition `writer.ovlk`. Exact lock names are D6 design work; they must not invent a second membership authority.
- Implement a tested locator-shard ownership-change that preserves lookup, rejects stale shard writes after the switch, and recovers after interruption.
- Provide locator update and rebuild APIs that D9 split can later call.

D9 responsibilities:

- Copy-then-switch partition movement.
- Sealed-interval split and atomic coverage replacement.
- Tail seal-and-advance onto another server.
- After a `PartitionId`-preserving move, catalogue location change is sufficient for lookup if D6 stored `PartitionId`.
- After a split, update locator references from the parent `PartitionId` to the child that covers each article number.
- Reject stale source partition writes after the generation switch.

D6 must not copy partition logs, switch partition `ServerId`, create split children, or implement D9 client-cache invalidation.

D10 remains server add/remove, capacity accounting, backup/restore, and operator rebalance procedures. D6 shard movement is a correctness mechanism. D10 may later drive that mechanism as an operator workflow.

## 6. Proposed D6 acceptance criteria

These criteria apply only if the owner accepts the recommended options. They are proposed future behaviour.

### Locator and lookup

1. A hash-sharded locator exists and stores membership references, not overview text and not article bodies.
2. Group-less Message-ID resolution returns every durable membership of that Message-ID, including independent cross-post memberships on different newsgroups, partitions, and servers.
3. A membership stored on a sealed predecessor remains locatable after replacement-tail publication.
4. Lookup results preserve the full unsigned 64-bit article number, including values above `long.MaxValue` and `ulong.MaxValue`.
5. Locator shard unavailability, catalogue unreadability, or an unreachable named partition fails closed. Lookup does not report confirmed absence in those cases.
6. A locator hit is confirmed against the named partition before it is treated as authoritative membership presence. The locator is not a numbering or membership authority.
7. Reader and Transit NNTP `OVER` behaviour is unchanged by D6. Range `OVER`, `OVER <message-id>`, and `XOVER` remain later command work.

### Durability and ACK

8. Membership `Durable` / `AlreadyPresent` is returned only after the membership is locally durable and its locator entry is durable.
9. Journal `Committed` is recorded only after that membership ACK.
10. `LogicalCompleted` is written only after every frozen membership ACK.
11. NNTP `240` remains queue admission. Journal logical-submit durability remains publisher recovery durability.
12. `AlreadyPresent` retries repair a missing locator entry before success and do not allocate a new article number.
13. After membership ACK, group-less lookup finds that membership.
14. After `LogicalCompleted`, group-less lookup finds every frozen membership of that article.
15. Partial fan-out may return only ACKed memberships. Lookup does not invent missing memberships.

### Crash, restart, and rebuild

16. Crash after membership append and before locator durability recovers by grouped lookup and completes the locator write before ACK.
17. Crash after locator durability and before membership ACK recovers without a second article number and without a duplicate membership.
18. Process restart rebuilds or reopens locator shards and preserves lookup of previously ACKed memberships.
19. A damaged or empty locator shard can be rebuilt from authoritative partition logs. Rebuild does not renumber articles or rewrite frozen assignments.
20. Consistency verification can compare rebuilt locator entries with partition memberships and report missing or extra references.
21. Disk loss of a locator shard makes Message-ID lookup fail closed until rebuild or restore. Membership data on surviving partitions remains intact.

### Shard movement

22. Locator entries durably name `PartitionId`. Lookup resolves current owner and endpoint from the MySQL primary.
23. A locator shard ownership-change preserves lookup of every moved entry.
24. After the shard switch, the previous shard owner rejects writes for the old ownership.
25. Interrupted shard movement recovers to one owner and a complete entry set. Dual writers are not observed.
26. In-flight membership publication during shard movement fails closed or retries against the live shard owner, and does not ACK before the locator entry is durable on the live owner.
27. D6 tests do not move partition logs or change partition `ServerId`.

### Cross-partition, multi-group, and unsigned boundaries

28. One Message-ID posted to three newsgroups returns three memberships with independent article numbers.
29. Memberships of one newsgroup that live on a sealed predecessor and a replacement tail are both locatable.
30. Lookup and rebuild tests include article numbers `1`, a value above `2^53`, `long.MaxValue + 1`, and `ulong.MaxValue` where allocation can produce them.

### Existing contracts

31. Frozen partition, generation, producer sequence, and article number remain immutable.
32. Only confirmed grouped or locator-backed absence permits a new ingest, and unavailability is never treated as absence.
33. Named-lock fencing, `writer.ovlk`, and MySQL primary reads remain in force on partition ingest.
34. No replication, consensus service, or second authoritative membership copy is introduced.

## 7. Roadmap impact

No roadmap, checkpoint, or phase document is changed by this analysis. If the owner accepts the recommendations, later documentation should be updated as follows.

### D6 description

Proposed D6 completion wording:

- Group-less Message-ID resolution finds every membership.
- Locator shard ownership-change preserves lookup.
- Membership ACK is not issued before the durable locator update for that membership.
- Locator rebuild from partition logs restores lookup.

Remove the current phrase that makes NNTP `OVER <message-id>` a D6 completion criterion. Keep the requirement that Message-ID lookup is complete enough for later `OVER <message-id>`.

### D8 description

D8 remains Reader distributed query aggregation and overview command work, including:

- `OVER <message-id>` using the D6 locator.
- Range `OVER` and `XOVER`.
- RFC 3977 capability advertisement.
- Fail-closed temporary failure when a covering partition or locator shard is unavailable.
- Decision 1 20-digit wire tokens if those commands emit article numbers.

D8 still depends on D6 because Message-ID overview lookup needs the locator.

### D9 description

D9 remains partition move, split, and tail seal-and-advance. Add an explicit dependency on the D6 locator model:

- Move preserves lookup because locator entries name `PartitionId` and lookup uses live catalogue location.
- Split updates locator references through the D6 locator API.

D6 does not depend on D9.

### Dependencies before D6 implementation

Owner acceptance of the three decisions in this document is required. After acceptance, D6 design still needs:

- Locator storage engine, hash function, and shard count. F9 recorded these as unspecified.
- Locator shard fencing details consistent with Decision 4 fail-closed primary reads.
- Operator DDL for the shard map and any durable shard metadata, applied by operators. OverviewDB still has no in-process migrator.
- Agreement that NNTP `240` stays outside the locator ACK rule.

Backup and restore remain unimplemented. Decision 5 and the roadmap still gate production ingest on backup/restore. D6 implementation can proceed as locator work. Production ingest remains gated.

### Work that remains outside D6

- NNTP `OVER` / `XOVER` / `HDR` / `LISTGROUP` / `NEXT` / `LAST` / numeric retrieval.
- Reader placement cache and windowed multi-partition merge.
- Decision 1 20-digit NNTP wire.
- D9 partition copy-then-switch, split, and remote tail seal-and-advance.
- D10 rebalance operations, backup/restore, and server add/remove.
- Membership RPC TLS.
- Replication, replica promotion, Raft, etcd, and consensus infrastructure.
- Changing POST `240` or TAKETHIS `239` semantics.

## 8. Owner decision register

The project owner accepted D6-1 Option 1A, D6-2 Option 2A, and D6-3 Option 3C on 2026-12-24. The original decision questions are preserved below. Acceptance does not authorise D6 implementation.

### Decision D6-1 — Message-ID lookup and NNTP OVER scope

**Decision statement.** Choose whether D6 implements only locator and lookup capabilities, or also NNTP overview commands.

**Recommended option.** Option 1A: D6 implements the hash-sharded locator, rebuild, lookup APIs, and group-less Message-ID resolution that finds every membership. D8 implements `OVER <message-id>`, range `OVER`, and `XOVER`.

**Alternatives.**

- Option 1B: D6 also implements Reader `OVER <message-id>`.
- Option 1C: D6 implements locator work and all `OVER`/`XOVER` commands.

**Consequences of accepting the recommendation.**

- D6 stays a storage and lookup phase.
- D6 completion text must stop requiring the NNTP command itself.
- D8 implements RFC 3977 `OVER`, including the message-id form without a required selected group, unless a later product decision records an explicit deviation.
- Current `OVER` `500` placeholders remain until D8.
- Group-less resolution is available to D8 and to later `ARTICLE <message-id>` number reporting.

**Acceptance question.** Do you accept that D6 delivers locator APIs and group-less Message-ID resolution, and that all NNTP `OVER`/`XOVER` command implementation remains D8 work?

### Decision D6-2 — Locator durability and acknowledgement boundary

**Decision statement.** Name the ACK that waits for durable locator update, and state what that ACK guarantees.

**Recommended option.** Option 2A: membership ACK (`Durable` / `AlreadyPresent`) waits until the membership is locally durable and its locator entry is durable. Journal `Committed` and `LogicalCompleted` remain downstream of that ACK. NNTP `240` and journal logical-submit durability keep their current meanings.

**Alternatives.**

- Option 2B: locator durability waits only until logical completion; membership ACK keeps the D5 meaning.
- Option 2C: membership RPC keeps the D5 meaning; journal `Committed` waits for the locator.
- Option 2D: NNTP `240` waits for locator durability.

**Consequences of accepting the recommendation.**

- After membership ACK, that membership is durable and locatable by Message-ID.
- After logical completion, every frozen membership is durable and locatable.
- Membership RPC latency includes the locator write.
- Locator unavailability fails membership completion closed.
- D5 grouped retry and frozen assignment remain. The membership ACK meaning becomes stronger.
- The locator remains rebuildable from partition logs and is not a second membership authority.

**Acceptance question.** Do you accept that OverviewDB membership `Durable` / `AlreadyPresent` must wait for that membership's durable locator entry, while NNTP `240` remains queue admission?

### Decision D6-3 — Locator shard movement versus D9 partition movement

**Decision statement.** Separate locator shard ownership-change from D9 partition movement, and decide how much movement D6 implements.

**Recommended option.** Option 3C, including the Option 3B abstraction: D6 stores `PartitionId` in locator entries, resolves live location from the MySQL primary, and implements a fenced locator-shard ownership-change that preserves lookup. D9 owns partition copy-then-switch, split, and split-driven locator-reference updates. D10 owns later operational rebalance procedures.

**Alternatives.**

- Option 3A: D6 implements fuller locator rebalancing in the same correctness protocol.
- Option 3B: D6 implements only the `PartitionId` locator abstraction and defers shard movement.

**Consequences of accepting the recommendation.**

- D6 can meet “locator shard move preserves lookup” without moving partition logs.
- A later D9 partition move that preserves `PartitionId` does not rewrite locator entries.
- D9 split must update locator references.
- D6 must fence shard ownership and recover interrupted shard moves.
- Partition named-lock fencing and `writer.ovlk` remain the partition write fence. Locator fencing is additional and does not replace them.

**Acceptance question.** Do you accept that D6 implements locator entries keyed by `PartitionId` plus a fenced locator-shard ownership-change that preserves lookup, and that D9 remains the owner of partition movement and split?

## 9. Unresolved technical questions

These questions cannot be closed from the current repository. They do not block the three scope decisions. They do block detailed D6 design after those decisions.

1. Locator shard count, hash function, and storage engine. F9 recorded them as unspecified. No implementation exists.
2. Whether a locator shard is stored on local disk, and how shard files are named and recovered. Architecture stores the shard map in the catalogue and does not specify the shard store.
3. Exact locator-shard fence names and writer-lock files. They must follow Decision 4 fail-closed rules. They are not designed here.
4. Whether membership publication writes the locator from the partition owner, from a coordinator, or through a dedicated locator RPC. The ACK contract can be accepted before that internal topology is chosen. Accepted R1 later closed this question: the partition owner coordinates the locator write, using an internal locator RPC when the shard owner is remote.
5. Measured locator write latency and rebuild duration. No measurements exist.
6. Whether the owner wants a VectorNNTP product deviation that requires `GROUP` before `OVER <message-id>`. RFC 3977 does not require that. The recommended D6 scope leaves the command to D8, so this question belongs to D8 unless the owner reopens Decision D6-1 as Option 1B or 1C.

## 10. Evidence index

| Source | Use |
|---|---|
| `docs/overviewdb/OVERVIEWDB-D0-D5-ARCHITECTURAL-CHECKPOINT.md` | D6 ambiguities, ACK inventory, readiness |
| `docs/overviewdb/OVERVIEWDB-DISTRIBUTED-ROADMAP.md` | D6, D8, D9 definitions and dependencies |
| `docs/overviewdb/OVERVIEWDB-D0-DECISION-REGISTER.md` | Decisions 1–7, including Decision 7 Message-ID lookup split |
| `docs/overviewdb/OVERVIEWDB-D0-ARCHITECTURE-ACCEPTANCE.md` | F9 locator conditions |
| `docs/overviewdb/OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md` | Locator, read paths, catalogue, move sequence |
| `docs/overviewdb/OVERVIEWDB-DISTRIBUTED-DECISIONS.md` | D4 hash-only locator |
| `docs/overviewdb/OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md` | Named fence and `writer.ovlk` |
| `docs/overviewdb/OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md` | Membership and logical ACK meanings |
| `docs/overviewdb/OVERVIEWDB-D4-PUBLISHER-JOURNAL.md` | Journal states and `Committed` |
| `docs/overviewdb/OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md` | Production RPC path and D5 ACK wording |
| `docs/schema/overviewdb-placement-catalogue.sql` | Schema version 3; no locator tables; reserved move states |
| `docs/standards/rfcs/rfc3977.txt` §8.3 | `OVER` forms, `412`, `430`, `MSGID`, article number `0` |
| `docs/standards/rfcs/rfc2980.txt` §2.8 | `XOVER` requires a selected group |
| `src/VectorNNTPD.OverviewDbService/Catalogue/OverviewPartition.cs` | Grouped `TryGetByMessageId`, ingest fence confirmation |
| `src/VectorNNTPD.OverviewDbService/Membership/OverviewMembershipReceiver.cs` | Lookup and membership ACK conditions |
| `src/VectorNNTPD.Common/Articles/OverviewDb/IOverviewDbMembershipSink.cs` | Current lookup requires newsgroup |
| `src/VectorNNTPD.Common/Articles/OverviewDb/OverviewMembershipRpc.cs` | Lookup frame requires partition identity |
| `src/VectorNNTPD.Common/Articles/OverviewDb/OverviewMembershipPublication.cs` | Logical completion and journal commit |
| `src/VectorNNTPD.ReaderService/Session/Commands/Over.cs` | Unimplemented `OVER` placeholder |
| `src/VectorNNTPD.TransitService/Session/Commands/Over.cs` | Same placeholder on Transit |
| `src/VectorNNTPD.ReaderService/Session/Commands/Capabilities.cs` | No `OVER` advertisement |
| `src/VectorNNTPD.ReaderService/Session/Commands/Post.cs` | `TryAdmit` then `240` |
| `src/VectorNNTPD.ReaderService/ArticleIngestion/IncomingSpoolWriterService.cs` | Journal append after admission |
| `src/VectorNNTPD.ReaderService/Session/Commands/Article.cs` | Message-ID body path; number `0` |
| `tests/VectorNNTPD.ReaderService.Tests/Session/NntpCommandParserTests.cs` | `OVER` verb parse only |
| `tests/VectorNNTPD.OverviewDbService.Tests/Catalogue/PartitionServingIndexTests.cs` | Grouped local Message-ID lookup, including `ulong.MaxValue` |
| `tests/VectorNNTPD.OverviewDbService.Tests/Catalogue/FanOutMembershipTests.cs` | Independent cross-post memberships |

No locator tests exist, because no locator exists. No NNTP `OVER` success-path tests exist, because `OVER` is unimplemented.

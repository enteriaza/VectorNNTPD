# OverviewDB distributed implementation roadmap

**Date:** 2026-12-24
**Status:** D0 is accepted as explicit product approval dated 2026-12-24. Decision 7 roadmap corrections are accepted. D1 local serving indexes are implemented. D2 placement catalogue, grants, and generation fencing are implemented. D3 multi-group publication and fan-out is implemented. D4 publisher journal redesign is implemented. D5 production membership publication is implemented under the 2026-12-24 D5 authorisation. D6 architectural decisions D6-1, D6-2, and D6-3 are accepted as explicit product approval dated 2026-12-24. D6 implementation decisions R1, R2, R3, R4, and R5 are accepted as explicit product approval dated 2026-12-24. D6 Stage 1 design and Stage 2 local shard store are implemented. Stage 2 corrective work after the independent audit is recorded in [`OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md`](OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md). The independent F12/F13 re-audit returned **PASS — READY FOR STAGE 3**. Stage 3 catalogue shard map and fencing is implemented and recorded in [`OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md). Stage 4 OVDL locator RPC and durable membership integration is implemented and recorded in [`OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md). Stage 5 group-less Message-ID resolution is implemented and recorded in [`OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md). Stage 6 locator rebuild and consistency repair is implemented and recorded in [`OVERVIEWDB-D6-STAGE-6-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-6-IMPLEMENTATION.md). Stage 7 fenced locator-shard movement is implemented and recorded in [`OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md). Stage 8 measurement and acceptance is recorded in [`OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md`](OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md) with verdict **CONDITIONAL PASS**. D8 and later phases are not authorised. Closure decisions are in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md). The D0–D5 evidence baseline is [`OVERVIEWDB-D0-D5-ARCHITECTURAL-CHECKPOINT.md`](OVERVIEWDB-D0-D5-ARCHITECTURAL-CHECKPOINT.md). The accepted D6 analysis is [`OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md`](OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md). The D6 implementation-readiness review is [`OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md`](OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md). The D6 implementation plan is [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md).

This roadmap follows [`OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md`](OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md). Each phase is independently testable. Later phases depend on earlier completion criteria. D1 does not start an OverviewDB consumer or change the publisher journal contract.

## Phase D0 — Architecture acceptance

**Depends on:** this investigation.

**Work:** Accept or revise the distributed architecture, decisions, and E1 assessment.

**Completion criteria:**

- Range partitioning, tail allocation, fan-out, MySQL catalogue fencing, and Reader aggregation are accepted or explicitly revised.
- The proposed unsigned 64-bit article-number representation and 20-digit NNTP wire extension are accepted or modified.
- The proposed 70-billion-record logical newsgroup requirement is accepted or modified.
- Sealed-tail drain, fencing read rules, MySQL primary authority, single-copy disk-loss operations, and roadmap corrections are explicitly decided.
- No production consumer is started against partition `1`.

**D0 result:** accepted on 2026-12-24 as explicit product approval. See the D0 decision register.

## Phase D1 — Local serving indexes

**Depends on:** D0.

**Work:** Replace in-memory full-catalogue lookup with durable article-number and identity indexes. Add windowed `QueryRange`. Keep one local partition.

**D1 result:** implemented on this branch after D0 acceptance. See the D1 notes in [`OVERVIEWDB-STORAGE-FORMAT.md`](OVERVIEWDB-STORAGE-FORMAT.md) and [`OVERVIEWDB-ARCHITECTURE.md`](OVERVIEWDB-ARCHITECTURE.md).

**Completion criteria:**

- `TryGetByArticleNumber`, `TryGetByMessageId`, and `QueryRange` do not scan every record in the partition.
- A range query returns a bounded window in article-number order.
- Recovery does not require holding every overview field in memory.
- Existing ingest, producer-sequence, and fail-closed recovery tests still pass.
- Indexes, sidecars, and query types preserve the full unsigned 64-bit article-number representation.
- Current 48-bit identity encoding is replaced or extended so values above `0xFFFF_FFFF_FFFF` can be stored and retrieved.
- No RabbitMQ consumer is required.
- D1 does not itself emit NNTP article numbers.

## Phase D2 — Placement catalogue and generation fencing

**Depends on:** D0. May proceed in parallel with D1 after D0.

**Work:** MySQL catalogue for servers, newsgroups, partitions, generation, and state. Local ingest rejects a stale generation. Catalogue unreadability fails writes closed. Fencing reads use the MySQL primary. Last-known-good ownership caches are forbidden.

**Completion criteria:**

- A partition opens only when the local server is the recorded owner at the recorded generation.
- A generation mismatch rejects ingest and does not append.
- Catalogue unavailability rejects ingest.
- Tests cover stale-owner rejection without a second machine.

**D2 result:** implemented on this branch after D1. See [`OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md`](OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md). The D2 authorisation also required durable grant allocation on the current tail. Tail seal-and-advance remains later work.

## Phase D3 — Multi-group publication and fan-out

**Depends on:** D1, D2.

**Work:** Publish one logical article as independent newsgroup memberships. Resolve each group to its writable tail. Keep committed memberships on retry.

**D3 result:** implemented under the 2026-12-24 D3 authorisation. See [`OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md`](OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md).

**Completion criteria:**

- One article with several newsgroups creates one membership per group.
- Memberships on different partitions or servers receive independent article numbers.
- Retry of a completed membership keeps the original article number.
- Partial publication remains observable and retryable.

Earlier drafts titled this phase “Many local range partitions”. The authorised D3 work is multi-group publication and fan-out.

## Phase D4 — Publisher journal redesign

**Depends on:** D3.

**Work:** Extend the journal to logical submissions and membership operations. Freeze the target set and per-membership assignment. Recover partial fan-out after Reader or Transit restart. Reader and Transit both change.

**D4 result:** implemented under the 2026-12-24 D4 authorisation. See [`OVERVIEWDB-D4-PUBLISHER-JOURNAL.md`](OVERVIEWDB-D4-PUBLISHER-JOURNAL.md).

**Completion criteria:**

- One article with three newsgroups creates three durable membership operations.
- Restart republishes only unfinished memberships, with original partition, generation, sequence, and payload.
- Retry of a completed membership does not allocate a new sequence or article number.
- E1 single-stream journals migrate under an explicit recovery rule.

## Phase D5 — Production membership publication

**Depends on:** D3, D4.

**Work:** Connect Reader and Transit to OverviewDB membership publication. Resolve each frozen membership from the live MySQL catalogue. Deliver to the owning server. Commit only after durable ingest or confirmed presence. Recover pending and ambiguous memberships from the publisher journal.

Earlier drafts titled this phase “Per-partition queues and OverviewDB consumer”. The authorised D5 work is production membership publication. RabbitMQ confirmation is not OverviewDB durability.

**D5 result:** implemented under the 2026-12-24 D5 authorisation. See [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md).

**Completion criteria:**

- Reader and Transit publish one logical article to memberships on independent OverviewDB servers.
- Retry of a completed membership keeps the original article number and producer sequence.
- A stale generation fails closed and preserves the frozen assignment.
- Partial or ambiguous publication recovers after process failure.
- The logical article is acknowledged only after every frozen membership is durable or already present.

## Phase D6 — Message-ID locator

**Depends on:** D5.

**Work:** Hash-sharded Message-ID locator. Durable locator update before membership ACK. Internal OverviewDB locator RPC when the shard owner is remote. Independent partition and locator fencing. Rebuild from every authoritative partition log that can hold a membership for the shard. Group-less Message-ID resolution. Quiesced, fenced locator-shard ownership change. Locator-confirmed publisher recovery. Locator entries store stable `PartitionId` values and full unsigned 64-bit article numbers.

Accepted decisions: D6-1 Option 1A, D6-2 Option 2A, D6-3 Option 3C, and implementation decisions R1, R2, R3, R4, and R5. See [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md).

**Completion criteria:**

- Group-less Message-ID resolution finds every durable membership, including memberships on sealed predecessors, draining and drained partitions, replacement tails, and independent cross-post memberships.
- Lookup preserves the full unsigned 64-bit article-number range.
- Membership ACK (`Durable` / `AlreadyPresent`) is not issued before the durable locator update for that membership, including remote shard-owner confirmation when the shard is not local.
- Partition named-lock fencing and locator-shard named-lock fencing are independent. The partition fence does not cover a remote locator shard.
- `AlreadyPresent` confirms or repairs the locator entry before success.
- Grouped `Present` is not sufficient for journal `Committed`. Publisher recovery records `Committed` only after locator-confirmed membership completion.
- Locator unavailability fails membership completion and Message-ID lookup closed. It is never treated as confirmed absence.
- Locator rebuild marks the shard unavailable, fails lookup and writes closed, enumerates every relevant authoritative partition, and restores lookup only after durable verified completion.
- Locator shard ownership-change quiesces and drains the source before final catch-up and the atomic catalogue switch, preserves lookup or fails closed, rejects stale source writes, and recovers to exactly one authoritative owner.
- OverviewDB-to-OverviewDB locator RPC uses source-IP allowlisting as network admission only. That allowlisting is not cryptographic authentication. RPC TLS remains out of D6 scope. The RPC must not be exposed on an untrusted network.
- D6 does not implement NNTP `OVER`, `OVER <message-id>`, `XOVER`, or `CAPABILITIES` `OVER` advertisement.

D6 implementation is not authorised by acceptance of D6-1, D6-2, D6-3, R1, R2, R3, R4, or R5. Stage 1 design and Stage 2 local-store implementation were later authorised separately. Stage 2 is recorded in [`OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md). Stage 2 corrections are recorded in [`OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md`](OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md). The independent F12/F13 re-audit returned **PASS — READY FOR STAGE 3**. Stage 3 catalogue shard map and fencing is implemented and recorded in [`OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md). Stage 4 OVDL locator RPC and durable membership integration is implemented and recorded in [`OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md). Membership ACK now waits for locator durability. Stage 5 group-less Message-ID resolution is implemented and recorded in [`OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md). Stage 6 locator rebuild and consistency repair is implemented and recorded in [`OVERVIEWDB-D6-STAGE-6-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-6-IMPLEMENTATION.md). Stage 7 fenced locator-shard movement is implemented and recorded in [`OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md). Stage 8 measurement and acceptance is recorded in [`OVERVIEWDB-D6-STAGE-8-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-8-IMPLEMENTATION.md) and [`OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md`](OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md). The Stage 8 verdict is **CONDITIONAL PASS**. D8 remains unauthorised. Production ingest remains gated by backup/restore.

## Phase D8 — Reader distributed query aggregation

**Depends on:** D1, D3, D6.

**Work:** Placement cache, windowed partition queries, merge, fail-closed unavailability. Implement `GROUP` watermarks from summaries, `LISTGROUP`, `OVER <message-id>`, range `OVER`, `XOVER`, `NEXT`, `LAST`, and numeric `ARTICLE`/`HEAD`/`BODY`/`STAT`. Advertise RFC 3977 `OVER` and `OVER MSGID` when those commands are implemented. Follow RFC 3977 for `OVER <message-id>`, including support without a selected group, unless the project owner later accepts an explicit product deviation.

**Completion criteria:**

- A range that crosses a partition boundary returns concatenated ordered results.
- An unavailable covering partition fails the command temporarily.
- `OVER <message-id>` uses the D6 locator and finds a stored article without requiring a selected group.
- Locator shard unavailability fails Message-ID overview lookup temporarily and does not invent `430`.
- Numeric `ARTICLE` resolves Message-ID then uses the existing body path.
- No command loads a whole newsgroup into memory.
- Reader and Transit session trees stay role-correct; overview serving is Reader work.
- If Decision 1 is accepted, every implemented NNTP command preserves the full unsigned 64-bit article-number value on the wire, including tokens of up to 20 decimal digits.

## Phase D9 — Split and move on one cluster

**Depends on:** D5, D6, D8.

**Work:** Copy-then-switch partition move. Sealed-interval split. Tail seal-and-advance onto another server. Generation fence. Split-driven locator-reference updates through the D6 locator API.

**Completion criteria:**

- Move preserves `PartitionId`, article numbers, and Message-ID lookup. Locator entries that store `PartitionId` remain valid after a move that preserves that identity.
- Split preserves article numbers and replaces coverage atomically.
- Split updates locator references from the parent `PartitionId` to the child that covers each article number, using the D6 locator API.
- Stale source writes are rejected after the switch.
- Clients remain connected to ReaderService.
- No dual writer is observed in tests.

D9 does not replace the D6 locator-shard ownership-change protocol. Locator shard movement remains D6 work. Partition log movement remains D9 work.

## Phase D10 — Rebalance and operations

**Depends on:** D9.

**Work:** Add and remove servers, capacity accounting, backup/restore of one partition, monitoring of unavailable intervals and tail grant remaining. Operational use of the D6 locator-shard ownership-change protocol and D9 partition movement. D10 does not invent a second locator-move or partition-move protocol.

**Completion criteria:**

- Adding a server increases placeable capacity without renumbering.
- Removing a server requires partitions to move first.
- Restore of one partition recovers that interval without rebuilding the newsgroup.
- Documented operator procedures exist for grant stall, unavailable partition, failed copy, locator shard rebuild, and locator shard movement.

## Dependency summary

```text
D0
├─ D1 ─┬─ D3 ─┬─ D4 ── D5 ── D6 ── D8
│      │      │
│      │      └─ D9 ── D10
│      └─ D8
├─ D2 ── D3
└─ D5 (test placement stub allowed)
```

## Additional D0 constraints

These constraints are accepted with D0 on 2026-12-24.

- Production ingest must not begin before backup/restore is operational.
- D2 ownership fencing must use the strict primary-read rules in the decision register.
- No production consumer may be started against the existing partition-`1` topology.
- D1 indexes must preserve unsigned 64-bit article numbers. D8 wire commands must support 20-digit tokens.

## Out of scope until a later decision

- Replication
- etcd or Raft
- Compressed serving publication, unless D1 measurement shows it is required
- Historical multi-partition import workflow
- Native AOT packaging of OverviewDB
- Production consume of the current single-queue E1 messages as the permanent topology

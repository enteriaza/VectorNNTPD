# OverviewDB D6 implementation readiness review

**Date:** 2026-12-24
**Status:** Review preserved. D6-1, D6-2, and D6-3 remain accepted. After this review, the project owner accepted R1, R2, R3, R4, and R5 on 2026-12-24. Those acceptances are recorded in section 14 and in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md). The project owner later authorised D6 Stage 1 only. Stage 1 design is recorded in section 15 and in [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md). Stage 2 and later implementation remain unauthorised. D6 remains unimplemented. This document does not change production code, tests, schemas, SQL, configuration, or accepted D6 decisions.

This review examines whether [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md) can be implemented without correctness, durability, fencing, recovery, or concurrency defects. The implementation plan is not treated as proof that a proposed mechanism already exists.

Evidence classes used throughout:

- **Verified existing implementation:** observed in current source, tests, or operator DDL.
- **Accepted architectural decision:** D0 Decisions 1–7, accepted D6-1, D6-2, D6-3, and, after this review, accepted R1–R5.
- **Proposed implementation design:** a recommendation of this review. At review time it was not implemented and was not an accepted owner decision. R1–R5 later accepted the corresponding recommendations.
- **Unresolved question:** a question this review cannot close from the repository, or that requires explicit owner approval.

Authoritative contracts:

- [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md)
- [`OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md`](OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)
- [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md)
- [`OVERVIEWDB-D0-D5-ARCHITECTURAL-CHECKPOINT.md`](OVERVIEWDB-D0-D5-ARCHITECTURAL-CHECKPOINT.md)
- [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md)

---

## 1. Executive assessment

Accepted D6-1, D6-2, and D6-3 remain recorded consistently across the decision register, roadmap, D6 analysis acceptance record, D5 production document, and the D6 implementation plan. D6 itself is unimplemented. No locator type, shard map, group-less lookup API, or locator test exists.

The current eight-stage plan identifies the right work. It is not yet safe to implement as written. Four material gaps remain in the plan:

1. **Remote locator writes.** The plan has the partition owner coordinate the locator update before membership ACK, and allows a dedicated locator RPC. It does not specify how a partition owner on one OverviewDB server writes a shard owned by another server, or how the locator owner independently fences that shard. The partition named lock `overviewdb:p:{partitionId}` cannot fence a remote locator shard.
2. **Shard movement.** Section 4.6 allows the source to continue writing until the catalogue switch, followed by destination catch-up. That alternative is unsafe with the proposed named-lock and `writer.ovlk` model. An acknowledged locator write on the source after the destination copy, or a switch before the source is quiesced and the destination is complete, can lose an acknowledged entry or create a dual-writer window.
3. **Rebuild while publication continues.** Section 4.5 enumerates partition memberships while membership publication continues. The repository has no cluster snapshot. A scan that races live locator writes can omit an acknowledged membership. The catalogue also has no partition-list API, and `OverviewPartition` has no public membership enumeration API.
4. **Publisher recovery.** Current `OverviewMembershipPublication` treats a grouped `Present` lookup as membership completion and records journal `Committed` without a second publish RPC. After D6, grouped presence does not prove locator durability. Leaving that path unchanged would violate D6-2.

This review recommends concrete designs that preserve the accepted D6 contracts. Those designs are engineering choices. Several of them change the current plan enough that the project owner should accept them before implementation starts.

**Readiness verdict at review time: READY AFTER OWNER DECISIONS.**

The unresolved items at review time are listed in sections 11 and 12. Section 14 records the later owner acceptance of R1–R5 and the updated verdict. Section 15 records the later Stage 1 design. D6 remains unimplemented. Stage 2 and later implementation remain unauthorised.

---

## 2. Verified current implementation baseline

### 2.1 Repository state

| Item | Observed value |
|---|---|
| Branch | `overviewdb` |
| HEAD | `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c` (`Merge pull request #299 from enteriaza/nodns`) |
| Commits created by this review | None |
| Working tree | Dirty. D1–D5, D0 Decision 3 replacement-tail publication, and later D6 documentation remain uncommitted. |
| Tracked modifications | Existing dirty `src/`, `tests/`, `docs/`, solution, and configuration files from earlier OverviewDB work |
| Untracked trees | `docs/overviewdb/`, `docs/schema/overviewdb-placement-catalogue.sql`, `src/VectorNNTPD.OverviewDbService/`, `tests/VectorNNTPD.OverviewDbService.Tests/`, Common OverviewDB membership and journal types, Reader/Transit remote sinks and live OverviewDB tests |
| This review | Creates only this file. Production code, tests, SQL, configuration, and previously recorded D6 decisions are unchanged. |

### 2.2 Accepted D6 decisions remain consistent

| Document | D6-1 | D6-2 | D6-3 | D6 implementation |
|---|---|---|---|---|
| Decision register | Accepted 2026-12-24, Option 1A | Accepted, Option 2A | Accepted, Option 3C including 3B | Unauthorised |
| Distributed roadmap | Locator, rebuild, group-less lookup; no NNTP `OVER` | Membership ACK waits for locator | Fenced shard movement; `PartitionId` in entries | Unauthorised |
| D6 analysis | Acceptance record | Acceptance record | Acceptance record | Unauthorised |
| D6 implementation plan | Cited as accepted | Cited as accepted | Cited as accepted | Unauthorised |
| D5 production publication | D6 unimplemented | D6 strengthens membership ACK later | Not started | Unauthorised |
| D0–D5 checkpoint | Notes later D6 acceptance; remains the D0–D5 evidence baseline | Same | Same | Not started |

The checkpoint’s audit-time statement that D6 could begin once scope was decided is historical. Acceptance of D6-1, D6-2, and D6-3 closed those scope questions. It did not authorise implementation, and it did not close the engineering questions this review examines.

### 2.3 What exists today

**Verified existing implementation:**

- Membership identity is `(canonical newsgroup, Message-ID octets)`. Newsgroup names are ASCII-lowercased by `OverviewArticleCanonicaliser`. Message-ID case is preserved. Exact octets remain identity.
- `OverviewPartition.TryGetByMessageId` is grouped and local to one partition. Fingerprint `XxHash3` seed 0 is a candidate filter, then exact Message-ID and group identity are verified.
- `IOverviewDbMembershipSink.TryGetMembershipAsync` requires a newsgroup. Production remote lookup requires partition identity.
- `OverviewMembershipRpc` `OVDM` v1 has lookup (`1`) and frozen publish (`2`) only. Message-ID and newsgroup octets are copied unchanged. Article numbers are `ulong`.
- Each publisher call opens one TCP connection to the catalogue-recorded partition `QueryEndpoint`. OverviewDB servers do not currently call one another.
- `OverviewMembershipReceiver.PublishAsync` returns `Durable` / `AlreadyPresent` after local append, a visible non-zero article number, matching producer assignment, and drain evaluation. `IngestAsync` holds `writer.ovlk`, acquires `GET_LOCK('overviewdb:p:{partitionId}')`, re-reads live owner and generation, appends, and `ConfirmHeldAsync` checks `CONNECTION_ID()` against `IS_USED_LOCK`. No locator write exists.
- `OverviewMembershipPublication.PublishMembershipAsync` looks up grouped identity before retry. If lookup returns `Present`, it records journal `Committed` without calling `PublishFrozenAsync`. Ambiguous publish outcomes reconcile by grouped lookup. Only `ConfirmedAbsent` permits a new ingest.
- Placement schema version 3 has no locator tables. Startup verifies `OverviewDbPlacementLimits.SchemaVersion = 3`.
- Catalogue APIs read one partition, one newsgroup, or one server. There is no `ListPartitions` API. DDL already reserves partition states `Copying` and `Switching` for later D9 move work. No copy-then-switch implementation uses them.
- `DurableAppendLog` recovery exposes per-partition `LastCommittedLogSeq` in `catalogue.ovct`. That watermark is local to one partition. It is not a cluster snapshot.
- `OverviewPartition` keeps memberships in process memory (`_records`, identity tables, serving indexes). There is no public API that enumerates every membership for rebuild.
- Host recovery opens partition directories already present on local disk. It does not discover remote partitions.
- Membership listener source control is loopback, plus `OverviewDb:MembershipAllowedSources` for non-loopback endpoints. The receiver does not authenticate the caller.
- Reader and Transit `OVER` remain unimplemented placeholders. D6 must leave NNTP overview commands unchanged.

**Accepted architectural decisions relevant here:**

- D6-1: hash-sharded locator, durable updates, rebuild from partition logs, group-less Message-ID resolution returning every membership. No NNTP `OVER` / `XOVER`.
- D6-2: membership ACK waits for partition durability, fencing confirmation, and the durable locator entry. `AlreadyPresent` confirms or repairs the locator. Locator unavailability fails closed and is never confirmed absence.
- D6-3: locator entries store `PartitionId`. Lookup resolves live partition owner, generation, and endpoint from the MySQL primary. Catalogue holds the shard map. Fenced shard ownership change. Exactly one writable authoritative shard owner. Staged destination copy is allowed. D9 owns partition move, split, and split-driven locator-reference updates.
- Decision 4: live primary fencing reads; last-known-good ownership forbidden; copy-then-switch pauses source ingest before generation increment; destination writes are rejected until it is the recorded owner at the new generation.
- Decision 5: single-copy locally durable storage. No replication or replica promotion.
- Decision 6: MySQL primary is placement and grant authority.

**Proposed implementation design in the current plan, not implemented:**

- Partition owner coordinates the locator write after local append.
- Local durable append log per shard.
- XxHash3 shard selection of exact Message-ID octets.
- Shard named lock `overviewdb:l:{shardId}`.
- Movement protocol in section 4.6 that still permits source writes until the switch.
- Rebuild by enumerating memberships from authoritative partitions while publication continues.

No locator functionality described in the plan is implemented.

---

## 3. Remote locator-write architecture

### 3.1 The D5 path the locator must join

**Verified existing implementation:**

```text
Publisher                    Partition owner                 MySQL primary
    |                              |                              |
    |-- live partition/owner ----->|------------------------------>|
    |-- membership RPC ----------->| QueryEndpoint                 |
    |                              |-- live owner/generation ----->|
    |                              |-- partition named fence ----->|
    |                              |-- durable partition append    |
    |                              |-- ConfirmHeld partition fence |
    |<--------- Durable/AlreadyPresent ----------------------------|
    |-- journal Committed          |                              |
```

The publisher talks only to the partition owner. The partition owner already holds the membership bytes, `PartitionId`, article number, and live catalogue access. After D6-2, that same membership ACK must also wait for the durable locator entry.

Hash sharding means the Message-ID’s locator shard is independent of the partition owner. The shard may live on a different OverviewDB server. The partition named lock cannot fence that remote shard.

### 3.2 Option evaluation

#### Option 1 — Partition owner directly contacts the locator-shard owner

- **Membership operation owner:** the partition owner that already received the membership RPC.
- **Locator shard owner:** the catalogue-recorded owner of `hash(Message-ID) % shardCount`.
- **Transfer:** the partition owner sends exact Message-ID octets, canonical newsgroup octets, `PartitionId`, and `ulong` article number to the live shard owner.
- **Owner and generation:** the partition owner, and independently the shard owner, read live shard placement from the MySQL primary. Last-known-good shard ownership is forbidden.
- **Fences:** partition fence is acquired, confirmed, and released around the partition append. The shard owner then acquires `writer.ovlk` on the shard directory and `overviewdb:l:{shardId}`, re-reads live shard owner and generation, appends, and confirms the shard fence. The partition fence does not cover the shard.
- **Retries:** locator upsert is idempotent on membership identity plus `PartitionId` and article number. An ambiguous locator RPC does not become a membership ACK. The partition owner retries the locator upsert.
- **Durable confirmation:** the shard owner returns success only after durable shard append and shard-fence confirmation.
- **ACK rule:** the partition owner returns membership ACK only after that confirmation.
- **Failure to publisher:** locator or catalogue failure becomes a failed membership RPC. The publisher keeps the frozen assignment and retries.
- **Hops:** one extra OverviewDB-to-OverviewDB hop when the shard is remote. When the partition owner also owns the shard, the write is local and the hop is omitted.
- **Service dependencies:** requires OverviewDB-to-OverviewDB RPC and source allowlisting. It does not require a new service process.

This option preserves the D5 publisher contract: publishers still send membership RPCs to the partition `QueryEndpoint`.

#### Option 2 — Publisher coordinates separate partition and locator operations

- **Membership operation owner:** the publisher would own two remote operations.
- **Locator shard owner:** still the recorded shard owner, but the publisher would resolve it.
- **Transfer:** the publisher would need Message-ID, newsgroup, `PartitionId`, and article number after the partition ACK, or would have to send them before the partition assigns a number.
- **ACK rule:** D6-2 requires membership ACK itself to wait for the locator. If the partition owner still returns `Durable` after partition append only, the publisher would be redefining ACK locally. That reopens the rejected D6-2 Option 2C shape.
- **Retries:** publisher recovery currently treats grouped `Present` as completion. Publisher-side locator coordination would add a second incomplete state the journal does not have.
- **Hops:** two publisher RPCs for every membership, plus shard-map reads on Reader and Transit.
- **Dependencies:** Reader and Transit would consume the shard map. D6 currently can keep publisher retry on grouped lookup.

This option changes the D5 publisher contract without improving fencing. It is rejected.

#### Option 3 — Dedicated internal locator RPC or service abstraction

A dedicated locator RPC is the transport for Option 1. A separate locator coordinator process would add another owner, another failure domain, and another catalogue client without removing the need for shard fencing.

Recommended use: add internal locator operations on the existing OverviewDB `QueryEndpoint`, or on a sibling internal listener. Do not introduce a new service project.

The locator RPC must carry:

- exact Message-ID octets
- canonical newsgroup octets
- `PartitionId` as little-endian `uint64`
- article number as little-endian `uint64`
- expected shard identity, owner, and generation observed from the primary

The shard owner independently validates live owner, generation, writable state, and both fences. It does not trust the caller’s generation claim as authority.

#### Option 4 — Other architectures

- **Colocate every shard with every partition owner.** Rejected. Hash sharding is independent of range partitioning. D6-3 requires a shard map and fenced shard movement.
- **Store locator rows in MySQL.** Already assessed by the plan. This would make MySQL a per-article locator store. The accepted model keeps MySQL as placement authority.
- **Partition owner writes a local replica of the shard.** Rejected. Decision 5 forbids a second authoritative copy.
- **Rebuild-only locator with delayed ACK.** Rejected. D6-2 requires the durable locator entry before membership ACK.

### 3.3 Recommendation

**Proposed implementation design:** Option 1, transported by Option 3.

The partition owner remains the membership-operation owner and the only process that may issue membership ACK. After partition append, fence confirmation, and release of the partition fence, that owner:

1. Hashes the exact Message-ID octets and selects the shard.
2. Reads live shard owner, generation, state, and `QueryEndpoint` from the MySQL primary.
3. Writes or confirms the locator entry on that owner, locally or through the internal locator RPC.
4. Returns membership ACK only after the shard owner confirms durable completion.

The partition fence is released before the locator write. Holding the partition named lock across a remote locator RPC would couple unrelated partitions to shard-lock waiters and can deadlock with shard movement that later needs partition enumeration. The crash window between partition durability and locator durability is already required by D6-2 recovery.

When the shard is local to the partition owner, the same fence protocol runs in-process. When the shard is remote, the remote owner runs it. The caller never treats a sent locator frame as durable.

**Unresolved question / owner decision:** OverviewDB-to-OverviewDB locator RPC expands the D5 trust boundary. Current source allowlisting names Reader and Transit addresses. Remote locator writes require OverviewDB server addresses as well, or a dedicated internal listener with its own allowlist. See section 12.

### 3.4 Sequence — membership publication with a remote locator write

```text
Publisher          Partition owner P         MySQL primary         Shard owner L
    |                     |                        |                     |
    |-- grouped lookup -->|                        |                     |
    |                     |-- live partition ----->|                     |
    |<-- ConfirmedAbsent -|                        |                     |
    |-- freeze assignment-|                        |                     |
    |-- frozen publish -->|                        |                     |
    |                     |-- live P owner/gen --->|                     |
    |                     |-- GET_LOCK p:{id} ---->|                     |
    |                     |-- durable membership   |                     |
    |                     |-- ConfirmHeld p:{id} ->|                     |
    |                     |-- RELEASE p:{id} ----->|                     |
    |                     |-- hash Message-ID      |                     |
    |                     |-- live shard owner --->|                     |
    |                     |-- locator upsert -------------------------->|
    |                     |                        |  L: writer.ovlk     |
    |                     |                        |  L: GET_LOCK l:{s} ->|
    |                     |                        |  L: re-read owner   |
    |                     |                        |  L: durable append  |
    |                     |                        |  L: ConfirmHeld l:s |
    |                     |<-- durable locator confirmation -------------|
    |<-- Durable ---------|                        |                     |
    |-- journal Committed |                        |                     |
```

If `L` is unavailable, or either fence is lost, `P` returns a fail-closed membership error. The membership may already be durable on `P`. The publisher retries. `P` observes grouped presence, repairs the locator, and only then returns `AlreadyPresent`.

---

## 4. Revised shard movement protocol

### 4.1 Why section 4.6 is not safe as written

**Accepted architectural decision:** D6-3 permits staged destination copying and forbids two concurrently writable authoritative owners. Decision 4 condition 4 already requires copy-then-switch to pause source ingest before generation increment. D6-3 does not reopen that fencing principle.

**Proposed implementation design in the current plan:** section 4.6 step 4 says the source “pauses new shard writes, or continues as the sole writer until the switch.” Step 5 then catches up the suffix if the source continued writing.

That “or” is the defect. Named locks and `writer.ovlk` do not make the continuing-write alternative safe:

| Scenario | Why the current plan fails |
|---|---|
| Membership update during destination copy | Safe only if the source remains the sole writer and lookup owner, and the destination is non-authoritative. The plan allows that. It is not sufficient by itself. |
| Membership update during suffix catch-up | If the source is still writable, catch-up never has a stable end. A write that arrives after the destination verified equality can be acknowledged on the source and then lost if the switch happens before a later catch-up. |
| Membership update racing the catalogue switch | If the source can ACK a locator write after the destination snapshot, and the switch commits without a final quiesced catch-up, the destination becomes owner without that acknowledged entry. |
| Source crash before the switch | Source remains owner. In-flight writes without `ConfirmHeld` are unacknowledged. This case is recoverable if destination copies stay non-authoritative. |
| Source crash after the switch | Destination is owner. The source must reject writes even if it has not yet observed the new generation. That requires a live primary re-read on every write, which the plan states, but the continuing-write window still needs a hard stop. |
| Destination crash before activation | After the switch, destination is owner. Lookup must fail closed until the destination recovers. The plan’s lookup rule is directionally right, but destination activation is underspecified. |
| Destination crash immediately after the switch | Same. Destination files must already be complete and durable before the switch. Catch-up after the switch is too late. |
| Lost MySQL connection while holding the named lock | **Verified:** `GET_LOCK` is connection-scoped. A lost fencing connection releases the lock. `ConfirmHeldAsync` fails closed. An in-flight write must not ACK. |
| Stale source that has not observed the new generation | The source may still hold `writer.ovlk` on its own directory. OS lock possession is not catalogue ownership. Every write must re-read live owner and generation under the named lock. |
| Destination copied files but has not acquired `writer.ovlk` | The destination must not write or serve as owner. After the switch it must acquire the destination-directory writer lock before becoming readable or writable. |

The linearisation point of ownership change is the MySQL primary commit that increments shard generation and sets `server_id` to the destination. Copy start, destination file receipt, and destination `writer.ovlk` acquisition are not that point.

### 4.2 Required guarantees

The protocol must guarantee:

- Exactly one authoritative writable owner.
- No acknowledged locator update is lost.
- No write is acknowledged against a non-authoritative destination.
- No stale source write becomes authoritative after the switch.
- Recovery after every crash point converges on one owner.

Temporary staged copies remain permitted. Replication and a second authoritative copy remain forbidden.

### 4.3 Revised step-by-step protocol

**Proposed implementation design.** This replaces plan section 4.6. It does not reopen D6-3.

1. **Source ownership verification.** The coordinator reads the live shard row from the primary. State is `Open`. The source is the recorded owner at the recorded generation. The source holds shard `writer.ovlk`.
2. **Begin movement.** Under the shard named lock, one primary transaction records `state = Copying`, the destination `server_id`, and the current source generation. The source remains the sole owner and the sole writable authority. Lookup continues against the source. Destination copies are non-authoritative.
3. **Destination preparation.** The destination creates a non-authoritative shard directory, acquires that directory’s `writer.ovlk`, and copies the source shard log or reconstructs the shard from partition logs. Reconstruction is required when source files are suspect. The destination is not writable and is not a lookup authority.
4. **Quiesce the source.** Under the shard named lock, the coordinator sets `state = Quiescing`. The source stops accepting new locator writes. New membership publications that need this shard fail closed and retry. In-flight source writes finish or fail; none ACK after fence loss.
5. **Drain.** The coordinator waits until the source reports no in-flight locator write and `ConfirmHeld` still succeeds on the source fence, or until the source process is gone and the named lock is free. A timeout fails the movement closed. The source remains owner.
6. **Final catch-up.** While the source is quiesced and the destination remains non-authoritative, the destination copies or reconstructs the remaining suffix and verifies exact Message-ID octets, newsgroup, `PartitionId`, and `ulong` article number. The destination persists a durable catch-up completion record. Catch-up after the switch is forbidden.
7. **Catalogue ownership switch.** The switch session acquires the shard named lock, re-reads the live row, and in one primary transaction sets `server_id` to the destination, increments generation, sets `state = Open`, and clears movement metadata. The commit is the linearisation point. After that commit the destination is the sole authoritative owner. The source is no longer owner.
8. **Destination activation.** The destination re-reads the live row, confirms it is the recorded owner at the new generation, confirms destination `writer.ovlk`, recovers the shard log, and only then serves lookup and accepts writes.
9. **Stale source rejection.** Any subsequent source write re-reads the primary, observes owner or generation mismatch, and rejects. Source `writer.ovlk` on the old directory does not restore authority. Source lookup also stops after the switch.
10. **Lookup at every transition.**
    - `Open` on source: lookup uses the source.
    - `Copying`: lookup uses the source. Destination copies are ignored.
    - `Quiescing`: lookup still uses the source. Writes fail closed.
    - After switch commit, before destination activation: lookup fails closed. It does not use the stale source and does not invent absence.
    - Destination `Open` at the new generation: lookup uses the destination.
    - Catalogue unreadability: lookup fails closed.

The new owner becomes writable only after step 8, not at copy start and not merely because the catalogue switch committed.

### 4.4 Why the revised protocol is correct

- **One writable owner.** Before the switch, only the source may write, and only while state is `Open`. During `Quiescing`, nobody writes. After the switch, only the destination at the new generation may write. Destination files exist before the switch, but the destination is not catalogue owner until the commit.
- **No lost acknowledged locator update.** Every acknowledged locator write completed on the source while the source was the live owner. Quiesce stops new writes. Drain waits for in-flight writes. Catch-up copies a stable source suffix. The switch happens only after that durable catch-up.
- **No ACK against a non-authoritative destination.** The destination rejects locator writes until it is the recorded owner at the recorded generation.
- **No stale source write after the switch.** The source must re-read live owner and generation under the named lock. After the commit, those checks fail even if the source process is stale or still holds `writer.ovlk`.
- **Crash before switch.** The source remains owner. Destination copies may be discarded. Quiesce can be retried. Lookup stays on the source if the source recovers; otherwise lookup fails closed until the source reopens.
- **Crash after switch.** The destination is owner. Source writes fail closed. If destination files survived, destination recovery reopens them. If destination files are missing or damaged, lookup fails closed until rebuild from partition logs.
- **Lost named lock.** The in-flight write cannot `ConfirmHeld`, so it cannot ACK. A later writer re-acquires the lock and re-reads live ownership.

### 4.5 Sequence — quiesced shard movement

```text
Coordinator     Source S              Primary                 Destination D
    |               |                    |                          |
    |-- verify S -->|                    |                          |
    |-- lock l:s -->|-- GET_LOCK ------->|                          |
    |-- Copying, dest D ---------------->|                          |
    |               |  S still writes    |                          |
    |               |                    |     D copies/rebuilds     |
    |-- Quiescing ->|-- stop new writes->|                          |
    |               |  drain in-flight   |                          |
    |               |                    |     D catch-up + verify   |
    |-- lock l:s -->|-- GET_LOCK ------->|                          |
    |-- switch owner D, gen+1 ---------->|  COMMIT = linearisation   |
    |               |  S rejects writes  |                          |
    |               |                    |     D activate, writer.ovlk|
    |               |                    |     D serves lookup/write |
```

---

## 5. Rebuild and consistency model

### 5.1 What the repository actually provides

**Verified existing implementation:**

- Partition logs, `catalogue.ovct`, and `memberships.ovma` are membership authority.
- Per-partition `LastCommittedLogSeq` is a local durable watermark. It can bound a scan of one recovered partition.
- There is no cluster-wide snapshot, no cross-partition high-water, and no public membership-enumeration API.
- Catalogue code reads partitions by identity. Rebuild cannot discover the partition set without a new primary list API.
- A recovered partition holds memberships in process memory after log replay. Enumeration is possible locally after adding an internal iterator; it does not exist today.
- A partition on another server is reachable only through membership RPC. Current RPC cannot stream every membership of a partition.
- Decision 3 replacement publication creates new partition identities. Rebuild must include sealed predecessors, not only current Open tails.

**Do not assume:** a partition snapshot or multi-partition consistent cut.

### 5.2 Strategy evaluation

#### Strategy 1 — Quiesce relevant membership writes during rebuild

For the shard being rebuilt, locator writes fail closed. Membership ACK for Message-IDs that hash to that shard therefore fails closed. Partition appends that already happened remain durable and unacked. Rebuild enumerates current partition memberships. After the shard returns to service, retries repair any membership that appended during rebuild.

This preserves D6-2: no membership is ACKed without a durable locator entry. It does not require a cluster snapshot.

#### Strategy 2 — Rebuild from a consistent snapshot, then durable delta catch-up

A per-partition `LastCommittedLogSeq` can bound one partition scan. There is still no cluster snapshot. Catch-up of partitions scanned earlier would need either quiesced locator writes or a durable delta of locator updates that occurred during rebuild. That delta is a second write path and must itself be fenced. It is more complex than quiescing the shard.

#### Strategy 3 — Build a replacement shard under fencing and cut over

This is the movement protocol applied to rebuild: construct a complete replacement under a non-authoritative destination, then switch. It is appropriate when a healthy or suspect shard is being replaced. A missing shard has no source to copy; reconstruction from partition logs is the copy step.

#### Strategy 4 — Continue locator writes during an unsynchronised scan

Rejected. A membership appended after its partition was scanned, then ACKed, would be absent from the rebuilt shard. Group-less lookup could then miss an ACKed membership, violating D6-1 and D6-2.

### 5.3 Recommended rebuild model

**Proposed implementation design:** Strategy 1, using Strategy 3 cutover when a live shard is being replaced.

Rebuild of one shard:

1. Fence the shard. Read live owner and generation from the primary.
2. Set shard state to `Rebuilding`. Lookup fails closed. Locator writes fail closed. Membership ACK for that shard fails closed.
3. List every catalogue partition, including sealed predecessors and Creating replacements that already hold memberships.
4. For each partition, contact the live partition owner, or fail the rebuild closed if that owner is unavailable.
5. Enumerate recovered memberships. For each membership whose Message-ID hashes to this shard, append an exact reference: Message-ID octets, canonical newsgroup, `PartitionId`, `ulong` article number.
6. Confirm each appended reference against the named partition: exact identity, `PartitionId`, and article number.
7. Persist a durable rebuild-completion record.
8. Set shard state back to `Open` only after that durable completion. Lookup becomes available. Locator writes become available. Publisher retries repair memberships that became durable during rebuild.

Rebuild does not allocate article numbers and does not rewrite frozen assignments.

Interrupted rebuild leaves the shard `Rebuilding` or otherwise unavailable. Restart rebuilds again from partition logs. A partial rebuilt log is not lookup authority.

### 5.4 Distinct recovery cases

| Case | Lookup | Writes | Return to service |
|---|---|---|---|
| Healthy existing shard reopening | Unavailable until recover, then available if the shard log is unambiguous | Available only after writer lock, live ownership, and log recovery | Reopen durable locator state. Do not invent entries. |
| Missing or damaged shard | Fail closed. Never confirmed absence | Fail closed | Rebuild from partition logs under `Rebuilding`, then `Open` |
| Interrupted shard movement before switch | Source if source recovers; otherwise fail closed | Source only if still live owner and `Open` | Discard destination copies. Resume or abort movement. |
| Interrupted shard movement after switch | Fail closed until destination activates or rebuilds | Destination only after activation | Destination recovers files, or rebuilds from partition logs |
| Ownership change already committed | Fail closed until the recorded owner serves the shard | Previous owner rejects | Recorded owner reopens or rebuilds |

### 5.5 Concurrent events during rebuild

| Event | Required behaviour |
|---|---|
| Membership append while a partition is scanned | Locator write is quiesced, so the membership is not ACKed. If the scan misses it, retry repairs the locator after rebuild. |
| Membership append after a partition has been scanned | Same. Rebuild completeness for ACKed memberships does not depend on catching that append, because ACK cannot succeed while the shard is `Rebuilding`. |
| Membership append before the shard becomes available | Partition membership may already be durable. ACK waits. Retry after `Open`. |
| Locator update racing rebuild | Quiesce rejects the locator write. No ACK. |
| Partition unavailable during rebuild | Rebuild fails closed. Shard stays unavailable. |
| Partition ownership change during rebuild | D6 does not move partitions. If D9 later moves a partition, rebuild must use the live catalogue owner at contact time and fail closed on unavailability. |
| Sealed predecessor and replacement tail | Both are enumerated. Frozen memberships keep predecessor `PartitionId`. |
| Interrupted rebuild | Shard remains unavailable. Restart rebuilds again. |
| Damaged locator log | Fail closed, then rebuild. Damage is not confirmed absence. |
| Duplicate or stale locator records | Derived index collapses identical references. Conflicting `PartitionId` or article number fails closed. |
| Extra locator entries | Consistency verification reports them. Lookup confirmation against the named partition fails closed until repair or rebuild. |

D6-2 durability is preserved because membership ACK is refused for the rebuilding shard until the rebuilt shard is `Open` and the retrying locator write is durable.

---

## 6. Publication failure and retry analysis

### 6.1 Current retry path

**Verified existing implementation:**

- Frozen partition, generation, producer sequence, and later article number are never rewritten.
- Publisher lookup-before-retry uses grouped `(newsgroup, Message-ID)` identity on the frozen partition.
- Only confirmed absence permits a new ingest.
- Ambiguous RPC outcomes are reconciled by identity.
- `AlreadyPresent` requires the original producer assignment. A conflict is `AssignmentConflict`.
- Journal `Committed` currently follows either a durable/already-present publish response or a grouped `Present` lookup.

**Accepted D6-2:** membership ACK waits for locator durability. Grouped `Present` is no longer sufficient for journal `Committed`.

### 6.2 Required D6 retry rule

**Proposed implementation design:**

- Publisher grouped lookup remains the first recovery observation. Grouped `Present` means the partition holds the membership. It does not mean membership ACK.
- After D6, grouped `Present` during recovery must still call the membership publish path, or an equivalent confirm-and-repair RPC, so the partition owner can confirm or repair the locator and return `AlreadyPresent` only after locator durability.
- The publisher records `Committed` only after that strengthened ACK.
- Locator repair uses the existing article number and `PartitionId`. It does not allocate a new number or change the frozen assignment.
- Locator upsert is idempotent. Identical retry is success. A conflicting article number or `PartitionId` for the same membership identity fails closed.

This is implementable without changing frozen partition assignment, producer sequence, article number, membership identity, or D5 ambiguous-outcome semantics. It does require a publisher behaviour change. That change is mandatory, not optional.

### 6.3 Crash windows

| Window | Durable state after crash | Retry observes | Locator repair | New article number | Membership ACK | Logical completion |
|---|---|---|---|---|---|---|
| 1. Before partition append | No new membership. Journal may hold the frozen assignment. | Grouped lookup `ConfirmedAbsent`, or `Present` if the append actually completed. Fail-closed if the partition or catalogue is unavailable. | Not required if absent. Required if the membership is later found present without a locator. | Only after confirmed absence and a successful new ingest. | No | No |
| 2. During partition append | Torn-tail recovery leaves either no new membership or a durable membership, according to existing D1 recovery. | Same as window 1 or window 3. | Same as the observed durable state. | No, if the membership recovered as present. | No, until locator durability. | No |
| 3. After partition append, before locator write | Membership durable on the partition. Locator entry missing. No membership ACK. | Grouped `Present` with original article number and producer sequence. | Required. | Forbidden. | Only after repair. | Only after every frozen membership ACK. |
| 4. During locator write | Membership durable. Locator entry absent, torn, or durable. Outcome ambiguous. | Grouped `Present`. Locator confirm-or-repair. Fail closed if the shard is unavailable. | Required if the entry is missing. Confirm if the entry is present and identical. Conflict fails closed. | Forbidden. | Only after durable confirmation. | No, until ACK. |
| 5. After locator durability, before RPC response | Membership and locator entry durable. ACK lost. | Grouped `Present`. Locator confirm succeeds. | Confirm. Repair only if the shard later lost the entry. | Forbidden. | Yes, as `AlreadyPresent` after confirmation. | After journal `Committed` and remaining memberships. |
| 6. After RPC response, before journal `Committed` | Membership and locator durable. Publisher has not recorded `Committed`. Current code would treat grouped `Present` as completion. | Grouped `Present`. D6 retry must still obtain locator-confirmed `AlreadyPresent`. | Confirm. | Forbidden. | Yes, after confirmation. | After `Committed`. |
| 7. After `Committed`, before `LogicalCompleted` | That membership is complete. Other frozen memberships may still be pending. | Completed membership is skipped. Unfinished memberships recover independently. | Not for the committed membership, unless later consistency verification finds a lost shard and rebuilds it. | Forbidden. | Already issued. | Yes, when every frozen membership is complete. |

### 6.4 Missing keys and transitions

These are proposed implementation requirements, not current behaviour:

- Locator idempotency key: exact Message-ID octets, canonical newsgroup octets, `PartitionId`, and `ulong` article number.
- Membership ACK must not be inferred from grouped `Present`.
- Publisher recovery needs a transition from grouped `Present` to locator-confirmed `AlreadyPresent` before `Committed`.
- Locator RPC ambiguous outcome must be retried as confirm-or-repair, not as a new membership ingest.
- No new journal state is required if `Committed` remains downstream of the strengthened membership ACK. A new journal state would be required only if grouped `Present` continued to mean completion.

---

## 7. Locator identity and lookup semantics

### 7.1 Verified identity

**Verified existing implementation:**

- Membership identity is `(canonical newsgroup, Message-ID octets)`.
- Newsgroup canonicalisation ASCII-lowercases names and rejects duplicates in one article.
- Message-ID unfolding preserves case and exact remaining octets.
- Cross-posts are independent memberships with independent article numbers.
- One partition belongs to one newsgroup in the placement schema. A logical newsgroup may span a sealed predecessor and a replacement tail, and later many partitions.
- `Fingerprint.Compute` hashes exact Message-ID octets. Identity tables verify full Message-ID and group identity after a fingerprint hit.
- Article numbers are `ulong`. D1 storage and lookup already preserve `ulong.MaxValue`.

**Accepted D6 contract:** one locator key is the exact Message-ID octets. One Message-ID maps to every durable membership. A hash is not identity. Lookup confirms a hit against the named partition.

### 7.2 Record model

**Proposed implementation design:** each locator record is one membership reference, independently indexed:

- exact Message-ID octets
- canonical newsgroup octets
- `PartitionId`
- `ulong` article number

A Message-ID lookup gathers every reference on the shard whose stored Message-ID octets match exactly, then confirms each reference against the named partition.

This is preferable to one durable Message-ID record containing a mutable collection:

- Durable append can add one membership without rewriting a collection.
- Cross-post memberships arrive independently. D3 already treats them as independent.
- Duplicate suppression is per membership identity, not per Message-ID.
- Recovery replays append records and rebuilds the derived Message-ID index.
- A hash collision places two Message-IDs on one shard and never merges them.

A derived in-memory map from Message-ID to the list of membership references is allowed. That map is not the durable identity.

### 7.3 Lookup rules

- Group-less lookup hashes the exact Message-ID, reads the live shard map, and queries the live shard owner.
- Shard unavailability, rebuild, movement quiesce, or catalogue unreadability fails closed.
- A locator miss is confirmed absence only when the authoritative shard is `Open`, recovered or rebuilt, and the lookup completed.
- Each hit is confirmed by grouped partition lookup: exact Message-ID, canonical newsgroup, `PartitionId`, and article number.
- Confirmation failure is fail-closed, not absence.
- Sealed predecessor memberships remain locatable because the locator stores the partition that holds the membership.
- Article numbers including `long.MaxValue + 1` and `ulong.MaxValue` are stored and returned as unsigned 64-bit values.

### 7.4 Duplicate and update behaviour

- Re-append of an identical reference is idempotent.
- The same membership identity with a different article number or `PartitionId` is a conflict and fails closed.
- D9 split later updates `PartitionId` through the D6 locator API. D6 does not perform split.
- A D9 move that preserves `PartitionId` does not rewrite locator entries. Lookup resolves the live partition owner from the primary.

---

## 8. Catalogue schema and fencing recommendations

### 8.1 Current schema and fencing

**Verified existing implementation:**

- Schema version 3. Tables: schema, servers, newsgroups, partitions, grants, producer streams, partition allocator, tail successors.
- Partition fence name: `overviewdb:p:{partitionId}`.
- `GET_LOCK` timeout is 50 seconds. The lock is connection-scoped.
- `ConfirmHeldAsync` compares `CONNECTION_ID()` with `IS_USED_LOCK`. Lock loss fails closed.
- `TransitionOwnershipAsync` acquires the partition named lock, then increments generation in one primary transaction.
- DDL reserves partition `Copying` and `Switching`. Those names belong to later D9 partition movement and must not be reused as locator-shard states without a distinct table.
- No in-process migrator. Operators apply DDL. Startup verifies schema version and fails closed.

### 8.2 Minimum shard metadata

**Proposed implementation design.** Operator-applied. Not present today.

```sql
-- Proposed only. Do not apply from this review.
CREATE TABLE overviewdb_locator_shards (
  shard_id BIGINT UNSIGNED NOT NULL,
  server_id INT UNSIGNED NOT NULL,
  generation BIGINT UNSIGNED NOT NULL,
  state VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  destination_server_id INT UNSIGNED NULL,
  movement_source_generation BIGINT UNSIGNED NULL,
  updated_utc DATETIME(3) NOT NULL,
  PRIMARY KEY (shard_id),
  KEY ix_overviewdb_locator_shards_server (server_id),
  CONSTRAINT fk_overviewdb_locator_shards_server
    FOREIGN KEY (server_id) REFERENCES overviewdb_servers (server_id),
  CONSTRAINT fk_overviewdb_locator_shards_destination
    FOREIGN KEY (destination_server_id) REFERENCES overviewdb_servers (server_id),
  CONSTRAINT chk_overviewdb_locator_shards_generation CHECK (generation >= 1),
  CONSTRAINT chk_overviewdb_locator_shards_state CHECK (
    state IN ('Open', 'Copying', 'Quiescing', 'Rebuilding')
  )
);
```

Also required:

- Operator seed of the initial shard rows, including shard count and initial owner.
- Schema version increment from 3, applied by operators.
- Catalogue APIs for live shard reads, shard list, partition list for rebuild, shard fence acquire/confirm, movement begin/quiesce/switch, and rebuild state.

Shard count is an engineering choice and remains unspecified until a growth analysis. This review does not invent a count.

### 8.3 Generation, states, and interrupted movement

Generation alone is not sufficient. A stale process can hold `writer.ovlk` and even reacquire a named lock after a crash. Every write still needs:

- live `server_id`
- live `generation`
- writable `state`
- local `writer.ovlk`
- named lock `overviewdb:l:{shardId}`
- `ConfirmHeld` before ACK

Required states:

| State | Owner writable | Lookup |
|---|---|---|
| `Open` | Recorded owner only | Recorded owner |
| `Copying` | Source only | Source |
| `Quiescing` | Nobody | Source |
| `Rebuilding` | Nobody | Fail closed |

Interrupted movement is represented by `Copying` or `Quiescing` plus `destination_server_id` and `movement_source_generation`. Recovery reads that row. It does not infer movement from destination files.

The ownership switch is atomic: one primary transaction, under the shard named lock, with `WHERE shard_id = ? AND generation = expected AND server_id = source`. After commit, destination `server_id` and incremented generation are the authority.

### 8.4 Named locks, lock loss, and ordering

Named locks plus generation, live owner, state, `writer.ovlk`, and `ConfirmHeld` are sufficient for the revised protocol. Named locks alone are not.

Lock loss is detectable before ACK by the same `ConfirmHeld` pattern already used for partition append. A lost connection cannot return membership ACK.

Lock ordering must be:

1. Partition fence for membership append, then release.
2. Shard fence for locator write, then release.
3. Never hold a partition fence while waiting for a shard fence.
4. Never hold a shard fence while waiting for a partition fence.
5. Rebuild may contact partition owners for enumeration without holding those partitions’ write fences, using recovered read-only membership snapshots on each owner. If a partition write is in flight, enumeration waits for that partition’s durable state or fails closed. It does not take the shard fence first and then a partition fence.

Shard-map reads during transitions use a live primary read. They do not use last-known-good ownership. Readers interpret `state` as in the table above.

---

## 9. Failure-domain matrix

Outcomes are explicit. Unavailability is never confirmed absence.

| Failure | Membership append | Locator update | Membership ACK | Lookup |
|---|---|---|---|---|
| MySQL unavailable | fails closed | fails closed | fails closed | unavailable |
| Partition owner unavailable | retries / unavailable | not attempted for a new append; repair retries if membership already durable | retries | unavailable for confirmation of that partition’s hit; other memberships of the same Message-ID also fail closed if they cannot be confirmed |
| Locator owner unavailable | succeeds if the partition append already completed; otherwise independent | fails closed | fails closed | unavailable |
| Partition fence lost | fails closed | not reached for that attempt | fails closed | grouped lookup may still succeed if the partition is readable |
| Locator fence lost | membership may already be durable | fails closed | fails closed | unavailable until the live owner recovers the fence |
| Shard log damaged | membership append may succeed | fails closed | fails closed | unavailable |
| Shard rebuild active | membership append may succeed | fails closed | fails closed | unavailable |
| Ownership switch in progress (`Copying` or `Quiescing`) | membership append may succeed | during `Copying`, retries against the source; during `Quiescing`, fails closed | during `Copying`, succeeds only after source locator durability; during `Quiescing`, fails closed | during `Copying` or `Quiescing`, source; after switch commit and before destination activation, unavailable |
| Destination unavailable | membership append may succeed | source continues while source remains owner; after switch, fails closed | after switch, fails closed until destination activates | after switch, unavailable until destination activates or rebuilds |
| Stale source process | partition writes still follow partition fencing | fails closed after switch because live owner/generation mismatch | fails closed | fails closed; stale source is not lookup authority after switch |

Confirmed absence is allowed only when the live authoritative shard is available and the exact Message-ID is absent, or when grouped partition lookup confirms that a named membership identity is absent.

### 9.1 ACK-contract violations to prevent

The accepted membership ACK contract is violated if any of the following occur:

- `Durable` / `AlreadyPresent` after partition append only.
- Journal `Committed` after grouped `Present` without locator confirmation.
- Membership ACK while the locator shard is rebuilding, quiescing, damaged, or unreachable.
- Membership ACK against a copying destination that is not the live owner.
- Membership ACK after locator fence loss.
- Locator unavailability reported as confirmed absence, which can then permit a second ingest.

The current D5 code would violate the strengthened ACK if D6 added a locator write on the receiver but left publisher grouped-`Present` completion unchanged.

---

## 10. Revised implementation sequence

D6 implementation remains unauthorised. If later authorised, the eight-stage shape can remain, with revised dependencies and additional prerequisite work.

### Stages that can remain

- **Stage 1 — Locator record model and shard selection.** Keep, with the independent membership-reference record model from section 7.
- **Stage 2 — Local shard store and recovery.** Keep. Distinguish healthy reopen from damaged-log fail-closed.
- **Stage 8 — Measurement and D6 completion evidence.** Keep. Retain the measurement list in plan section 4.9. Do not invent throughput or latency targets.

### Stages requiring revised dependencies

- **Stage 3 — Catalogue shard map and fencing.** Must include partition-list and shard-list APIs, shard states, and lock-ordering rules before ACK integration.
- **Stage 4 — Membership ACK integration.** Must include the internal locator RPC, OverviewDB-to-OverviewDB routing, partition-fence release before locator write, locator idempotency, and the publisher recovery change that stops treating grouped `Present` as completion.
- **Stage 5 — Group-less lookup and confirmation.** Depends on Stage 3 shard-map reads and Stage 4 locator durability. Confirmation against named partitions depends on live partition location.
- **Stage 6 — Rebuild and consistency verification.** Depends on quiesce/`Rebuilding` state, partition enumeration, remote partition membership export, and fail-closed lookup. It cannot precede those APIs.
- **Stage 7 — Shard ownership change.** Depends on the revised quiesce protocol, destination catch-up before switch, and Stage 6 rebuild for post-switch destination loss.

### Work that should be split

- Stage 4 should split into:
  - 4a. Internal locator write/confirm RPC and local shard fence.
  - 4b. Receiver ACK integration.
  - 4c. Publisher recovery and journal `Committed` rule.
- Stage 6 should split into:
  - 6a. Partition membership enumeration, including remote export.
  - 6b. Fenced rebuild and interruption restart.
  - 6c. Consistency verification of missing, extra, and mismatched references.
- Stage 7 should split into:
  - 7a. Movement metadata and quiesce.
  - 7b. Destination copy/rebuild, catch-up, and atomic switch.
  - 7c. Interrupted-move recovery and stale-source rejection.

### Missing prerequisite work

- Catalogue list of all partitions and all shards.
- Internal membership enumeration on a recovered partition.
- Remote export of partition memberships for rebuild on another server.
- Internal locator upsert/confirm and group-less shard lookup RPCs.
- OverviewDB source allowlisting for inter-server locator RPC.
- Operator DDL and initial shard seed.
- Publisher recovery change described in section 6.

### Tests that must be added

In addition to plan section 4.8:

- Remote locator write: partition owner and shard owner on different servers.
- Locator ACK withheld until remote durable confirmation.
- Partition fence released before locator write.
- Publisher grouped `Present` does not record `Committed` until locator-confirmed `AlreadyPresent`.
- Movement: source write rejected after quiesce; switch refused before catch-up; lookup fail-closed between switch and destination activation.
- Destination not writable before switch, even after copy and destination `writer.ovlk`.
- Stale source write after switch, including a source that still holds `writer.ovlk`.
- Rebuild while membership publication continues: ACK fails closed; retry repairs locator after rebuild.
- Rebuild fails closed if any partition owner is unavailable.
- Sealed predecessor memberships included in rebuild.
- Crash at each movement and publication window in sections 4 and 6.
- Named-lock loss during locator write.
- Lock-order test: partition fence is not held across locator RPC.

Existing grouped lookup, fan-out, receiver, journal recovery, and live publication tests must keep passing. D6 must not add NNTP `OVER` success-path tests.

### Design decisions needing explicit owner approval

See section 12. Accepted D6-1, D6-2, and D6-3 are not reopened.

---

## 11. Remaining unresolved engineering decisions

These can be decided inside implementation after the owner decisions in section 12. They are not accepted D6 decisions.

| Choice | Recommended default | Status |
|---|---|---|
| Hash algorithm | XxHash3 of exact Message-ID octets for shard selection. Exact octets remain identity. | Engineering proposal |
| Initial shard count and growth | Unspecified. Choose after a growth analysis. Do not invent a count here. | Unresolved engineering choice |
| Storage engine | Local durable append log per shard. Catalogue holds placement only. | Engineering proposal, supported by existing durable-log patterns |
| File layout | Shard directory with `writer.ovlk`, durable log, CRC metadata, derived snapshot. | Engineering proposal |
| Fence lock names | `overviewdb:l:{shardId}`, distinct from `overviewdb:p:{partitionId}`. | Engineering proposal |
| Locator RPC listener | Reuse `QueryEndpoint` with new internal operations, unless a separate listener is later required for allowlisting. | Engineering proposal |
| Rebuild parallelism | Per-shard rebuild first. Parallelism only after measurement. | Engineering proposal |
| Measurement targets | None. Measure insert, lookup, durable write, ACK latency, rebuild, memory, movement, and lookup during movement. | Measurement requirement retained |

The analysis question of whether `GROUP` is required before `OVER <message-id>` remains a D8 product question. RFC 3977 does not require it. This review does not reopen D6-1.

---

## 12. Explicit owner decisions required

D6-1, D6-2, and D6-3 stay accepted. The following engineering decisions change the current plan enough that implementation should wait for explicit owner approval.

### Decision R1 — Remote locator-write topology

**Exact question.** Do you accept that the partition owner coordinates the locator write, that a remote shard is updated through an internal OverviewDB locator RPC, and that membership ACK is returned only after that shard owner confirms durable completion?

**Recommended answer.** Yes.

**Alternatives.**

- Publisher coordinates partition and locator operations.
- A separate locator coordinator service.
- Require every locator shard to live on the same server as the publishing partition. That contradicts independent hash sharding.

**Technical consequences.** Publishers keep the D5 partition `QueryEndpoint` contract. Membership ACK may wait for one extra OverviewDB hop. The partition named lock is not used as a shard fence. OverviewDB servers must be allowed to call one another.

**Stages that depend on it.** Stage 4, and every later stage that writes or confirms a locator entry.

### Decision R2 — Inter-server locator trust boundary

**Exact question.** Do you accept that D6 membership durability may require OverviewDB-to-OverviewDB locator RPC, with source allowlisting of OverviewDB servers, while membership RPC TLS remains out of scope?

**Recommended answer.** Yes. Keep the current D5 source-IP plus receiver-side catalogue checks, and extend allowlisting to OverviewDB server addresses.

**Alternatives.**

- Require locator shards to be local to the partition owner. This conflicts with independent shard placement and D6-3 movement.
- Implement membership/locator RPC TLS in D6. That is currently out of scope and needs a dedicated certificate design.

**Technical consequences.** The unauthenticated RPC risk already recorded for D5 grows to include OverviewDB peers. A remote process that can reach the port can submit locator fields. The shard owner must independently validate live ownership, generation, and fences.

**Stages that depend on it.** Stage 3 allowlisting/configuration, Stage 4 remote locator RPC, Stage 5 remote lookup, Stage 6 remote rebuild export, Stage 7 movement copy.

### Decision R3 — Quiesced shard movement

**Exact question.** Do you accept that locator-shard movement must quiesce and drain the source, complete destination catch-up, and only then switch catalogue ownership, replacing the plan’s alternative that lets the source keep writing until the switch?

**Recommended answer.** Yes.

**Alternatives.**

- Keep the plan’s continuing-write alternative. This review finds that alternative unsafe.
- Introduce replication so source and destination are both authoritative. Rejected by Decision 5 and D6-3.

**Technical consequences.** Locator writes and membership ACKs for that shard fail closed during quiesce. Lookup remains on the source until the switch, then fails closed until the destination activates. Destination catch-up after the switch is forbidden.

**Stages that depend on it.** Stage 3 states and switch transaction, Stage 7 movement, Stage 8 movement measurements.

### Decision R4 — Rebuild quiesce

**Exact question.** Do you accept that rebuild of a locator shard marks that shard unavailable, fails locator writes and Message-ID lookup closed, enumerates authoritative partitions, and returns the shard to service only after durable rebuild completion?

**Recommended answer.** Yes.

**Alternatives.**

- Rebuild while locator writes continue, using a snapshot-plus-delta mechanism. The repository has no cluster snapshot.
- Serve stale or partial lookup during rebuild. Rejected by D6-1 fail-closed lookup.

**Technical consequences.** Membership completion for Message-IDs hashing to the rebuilding shard stalls until rebuild finishes and retries repair locators. Range partition reads remain independent. D6 still does not implement those range commands.

**Stages that depend on it.** Stage 3 `Rebuilding` state, Stage 6 rebuild, Stage 7 reconstruction during movement.

### Decision R5 — Publisher recovery after grouped presence

**Exact question.** Do you accept that, after D6, publisher recovery must not record journal `Committed` from grouped `Present` alone, and must obtain a locator-confirmed membership ACK first?

**Recommended answer.** Yes. This is required to preserve D6-2. It does not change frozen assignment, producer sequence, article number, or membership identity.

**Alternatives.**

- Keep current grouped-`Present` completion and repair locators later. That violates D6-2.
- Add a new journal state for “partition present, locator unconfirmed.” Unnecessary if `Committed` remains downstream of the strengthened ACK.

**Technical consequences.** Recovery of a membership that is durable on the partition but missing from the locator calls the partition owner again. The receiver repairs the locator and returns `AlreadyPresent`. No new article number is allocated.

**Stages that depend on it.** Stage 4 publisher integration and crash-window tests.

---

## 13. Readiness verdict

**Review-time verdict: READY AFTER OWNER DECISIONS.**

Accepted D6-1, D6-2, and D6-3 are consistent and remain in force. The D0–D5 publication, fencing, and recovery contracts are sufficient inputs. The current implementation plan identifies the necessary components.

The plan is not safe to implement unchanged. Remote locator writes, shard movement, rebuild during publication, and publisher recovery each have a correctness gap that this review has specified a repair for. Those repairs were proposed implementation designs at review time. They needed the owner decisions in section 12 before Stage 1 could start.

This review does not authorise D6 implementation, Stage 1, schema changes, or production ingest. Production ingest remains gated by the unimplemented backup/restore prerequisite.

The post-acceptance verdict is in section 14.

---

## 14. Owner-decision resolution

**Acceptance date:** 2026-12-24
**Authority:** explicit project-owner acceptance of R1, R2, R3, R4, and R5 after reviewing this document.

The original findings and technical analysis in sections 1–13 are preserved. The project owner accepted the five recommendations as the D6 implementation contract. The accepted wording is recorded in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md). The reconciled implementation plan is [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md).

| Decision | Accepted |
|---|---|
| R1 | Partition owner coordinates the locator update. A remote shard is updated through an internal OverviewDB locator RPC. The shard owner independently fences and durably writes the entry. Membership ACK waits for durable confirmation. The partition named lock does not fence a remote locator shard. |
| R2 | D6 supports OverviewDB-to-OverviewDB locator RPC. Source-IP allowlisting is extended to authorised OverviewDB servers. Allowlisting is network admission only, not cryptographic authentication. RPC TLS and mutual TLS remain out of D6 scope. The RPC must not be exposed on an untrusted network. |
| R3 | The source stops accepting locator writes before final destination catch-up and the atomic catalogue ownership switch. The catalogue switch commit is the linearisation point. The source must not keep writing until the switch. |
| R4 | Rebuild marks the shard unavailable and fails lookup and writes closed. Rebuild enumerates every authoritative partition that can hold a membership for the shard, including sealed predecessors, draining and drained partitions, and replacement tails. Incomplete or unverified reconstruction does not return the shard to service. Partial lookup results are not complete group-less resolution. |
| R5 | Grouped `Present` is not sufficient for journal `Committed`. Publisher recovery obtains locator-confirmed membership completion. Frozen assignment, article number, and producer sequence remain immutable. NNTP `240` and TAKETHIS `239` remain queue admission. |

### Owner decisions resolved

R1–R5 close the five owner questions identified in section 12. They do not reopen D6-1, D6-2, or D6-3. They do not authorise D6 implementation.

### Engineering recommendations still requiring implementation-stage validation

At the time of R1–R5 acceptance, these remained engineering choices. They were not remaining owner blockers:

- hash algorithm for shard selection
- initial shard count and growth
- local append-log storage engine and file layout
- exact shard fence lock names
- whether locator RPC reuses `QueryEndpoint` or a sibling internal listener
- rebuild parallelism after measurement
- measured locator performance; no throughput or latency targets are set

Section 15 records the later Stage 1 resolution of the design choices. Rebuild parallelism and measured performance remain later-stage work.

### Remaining blockers requiring explicit owner approval

None for the R1–R5 architecture questions. D6 implementation itself remains unauthorised. Production ingest remains gated by backup/restore.

### Updated readiness verdict

**READY FOR STAGE 1**, after a separate explicit project-owner instruction to begin implementation.

Owner decisions R1–R5 are resolved. Remaining items are engineering recommendations to validate during the implementation stages. This verdict is architectural readiness only. It does not authorise D6 implementation or Stage 1.

The post-Stage-1 verdict is in section 15.

---

## 15. Stage 1 design resolution

**Authorisation date:** 2026-12-24
**Authority:** explicit project-owner instruction to begin D6 Stage 1 only.

The original findings in sections 1–13 and the R1–R5 acceptance record in section 14 are preserved. Stage 1 produced [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md) and reconciled [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md). Stage 1 did not implement locator storage, RPC, schema, rebuild, movement, or publisher changes.

| Previously open choice | Stage 1 selection |
|---|---|
| Hash algorithm | XxHash3 seed `0` of exact Message-ID octets |
| Shard growth | 65,536 virtual buckets mapped to physical shards; 256 initial shards |
| Storage | Local durable append log per shard |
| Fence names | `overviewdb:l:{shardId}` plus shard `writer.ovlk` |
| Locator RPC | Sibling listener, protocol `OVDL` version 1 |

### Stage 2 boundary

Stage 2, if later authorised, implements only the local shard store and recovery. It does not add catalogue DDL, locator RPC, membership ACK integration, group-less cluster lookup, rebuild, or movement.

### Remaining engineering work

- Stage 2 local-store implementation and recovery tests
- Stage 3 operator DDL and fencing
- Stage 4–7 durability, lookup, rebuild, and movement
- Stage 8 measurement; no throughput or latency targets are set
- Default locator listen port
- Rebuild parallelism after measurement

### Remaining blockers requiring explicit owner approval

None for the Stage 1 design. Stage 2 is not authorised by Stage 1 completion. Production ingest remains gated by backup/restore.

### Post-Stage-1 verdict

**STAGE 1 DESIGN COMPLETE. STAGE 2 NOT AUTHORISED.**

D6 remains unimplemented. Stage 2 must not start without a separate explicit project-owner instruction.

**STOP.** Await that instruction before any Stage 2 work.

# OverviewDB D6 implementation plan

**Date:** 2026-12-24
**Status:** Design and implementation plan. D6 decisions D6-1, D6-2, D6-3, R1, R2, R3, R4, and R5 are accepted. Stage 1 locator foundation and engineering design is recorded in [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md). Stage 2 local shard store and recovery is implemented and recorded in [`OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md). The independent Stage 2 audit is [`OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION-AUDIT.md`](OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION-AUDIT.md). Stage 2 corrective work is recorded in [`OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md`](OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md). The independent F12/F13 re-audit [`OVERVIEWDB-D6-STAGE-2-F12-F13-INDEPENDENT-REAUDIT.md`](OVERVIEWDB-D6-STAGE-2-F12-F13-INDEPENDENT-REAUDIT.md) returned **PASS — READY FOR STAGE 3**. Stage 3 design is recorded in [`OVERVIEWDB-D6-STAGE-3-DESIGN.md`](OVERVIEWDB-D6-STAGE-3-DESIGN.md). Stage 3 catalogue shard map and fencing is implemented and recorded in [`OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md). Stage 4 OVDL locator RPC and durable membership integration is implemented and recorded in [`OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md). Stage 5 group-less Message-ID resolution is implemented and recorded in [`OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md). Stage 6 locator rebuild and consistency repair is implemented and recorded in [`OVERVIEWDB-D6-STAGE-6-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-6-IMPLEMENTATION.md). Stage 7 fenced locator-shard movement is implemented and recorded in [`OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md). Stage 8 measurement and acceptance is recorded in [`OVERVIEWDB-D6-STAGE-8-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-8-IMPLEMENTATION.md) and [`OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md`](OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md). The Stage 8 verdict is **CONDITIONAL PASS**. D8 remains unauthorised. Production ingest remains gated by backup/restore.

This plan describes how accepted D6 work can be implemented against the current repository. Stage 1 selected the previously open engineering choices. Stage 2 implemented the local shard store. Stage 3 implemented the catalogue shard map and fencing. Stage 4 implemented locator RPC and the membership ACK wait. Accepted owner decisions are not reopened.

Authoritative contracts:

- [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md) — D6-1, D6-2, D6-3, R1, R2, R3, R4, R5
- [`OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md`](OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md`](OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md)
- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md)
- [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md)

## 0. Current implementation baseline

**Verified implementation today:**

- Membership identity is `(canonical newsgroup, Message-ID octets)`.
- `OverviewPartition.TryGetByMessageId` is grouped and local to one partition.
- `IOverviewDbMembershipSink.TryGetMembershipAsync` requires a newsgroup. Production remote lookup requires partition identity.
- `OverviewMembershipRpc` `OVDM` v1 has lookup (`1`) and frozen publish (`2`) only.
- `OverviewMembershipReceiver.PublishAsync` returns `Durable` / `AlreadyPresent` only after durable partition membership, locator-reference confirmation, and a final partition-fence confirmation.
- `OverviewMembershipPublication` records journal `Committed` only after that locator-confirmed ACK. Grouped `Present` triggers confirm-and-repair and is not completion by itself.
- Before Stage 3, placement schema version 3 had no locator tables. Stage 3 raised startup verification to schema version 4 and added locator tables, shard-list APIs, and a partition-list API.
- Partition fencing uses `GET_LOCK('overviewdb:p:{partitionId}')` and `writer.ovlk`. Locator-shard fencing uses `GET_LOCK('overviewdb:l:{shardId}')`.
- `Fingerprint.Compute` hashes exact Message-ID octets with XxHash3 seed 0. That fingerprint is a candidate filter, not identity.
- Durable local persistence already uses `DurableAppendLog`, `DurableFileStore.WriteAtomic`, CRC-32C sidecars, and exclusive `writer.ovlk`.
- Reader and Transit `OVER` remain unimplemented placeholders. D6 must leave NNTP overview commands unchanged.
- OverviewDB membership RPC currently admits loopback sources, plus `OverviewDb:MembershipAllowedSources` for non-loopback endpoints. The locator listener admits loopback sources, plus `OverviewDb:LocatorAllowedSources`. Neither receiver authenticates the caller. Source-IP allowlisting is network admission only. OverviewDB partition owners call remote locator owners through `OVDL`.

Stage 2 implemented a local locator shard store, record codec, hash helper, and locator tests. Stage 3 implemented schema version 4, the shard map, locator fencing, and the sibling listener. Stage 4 implemented `OVDL` UpsertConfirm, remote locator writes, and membership ACK integration. Group-less cluster lookup remains unimplemented.

## 0.1 Accepted implementation decisions

The project owner accepted R1–R5 on 2026-12-24 after the D6 implementation-readiness review. Those decisions are the D6 implementation contract. They do not authorise D6 implementation.

| Decision | Accepted contract |
|---|---|
| R1 | The partition owner coordinates the locator update. A remote shard is updated through an internal OverviewDB locator RPC. The shard owner independently fences and durably writes the entry. Membership ACK waits for that durable confirmation. |
| R2 | D6 supports OverviewDB-to-OverviewDB locator RPC. Source-IP allowlisting is extended to authorised OverviewDB servers. Source-IP allowlisting is network admission only. RPC TLS and mutual TLS remain out of D6 scope. |
| R3 | Locator-shard movement quiesces and drains the source before final destination catch-up and the atomic catalogue ownership switch. The source must not keep writing until the switch. |
| R4 | Rebuild marks the shard unavailable. Lookup and locator writes fail closed. Rebuild enumerates every authoritative partition that can hold a membership for that shard, including sealed, draining, drained, and replacement-tail partitions. Incomplete reconstruction does not return the shard to service. |
| R5 | After D6, grouped `Present` is not sufficient for journal `Committed`. Publisher recovery must obtain locator-confirmed membership completion. |

## 4.1 Locator architecture

### Locator entry identity

**Accepted contract (D6-1, D6-3).** One locator key is the exact Message-ID octets. One Message-ID maps to a list of independent membership references. Each reference identifies:

- canonical newsgroup octets
- stable `PartitionId`
- article number as `ulong`

The locator does not store overview text or article bodies. Architecture §3.3 already states that rule.

A membership remains `(canonical newsgroup, Message-ID octets)`. Cross-posts produce independent references with independent article numbers. The locator list is the union of those memberships.

**Stage 1 selected design.** Durable shard records are independent membership-reference appends: exact Message-ID octets, canonical newsgroup octets, `PartitionId`, and `ulong` article number. A derived in-memory map from Message-ID to the list of references may accelerate lookup. That map is not identity.

### Hashing and shard selection

**Accepted contract.** The locator is hash-sharded by Message-ID. Hashing is confined to lookup. Overview records stay range-partitioned.

**Stage 1 selected design.** Shard selection uses `XxHash3.HashToUInt64` of the exact Message-ID octets with seed `0`, the same function as `Fingerprint.Compute`. The stored locator key remains the exact Message-ID octets. A hash collision never merges identities. Lookup verifies exact Message-ID octets.

Physical shard selection does not use `hash % shardCount`. The fingerprint selects a fixed virtual bucket: `bucketId = fingerprint & 0xFFFF` over 65,536 buckets. The MySQL catalogue maps each bucket to a physical shard. The initial seed is 256 physical shards. Later movement or split remaps buckets. It does not change Message-ID hash identity. See [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md).

### Membership references and historical partitions

A membership stored on a sealed predecessor keeps that predecessor `PartitionId`. Decision 3 replacement publication does not rewrite frozen memberships onto the new tail. The locator therefore stores the partition that actually holds the membership, not the current Open tail.

Lookup of one Message-ID returns every durable membership, including:

- memberships of different newsgroups
- memberships on different servers
- memberships on sealed predecessors, draining partitions, drained partitions, and the current tail of the same newsgroup

### Current partition ownership resolution

**Accepted contract (D6-3).** Locator entries store `PartitionId`, not a cached `ServerId`, as the durable location key. After a locator hit, lookup reads the live partition row from the MySQL primary and uses the current `server_id`, generation, and `QueryEndpoint`.

A later D9 move that preserves `PartitionId` then needs no locator rewrite. Catalogue unreadability fails closed. Last-known-good ownership caches remain forbidden.

### Derived and non-authoritative locator

Partition logs, `catalogue.ovct`, and `memberships.ovma` remain membership authority. MySQL primary remains placement and grant authority. The locator is a durable lookup index that can be rebuilt from partition logs. A locator hit is confirmed against the named partition before it is treated as authoritative membership presence. A locator miss is trusted only when the authoritative shard is available and rebuilt or verified. Locator unavailability is never confirmed absence. Partial lookup results are not complete group-less Message-ID resolution.

## 4.2 Storage and placement design

### Candidate storage engines

| Candidate | Fit with current OverviewDB | Durability and recovery | Lookup | Rebuild | Operational notes |
|---|---|---|---|---|---|
| MySQL tables of locator entries | Catalogue is already mandatory | Primary durability is available, but this places per-article locator writes on MySQL | Random lookup is straightforward | Rebuild would rewrite MySQL from partition logs | Makes MySQL a second durable membership-reference store. Architecture intended the catalogue to hold placement, including the shard map, not per-article locator rows. |
| Local durable append log per shard, plus derived in-memory index | Matches `DurableAppendLog` and partition recovery | Existing flush-to-disk and torn-tail recovery patterns | Needs an in-memory or snapshot index | Replay the shard log, or rebuild from partition logs | Write amplification is append-oriented. Crash recovery is already understood. |
| Local identity-page snapshot per shard | Matches D1 `identity.ovix` derived snapshots | Snapshot replacement already uses `DurableFileStore.WriteAtomic` | Page lookup is local and bounded | Snapshot can be rewritten after rebuild | Snapshot-only durability is weaker unless every ACK fsyncs a rewritten snapshot. |
| SQLite per shard | StorageService uses SQLite; OverviewDB does not | Would add a new OverviewDB persistence engine | Good random lookup | Rebuild is a bulk load | New operational surface and dependency for OverviewDB. |

### Recommended design

**Stage 1 selected design.**

1. Catalogue stores locator-shard placement, the virtual-bucket map, shard identity, owner `server_id`, generation, state, and movement metadata. Operator-applied DDL. No in-process migrator. Schema version advances from 3 only when a later authorised stage applies the catalogue change. Stage 1 does not apply DDL.
2. Each locator shard is a local single-copy store under the owning OverviewDB data directory at `{DataDirectory}/locator/{shardId:x16}/`.
3. Authoritative shard durability is a local append log of membership-reference records, using the existing durable-append and CRC patterns. Membership ACK waits for that durable append.
4. Derived in-memory or snapshot indexes may accelerate lookup. They are rebuilt on open. Snapshot damage does not by itself fail recovery when the shard log is unambiguous.
5. Exact Message-ID octets are stored and verified. Hash values are not identity.
6. Article numbers are stored as little-endian `uint64`, matching D1 unsigned 64-bit encoding.

Reasons:

- Decision 5 requires single-copy locally durable storage. A local shard store matches partition durability.
- Existing OverviewDB already has durable append, atomic sidecar replacement, CRC, and exclusive writer locks.
- MySQL remains placement authority for the shard map without becoming the per-article locator store.
- SQLite would introduce a second OverviewDB storage engine without a demonstrated need.

Write amplification, random lookup cost, shard size, and rebuild duration are unmeasured. Implementation must measure them. This plan does not set throughput targets.

## 4.3 Locator fencing

Partition fencing stays unchanged. Locator fencing is additional and independent.

**Accepted contract (R1).** The partition named lock `overviewdb:p:{partitionId}` does not fence a locator shard. Both ownership domains independently enforce their respective fencing.

### Authority and generation

- MySQL primary records shard owner, generation, and state.
- Every locator write reads live shard ownership from the primary.
- Catalogue unreadability fails locator writes and Message-ID lookup closed.
- Last-known-good shard ownership is forbidden.
- A destination cannot write until it is the recorded owner at the recorded generation.

### Named lock and OS writer lock

**Stage 1 selected design.**

- Named lock: `overviewdb:l:{shardId}` on the MySQL primary, analogous to current `overviewdb:p:{partitionId}`.
- Local OS lock: reuse `ExclusiveWriterLock` / `writer.ovlk` in the shard directory.
- The named lock serialises shard writes and generation switches. It is not a process lease.
- The OS lock excludes a second process on the same shard directory.

These names must not collide with partition fence names and must not create a second membership authority.

### Write protocol

A durable locator write is performed by the live shard owner:

1. Confirms the local shard writer lock is held.
2. Reads live shard owner and generation from the MySQL primary.
3. Acquires the shard named lock.
4. Re-reads live owner, generation, and writable state.
5. Appends the locator record.
6. Confirms the fencing connection still holds the named lock.
7. Releases the fence.

Lock loss during a write fails closed. The membership ACK is not issued.

### Lock ordering

1. Acquire, confirm, and release the partition fence around membership append.
2. Acquire, confirm, and release the shard fence around the locator write.
3. Never hold a partition fence while waiting for a shard fence.
4. Never hold a shard fence while waiting for a partition fence.

### Stale owner, in-flight publication, and movement

- After a shard ownership switch, the previous owner rejects writes for the old generation.
- Membership publication in flight during a switch or quiesce fails closed or retries against the live shard owner. It does not ACK before the locator entry is durable on the live owner.
- Interrupted movement recovers to exactly one authoritative owner. Staged destination copies are allowed. Two concurrently writable authoritative owners are forbidden.
- Partition named-lock fencing and `writer.ovlk` remain in force for membership append.

## 4.4 Membership publication integration

**Accepted ordering (D6-2):**

1. Membership append and fencing confirmation.
2. Locator durable update.
3. Membership ACK.
4. Journal membership `Committed`.
5. Logical `LogicalCompleted` after every frozen membership is complete.

NNTP `240` remains queue admission. TAKETHIS `239` remains ingestion admission. Journal logical-submit durability is unchanged.

**Accepted contract (R1).** The partition owner that already receives the membership RPC coordinates the locator write. After local durable append, partition-fence confirmation, and partition-fence release, that owner hashes the Message-ID, resolves the live shard owner from the MySQL primary, and writes or confirms the locator entry. If the shard is local, the write is in-process and still uses independent shard fencing. If the shard is remote, the partition owner sends an internal OverviewDB locator RPC to the current shard owner. The membership ACK is returned only after the shard owner confirms durable completion and shard-fence confirmation. Publishers continue to send membership RPCs to the partition `QueryEndpoint`.

The locator RPC carries exact Message-ID octets, canonical newsgroup octets, `PartitionId`, `ulong` article number, and the shard identity, owner, and generation observed from the primary. The shard owner independently validates live owner, generation, writable state, and shard fences. It does not treat the caller’s generation claim as authority. A sent locator frame is not durable completion.

Ambiguous locator RPC outcomes are resolved idempotently using the stable membership identity and the original partition and article assignment. A remote locator failure is never treated as confirmed absence.

### Remote locator RPC and trust boundary

**Accepted contract (R2).**

- D6 supports internal OverviewDB-to-OverviewDB locator RPC.
- Existing source-IP allowlisting is extended to admit authorised OverviewDB servers.
- Source-IP allowlisting is network admission only. It is not cryptographic authentication.
- The RPC must not be exposed on an untrusted network.
- RPC TLS and mutual TLS are out of D6 scope. They may be later security work. They are not a D6 implementation prerequisite.
- This path is not authenticated inter-server communication. The shard owner still independently validates live ownership, generation, and fences.

**Stage 1 selected design.** Locator RPC uses a sibling listener and protocol `OVDL` version 1. Publisher membership traffic remains on `QueryEndpoint` and `OVDM`. OverviewDB locator sources use `OverviewDb:LocatorAllowedSources`. Source-IP allowlisting remains network admission only.

### New membership

1. Publisher looks up `(newsgroup, Message-ID)` on the frozen or live partition.
2. Confirmed absence allows freeze and frozen publish.
3. Receiver validates live partition owner, generation, and `writer.ovlk`.
4. Receiver appends the membership under the existing partition fence, confirms that fence, and releases it.
5. Receiver writes or confirms the locator entry on the live shard owner, locally or through the internal locator RPC.
6. Receiver returns `Durable` only after both durable operations succeed.
7. Publisher records journal `Committed`.
8. After every frozen membership is complete, publisher writes `LogicalCompleted`.

### Existing membership (`AlreadyPresent`)

If the partition already holds the identity and the original producer assignment matches, the receiver still confirms or repairs the locator entry before returning `AlreadyPresent`. Repair uses the existing article number and `PartitionId`. It does not allocate a new number or change the frozen assignment.

### Membership appended but locator not written

The membership remains on the partition log. Grouped lookup finds it. The membership is not ACKed. Retry or recovery writes the locator entry, then ACKs. No new article number is allocated.

### Locator written but membership ACK lost

Retry looks up the grouped identity, observes `Present`, confirms the locator entry, and returns success only after locator confirmation. The original article number and producer sequence stay unchanged.

### Locator shard unavailable

Membership completion fails closed. The frozen assignment stays. The membership remains retryable. Lookup does not report confirmed absence.

### Catalogue unavailable

Partition ownership and shard ownership cannot be verified. Writes and Message-ID lookup fail closed. Confirmed absence is not reported.

### Process restart

Partition recovery remains the current D1/D2 path. Locator shards reopen under their writer locks. If a shard is empty or damaged, lookup fails closed until rebuild from partition logs. Publisher recovery still looks up grouped identity before retry and must not treat a durable partition membership as complete until the locator entry is confirmed.

### Retry after ambiguous RPC outcome

Current D5 rule remains: only confirmed absence permits a new ingest. After D6, a `Present` grouped lookup still requires locator confirmation or repair before membership ACK. Unavailability remains fail-closed.

### Publisher recovery after grouped Present

**Accepted contract (R5).**

- Grouped `Present` establishes that the partition already contains the membership.
- Grouped `Present` is not sufficient to record journal membership `Committed`.
- The partition owner must ensure the corresponding locator entry is durably present.
- If the locator entry is missing, it is repaired using the original membership identity and immutable partition/article assignment.
- The locator update is fenced and durably confirmed.
- Only after locator confirmation may the publisher record journal membership `Committed`.
- `LogicalCompleted` remains conditional on every frozen membership being complete.
- No retry may allocate a different article number, change the frozen target, or advance the producer sequence.

After D6, recovery that observes grouped `Present` must still call the membership publish path, or an equivalent confirm-and-repair RPC, so the partition owner can confirm or repair the locator.

### Publisher repair without renumbering

The publisher never allocates article numbers. If grouped lookup returns `Present`, the publisher keeps the frozen partition, generation, producer sequence, and observed article number. The receiver repairs a missing locator entry from that durable membership. The publisher records `Committed` only after the strengthened membership ACK.

## 4.5 Rebuild and consistency verification

**Accepted contract (R4).**

- A missing or damaged locator shard is marked unavailable.
- Locator lookup fails closed for that shard.
- Locator writes fail closed for that shard.
- Rebuild reads authoritative partition logs.
- The shard remains unavailable while reconstruction is incomplete.
- The shard returns to service only after the rebuilt data and recovery metadata are durably complete and verified.

### Rebuild source

Authoritative partition logs, plus `catalogue.ovct` article-number assignments and `memberships.ovma` producer assignments. The locator is never a rebuild source for membership data.

Rebuild must include every authoritative partition that can contain a membership for the affected locator shard, including:

- current open partitions
- sealed predecessor partitions
- draining partitions
- drained partitions
- replacement tails
- any other partition still authoritative for previously assigned memberships

Scanning only current open tails is insufficient. Rebuild must not omit durable historical memberships because a partition is sealed or is no longer the current tail.

If any relevant authoritative partition cannot be enumerated or verified, rebuild must not declare the shard complete.

### Per-shard rebuild

1. Fence the shard so only the recorded owner rebuilds it.
2. Mark the shard `Rebuilding` / unavailable. Lookup fails closed. Locator writes fail closed. Membership ACK for that shard fails closed.
3. List every catalogue partition that remains authoritative for previously assigned memberships.
4. Enumerate recovered memberships from every such partition. Contact the live partition owner. If that owner cannot be reached or verified, fail the rebuild closed.
5. Hash each Message-ID and append references that belong to this shard.
6. Verify exact Message-ID octets, `PartitionId`, newsgroup, and `ulong` article number against the owning partition.
7. Persist durable rebuild-completion metadata.
8. Mark the shard available only after durable rebuild completion and verification.

Rebuild does not allocate article numbers and does not rewrite frozen assignments.

Memberships that become durable on a partition while the shard is rebuilding remain unacked until the shard returns to service and retry repairs the locator. Partial rebuilt data is not lookup authority. Partial lookup results must not be presented as complete group-less Message-ID resolution.

### Startup and recovery

On shard open:

- acquire `writer.ovlk`
- recover the shard log
- rebuild derived indexes
- if the shard log is missing or damaged, fail lookup closed and require rebuild

A process restart of a healthy shard reopens durable locator state. It does not invent entries.

### Interruption, empty shards, and damaged shards

- Interrupted rebuild leaves the shard unavailable. Restart rebuilds again from partition logs.
- An empty shard is valid only when no authoritative membership hashes to it. Otherwise rebuild is required.
- A damaged shard is not treated as confirmed absence.

### Consistency verification

Compare locator entries with authoritative memberships:

- missing locator entry for a durable membership
- extra locator entry with no durable membership
- mismatched `PartitionId` or article number
- membership whose partition cannot be verified

Report those classes separately. Extra or mismatched entries fail closed until repaired or rebuilt. Verification does not create a second membership store.

### Lookup during rebuild

Message-ID lookup that needs the rebuilding shard fails closed. Range partition reads remain independent of the locator. D6 does not implement those range commands.

## 4.6 Shard ownership change

This protocol moves a locator shard. It does not move partition logs.

**Accepted constraints (D6-3, R3):**

- staged destination copying is allowed
- there is never more than one concurrently writable authoritative owner
- the source stops accepting locator writes before final destination catch-up and catalogue ownership switch
- lookup is preserved through and after the change, or fails closed rather than inventing absence
- stale source writes are rejected
- interrupted movement recovers to exactly one authoritative owner
- no membership update is acknowledged against a destination that is not yet authoritative

The previous proposal that allowed the source to keep writing until the ownership switch is withdrawn.

### Protocol

1. **Source ownership verification.** Catalogue primary shows the current owner and generation. Source holds the shard writer lock.
2. **Destination preparation.** Destination is prepared without becoming authoritative or writable. Destination may copy or reconstruct entries. Destination is not a lookup authority.
3. **Fenced movement transition.** Under the shard named lock, the catalogue marks the shard as moving. The source remains the sole owner while state is `Copying`. Lookup continues against the source.
4. **Source quiesce.** Under a fenced catalogue transition, the shard is marked `Quiescing`. The source stops admitting new locator writes. New membership publications that need this shard fail closed and retry.
5. **Drain.** Outstanding source writes finish or fail. None ACK after fence loss. Drain waits until no in-flight locator write remains, or until the source process is gone and the named lock is free. A timeout fails the movement closed. The source remains owner.
6. **Final catch-up.** While the source is quiesced and the destination remains non-authoritative, the destination copies or reconstructs the remaining suffix.
7. **Destination verification.** Destination completeness and durability are verified against exact Message-ID octets, newsgroup, `PartitionId`, and `ulong` article number. Catch-up after the switch is forbidden.
8. **Catalogue ownership switch.** One MySQL primary transaction increments generation and sets `server_id` to the destination. The commit is the linearisation point. After that commit, the destination is the sole authoritative owner.
9. **Destination activation.** Destination opens as owner at the new generation, confirms `writer.ovlk`, and becomes the sole authoritative writable owner.
10. **Stale source rejection.** The source remains permanently fenced from further writes. Source `writer.ovlk` on the old directory does not restore authority.
11. **Lookup.** Lookup reads the live shard map from the primary. Before the switch, lookup uses the source. During `Quiescing`, writes fail closed and lookup still uses the source. After the switch and before destination activation, lookup fails closed. After activation, lookup uses the destination. A stale cache fails closed rather than inventing absence.

The new owner becomes authoritative at the catalogue switch commit, not when the copy starts and not when the destination first receives files. The new owner becomes writable only after activation.

### Concurrent membership publication

A membership ACK waits for a durable locator write on the live owner. During `Copying`, locator writes continue only on the source. During `Quiescing`, locator writes fail closed. After the switch, writes retry against the destination only after that destination is the recorded owner. Publication does not ACK against a copying or non-authoritative destination.

### Interrupted movement recovery

- Crash before the switch commit: source remains the sole owner. Destination copies are non-authoritative and may be discarded or recopied.
- Crash after the switch commit: destination is the sole owner. Source rejects writes. Destination recovers its shard files or rebuilds from partition logs under R4.
- Recovery never leaves two writable owners.

## 4.7 API and component changes

These are likely changes. They are not implemented.

| Current type or file | Proposed responsibility | Why needed | Callers | Existing tests |
|---|---|---|---|---|
| `docs/schema/overviewdb-placement-catalogue.sql` | Operator DDL for shard map, virtual-bucket map, states, locator endpoint, and movement metadata; schema version increment | Catalogue currently has no locator tables | OverviewDB startup schema verification | `MySqlPlacementCatalogueTests` |
| `OverviewDbPlacementLimits.SchemaVersion` | Require the new operator schema version | Startup currently requires version 3 | `MySqlOverviewDbPlacementCatalogue.VerifySchemaAsync` | Catalogue schema tests |
| `IOverviewDbPlacementCatalogue` / `MySqlOverviewDbPlacementCatalogue` | Shard and bucket-map reads, partition list, shard list, ownership switch, shard named fence | Placement authority for shards and rebuild coverage | Receiver, lookup, rebuild, movement | Live catalogue tests |
| `OverviewDbPlacementReader` | Reader/Transit shard-map reads if publishers ever resolve shards directly | Current reader resolves partitions only | Remote membership sink | Live publication tests |
| New locator shard store | Durable shard append, lookup, rebuild, writer lock | No locator store exists | Receiver, lookup, rebuild, movement | None |
| `OverviewMembershipReceiver` | After partition append or Present, write or repair locator before ACK | D6-2, R1, R5 | Membership listener | `MembershipReceiverTests` |
| `OverviewMembershipRpc` | Remains the publisher grouped lookup and frozen publish contract. After D6, `AlreadyPresent` / `Durable` wait for locator confirmation performed by the partition owner. | Current RPC is grouped lookup and frozen publish | Publishers | `OverviewMembershipRpcTests` |
| New `OVDL` locator RPC | Sibling-listener upsert/confirm, group-less lookup, membership export for rebuild, shard copy | Current OverviewDB servers do not call one another | Partition owners, shard owners, rebuild, movement | None |
| `OverviewDbOptions` / listener allowlist | Add locator endpoint and admit authorised OverviewDB server addresses on that listener | R2 | Locator listener | Options validator tests |
| `IOverviewDbMembershipSink` | Group-less Message-ID resolution API returning every membership | D6-1 | Future D8 serving; D6 tests | Publication tests use grouped lookup |
| `OverviewMembershipPublication` | Treat locator-confirmed membership ACK as completion; grouped `Present` is not `Committed` | R5 | Publisher pool | `OverviewMembershipPublicationTests` |
| `OverviewPartition` | Enumerate recovered memberships for rebuild | R4 | Rebuild | Serving-index tests do not enumerate all memberships |
| `OverviewStore` / host startup | Open and recover locator shards owned by this server | Host currently opens partitions only | OverviewDB host | Host lifecycle tests |
| `ExclusiveWriterLock` | Reuse for shard directories | Existing process exclusivity | Shard open | `PartitionWriterExclusivityTests` as the partition analogue |
| Reader/Transit `Over.cs` | No D6 change | D6-1 leaves NNTP commands to D8 | Session dispatcher | Parser/logging tests only |

Do not add a Reader serving RPC, NNTP `OVER` implementation, or D9 partition-move coordinator in D6.

Common locator wire types, if added, affect Reader and Transit only if those publishers consume group-less lookup. D6 keeps publisher retry on grouped lookup plus locator-confirmed completion, and adds group-less resolution as an OverviewDB API used by D6 tests and later D8.

## 4.8 Test strategy

No locator tests exist today. The following coverage is required when D6 is implemented. Tests must not be claimed until they run.

| Coverage | Kind |
|---|---|
| Hash distribution and deterministic shard selection | Unit |
| Single membership lookup | Unit / local storage |
| Cross-post lookup across multiple newsgroups | Integration |
| Same newsgroup across sealed predecessor and replacement tail | Live MySQL / storage |
| Multiple partitions and servers | Live cross-server |
| `ulong` values above `long.MaxValue` and including `ulong.MaxValue` | Unit / local storage |
| Durable locator update before membership ACK | Receiver / publication |
| Remote locator write with independent shard fencing | Live cross-server |
| Membership ACK withheld until remote durable confirmation | Receiver / publication |
| Partition fence released before locator write | Receiver |
| `AlreadyPresent` locator repair | Receiver / publication |
| Grouped `Present` does not record `Committed` until locator-confirmed ACK | Publication |
| Crash after partition append but before locator update | Storage recovery |
| Crash after locator update but before membership ACK | Storage / RPC recovery |
| Lost RPC response and retry | Publication |
| Ambiguous locator RPC repaired idempotently | Publication |
| Shard unavailable fail-closed | Receiver / lookup |
| Catalogue unavailable | Live MySQL |
| Rebuild from partition logs, including sealed, draining, drained, and replacement-tail partitions | Storage |
| Rebuild fails closed if any relevant partition cannot be enumerated | Storage |
| Rebuild interruption and restart | Storage |
| Partial rebuild is not complete group-less lookup | Lookup |
| Missing and extra locator entries | Consistency verification |
| Concurrent shard movement and membership publication | Live / integration |
| Source writes rejected after quiesce | Live / storage |
| Switch refused before destination catch-up | Live / storage |
| Lookup fail-closed between switch and destination activation | Live / storage |
| Stale owner writes, including a source that still holds `writer.ovlk` | Live MySQL |
| Interrupted shard movement | Live / storage |
| Single authoritative owner after recovery | Live / storage |
| OverviewDB source allowlisting for locator RPC | Listener / configuration |

Existing tests that must keep passing include grouped `TryGetByMessageId` tests in `PartitionServingIndexTests`, fan-out tests, membership receiver tests, journal recovery tests, and Reader/Transit live publication tests. D6 must not add NNTP `OVER` success-path tests; those belong to D8.

## 4.9 Performance and operational measurements

Stage 8 recorded locator performance evidence on a named machine and configuration. The original measurement list remains:

- locator insert throughput
- locator lookup latency
- durable locator write latency
- membership ACK latency before and after the locator wait
- rebuild throughput and duration per shard
- shard memory consumption
- shard movement duration
- lookup behaviour and failure mode under shard movement

Existing OverviewDB linger and local ingest measurements in [`OVERVIEWDB-LINGER.md`](OVERVIEWDB-LINGER.md) are single-partition local ingest evidence. They are not locator measurements and are not D6 targets.

Those measurements exist in [`OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md`](OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md). They are measured results, not invented targets.

## 4.10 Implementation sequence and exit criteria

Stage 1 design is complete. Stage 2 local-store implementation and the required Stage 2 corrections are implemented. The independent F12/F13 re-audit returned **PASS — READY FOR STAGE 3**. Stage 3 catalogue shard map and fencing is implemented. Stage 4 OVDL locator RPC and durable membership integration is implemented. Stage 5 group-less Message-ID resolution is implemented. Stage 6 locator rebuild and consistency repair is implemented. Stage 7 fenced locator-shard movement is implemented. Stage 8 measurement and acceptance is complete with verdict **CONDITIONAL PASS**. Later stages do not start automatically.

### Stage 1 — Locator record model and shard selection

- **Scope:** Entry identity, exact Message-ID verification, `PartitionId`, `ulong` article number, hash and shard selection. Independent membership-reference records. Resolve foundational engineering choices.
- **Result:** completed as documentation on 2026-12-24. See [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md). No locator code, tests, SQL, or configuration were added.
- **Exit:** the Stage 1 design specification records the selected hash, virtual-bucket map, storage, fencing, RPC, rebuild, movement, and publisher-recovery design. Stage 2 was unauthorised at Stage 1 completion and was later authorised separately.

### Stage 2 — Local shard store and recovery

- **Scope:** Durable shard persistence, writer lock, open/recovery, derived indexes. Distinguish healthy reopen from damaged-log fail-closed. Local store only.
- **Files:** new shard store; `ExclusiveWriterLock` reuse; data-directory layout. No catalogue DDL, locator RPC, membership ACK integration, rebuild, or movement.
- **Tests:** durable append, reopen, damaged-log fail-closed, writer exclusivity, hash and `bucketId` selection, unsigned article numbers.
- **Failure conditions:** ACK without durable flush; second process opens the same shard; locator records written into partition membership logs.
- **Result:** completed on 2026-12-24 under the Stage 2 authorisation. See [`OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md). The independent audit found Stage 2 not ready for Stage 3. Corrective work required by that audit is implemented and recorded in [`OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md`](OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md). The independent F12/F13 re-audit returned **PASS — READY FOR STAGE 3**. The local store is not on the production membership publication path.
- **Exit:** a shard survives process restart and rejects a second writer.
- **Boundary:** Stage 3 implementation does not start until a separate explicit project-owner instruction. Stage 3 design is recorded separately and is not implementation.

### Stage 3 — Catalogue shard map and fencing

- **Scope:** Operator DDL, schema verification, live primary shard and bucket-map reads, partition list, shard list, named fence, stale-owner rejection, shard states `Open`, `Copying`, `Quiescing`, `Unavailable`, and `Rebuilding`. Sibling locator endpoint registration and OverviewDB source allowlisting. Independent locator fencing that does not reuse the partition named lock.
- **Files:** placement SQL, schema verifier, catalogue APIs, locator-endpoint and allowlist configuration.
- **Tests:** live MySQL ownership, catalogue outage, stale generation, partition enumeration.
- **Failure conditions:** last-known-good shard ownership; write without live primary read; partition fence used as a shard fence.
- **Design:** prepared on 2026-12-24 in [`OVERVIEWDB-D6-STAGE-3-DESIGN.md`](OVERVIEWDB-D6-STAGE-3-DESIGN.md). The project owner authorised Stage 3 implementation the same day, including separate listen and advertised endpoints and the same-connection fence lifetime.
- **Result:** implemented on 2026-12-24. See [`OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md).
- **Exit:** only the recorded owner at the recorded generation can write a shard.
- **Boundary:** Stage 4 implementation started only after a separate explicit project-owner instruction.

### Stage 4 — Membership ACK integration and locator RPC

- **Scope:** Internal locator write/confirm RPC, local and remote shard writes, locator write or repair before `Durable` / `AlreadyPresent`, partition-fence release before locator write, publisher `Committed` only after locator-confirmed ACK. Grouped `Present` invokes confirm-and-repair.
- **Files:** `OverviewMembershipReceiver`, `OverviewMembershipPublication`, sibling `OVDL` locator RPC, locator allowlisting, publication tests. Publisher membership traffic remains on `OVDM` / `QueryEndpoint`.
- **Tests:** ACK waits for locator; remote durable confirmation; `AlreadyPresent` repairs locator; grouped `Present` recovery; crash windows; lost RPC retry; shard or catalogue unavailability.
- **Failure conditions:** ACK after partition append only; repair allocates a new article number; grouped `Present` records `Committed` without locator confirmation; remote locator failure treated as absence.
- **Design:** recorded in [`OVERVIEWDB-D6-STAGE-4-DESIGN.md`](OVERVIEWDB-D6-STAGE-4-DESIGN.md). The project owner authorised Stage 4 implementation on 2026-12-24.
- **Result:** implemented on 2026-12-24. See [`OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md).
- **Exit:** accepted D6-2, R1, R2, and R5 ordering is demonstrated.
- **Boundary:** Stage 5 implementation started only after a separate explicit project-owner instruction.

### Stage 5 — Group-less lookup and confirmation

- **Scope:** Resolve every membership of one Message-ID, confirm hits against named partitions, fail closed on unavailability. Partial results are not complete resolution.
- **Files:** lookup API, catalogue location resolution.
- **Tests:** cross-post, sealed predecessor, replacement tail, multi-server, fail-closed unavailability.
- **Failure conditions:** lookup returns only the live tail; unavailability reported as absence; partial results treated as complete.
- **Design:** recorded in [`OVERVIEWDB-D6-STAGE-5-DESIGN.md`](OVERVIEWDB-D6-STAGE-5-DESIGN.md). The project owner authorised Stage 5 implementation on 2026-12-24.
- **Result:** implemented on 2026-12-24. See [`OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md).
- **Exit:** group-less resolution finds every durable membership.
- **Boundary:** Stage 6 does not start until a separate explicit project-owner instruction.

### Stage 6 — Rebuild and consistency verification

- **Scope:** Per-shard rebuild from every authoritative partition, including sealed predecessors, draining and drained partitions, and replacement tails. Shard unavailability, fail-closed lookup and writes, interruption restart, missing/extra reporting. Remote partition membership export.
- **Tests:** rebuild coverage, interruption, empty/damaged shard, unavailable partition, consistency comparison.
- **Failure conditions:** lookup during incomplete rebuild invents absence or returns a partial complete result; rebuild mutates membership authority; sealed or historical partitions omitted; rebuild declared complete while a relevant partition is unverified.
- **Design:** recorded in [`OVERVIEWDB-D6-STAGE-6-DESIGN.md`](OVERVIEWDB-D6-STAGE-6-DESIGN.md). The project owner authorised Stage 6 implementation on 2026-12-24.
- **Result:** implemented on 2026-12-24. See [`OVERVIEWDB-D6-STAGE-6-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-6-IMPLEMENTATION.md).
- **Exit:** rebuild restores lookup only after durable verified completion.
- **Boundary:** Stage 7 started only after a separate explicit project-owner instruction dated 2026-12-24.

### Stage 7 — Shard ownership change

- **Scope:** Staged copy or reconstruction, source quiesce and drain, destination catch-up and durability verification, atomic catalogue switch, destination activation, stale-source rejection, interrupted-move recovery.
- **Tests:** lookup during and after movement, concurrent publication, dual-writer absence, recovery to one owner, switch refused before catch-up.
- **Failure conditions:** destination writable before switch; source writable after quiesce or after switch; lost acknowledged entries; ACK against a non-authoritative destination.
- **Design:** recorded in [`OVERVIEWDB-D6-STAGE-7-DESIGN.md`](OVERVIEWDB-D6-STAGE-7-DESIGN.md). The project owner authorised Stage 7 implementation on 2026-12-24.
- **Result:** implemented on 2026-12-24. See [`OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md).
- **Exit:** accepted D6-3 and R3 movement contract is demonstrated. Partition logs are not moved.
- **Boundary:** Stage 8 started only after a separate explicit project-owner instruction dated 2026-12-25.

### Stage 8 — Measurement and D6 completion evidence

- **Scope:** Record the measurements in section 4.9. Confirm D8/D9 boundaries remain intact.
- **Design:** recorded in [`OVERVIEWDB-D6-STAGE-8-DESIGN.md`](OVERVIEWDB-D6-STAGE-8-DESIGN.md). The project owner authorised Stage 8 implementation on 2026-12-25.
- **Result:** implemented on 2026-12-25. See [`OVERVIEWDB-D6-STAGE-8-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-8-IMPLEMENTATION.md) and [`OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md`](OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md). Verdict: **CONDITIONAL PASS**.
- **Exit:** D6 completion criteria in the roadmap are evidenced with documented operational limitations. NNTP `OVER` remains unimplemented. Production ingest remains gated by backup/restore.
- **Boundary:** D8 does not start until a separate explicit project-owner instruction.

## 5. Stage 1 selected engineering choices

These are not rejected architectural decisions. R1–R5 are accepted and are not listed here as open topology choices. Stage 1 resolved the previously open design choices in [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md).

| Choice | Stage 1 selection | Remaining validation |
|---|---|---|
| Hash algorithm | XxHash3 seed `0` of exact Message-ID octets. Exact octets remain identity. | Stage 2 unit tests pin deterministic output |
| Initial shard count and growth | 65,536 virtual buckets; 256 initial physical shards; growth remaps buckets and does not change hash identity | Stage 8 measures memory, rebuild, and lock contention. Stage 2 did not implement physical placement |
| Storage engine | Local durable append log per shard. Catalogue holds placement only. | Stage 2 implemented and recovered the local store |
| File layout and recovery metadata | `{DataDirectory}/locator/{shardId:x16}/` with `writer.ovlk`, `*.ovll` log, CRC sidecar, optional derived snapshot | Stage 2 implemented the layout without a derived snapshot |
| Fence lock names | `overviewdb:l:{shardId}`; keep `overviewdb:p:{partitionId}` unchanged | Stage 3 |
| Locator RPC listener | Sibling locator listener, protocol `OVDL` version 1. `QueryEndpoint` remains the publisher membership contract. | Stage 3 allowlisting and Stage 4 RPC |
| Rebuild parallelism and duration | Per-shard rebuild required; parallelism only after measurement | Stage 6 and Stage 8 |

Requiring `GROUP` before `OVER <message-id>` is not a D6 decision. RFC 3977 does not require it. That question remains with D8 unless the project owner explicitly reopens it.

## 6. Constraints preserved

D6 implementation must preserve:

- full unsigned 64-bit article numbers
- independent memberships and numbering
- membership identity based on canonical newsgroup and exact Message-ID octets
- frozen membership targets and assignments
- producer sequence continuity
- MySQL primary as placement and grant authority
- existing partition named-lock fencing
- locator-shard named-lock fencing
- existing `writer.ovlk` process exclusivity
- single authoritative writable owner per locator shard
- fail-closed catalogue and ownership checks
- single-copy locally durable storage
- no replication or replica promotion
- no Raft, etcd, or consensus infrastructure
- no unnecessary backward-compatibility machinery
- no in-process schema migration
- no weakening of existing D5 fencing
- unchanged NNTP `240` and TAKETHIS `239` semantics

Production ingest remains gated by the unimplemented backup/restore prerequisite. Accepting D6 decisions does not waive that gate.

## 7. Out of scope

- D8 and later D6-adjacent implementation
- NNTP `OVER`, `OVER <message-id>`, `XOVER`, and `CAPABILITIES` advertisement
- D8 Reader aggregation and serving
- D9 partition copy-then-switch, split, and tail movement
- D10 operational rebalance execution and backup/restore
- Membership RPC TLS and mutual TLS
- Changing D0–D5 contracts except the accepted D6-2 strengthening of membership ACK, and the accepted R5 publisher-recovery rule, after D6 is implemented

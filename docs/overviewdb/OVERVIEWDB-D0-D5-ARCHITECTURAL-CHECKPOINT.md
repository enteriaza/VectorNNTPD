# OverviewDB D0–D5 architectural checkpoint

**Date:** 2026-12-24
**Status:** Audit of the completed D0–D5 implementation, including D0 Decision 3 replacement-tail publication. D6 is not started. After this audit, the project owner accepted D6-1, D6-2, and D6-3 on 2026-12-24, and later accepted R1, R2, R3, R4, and R5 on 2026-12-24. Those accepted contracts are in [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md) and [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md). This checkpoint remains the D0–D5 evidence baseline. It is not the accepted D6 contract.

This checkpoint is the evidence baseline before D6. It records what the current working tree implements, which contracts are authoritative, which guarantees tests actually demonstrate, and whether D6 can begin. Detailed phase contracts remain in the linked documents. This file does not replace those specifications.

## 1. Scope and repository baseline

This audit inspects production code, tests, accepted documentation, and the working tree. Previous implementation reports are not treated as proof of the current state.

| Item | Observed value |
|---|---|
| Branch | `overviewdb` |
| HEAD | `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c` (`Merge pull request #299 from enteriaza/nodns`) |
| Commits created by this audit | None |
| Working tree | Dirty. D1–D5 and D0 Decision 3 remain uncommitted. |
| Tracked modifications | 73 files, `1473` insertions and `967` deletions at audit start |
| Untracked trees | `docs/overviewdb/`, `docs/schema/overviewdb-placement-catalogue.sql`, `src/VectorNNTPD.OverviewDbService/`, `tests/VectorNNTPD.OverviewDbService.Tests/`, Common OverviewDB membership/journal types, Reader/Transit remote sinks and live OverviewDB tests |

Authoritative decision and phase records:

- [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md)
- [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md)
- [`OVERVIEWDB-STORAGE-FORMAT.md`](OVERVIEWDB-STORAGE-FORMAT.md)
- [`OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md`](OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md)
- [`OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md`](OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md)
- [`OVERVIEWDB-D4-PUBLISHER-JOURNAL.md`](OVERVIEWDB-D4-PUBLISHER-JOURNAL.md)
- [`OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md`](OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md)
- [`../schema/overviewdb-placement-catalogue.sql`](../schema/overviewdb-placement-catalogue.sql)

The distributed architecture draft in [`OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md`](OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md) still describes earlier RabbitMQ per-partition queue completion and unimplemented locator shards. D5 replaced broker confirmation with membership RPC durability. Where the draft and the D2–D5 phase documents differ, the D0 register and the phase documents govern the implemented contract.

## 2. D0 decision compliance matrix

| Decision | Implemented contract | Verification | Remaining limitation |
|---|---|---|---|
| 1. Unsigned article numbers | OverviewDB, grants, indexes, sidecars, and MySQL `BIGINT UNSIGNED` use `ulong` through `ulong.MaxValue`. Allocation fails closed after `ulong.MaxValue`. | Serving-index tests cover `ulong.MaxValue`. D2 live tests round-trip values above `long.MaxValue` and exhaustion. Journal tests persist `ulong.MaxValue`. | Reader/Transit `NntpArticleNumber` still accepts `1*16DIGIT`. `NntpArticleTxFraming.ArticleNumber` is signed `long`. Numeric overview commands remain later work, currently D8 in the roadmap. |
| 2. Logical newsgroup scale | Article numbers and grants are unsigned 64-bit. A logical newsgroup may span sealed predecessor partitions plus one Open tail. Replacement publication allocates a new never-reused partition identity. | Unsigned range and grant-boundary tests exist. No 70-billion-record measurement exists. | Theoretical capacity is the unsigned range plus later range partitioning. Current serving keeps one compact locator per membership in process memory for each open partition. `List<T>` indexing is a practical single-partition ceiling far below 70 billion. D8 aggregation and D9 split/move are later work. Measured capacity is unknown. |
| 3. Sealed-tail lifecycle | Seal, drain, and replacement Open tail publication are implemented. Frozen memberships keep partition, generation, and sequence. | 15 sealed-drain live tests and 17 replacement-tail live tests. | The original Decision 3 list said the catalogue seals and publishes the new tail together. The accepted implementation publishes the replacement only after durable drain completion. Between those commits the newsgroup has no Open tail. |
| 4. Fail-closed generation fencing | Catalogue writes and fencing reads use the MySQL primary. Durable append holds `GET_LOCK('overviewdb:p:{partitionId}')`. Process exclusivity uses `writer.ovlk`. Catalogue unreadability fails writes closed. | D2 live fencing tests, writer-exclusivity tests, receiver catalogue-outage tests. | Copy-then-switch movement is D9. Condition 4 is represented today by the named fence that generation transitions must acquire. Destination-before-recorded-owner rejection is tested for D2 transitions and Creating replacement partitions. |
| 5. Single-copy durability | One local durable log per partition. Membership success requires that local copy. No replica, promotion, Raft, or etcd. | Architecture and code inspection. No replication types exist under OverviewDB. | Backup and restore of one partition are unimplemented. Decision 5 and the roadmap require them before production ingest. Restore time is unmeasured. |
| 6. MySQL placement authority | MySQL primary owns placement, generation, grants, tail identity, drain state, and replacement successors. | Live catalogue tests. Startup verifies schema version 3. | Catalogue HA, failover, and backup procedures remain unspecified. Last-known-good ownership caches are unused on the write path. |
| 7. Roadmap sequencing | D1 then D2, converging at D3, then D4 and D5. Decision 3 drain and replacement were completed before this checkpoint. | Phase documents and this audit. | Backup/restore was sequenced before production ingest and is still unimplemented. D5 already provides a production publication path. |

### Decision 1 detail

Internal OverviewDB representation is unsigned 64-bit:

- `OverviewDbLimits.MaxArticleNumber = ulong.MaxValue`
- Identity pages store the article number as little-endian `uint64`
- `TakeNextArticleNumber` assigns `ulong.MaxValue` and then stores next `0`
- Further allocation fails closed

The accepted 20-digit NNTP wire extension is not implemented on Reader or Transit. Current parsers remain RFC 3977 `1*16DIGIT`. That wire work is recorded as later-phase work in the D0 register.

### Decision 2 detail

Decision 2 is a logical-newsgroup requirement, not a single-partition memory budget. The current process still loads compact locators for every recovered membership of an open partition:

- `_records` holds one `StoredRecord` per membership, including Message-ID octets
- `LocalServingIndex` rebuilds ordered article-number arrays and a fingerprint-sorted identity array
- `DurableAppendLog` retains frame locators; overview fields stay on disk

A 70-billion-record logical group therefore depends on later split, move, and Reader aggregation. Those phases are not part of D0–D5. This checkpoint treats 70 billion as an accepted architectural target whose measured capacity remains unknown.

### Decision 3 lifecycle

Implemented order:

1. An Open tail accepts new producer-sequence assignments.
2. Seal acquires the partition named fence, increments generation, sets `Sealed` and `Draining`. New sequence assignment then requires `Open`. Existing `overviewdb_producer_streams.last_assigned_seq` values are the frozen high-waters.
3. The sealed owner drains only sequences already assigned before seal, including retries of those sequences.
4. Drain completes only when every snapshotted stream has committed through its last assigned sequence, no prepare sidecar or missing membership assignment remains, remaining grant can number any outstanding eligible work, and `drain_state = Complete` is persisted.
5. `BeginReplacementTailAsync` inserts a `Creating` partition with generation 1 and no grant, and records `overviewdb_tail_successors`. The previous sealed partition remains the newsgroup tail. A retry returns the same replacement identity.
6. The recorded owner opens the Creating partition under `writer.ovlk` and proves the catalogue `QueryEndpoint` accepts TCP.
7. `CompleteReplacementTailAsync` issues the initial grant, marks the replacement `Open`, updates `tail_partition_id`, and sets `published_utc` in one transaction.
8. The replacement is the unique Open tail. The old tail remains sealed and keeps its frozen assignments. New memberships resolve the current Open tail. Frozen retries stay on the predecessor.

Creating partitions may be opened by the recorded owner for recovery and replacement open. `ValidateWritableOwner` rejects Creating for grant and append. Publishers resolve only an Open tail through `OverviewDbPlacementReader` / `OverviewDbRemoteMembershipSink`.

Idempotency after a lost response uses the successor primary key. Concurrent replacement attempts serialize on the predecessor named fence and that primary key. Old-tail retries after replacement remain eligible when the partition is Sealed and the frozen generation is less than or equal to the live generation.

## 3. D1–D5 implementation summary

### D1 — local serving indexes

Authoritative local state:

- OVLG log frames
- `catalogue.ovct` article-number assignments and next numbers
- `producers.ovps` producer sequences
- `memberships.ovma` original producer assignments
- `groups.ovgd` group identities

Derived serving state:

- in-memory `LocalServingIndex`
- published `identity.ovix` and `articles.ovan` snapshots
- compact `_records` locators

`TryGetByArticleNumber`, `TryGetByMessageId`, and `QueryRange` use the in-memory serving indexes after publication. Identity hits still load the log payload and verify exact Message-ID octets. Serving-index tests assert `RecordScanCount == 0`. Range queries are inclusive. The four-argument overload is count-bounded. The three-argument overload still returns the full requested local range.

Recovery rebuilds derived indexes from the log and catalogue, then rewrites the snapshots. Ambiguous log or catalogue state fails closed. Derived-index damage does not by itself fail recovery when the authoritative state is unambiguous.

### D2 — placement catalogue and generation fencing

Schema version 3 is operator-applied. Startup verifies `overviewdb_schema.schema_version = 3` and fails closed otherwise. The process does not migrate.

Implemented catalogue operations include server registration, newsgroup catalogue, partition ownership and generation, grant allocation and reuse, producer-stream assignment, seal/drain, and replacement-tail publication.

Guarantees that depend on MySQL primary availability:

- live owner and generation reads
- grant issuance and reuse
- producer-sequence assignment
- named-lock fencing
- drain completion
- replacement-tail publication
- Reader/Transit placement resolution

If the primary is unreachable, writes fail closed. This audit does not claim MySQL failover or HA behaviour. None is implemented.

Process exclusivity is separate from the generation fence. Only one process may hold `writer.ovlk` for a partition directory. Server identity is not process identity. After process termination the operating system releases the lock and a replacement process may recover.

### D3 — membership fan-out

A membership is one `(canonical newsgroup, Message-ID octets)` record. Cross-posts receive independent article numbers. Fan-out collapses duplicate group names. The production journal canonicaliser rejects a duplicate Newsgroups component rather than collapsing it.

Logical fan-out is complete only when every requested membership is durable or already present. A committed membership stays committed if a later membership fails. Publication across partitions is not atomic.

### D4 — publisher journal

New journals are format version 2. Record types are logical submit (`10`), membership snapshot (`11`), and logical completed (`12`). The frozen target set is stored before membership acknowledgement. Frozen partition, generation, article number, and producer sequence are never rewritten.

Recovery looks up `(newsgroup, Message-ID)` before retrying an ambiguous publication. RabbitMQ publisher confirmation is not OverviewDB durability. Version-1 journals upgrade under the recorded D4 recovery rule. New production compatibility with version 1 is not required.

### D5 — production membership publication

Reader and Transit journal the logical article, resolve placement from the MySQL primary, and deliver lookup or frozen publish to the catalogue `QueryEndpoint`. OverviewDB starts RabbitMQ only when OverviewDB RabbitMQ logging is enabled. Membership publication does not require RabbitMQ.

The membership listener starts after catalogue verification and store recovery. Lifecycle `Running` means the listener has started. systemd notify is not registered for OverviewDB.

## 4. Authoritative data ownership

| State | Authority | Derived or observational |
|---|---|---|
| Membership bytes and article numbers | Partition log plus `catalogue.ovct` | `identity.ovix`, `articles.ovan`, in-memory serving indexes |
| Producer last-accepted sequence | `producers.ovps` | In-memory producer map |
| Original membership assignment | `memberships.ovma` | Receiver lookup responses |
| Placement, generation, grants, tail, drain, successors | MySQL primary | Publisher journal snapshots of frozen assignment |
| Logical submission and frozen memberships | Reader/Transit `journal.ovdj` | In-memory work queue |
| Article body | Storage fleet / existing body path | OverviewDB never stores bodies |
| RabbitMQ confirm | Broker only | Not OverviewDB durability |

There is one writer per partition directory. MySQL is the placement authority. The journal is the publisher recovery authority. Those three stores are complementary. A frozen journal assignment is never treated as a substitute for live catalogue ownership at ingest.

## 5. End-to-end data flow

```mermaid
flowchart TD
    nntp[Reader or Transit session] --> admit[In-memory ingestion queue admission]
    admit --> nntpAck[NNTP 240 after queue admission]
    admit --> journal[Durable journal logical submit]
    journal --> lookup[Membership lookup on frozen or live tail]
    lookup --> resolve[Resolve Open tail from MySQL primary]
    resolve --> assign[Assign producer sequence on MySQL primary]
    assign --> freeze[Freeze partition generation and sequence]
    freeze --> rpc[Membership RPC to catalogue QueryEndpoint]
    rpc --> fence[Receiver live owner generation and writer fence]
    fence --> append[Local durable append and article-number assignment]
    append --> confirm[Journal membership committed]
    confirm --> complete[LogicalCompleted when every membership is durable or present]
```

Ownership by stage:

| Stage | Owner | Authoritative observation |
|---|---|---|
| NNTP 240 | Reader/Transit session | Queue admission |
| Journal append | Reader/Transit journal | Durable logical submit |
| Target resolution | MySQL primary | Current Open `tail_partition_id` |
| Sequence assignment | MySQL primary | `overviewdb_producer_streams` |
| Remote delivery | Catalogue owner endpoint | Classified lookup/publish status |
| Durable ingest | Partition owner | Local log, grant-backed number, membership assignment |
| Logical completion | Publisher journal | Every frozen membership committed |

Retry boundaries:

- Journalled but unpublished work is recovered from `journal.ovdj`.
- Ambiguous remote outcomes are reconciled by identity lookup before another ingest.
- A frozen assignment is retried unchanged.
- A sealed predecessor remains the retry target for memberships frozen to that partition.

Ambiguous outcomes include lost RPC responses, fence loss after local append, and catalogue unreadability. Those outcomes fail closed or remain pending. They are not treated as confirmed absence.

## 6. Durability and ACK semantics

Four distinct acknowledgements exist:

1. **NNTP 240.** Reader and Transit POST send `240` after `TryAdmit` accepts the article into the in-memory ingestion queue. That response is queue admission.
2. **Journal durability.** The spool worker then canonicalises and durably appends the version-2 logical submit. Journal recovery can republish unpublished logical articles after process restart. A crash between 240 and journal append can lose an article that existed only in the in-memory queue.
3. **Membership durability.** OverviewDB returns durable or already-present only after the local append, article-number assignment, membership assignment, and fence confirmation succeed.
4. **Logical completion.** The publisher writes `LogicalCompleted` only after every frozen membership is durable or already present with a matching original producer sequence.

RabbitMQ confirmation is unused as an OverviewDB completion rule on the D5 path. D5 documentation that calls journal append “NNTP acceptance” is describing publisher durability, not the client-visible 240 boundary.

D6 later requires that ingest ACK wait for the locator update required by its durability rule. That ACK must be identified explicitly when D6 is authorised. The current membership ACK is the local durable append.

## 7. Generation fencing and process exclusivity

Accepted Decision 4 conditions, as implemented:

1. Catalogue writes and fencing reads open a live MySQL primary session. Reader/Transit placement reads do the same.
2. Durable ingest confirms `writer.ovlk`, acquires the named partition fence, re-reads live owner/generation/writable state, appends, then confirms the fencing connection still holds the lock.
3. Catalogue unavailability rejects writes. Last-known-good ownership is unused.
4. Generation increment acquires the same named fence, so an in-flight append finishes or fails before the transition commits. Full copy-then-switch remains D9.
5. A destination cannot append until it is the recorded owner. Creating replacements are readable locally and are not writable.

Lock loss is fail-closed. `ConfirmHeldAsync` checks `CONNECTION_ID()` against `IS_USED_LOCK`. A lost fencing connection cannot acknowledge the append. A lost writer lock fails writes closed.

Sealed drain adopts the post-seal live generation for fencing. The publisher keeps the frozen pre-seal generation. Drain ingest remains limited to sequences assigned before seal.

## 8. Sealed-tail and replacement-tail lifecycle

Seal is one named-fence transaction. There is no durable `Sealing` row. A crash during seal leaves either the previous Open row or the committed sealed row.

After drain completion:

- further ingest is rejected with `DrainComplete`
- lookup and already-present reconciliation continue
- a sealed partition never receives a new grant
- replacement publication may begin

Replacement publication fails closed when drain is incomplete, allocation is exhausted, the owner endpoint is unreachable, or the Creating partition cannot be opened. Operator publication uses `--publish-replacement-tail` while the owner membership endpoint is listening.

A crash before Complete leaves the sealed predecessor and at most an unpublished Creating successor. A crash after Complete leaves exactly one Open tail. Recovery does not reopen the old partition or allocate a second replacement identity for the same predecessor.

## 9. Recovery and retry semantics

Partition open:

1. Live owner check when a catalogue is supplied.
2. Exclusive `writer.ovlk`.
3. Log recovery and sidecar load.
4. Prepare completion or discard.
5. Derived-index rebuild.
6. Drain re-evaluation for a sealed partition.

Publisher recovery resumes pending journal memberships. Committed memberships stay committed. Lookup precedes retry. Existing partition, generation, sequence, and article number stay unchanged.

Replacement-tail recovery reads `overviewdb_newsgroups.tail_partition_id`, `overviewdb_tail_successors`, and replacement state. A Creating successor is unpublished. An Open successor that is the recorded tail is the published replacement.

If a publisher journal is unreadable, the D5 operator procedure moves that journal aside and resubmits unpublished logical articles from original NNTP peers. Durable OverviewDB memberships remain durable.

## 10. Security boundary

The membership listener accepts plain TCP. TLS and mutual authentication are unimplemented.

Current controls:

- `QueryEndpoint` must be a unicast `host:port`. Wildcard binds are rejected.
- Loopback endpoints accept loopback sources. Additional sources require `OverviewDb:MembershipAllowedSources`.
- A non-loopback endpoint requires that allowlist and an operator firewall.
- The receiver independently validates local `ServerId`, live MySQL owner and generation, writer fence, producer-stream continuity, and the original producer assignment.

Source-IP restriction is a network admission control. The receiver does not cryptographically authenticate the caller. A remote process that can reach the port can submit membership fields. Do not publish this port on an untrusted network.

MySQL credentials remain in `ConnectionStrings:NntpDB` / `ConnectionStrings__NntpDB`. Article bodies are not sent on the membership RPC and are not logged.

## 11. Verified test coverage

Verification executed for this checkpoint is listed in section 14. The coverage map below distinguishes tested guarantees from inspected guarantees.

| Area | Tested | Inspected, not independently measured |
|---|---|---|
| D1 indexed lookup and `ulong.MaxValue` | `PartitionServingIndexTests` | Serving memory at large cardinalities |
| D2 grants, fencing, writer exclusivity | Live catalogue tests and `PartitionWriterExclusivityTests` | MySQL HA / failover |
| D3 fan-out and partial completion | `FanOutMembershipTests`, live `MySqlFanOutTests` | Cross-partition atomicity, which is intentionally absent |
| D4 journal freeze and recovery | Common journal tests, Reader/Transit journal recovery tests | Unreadable-journal operator recovery drill |
| D5 production host, RPC, cross-server | OverviewDB host/RPC/cross-server tests; Reader/Transit live publication tests | Untrusted-network exposure of the membership port |
| D0 drain and replacement tail | `SealedDrainLifecycleTests`, `ReplacementTailPublicationTests` | Multi-day drain of a large sealed partition |
| Decision 1 NNTP wire | None for 17-to-20-digit tokens | Current parsers remain 16-digit |
| Decision 2 70-billion records | None | Theoretical unsigned capacity only |
| Decision 5 backup/restore | None | Unimplemented |

Live OverviewDB tests ran in this environment because `ConnectionStrings__NntpDB` was set. `VECTORNNTP_NNTPDB_INTEGRATION` was unset. Reader and Transit still skipped existing Redis, SPAMD, and dedicated NntpDB integration tests whose opt-in variables were unset. OverviewDB live tests accept either the dedicated variable or the connection string.

An earlier isolated Transit run of `JournalAppend_HappensBeforeMembershipPublicationCompletes` failed once and then passed. This audit’s full Reader and Transit suites passed. The test was not modified.

## 12. Known limitations and risks

### Blockers for D6

None confirmed. D5 membership durability, frozen assignment, placement reads, and per-membership identity lookup are present as D6 inputs.

### High risk

- **Unauthenticated membership RPC.** D6 will add locator writes on the same membership durability path. The current trust model remains source IP plus receiver-side catalogue checks.
- **Backup and restore unimplemented.** Decision 5 and the roadmap require backup/restore before production ingest. D5 already publishes memberships. Disk loss of a hosting server remains interval unavailability until restore exists.
- **Single-copy MySQL primary.** Placement, grants, and fencing fail closed when the primary is unreachable. HA procedures are unspecified.
- **In-memory partition serving.** Decision 2 scale is not demonstrated. Current partitions keep compact locators for every membership in memory.

### Medium risk

- **NNTP 240 precedes journal durability.** Client-visible acceptance can precede the durable publisher journal.
- **Decision 1 wire gap.** 17-to-20-digit tokens and signed `long` framing remain later-phase work.
- **No Open tail between drain completion and replacement publication.** New memberships fail closed in that window. Frozen predecessor retries continue.
- **Architecture draft drift.** The distributed architecture document still describes RabbitMQ queue completion and unimplemented locator shards.
- **QueryRange unbounded overload.** The three-argument API can return a whole local partition range. D8 must keep windowed reads.

### Low risk

- Journal canonicalisation rejects duplicate Newsgroups names; D3 fan-out collapses them.
- OverviewDB does not register systemd notify.
- Default grant size `100_000_000` is operational, not a measured optimum.
- `nntpgroups` watermark DDL remains outside the OverviewDB catalogue script.

### Unverified concerns

These are not classified as defects:

- Whether a future locator shard store should live in MySQL, local disk, or both. D6 must follow its accepted definition.
- Restore duration for a large partition.
- Behaviour of third-party NNTP clients above 16-digit tokens.

## 13. D6 dependency and readiness assessment

D6 definition quoted by this audit from the then-current roadmap:

- **Depends on:** D5
- **Work:** Hash-sharded locator written as part of membership durability. Rebuild from partition logs.
- **Completion criteria at audit time:**
  - `OVER <message-id>` and group-less Message-ID resolution find every membership.
  - Locator shard move preserves lookup.
  - Ingest ACK is not issued before the locator update required by the durability rule.

The accepted D6 contract is now the updated [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md) and decisions D6-1, D6-2, D6-3, R1, R2, R3, R4, and R5. This section remains the audit-time readiness record.

D6 depends on these D0–D5 contracts:

- exact `(newsgroup, Message-ID)` membership identity
- per-partition durable logs that can rebuild locator entries
- frozen publisher assignments and lookup-before-retry
- live MySQL placement of the owning partition
- membership ACK that already waits for local durable append
- generation fencing and `writer.ovlk`

Existing interfaces D6 will consume:

- `IOverviewDbMembershipSink` lookup and frozen publish
- `OverviewMembershipReceiver` durable ingest
- `OverviewPartition.TryGetByMessageId` for grouped local identity
- `OverviewPublisherJournal` committed membership snapshots
- operator-applied placement DDL, currently schema version 3

Components D6 must leave intact unless a demonstrated defect requires a change:

- D2 named-lock fencing and `writer.ovlk`
- D3 per-membership independence and lack of cross-partition atomicity
- D4 frozen assignment immutability
- D5 confirmed-absence and fail-closed lookup outcomes
- Decision 3 frozen retries after replacement
- Decision 5 single-copy durability

Current grouped Message-ID lookup is local to one partition and requires a newsgroup. Group-less resolution is D6 work. Reader `OVER` currently returns the unimplemented placeholder. That is consistent with later command work and is not a missing D5 publication contract.

### Ambiguities recorded by this audit

At audit time these questions were open. The project owner later accepted D6-1 Option 1A, D6-2 Option 2A, and D6-3 Option 3C on 2026-12-24:

1. **OVER command ownership.** D6 implements the locator and group-less Message-ID resolution. D8 implements NNTP `OVER <message-id>`, range `OVER`, and `XOVER`.
2. **Ingest ACK identity.** Membership ACK waits for the durable locator entry. NNTP `240` remains queue admission.
3. **Locator shard-move scope.** D6 implements fenced locator-shard ownership change. D9 owns partition movement and split.

Those acceptances close the scope questions. They do not authorise D6 implementation. Later acceptance of R1–R5 closed the implementation-topology questions recorded by the D6 readiness review. That later acceptance also does not authorise D6 implementation.

**Readiness conclusion at audit time:** Ready to begin D6 locator work. No D0–D5 contract blocker was found. Production ingest remains gated by the unimplemented backup/restore requirement. D6 must not weaken fencing, frozen assignment, or single-copy durability. D6 implementation remains unauthorised.

## 14. Verification record

Environment: `ConnectionStrings__NntpDB` set; `VECTORNNTP_NNTPDB_INTEGRATION`, `VECTORNNTP_REDIS_INTEGRATION`, and `VECTORNNTP_SPAMD_INTEGRATION` unset. OverviewDB live tests accept either the dedicated variable or the connection string.

```text
dotnet restore VectorNNTPD.slnx -p:Platform=x64
dotnet build VectorNNTPD.slnx --configuration Release -p:Platform=x64 --no-restore
dotnet test tests/VectorNNTPD.Common.Tests/VectorNNTPD.Common.Tests.csproj --configuration Release -p:Platform=x64 --no-build
dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build
dotnet test tests/VectorNNTPD.ReaderService.Tests/VectorNNTPD.ReaderService.Tests.csproj --configuration Release -p:Platform=x64 --no-build
dotnet test tests/VectorNNTPD.TransitService.Tests/VectorNNTPD.TransitService.Tests.csproj --configuration Release -p:Platform=x64 --no-build
git diff --check
```

| Suite | Result |
|---|---|
| Full solution Release build | Succeeded, 0 warnings, 0 errors |
| Common | 1328 passed, 0 failed, 0 skipped |
| OverviewDB | 233 passed, 0 failed, 0 skipped, including live MySQL |
| Reader | 3813 passed, 0 failed, 118 skipped |
| Transit | 3001 passed, 0 failed, 18 skipped |
| D2 catalogue and writer exclusivity | 28 passed, 0 skipped |
| D3 fan-out | 21 passed, 0 skipped |
| D4 Common journal and publication | 28 passed, 0 skipped |
| D0 sealed drain and replacement tail | 32 passed, 0 skipped |
| D5 OverviewDB host, RPC, receiver, cross-server | 17 passed, 0 skipped |
| D1 serving indexes, unsigned 64-bit, live journal | 23 passed, 0 skipped |
| Reader D4/D5 journal, publisher, live publication | 14 passed, 0 skipped |
| Transit D4/D5 journal, publisher, live publication | 14 passed, 0 skipped |
| `git diff --check` | Clean |

Reader and Transit live OverviewDB publication tests passed in the full suites. The skipped Reader and Transit tests are existing Redis, SPAMD, and dedicated NntpDB integration gates. `JournalAppend_HappensBeforeMembershipPublicationCompletes` passed on both Reader and Transit in this audit.

## 15. Out of scope

This checkpoint does not implement D6, locator infrastructure, partition movement, Reader aggregation, replication, or consensus. It does not authorise production ingest.

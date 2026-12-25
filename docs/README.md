# VectorNNTPD documentation

Permanent documentation for the **VectorNNTPD** solution in `VectorNNTPD.slnx`:

- `BackFillerService`
- `StorageService`
- `ReaderService`
- `TransitService`
- `Common` (+ corresponding test projects)
- `OverviewDbService` (+ corresponding test project)
- `NumberingService` (+ corresponding test project)

OverviewDB is a single-copy local storage service. Architecture, storage, publisher journal, ingestion, and recovery are in [`overviewdb/`](overviewdb/). The proposed distributed scale-out design is in [`overviewdb/OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md`](overviewdb/OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md).

## Start here

| Document | Audience | Contents |
|---|---|---|
| [../README.md](../README.md) | Operators / developers | Build, test, publish, Linux install overview |
| [nntpd-reader-transit.md](nntpd-reader-transit.md) | Operators / developers | Reader/Transit roles, packaging, CAPABILITIES vs HELP, deployment |
| [architecture.md](architecture.md) | Developers | BackFiller host lifecycle, Article Work, byte-oriented data plane |
| [backfiller-production.md](backfiller-production.md) | Operators | **BackFiller** first-production checklist: quorum, TTL/no-DLX, cache ACL, alerts, drills |
| [configuration.md](configuration.md) | Operators / developers | **BackFiller** options, RabbitMQ, NntpDB, secrets |
| [storage.md](storage.md) | Operators / developers | **StorageService** architecture, configuration, persistence, messaging |
| [storage-nntp-feed.md](storage-nntp-feed.md) | Developers / integrators | Storage NNTP feed: ARTICLE / TAKETHIS / QUIT |
| [logging.md](logging.md) | Operators / developers | Serilog for BackFiller, StorageService, OverviewDbService, and NumberingService (Reader/Transit use host Serilog sections) |
| [systemd.md](systemd.md) | Operators | systemd notify/watchdog (BackFiller/Storage; Reader/Transit units in deploy + nntpd-reader-transit) |
| [overviewdb/OVERVIEWDB-ARCHITECTURE.md](overviewdb/OVERVIEWDB-ARCHITECTURE.md) | Developers | Single-copy OverviewDB architecture and component boundaries |
| [numbering/README.md](numbering/README.md) | Operators / developers | NumberingService architecture, configuration, operations, deployment, and tests |
| [overviewdb/OVERVIEWDB-STORAGE-FORMAT.md](overviewdb/OVERVIEWDB-STORAGE-FORMAT.md) | Developers | OverviewDB binary formats, identity, and local sidecars |
| [overviewdb/OVERVIEWDB-INGESTION.md](overviewdb/OVERVIEWDB-INGESTION.md) | Developers | Producer sequences, acknowledgement, deduplication, backpressure, group commit |
| [overviewdb/OVERVIEWDB-INGESTION-CONTRACT.md](overviewdb/OVERVIEWDB-INGESTION-CONTRACT.md) | Developers | Publisher journal, schema version 2, and remaining consumer ingestion work |
| [overviewdb/OVERVIEWDB-LINGER.md](overviewdb/OVERVIEWDB-LINGER.md) | Developers / operators | Commit-linger measurements, WSL2 limitation, timer findings, operational recommendation |
| [overviewdb/OVERVIEWDB-RECOVERY.md](overviewdb/OVERVIEWDB-RECOVERY.md) | Developers | Torn-tail recovery, fail-closed corruption, durability boundary |
| [overviewdb/OVERVIEWDB-REASSESSMENT.md](overviewdb/OVERVIEWDB-REASSESSMENT.md) | Developers | Assessment that discarded replication and established the production projects |
| [overviewdb/OVERVIEWDB-IMPLEMENTATION-REPORT.md](overviewdb/OVERVIEWDB-IMPLEMENTATION-REPORT.md) | Developers | Production-project establishment, verification, and benchmark evidence |
| [overviewdb/OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md](overviewdb/OVERVIEWDB-DISTRIBUTED-ARCHITECTURE.md) | Developers | Accepted horizontally scalable OverviewDB architecture baseline |
| [overviewdb/OVERVIEWDB-DISTRIBUTED-DECISIONS.md](overviewdb/OVERVIEWDB-DISTRIBUTED-DECISIONS.md) | Developers | Distributed OverviewDB decision record |
| [overviewdb/OVERVIEWDB-PHASE-E1-ASSESSMENT.md](overviewdb/OVERVIEWDB-PHASE-E1-ASSESSMENT.md) | Developers | Phase E1 retention assessment against the distributed design |
| [overviewdb/OVERVIEWDB-DISTRIBUTED-ROADMAP.md](overviewdb/OVERVIEWDB-DISTRIBUTED-ROADMAP.md) | Developers | Ordered distributed OverviewDB implementation plan |
| [overviewdb/OVERVIEWDB-D0-ARCHITECTURE-ACCEPTANCE.md](overviewdb/OVERVIEWDB-D0-ARCHITECTURE-ACCEPTANCE.md) | Developers | D0 review: architecture acceptance findings; D0 accepted 2026-12-24 |
| [overviewdb/OVERVIEWDB-D0-DECISION-REGISTER.md](overviewdb/OVERVIEWDB-D0-DECISION-REGISTER.md) | Developers | D0 Decisions 1–7 and accepted D6-1, D6-2, D6-3, R1, R2, R3, R4, and R5 decisions |
| [overviewdb/OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md](overviewdb/OVERVIEWDB-D2-PLACEMENT-CATALOGUE.md) | Developers | D2 MySQL placement catalogue, grants, and generation fencing |
| [overviewdb/OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md](overviewdb/OVERVIEWDB-D3-MULTI-GROUP-PUBLICATION.md) | Developers | D3 multi-group membership fan-out, retry identity, and partial-publication guarantees |
| [overviewdb/OVERVIEWDB-D4-PUBLISHER-JOURNAL.md](overviewdb/OVERVIEWDB-D4-PUBLISHER-JOURNAL.md) | Developers | D4 multi-membership publisher journal, recovery, and version-1 upgrade |
| [overviewdb/OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md](overviewdb/OVERVIEWDB-D5-PRODUCTION-PUBLICATION.md) | Developers | D5 production membership publication, remote routing, and acknowledgement |
| [overviewdb/OVERVIEWDB-D0-D5-ARCHITECTURAL-CHECKPOINT.md](overviewdb/OVERVIEWDB-D0-D5-ARCHITECTURAL-CHECKPOINT.md) | Developers | D0–D5 architectural checkpoint and D6 readiness baseline |
| [overviewdb/OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md](overviewdb/OVERVIEWDB-D6-ARCHITECTURAL-DECISION-ANALYSIS.md) | Developers | D6 architectural analysis and accepted D6-1, D6-2, and D6-3 decisions. Later R1–R5 decisions are in the decision register |
| [overviewdb/OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md](overviewdb/OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md) | Developers | D6 implementation-readiness review, later R1–R5 acceptance record, and Stage 1 design resolution |
| [overviewdb/OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md](overviewdb/OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md) | Developers | D6 locator implementation plan. Stages 2–8 are implemented. Stage 8 verdict is CONDITIONAL PASS. D8 remains unauthorised |
| [overviewdb/OVERVIEWDB-D6-STAGE-1-DESIGN.md](overviewdb/OVERVIEWDB-D6-STAGE-1-DESIGN.md) | Developers | D6 Stage 1 locator foundation and engineering design |
| [overviewdb/OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md](overviewdb/OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md) | Developers | D6 Stage 2 local locator shard store and recovery |
| [overviewdb/OVERVIEWDB-D6-STAGE-3-DESIGN.md](overviewdb/OVERVIEWDB-D6-STAGE-3-DESIGN.md) | Developers | D6 Stage 3 catalogue shard map and fencing design |
| [overviewdb/OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md](overviewdb/OVERVIEWDB-D6-STAGE-3-IMPLEMENTATION.md) | Developers | D6 Stage 3 catalogue shard map, fencing, listener binding, and advertised locator endpoint |
| [overviewdb/OVERVIEWDB-D6-STAGE-4-DESIGN.md](overviewdb/OVERVIEWDB-D6-STAGE-4-DESIGN.md) | Developers | D6 Stage 4 OVDL locator RPC and membership ACK durability design |
| [overviewdb/OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md](overviewdb/OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md) | Developers | D6 Stage 4 OVDL locator RPC, membership ACK wait, and publisher journal Committed boundary |
| [overviewdb/OVERVIEWDB-D6-STAGE-5-DESIGN.md](overviewdb/OVERVIEWDB-D6-STAGE-5-DESIGN.md) | Developers | D6 Stage 5 group-less Message-ID resolution design |
| [overviewdb/OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md](overviewdb/OVERVIEWDB-D6-STAGE-5-IMPLEMENTATION.md) | Developers | D6 Stage 5 group-less Message-ID lookup, OVDL LookupMessageId, and partition verification |
| [overviewdb/OVERVIEWDB-D6-STAGE-6-DESIGN.md](overviewdb/OVERVIEWDB-D6-STAGE-6-DESIGN.md) | Developers | D6 Stage 6 locator rebuild and consistency repair design |
| [overviewdb/OVERVIEWDB-D6-STAGE-6-IMPLEMENTATION.md](overviewdb/OVERVIEWDB-D6-STAGE-6-IMPLEMENTATION.md) | Developers | D6 Stage 6 locator rebuild, inventory verification, staging publication, and crash recovery |
| [overviewdb/OVERVIEWDB-D6-STAGE-7-DESIGN.md](overviewdb/OVERVIEWDB-D6-STAGE-7-DESIGN.md) | Developers | D6 Stage 7 fenced locator-shard movement design |
| [overviewdb/OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md](overviewdb/OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md) | Developers | D6 Stage 7 fenced locator-shard movement, catch-up, ownership switch, and recovery |
| [overviewdb/OVERVIEWDB-D6-STAGE-8-DESIGN.md](overviewdb/OVERVIEWDB-D6-STAGE-8-DESIGN.md) | Developers | D6 Stage 8 performance, reliability, and acceptance design |
| [overviewdb/OVERVIEWDB-D6-STAGE-8-IMPLEMENTATION.md](overviewdb/OVERVIEWDB-D6-STAGE-8-IMPLEMENTATION.md) | Developers | D6 Stage 8 measurement harness, defect corrections, and invariant audit |
| [overviewdb/OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md](overviewdb/OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md) | Developers | D6 Stage 8 measured performance, soak, verification counts, and CONDITIONAL PASS verdict |

## Shared library

| Document | Contents |
|---|---|
| [common/README.md](common/README.md) | What Common owns vs application hosts |
| [common/architecture.md](common/architecture.md) | Common boundaries |
| [common/configuration.md](common/configuration.md) | Shared configuration helpers |
| [common/ArticleRecord.md](common/ArticleRecord.md) | Canonical article envelope |
| [common/systemd-host-abstraction.md](common/systemd-host-abstraction.md) | **Proposal only** — Storage vs BackFiller systemd stacks |

## Common ownership vs Reader/Transit duplication

`VectorNNTPD.Common` holds genuinely shared infrastructure (ACME, Cloudflare, NntpDB sessions, article parse/`ArticleRecord`, RabbitMQ connection lifecycle, Redis connection lifecycle, gzip logging sinks, cache-fleet wire contracts). It is **not** an NNTP server library.

ReaderService and TransitService each embed a full NNTP server implementation (session, commands, listeners, PostFilter, Redis session/history policy, ingestion, …). ~527 corresponding source files differ only by namespace (`VectorNNTPD.ReaderService` vs `VectorNNTPD.TransitService`); a small set differs by role (hosting registration, CAPABILITIES, MODE gating). That duplication is intentional so neither host depends on the other and Common does not become a relocated monolith. There is **no** `VectorNNTPD.NntpServer` project.

## Standards and schema

| Path | Contents |
|---|---|
| [standards/rfcs/](standards/rfcs/) | Local NNTP / Usenet RFC text library |
| [standards/spamd/](standards/spamd/) | SPAMC/SPAMD protocol text (Reader PostFilter) |
| [standards/haproxy/](standards/haproxy/) | PROXY protocol reference |
| [standards/pgpverify/](standards/pgpverify/) | INN pgpverify format notes |
| [schema/](schema/) | NntpDB SQL for Transit / PostFilter / `account_art_type` — see [schema/README.md](schema/README.md) |

## Historical / upstream NNTPD reference

| Document | Topic |
|---|---|
| [reference/upstream-nntpd/commands.md](reference/upstream-nntpd/commands.md) | Monolith NNTPD command inventory (provenance) |
| [reference/upstream-nntpd/postfilter.md](reference/upstream-nntpd/postfilter.md) | PostFilter operator guide (applies to Reader PostFilter behaviour) |

For live VectorNNTPD wire behaviour prefer [nntpd-reader-transit.md](nntpd-reader-transit.md), [storage-nntp-feed.md](storage-nntp-feed.md), and [architecture.md](architecture.md).

## Agent and contribution docs (repository root)

| Document | Contents |
|---|---|
| [../AGENTS.md](../AGENTS.md) | Cursor agent entry point |
| [../CONTRIBUTING.md](../CONTRIBUTING.md) | Contribution guidance |
| [../SECURITY.md](../SECURITY.md) | Security reporting |
| [../CODE_OF_CONDUCT.md](../CODE_OF_CONDUCT.md) | Conduct |

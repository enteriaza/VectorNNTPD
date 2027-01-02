# OverviewDB reassessment: single-copy production architecture

**Date:** 2026-12-24
**Status:** Assessment complete. Implementation follows this document.

## Why this reassessment exists

Phases 1–4 lived under `.artifacts/overviewdb-feasibility-20261223/` because OverviewDBService did not exist and repository rules forbid another shared project beside `VectorNNTPD.Common`. Phases 3 and 4 then added replication, ownership epochs, etcd, and TLS replica transport. Replication was never an original requirement. The production architecture is a single-copy, locally durable storage service.

This document records the revised architecture, what is reused, what is discarded, and the implementation plan. It is the required assessment before production-project work.

## Revised architecture

- OverviewDB is a persistent local storage service.
- Each newsgroup belongs to one ownership partition. That assignment is placement metadata, not a distributed consensus protocol.
- Each partition has one authoritative local writer and one authoritative local durable log.
- The partition log is the source of truth for accepted ingestion.
- Live and historical ingestion use the same logical contract.
- A producer acknowledgement means the expanded records are durable on that local log, producer-sequence state is durable, and exact duplicates have been recognised.
- Duplicate delivery is idempotent. Gaps, regressions, and overflow are rejected.
- Article numbers are assigned locally. Historical finalisation assigns chronological numbers before publication. After launch, new records receive the next number in durable log order.
- Serving records and identity indexes are derived from the authoritative log.
- There is no primary/replica pair, no ownership epoch, no lease, no promotion, and no second-machine acknowledgement.

Backup and disaster recovery remain operational concerns outside this commit protocol.

## Inspection findings

### Solution and conventions

- Solution: `VectorNNTPD.slnx`. Production projects live under `src/`, tests under `tests/`. CI requires every `.csproj` under those trees to be in the solution.
- Builds are x64 Release. Test projects use xunit.v3 on VSTest. Service test projects suppress `CS1591` and `xUnit1051`.
- Existing hosts are Native AOT workers. OverviewDB is not yet integrated with Reader, Transit, RabbitMQ, or systemd. This work establishes the service and its API; it does not add OverviewDB to the current four-package AOT publish matrix.
- Permanent documentation belongs in `docs/`. The new OverviewDB documents are therefore written under `docs/overviewdb/`.

### Phase 1 — retain

Reusable without format changes:

- Ingestion batch versions 1 and 2, CRC-32C, exact Message-ID octets, historical Date octets, live canonical timestamps
- OVLG log header, frame, and payload codecs
- Identity, sparse, serving, and manifest codecs
- Golden vectors and contract tests

Namespace changes only, from `OverviewDb.Contracts` to `VectorNNTPD.OverviewDbService.Contracts`.

### Phase 2 — retain, with one narrowing

Reusable:

- Single-writer durable append log
- Group commit, `Flush(true)`, segment rollover
- Torn-tail truncation versus fail-closed complete corruption
- Cancellation before versus after acceptance
- Process-kill recovery of a durable prefix

`AppendAssignedAsync` was added so a replica could persist a primary-assigned `log_seq`. Production OverviewDB has no replica. The assigned-append path is not part of the production commit API. The writer continues to assign `log_seq` locally.

### Phase 3 — extract local durability, discard replication

Keep the local ideas, not the replica protocol:

- Producer-sequence tracking and idempotent retry of the last accepted range
- Exact retry CRC check
- Durable sidecar replacement

Discard:

- `ReplicatedPrimary`, `ReplicaNode`, replica transports
- Dual-copy watermark and replica confirmation
- `FileOwnershipAuthority`, epochs, leases, promotion
- Assigned replica append as a production commit requirement

### Phase 4 — discard

Discard entirely:

- etcd ownership authority
- TLS/`OVNW` replication transport
- Mutual-TLS node certificates for replication
- Promotion coordinator and node host replication processes
- Distributed fencing, catch-up, and repair
- Phase 4 tests and benchmarks

### Serving and catalogue

Phase 1 defined serving and index codecs. No production catalogue, finalisation, or lookup implementation existed. Those components are new work on top of the migrated codecs and log.

Zstandard compression of serving blocks remains a later packaging step. This establishment stores overview records and identity indexes derived from the log. It does not claim the earlier compressed-corpus capacity numbers.

## Discarded components

- Primary/replica roles and replica directories
- etcd, leases, epochs, fencing, promotion, failover
- Replica catch-up and repair
- Dual-node commit and replica acknowledgements
- `OVNW` and replication TLS
- Replication metrics, options, tests, and benchmarks
- Any production dependency on `.artifacts/overviewdb-feasibility-20261223/`

## Unresolved questions

- Reader/Transit integration and the Common `OverviewArticleV1` protobuf handoff are out of scope here.
- Historical provider import is out of scope.
- Native AOT packaging, systemd, and operator configuration for OverviewDbService wait until the service is integrated.
- Compressed serving-segment publication and Bloom filters are not required to establish the local store.
- SX hardware capacity numbers remain deferred.

## Implementation plan

1. Create `src/VectorNNTPD.OverviewDbService` and `tests/VectorNNTPD.OverviewDbService.Tests`.
2. Add both projects to `VectorNNTPD.slnx`.
3. Migrate Phase 1 codecs, golden vectors, and contract tests.
4. Migrate the Phase 2 log, recovery, and log tests, dropping replica-only assigned-append as a production requirement.
5. Implement a single-copy partition writer: expand newsgroups, enforce producer sequences, exact-deduplicate on `(group_id, Message-ID)`, append durably, persist producer state, acknowledge.
6. Implement catalogue finalisation, post-launch numbering, identity index construction, and lookup by article number and Message-ID.
7. Add a minimal host that can open configured storage. Do not add NNTP or RabbitMQ listeners.
8. Write the single-copy architecture, storage, ingestion, recovery, and implementation documents.
9. Mark Phase 3/4 artifact reports as discarded experimental work and remove replication source from the feasibility tree.
10. Build, test, format, and measure the production implementation.

## Central rule

OverviewDB is a single-copy, locally durable storage service. Distributed replication is not part of the production architecture.

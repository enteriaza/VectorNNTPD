# OverviewDB D6 Stage 8 — Performance, reliability and acceptance design

**Date:** 2026-12-25
**Status:** Stage 8 design recorded against the completed Stage 1–7 contracts. The project owner authorised Stage 8 implementation on 2026-12-25. Implementation and the **CONDITIONAL PASS** verdict are recorded in [`OVERVIEWDB-D6-STAGE-8-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-8-IMPLEMENTATION.md) and [`OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md`](OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md). D8 remains unauthorised. This stage does not invent throughput or latency targets.

Authoritative contracts:

- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md) — section 4.9
- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md)
- [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md)

This document records the Stage 8 measurement and acceptance contract. Historical Stage 1–7 records are unchanged.

## Objective

Establish measured evidence for locator write and lookup cost, OVDL RPC behaviour, full membership publication, group-less lookup, memory, soak stability, failure handling, and operational diagnosability. Acceptance is not based on unit-test counts alone.

Measured results are reported separately from estimates. No unmeasured production-capacity claim is made.

## Harness placement

OverviewDB already measures production code through process CLI switches (`--bench`, `--bench-matrix`, `--bench-linger`, `--bench-production`). Those switches are not discovered by ordinary `dotnet test` and are not Coverlet-instrumented test projects.

Stage 8 follows that convention:

- `--bench-d6` measures locator, OVDL, publication, lookup, memory, rebuild and movement.
- `--soak-d6` runs a sustained production-host workload.

Both write machine-readable results under `.artifacts/`. They do not change production defaults, ACK semantics, or durability.

Live MySQL workloads run only when `VECTORNNTP_NNTPDB_INTEGRATION` or `ConnectionStrings__NntpDB` is set. They use isolated UniqueId newsgroups and restore the shared lab locator seed afterwards.

## Workloads

Local locator store, no MySQL:

- insert, identical retry, conflict, exact lookup, one-membership lookup, cross-post lookup
- recovery, multi-segment logs, sustained append, mixed lookup/append
- sizes chosen for this machine and reported as executed

OVDL loopback:

- upsert, identical retry, Message-ID lookup, export paging, concurrent clients, multiple shards
- connection establishment is included because `OverviewLocatorRpcClient` opens a new TCP connection per call
- loopback results are not remote-network results

Live production paths, when MySQL is configured:

- full partition-plus-locator membership ACK
- publisher journal `Committed`
- group-less lookup including partition verification
- rebuild and movement duration
- process soak of the production host

## Reliability and correctness

Stage 8 reuses Stage 2–7 failure tests and adds remaining concurrency and fail-closed cases. Failure tests assert that unavailable or indeterminate outcomes never become `Durable`, `AlreadyPresent`, `NotFound`, `Committed`, or `LogicalCompleted`.

## Operational readiness

OverviewDB currently records process-wide counters and structured logs. It does not export Prometheus metrics. Stage 8 documents that limitation. It does not add a new observability stack.

## Acceptance verdicts

- **PASS — D6 accepted** only if correctness, reliability and measured evidence satisfy the Stage 8 contract without a critical defect.
- **CONDITIONAL PASS** if no critical correctness defect remains, but documented limitations prevent unrestricted production use.
- **FAIL — D6 not accepted** if a critical correctness, durability, ownership or recovery invariant is not established.

Backup/restore remains a production-ingest prerequisite under the accepted D0 decisions.

## Out of scope

D8 Reader query aggregation, NNTP `OVER`, partition movement or split, hash or bucket redesign, replication, TLS/mTLS, and any later roadmap stage.

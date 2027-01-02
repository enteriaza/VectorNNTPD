# OverviewDB D6 Stage 8 — Performance, reliability and acceptance implementation

**Date:** 2026-12-25
**Status:** Stage 8 is implemented under the 2026-12-25 project-owner authorisation. D8 remains unauthorised. The acceptance verdict is recorded in [`OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md`](OVERVIEWDB-D6-STAGE-8-ACCEPTANCE.md). NNTP `OVER <message-id>`, Reader distributed query, partition movement or split, replication, and TLS/mTLS are unchanged.

Authoritative contracts:

- [`OVERVIEWDB-D6-STAGE-8-DESIGN.md`](OVERVIEWDB-D6-STAGE-8-DESIGN.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md) — section 4.9
- [`OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-7-IMPLEMENTATION.md)

Historical Stage 1–7 audit and implementation records are unchanged.

## What Stage 8 implements

Stage 8 measures the completed D6 locator subsystem, runs a process-level soak against the production OverviewDB host, exercises remaining concurrency cases, audits the D6 invariants, and corrects genuine defects found during acceptance.

Measurement is invoked only through the existing OverviewDB process CLI:

```text
VectorNNTPD.OverviewDbService --bench-d6 [outputDirectory]
VectorNNTPD.OverviewDbService --soak-d6 [outputDirectory] [durationSeconds]
```

Ordinary `dotnet test` does not run these switches. Coverlet does not instrument them. Results are written under `.artifacts/`. Live MySQL workloads use UniqueId-range newsgroups and restore the shared lab locator seed afterwards. Connection strings are not written to reports.

## Defects corrected

### Windows sidecar replace during sequential locator inserts

`DurableFileStore.WriteAtomic` replaced an existing sidecar with `File.Move(..., overwrite: true)`. Under sequential locator inserts that replace failed with `UnauthorizedAccessException`. The store then failed closed. A 2,000-insert regression reproduced the failure.

The replace path now uses `File.Replace` when the destination exists, with a bounded retry on transient sharing failures. A persistent failure still fails closed. `SequentialInserts_ReplaceSidecarWithoutWriterFailure` covers 2,000 sequential inserts.

### Partition serving-index rebuild raced with lookup

A process-level soak observed a durable membership as partition `ConfirmedAbsent`, then `Present` again, while concurrent publication rebuilt the partition serving index. `LocalServingIndex.Rebuild` cleared `_byGroup` and `_logSeqByNumber` in place before publishing the new identity array. A concurrent `TryGetByMessageId` could skip every identity candidate whose log-sequence map had already been cleared and report the membership absent.

Membership lookup maps a missing partition hit to `ConfirmedAbsent`. Group-less lookup maps that partition status to `Indeterminate`, so the Stage 5 path remained fail-closed. The partition lookup contract itself was still violated: only `ConfirmedAbsent` permits a new ingest attempt.

`LocalServingIndex` now rebuilds a complete snapshot and publishes it atomically. Concurrent queries observe either the previous complete index or the new complete index. Group-name and membership-assignment maps used by concurrent lookup are concurrent dictionaries so a lookup during first-group registration or assignment persistence cannot observe a torn dictionary.

`ConcurrentLookupDuringIngest_NeverReportsADurableIdentityAbsent` keeps one durable Message-ID visible while later ingest rebuilds the serving index.

## Harness findings that were not production defects

- Conflict article numbers that added one to `ulong.MaxValue` wrapped to zero. The harness now uses `n - 1`.
- OVDL upsert reused Message-IDs from overlapping seeds, so later calls were `AlreadyPresent` or conflict. The harness now uses unique IDs.
- `ExportMemberships` ran before publication and returned partition unavailability. Export now runs after publication.
- Unconstrained and 80/100 ms paced soaks exhausted the Windows dynamic TCP port range because `OverviewLocatorRpcClient` and `OverviewMembershipRpcClient` open a new connection per call. Those failures were `SocketException`, not false `NotFound`. The passing soak uses a connection rate this machine can sustain for 180 seconds.

## Measurement coverage

`--bench-d6` measures:

- local locator insert, identical retry, conflict, one-membership lookup, cross-post lookup, missing lookup
- recovery, multi-segment logs, sustained append, mixed lookup and append
- OVDL connect, upsert, identical retry, lookup, concurrent lookup, second-shard lookup, export
- journal queue admission separately from durable membership ACK
- single-group ACK, two-group fan-out, already-present retry, four concurrent producers
- group-less lookup for one membership, cross-post, missing, concurrent, and sealed predecessor
- rebuild duration and movement duration

`--soak-d6` starts the real OverviewDB production process and runs mixed publication, OVDL lookup, and group-less verification. It samples child working set, handles, CPU time, and data-directory size.

## Reliability and concurrency coverage

Stage 8 reuses Stage 2–7 failure tests and adds:

- concurrent conflicting locator upserts
- concurrent lookup during identical locator upserts
- concurrent fenced identical and conflicting upserts
- lookup while a fenced shard is quiescing
- concurrent partition lookup during ingest rebuild

Failure tests continue to assert that unavailable or indeterminate outcomes never become `Durable`, `AlreadyPresent`, `NotFound`, `Committed`, or `LogicalCompleted`.

## Invariant audit

Source review of the completed D6 path found:

1. Partition records remain membership and article-number authority.
2. Locator references remain derived.
3. MySQL primary remains placement and ownership authority. Catalogue comments state that no last-known-good ownership snapshot is retained.
4. One writable locator owner exists per shard through catalogue ownership plus `writer.ovlk` and `overviewdb:l:{shardId}`.
5. Partition named locks and locator named locks remain separate.
6. Locator article numbers remain `ulong`.
7. Exact Message-ID octets remain identity. `LocatorHash` comments state that collisions never merge identity.
8. Bucket mapping remains the 65,536 virtual-bucket map.
9. Membership ACK waits for locator durability and a final partition-fence confirmation.
10. Journal `Committed` follows that ACK.
11. Group-less lookup verifies every returned membership. Partition `ConfirmedAbsent` maps to `Indeterminate`.
12. Rebuild restores `Open` only after fenced verification. Movement switch is the catalogue linearisation point.
13. No replication or consensus infrastructure was added.

## Operational readiness

OverviewDB records process-wide in-memory counters for locator RPC, locator lookup, group-less lookup, rebuild, and movement. Labels do not include Message-ID, article number, producer identity, or partition identity. The service does not export Prometheus metrics, so this stage does not add PromQL examples.

Membership and fan-out Information logs still include Message-ID hex and newsgroup hex. Locator and group-less logs omit Message-IDs. Per-RPC Information logging produced large host logs during soak.

## Out of scope

D8 Reader query aggregation, NNTP `OVER`, partition movement or split, hash or bucket redesign, replication, TLS/mTLS, and later roadmap stages are not implemented.

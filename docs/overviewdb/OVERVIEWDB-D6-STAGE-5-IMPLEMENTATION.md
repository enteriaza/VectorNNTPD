# OverviewDB D6 Stage 5 — Group-less Message-ID resolution

**Date:** 2026-12-24
**Status:** Stage 5 is implemented under the 2026-12-24 project-owner authorisation. Stage 6 and later stages remain unauthorised. D6 remains incomplete. Rebuild, movement, NNTP `OVER <message-id>`, Reader distributed query, replication, and TLS/mTLS are unchanged.

Authoritative contracts:

- [`OVERVIEWDB-D6-STAGE-5-DESIGN.md`](OVERVIEWDB-D6-STAGE-5-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-4-IMPLEMENTATION.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)

This document records what Stage 5 actually implemented. Historical Stage 1–4 audit reports are unchanged.

## Scope

Stage 5 implements:

- group-less Message-ID resolution returning every verified membership
- exact-identity locator lookup from the existing derived Message-ID index
- `OVDL` version 1 `LookupMessageId`
- live locator ownership and advertised-endpoint resolution
- live partition owner and membership verification
- cross-post aggregation and complete/incomplete failure semantics
- lookup metrics and tests

Stage 2 `LocatorShardStore` remains the local durable locator store. Stage 3 catalogue ownership, bucket mapping, shard lifecycle, endpoint registration, and source-IP allowlisting remain the live placement authority. Stage 4 membership ACK still waits for locator durability.

## Store lookup

`LocatorShardStore.Lookup` continues to use the derived `_byMessageId` index rebuilt from authoritative `*.ovll` records. It does not scan every log record. Results are independent copies ordered by canonical newsgroup octets, then `PartitionId`, then article number. Hash collisions never merge Message-ID identity.

The log and sidecar formats are unchanged. Stage 5 does not add snapshot or compaction.

## OVDL framing and operations

Magic `OVDL` (`0x4C44564F`), version `1`. Length-prefixed frames, little-endian integers, length-prefixed byte fields.

| Operation | Code | Stage 5 behaviour |
|---|---|---|
| UpsertConfirm | 1 | Unchanged Stage 4 write/confirm |
| LookupMessageId | 2 | Return every locator reference for one Message-ID on this shard |
| ExportMemberships | 3 | Rejected |
| CopyShard | 4 | Rejected |

Lookup request: shard identity, advisory owner and generation, `bucketId`, exact Message-ID octets.

Lookup response: status, shard identity, live generation, exact Message-ID octets, membership count, memberships, failure reason. Maximum memberships: 256. Maximum frame: 1,048,576 bytes.

Malformed, truncated, oversized, unsupported, and trailing frames fail closed. The listener returns a classified invalid response and does not crash. Source-IP allowlisting remains network admission only.

## Receiver and client

The receiver independently verifies:

- the requested bucket maps to the local shard
- the shard is locally owned and lookup-serving
- the local store is available
- returned Message-ID octets match the request exactly

`Open`, `Copying`, and `Quiescing` may serve lookup hits. Confirmed absence requires `Open`. `Unavailable` and `Rebuilding` fail closed.

The client opens one TCP connection per call. Transport failure is `LocatorUnavailable` or `Indeterminate`, never `NotFound`. The client never reuses a last-known endpoint.

## Group-less API

`OverviewMessageIdLookup` is the production resolver. It is registered on the OverviewDB host as an in-process API. It is not an NNTP command.

Resolution order:

1. Reject invalid Message-ID octets.
2. Read the live bucket map, shard owner, generation, state, and advertised locator endpoint.
3. Query the local receiver or the live remote locator owner.
4. Reconfirm locator owner, generation, and bucket mapping.
5. Verify every locator reference against the live partition owner.
6. Return `Found` only when every membership is verified.

Sealed and drained predecessor partitions remain authoritative when they are still in the catalogue inventory. A locator reference whose partition cannot be verified produces an incomplete outcome, not a partial `Found` result.

## Metrics

Lookup counters record lookup count, outcomes, latency, returned membership count, and locator RPC failures. Labels never include Message-ID, newsgroup, article number, producer identity, or partition identity.

## Security

Source-IP allowlisting is network admission only. It is not cryptographic authentication. Stage 5 does not add TLS or mTLS. Locator and partition endpoints remain restricted to trusted internal networks. Protocol responses do not include filesystem paths.

## Performance

Lookup uses the in-memory Message-ID index and bounded request and response sizes. No Stage 5 latency or throughput measurement was taken. Existing OverviewDB ingest measurements are not locator-lookup measurements.

## Verification

Commands were run from the repository root after a Release x64 restore and build.

| Step | Failed | Passed | Skipped | Total |
|---|---:|---:|---:|---:|
| Release x64 build | 0 | succeeded | | |
| Locator store tests | 0 | 68 | 0 | 68 |
| OVDL protocol tests | 0 | 23 | 0 | 23 |
| Locator RPC tests, first run | 1 | 29 | 0 | 30 |
| Locator RPC tests, rerun | 0 | 30 | 0 | 30 |
| Group-less lookup and partition verification tests | 0 | 9 | 0 | 9 |
| Stage 4 membership ACK tests | 0 | 3 | 0 | 3 |
| Common journal and publication tests | 0 | 29 | 0 | 29 |
| Reader D5 integration tests | 0 | 28 | 0 | 28 |
| Transit D5 integration tests | 0 | 28 | 0 | 28 |
| OverviewDB live MySQL lookup and membership tests | 0 | 54 | 0 | 54 |
| Reader live MySQL publication | 0 | 2 | 0 | 2 |
| Transit live MySQL publication | 0 | 2 | 0 | 2 |
| Full OverviewDB suite, first run | 1 | 418 | 0 | 419 |
| Full OverviewDB suite, second run | 1 | 418 | 0 | 419 |
| Full OverviewDB suite, third run | 0 | 419 | 0 | 419 |
| Full Common suite | 0 | 1329 | 0 | 1329 |
| `git diff --check` | clean | | | |

Retained failures:

- Locator RPC first run failed `CatalogueFailure_IsNotNotFound` because the test marked the in-memory catalogue unavailable before building the lookup request. That was a test defect. The rerun passed 30 of 30.
- Full OverviewDB suite first and second runs failed `PartitionServingIndexTests.LargeRange_WalksOnlyTheRequestedWindow` with `UnauthorizedAccessException` during `File.Move` of `memberships.ovma`. Isolated rerun, catalogue-group rerun, and the third full-suite run passed. Stage 5 did not change the partition writer. The failure is classified as an environmental Windows file-lock race under suite load.

Power-loss durability is not claimed beyond the existing storage abstractions and tests.

## Out of scope

Stage 6 rebuild, shard movement, partition movement, rebalancing, replication, TLS/mTLS, NNTP `OVER`, `XOVER`, Reader distributed query integration, `CAPABILITIES` advertisement, and D8 are not implemented.

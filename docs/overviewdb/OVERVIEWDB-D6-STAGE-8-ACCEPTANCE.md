# OverviewDB D6 Stage 8 — Performance and acceptance report

**Date:** 2026-12-25
**Verdict:** **CONDITIONAL PASS**

D6 implementation of Stages 1–8 is complete. No remaining critical correctness, durability, ownership, or recovery defect was established after the Stage 8 corrections. Unrestricted production ingest remains blocked by documented operational limitations and by the D0 backup/restore prerequisite. D8 is not started.

Measured values below come from this machine. They are not throughput or latency targets. Loopback results are not remote-network results. Power-loss durability is not claimed beyond the existing storage abstractions and tests.

Raw evidence remains under gitignored `.artifacts/`:

- `.artifacts/overviewdb-d6-stage8-20261225-run3` — post-fix `--bench-d6`
- `.artifacts/overviewdb-d6-stage8-soak-20261225-final` — passing 180 s soak
- earlier failed soak and bench runs are retained beside those directories

## Environment

| Item | Value |
|---|---|
| Machine | CHRIS-PC |
| CPU | 12th Gen Intel Core i9-12900KF, 16 cores, 24 logical processors |
| RAM | 34,186,448,896 bytes |
| OS | Microsoft Windows 11 Enterprise 10.0.26200 |
| .NET SDK / runtime | SDK 10.0.405, runtime 10.0.16, `global.json` SDK 10.0.401 with `latestFeature` roll-forward |
| Build | Release x64 |
| Workspace storage | C: NTFS on NVMe `MKNSSDVT4TB-D8` |
| MySQL | 8.0.41, host label AMNESIAC |
| Network | IPv4 loopback. Dynamic TCP ports start at 49152, count 16384 |
| Live catalogue | `ConnectionStrings__NntpDB` set. `VECTORNNTP_NNTPDB_INTEGRATION` unset |

Remote hosts and network shaping were unavailable. No remote-network throughput or latency is claimed.

## Commands

```text
dotnet restore VectorNNTPD.slnx -p:Platform=x64
dotnet build VectorNNTPD.slnx --configuration Release -p:Platform=x64 --no-restore
dotnet src/VectorNNTPD.OverviewDbService/bin/x64/Release/net10.0/VectorNNTPD.OverviewDbService.dll --bench-d6 .artifacts/overviewdb-d6-stage8-20261225-run3
dotnet src/VectorNNTPD.OverviewDbService/bin/x64/Release/net10.0/VectorNNTPD.OverviewDbService.dll --soak-d6 .artifacts/overviewdb-d6-stage8-soak-20261225-final 180
```

## Workloads

Local store sizes: 1,000 / 5,000 / 20,000 memberships, plus 400 memberships across 11 segments. Message-IDs vary among short, medium, and longer tokens. Newsgroups cycle through `alt.test`, `alt.binaries.multimedia`, and `comp.os.linux.networking.questions`. Article numbers include values above `long.MaxValue` and near `ulong.MaxValue`.

Live publication uses the full partition-plus-locator durability boundary and publisher journal `Committed`. Group-less lookup uses catalogue bucket mapping, OVDL lookup, and partition verification.

Soak duration 180 s. Two producers, two OVDL lookup workers with 200 ms pacing, one group-less worker with 250 ms pacing, two UniqueId groups, fan-out every third article. Loopback only.

## Locator store results

`LocatorShardStore.Lookup` uses the derived Message-ID index and does not scan the complete log.

| Workload | Size | ops/s | median ms | p95 ms | p99 ms | max ms | alloc/op |
|---|---:|---:|---:|---:|---:|---:|---:|
| insert | 1,000 | 458.6 | 2.080 | 2.568 | 3.204 | 20.305 | 6,078 B |
| insert | 5,000 | 456.4 | 2.034 | 2.473 | 4.008 | 34.099 | 5,989 B |
| insert | 20,000 | 457.1 | 2.044 | 2.458 | 3.676 | 31.334 | 6,006 B |
| AlreadyPresent | 20,000 | 3,045,531 | 0.000 | 0.001 | 0.001 | 0.007 | 176 B |
| conflict | 20,000 | 486,618 | 0.002 | 0.002 | 0.003 | 0.024 | not usable |
| lookup one | 20,000 | 3,626,342 | 0.000 | 0.001 | 0.001 | 0.007 | 208 B |
| lookup cross-post | 20,000 | 3,162,055 | 0.000 | 0.001 | 0.001 | 0.010 | 480 B |
| lookup missing | 20,000 | 7,587,253 | 0.000 | 0.000 | 0.000 | 0.004 | 0.02 B |
| multi-segment insert | 400 | 442.2 | 2.097 | 2.700 | 4.170 | 18.780 | 6,529 B |
| sustained append 8 s | n/a | 446.2 | 2.025 | 2.525 | 9.335 | 33.012 | not captured |
| mixed lookup/append 8 s | n/a | 1,339.4 | 0.002 | 2.309 | 2.861 | 44.100 | not captured |

Insert throughput is about 40.5 KB/s of estimated record bytes at the measured sizes. Recovery duration was 9.2 ms / 15.3 ms / 63.2 ms at 1,003 / 5,003 / 20,003 memberships. Open-index managed heap was 0.84 MB / 3.31 MB / 12.8 MB. Eight open/close cycles left handles unchanged at 270.

Conflict allocation counters were empty because that loop throws on the expected identity conflict.

## OVDL loopback results

`OverviewLocatorRpcClient` opens a new TCP connection per call. Connection establishment median was 0.082 ms on loopback.

| Workload | completed | ops/s | median ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|
| upsert | 200 | 65.0 | 15.557 | 18.244 | 23.717 | 32.314 |
| identical retry | 200 | 99.2 | 9.983 | 11.893 | 14.643 | 15.619 |
| lookup | 200 | 189.6 | 5.132 | 6.195 | 6.726 | 13.913 |
| lookup, 8 clients | 200 | 531.8 | 7.425 | 12.073 | 210.501 | 252.643 |
| lookup, second shard | 40 | 259.5 | 3.799 | 4.465 | 4.927 | 4.927 |
| ExportMemberships, 181 memberships | 1 | n/a | 13.266 | 13.266 | 13.266 | 13.266 |
| lookup after same-host movement | 40 | 192.3 | 5.119 | 5.972 | 6.449 | 6.449 |

Concurrent 8-client lookup showed a long tail: p99 210.5 ms, max 252.6 ms. Allocation counters on asynchronous RPC loops are unusable because `GC.GetAllocatedBytesForCurrentThread()` is not valid across thread hops; some values were negative.

## Membership publication results

Queue admission is reported separately from durable ACK. NNTP `240` and TAKETHIS `239` remain queue admission and are not OverviewDB durable completion.

| Workload | completed | ops/s | median ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|
| journal queue admission | 1 | 30.8 | 32.450 | 32.450 | 32.450 | 32.450 |
| durable ACK, one group | 80 | 7.61 | 128.275 | 142.663 | 292.229 | 292.229 |
| durable ACK, two-group fan-out | 40 | 3.88 | 253.435 | 276.511 | 331.300 | 331.300 |
| AlreadyPresent retry | 20 | 61.7 | 16.179 | 18.679 | 19.276 | 19.276 |
| four concurrent producers | 60 | 15.6 | 253.326 | 314.045 | 337.064 | 337.064 |

The measured path includes partition append, partition durability and fencing, MySQL owner resolution, locator confirmation, final partition-fence confirmation, membership ACK, and journal `Committed`.

## Group-less lookup results

| Workload | completed | ops/s | median ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|
| one membership | 80 | 63.1 | 15.605 | 20.751 | 29.248 | 29.248 |
| cross-post | 80 | 43.3 | 22.713 | 26.992 | 29.158 | 29.158 |
| missing | 80 | 94.8 | 10.409 | 12.675 | 13.806 | 13.806 |
| concurrent 8 | 160 | 144.6 | 44.415 | 78.742 | 167.380 | 186.231 |
| sealed predecessor | 40 | 63.3 | 15.567 | 16.845 | 19.067 | 19.067 |

These figures include catalogue lookup, locator RPC, and partition verification. They are not in-memory index timings.

## Rebuild and movement

One shard rebuild completed in 634 ms with 2 partitions and 2 references. One shard movement completed in 602 ms with 2 records on the same host. These sizes are small. They do not establish rebuild or movement duration for large shards.

## Memory and capacity interpretation

Measured physical evidence:

- 20,003 memberships used 12.8 MB managed heap for the open local index.
- A production host that opened all 256 shards started the soak near 87 MB working set and ended near 102 MB.
- Soak handle count settled near 1,160 after warmup and did not grow without bound.
- Eight local open/close cycles did not leak handles.

These measurements do not establish a physical record ceiling for one shard. The theoretical unsigned 64-bit article-number range and 70-billion-record logical newsgroup capacity are not a claim that one physical locator shard can hold that many records. Larger deployments still need more physical shards. A linear extrapolation from 12.8 MB / 20,003 memberships is an estimate only and was not measured.

## Soak results

Passing run: 2026-12-24T22:51:52Z to 22:55:03Z.

| Workload | completed | failed | ops/s | median ms | p95 ms | p99 ms | max ms |
|---|---:|---:|---:|---:|---:|---:|---:|
| publication | 1,327 | 0 | 6.95 | 232.915 | 433.671 | 479.361 | 589.711 |
| OVDL lookup | 1,657 | 0 | 8.68 | 10.399 | 16.321 | 19.436 | 202.581 |
| group-less verification | 648 | 0 | 3.39 | 18.138 | 26.179 | 29.237 | 54.998 |

Retries: 0. Working set 87.5 MB to 102.3 MB, stable near 97–102 MB after the first minute. Handles 1,117 to 1,157; warmup sample 1,174. Data directory grew from 56 KB to 11.3 MB. Process CPU time ended at 35.6 s over 176 s of samples. No stalled producer, deadlock, or repeated reopen was observed.

Failed soaks retained:

- Unconstrained 180 s soak: Windows ephemeral-port exhaustion.
- Diagnostic 40 s soak: TIME_WAIT filled 16,216 of 16,384 ports.
- Paced 80/100 ms soak: 4 group-less failures. One diagnostic capture showed post-publish `ConfirmedAbsent` that later returned `Present`. That defect is corrected.
- Post-fix 180 s soak at the earlier paced rate: 1 lookup and 2 group-less `SocketException` failures from remaining port pressure. Fail-closed transport errors, not false absence.

## Failure and concurrency results

Sequential Stage 2–7 suites, Stage 8 concurrency tests, live MySQL tests, Reader OverviewDB tests, and Transit OverviewDB tests passed. Live tests ran because `ConnectionStrings__NntpDB` was set. None of those sequential suites skipped.

The first full OverviewDB suite failed `InterruptedRebuild_RemainsUnavailableUntilRetry(checkpointValue: 2)` with retry status `Failed` instead of `Completed`. Isolated reruns passed 11/11 five times. The full suite rerun passed 525/525. The initial failure is retained and classified as an unreproduced race or environmental failure, not as a demonstrated rebuild-authority defect.

## Verification counts

| Step | Result |
|---|---|
| Release x64 restore and build | succeeded, 0 warnings, 0 errors |
| Locator store | Passed 70, Failed 0, Skipped 0 |
| OVDL protocol and RPC | Passed 42, Failed 0, Skipped 0 |
| Membership publication and ACK | Passed 74, Failed 0, Skipped 0 |
| OverviewDB journal | Passed 4, Failed 0, Skipped 0 |
| Reader journal recovery | Passed 6, Failed 0, Skipped 0 |
| Transit journal recovery | Passed 6, Failed 0, Skipped 0 |
| Group-less lookup | Passed 21, Failed 0, Skipped 0 |
| Rebuild | Passed 41, Failed 0, Skipped 0 |
| Movement | Passed 52, Failed 0, Skipped 0 |
| Catalogue and fencing | Passed 74, Failed 0, Skipped 0 |
| Reader OverviewDB | Passed 36, Failed 0, Skipped 0 |
| Transit OverviewDB | Passed 36, Failed 0, Skipped 0 |
| Live OverviewDB MySQL | Passed 100, Failed 0, Skipped 0 |
| Live Reader publication | Passed 2, Failed 0, Skipped 0 |
| Live Transit publication | Passed 2, Failed 0, Skipped 0 |
| Concurrency and serving index | Passed 35, Failed 0, Skipped 0 |
| `--bench-d6` run3 | exit 0, all recorded workloads 0 failures |
| `--soak-d6` final 180 s | exit 0 |
| Full OverviewDB first run | Failed 1, Passed 524, Skipped 0, Total 525 |
| Full OverviewDB rerun | Passed 525, Failed 0, Skipped 0 |
| Full Common | Passed 1,329, Failed 0, Skipped 0 |
| `git diff --check` | exit 0 |

## Remaining limitations and blockers

- Backup/restore remains a production-ingest prerequisite under the accepted D0 decisions.
- Connection-per-call OVDL and OVDM RPC can exhaust Windows ephemeral ports under unconstrained loopback concurrency.
- OverviewDB has no Prometheus export. Operators currently use process counters and logs.
- Membership and fan-out Information logs include Message-ID hex.
- Remote-host and shaped-network performance were not measured.
- Locator RPC has no TLS/mTLS. Source-IP allowlisting is not cryptographic authentication.
- Soak duration was 180 seconds.
- Rebuild and movement durations were measured only for two-membership shards.
- Allocation counters on asynchronous RPC and publication loops are not reliable.
- This report does not claim Reader, Transit, Storage, or BackFiller production readiness.

## Readiness distinction

| Question | Answer |
|---|---|
| D6 implementation completion | Stages 1–8 are implemented |
| D6 technical acceptance | **CONDITIONAL PASS** |
| Production readiness for ingest | Not ready. Backup/restore remains required, and the operational limitations above remain |
| Readiness for D8 Reader integration | D6 locator contracts can be used as the D8 foundation after a separate D8 authorisation. D8 is not started |

D8 was not started.

# OverviewDB D6 Stage 2 — Independent F12/F13 re-audit

**Date:** 2026-12-24
**Auditor role:** Independent, read-only re-audit after the reported F12/F13 correction.
**Verdict:** **PASS — READY FOR STAGE 3**

This audit inspects the current local locator shard store after the reported rollover fail-closed correction. It does not implement fixes and does not start Stage 3. A PASS records that Stage 2 local-store acceptance criteria for this re-audit are met. It is not itself authorisation to begin Stage 3.

The previous follow-up audit remains [`OVERVIEWDB-D6-STAGE-2-FOLLOW-UP-AUDIT.md`](OVERVIEWDB-D6-STAGE-2-FOLLOW-UP-AUDIT.md) and returned **FAIL — NOT READY FOR STAGE 3**. The implementation document is a claim to verify, not evidence.

---

## 1. Audit verdict

**PASS — READY FOR STAGE 3**

F12 and F13 are corrected in the current source. Independent reproduction of the original header-flush failure now shows:

- the triggering upsert throws `LocatorShardException` with the injected `IOException` as the inner exception
- subsequent lookup and upsert throw `LocatorShardException` and require reopen
- no `ObjectDisposedException` is observed
- after dispose, reopen recovers the previously committed membership

F1, F2, and F3 remain corrected. No new P0, P1, or P2 locator defect was found.

The first complete OverviewDB test run failed one unrelated catalogue concurrency test. Isolated reruns and a second complete run passed. That flake is recorded below and is not a locator regression.

---

## 2. Repository baseline and working-tree state

| Item | Value |
|---|---|
| Branch | `overviewdb` |
| HEAD | `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c` |
| Staged changes | None |
| Working tree | Dirty. D1–D5 tracked modifications remain. OverviewDB, locator, Common membership, Reader/Transit OverviewDB, tests, and `docs/overviewdb/` remain untracked or previously modified as in the existing D6 work |

HEAD matches the expected Stage 2 baseline. Existing dirty D1–D5 and D6 work was left untouched.

Prior independent records were not modified:

| File | SHA-256 |
|---|---|
| `docs/overviewdb/OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION-AUDIT.md` | `31EE40D63F40B16EA173A87B7DC37DB760CAC7E523E3513A0DA1366718D64B73` |
| `docs/overviewdb/OVERVIEWDB-D6-STAGE-2-FOLLOW-UP-AUDIT.md` | `7FF6D60D9B689B168D9B8AF1E0EFD7BEA3C24CC4F8116627B3806C4A637CC210` |
| `docs/overviewdb/OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md` | `55244939BDE96C35FB95F2EEB93051E71661C22D4632EC94280586CA642F2DF1` |

The original Stage 2 audit LastWriteTimeUtc remains 2026-12-24 11:38:49. The follow-up audit LastWriteTimeUtc remains 2026-12-24 11:55:04.

---

## 3. Scope and files inspected

Production:

- `src/VectorNNTPD.OverviewDbService/Locator/LocatorShardStore.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorSegmentRecovery.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorMembershipReference.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorShardException.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorShardOptions.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorLogCodec.cs`
- `src/VectorNNTPD.OverviewDbService/Log/IDurableStorage.cs`
- `src/VectorNNTPD.OverviewDbService/Log/PlatformDurableStorage.cs`
- `src/VectorNNTPD.OverviewDbService/Log/ExclusiveWriterLock.cs`
- `src/VectorNNTPD.OverviewDbService/Catalogue/DurableFileStore.cs`

Tests:

- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardRolloverFailureTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardDirectoryTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardRecoveryTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardIdentityTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardRotationTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardCrashWindowTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardWriterExclusivityTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorTestSupport.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Catalogue/PartitionConcurrencyTests.cs` (only to classify the unrelated complete-suite failure)

Documents used as claims or historical records, not as proof:

- `docs/overviewdb/OVERVIEWDB-D6-STAGE-1-DESIGN.md`
- `docs/overviewdb/OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md`
- `docs/overviewdb/OVERVIEWDB-D6-STAGE-2-FOLLOW-UP-AUDIT.md`

Independent probes were executed from `%TEMP%\overviewdb-f12-reaudit-probe`, outside the repository.

---

## 4. F12/F13 findings and evidence

### 4.1 Writer failure state

`CommitNew` now invokes `Rollover` inside a `try`/`catch` and calls `MarkWriterFailed` (`LocatorShardStore.cs` lines 452–461). Ordinary append and sidecar failures use the same method (`LocatorShardStore.cs` lines 476–485).

`MarkWriterFailed` stores either the existing `LocatorShardException` or a wrapper whose inner exception is the original failure (`LocatorShardStore.cs` lines 578–584). `_failure` is the only failed-writer state. `ThrowIfUnavailableUnlocked` then rejects later lookup and upsert with `LocatorShardException` (`LocatorShardStore.cs` lines 759–764).

`UpsertAsync` returns `Inserted` only after `CommitNew` completes (`LocatorShardStore.cs` lines 225–226). A rollover throw cannot return `Inserted` or `AlreadyPresent`.

Independent header-flush reproduction:

- trigger: `LocatorShardException: The locator shard writer failed.`
- inner: `IOException: Injected header flush failure.`
- lookup: `The locator shard writer has failed and must be reopened.`
- later upsert: same fail-closed message
- no `ObjectDisposedException`

### 4.2 Stream and segment publication

`Rollover` (`LocatorShardStore.cs` lines 517–559):

1. Flushes the active stream while `_stream` still refers to it.
2. Sets `_stream = null` before `active.Dispose()`.
3. Creates the next segment and opens the replacement stream into a local.
4. Positions that stream, then publishes `_stream`, `_segmentId`, and `_segmentBytes`.

If flush fails, `_stream` still holds the open active stream and the store is failed. If a later step fails after the old stream is disposed, `_stream` is either unset or the newly opened stream, which the catch path disposes. The disposed old stream is not reused.

`DisposeAsync` still closes any remaining `_stream` and releases the writer lock (`LocatorShardStore.cs` lines 234–253). Rollover failure does not release the lock. Each repository rollover-failure test asserts that a second open fails with exclusive writer ownership before dispose, and that segment handles can be opened exclusively after dispose.

### 4.3 Original F12/F13 outcome

| Finding | Previous status | This re-audit |
|---|---|---|
| F12 P2: rollover I/O failure leaves a live store with a disposed append stream | Open | Corrected |
| F13 P3: rollover failure escapes as raw `IOException` | Open | Corrected |

---

## 5. Failure-boundary coverage matrix

| Boundary | Production path | Coverage | Evidence |
|---|---|---|---|
| 1. Active-segment flush | `Rollover` `FlushFile(active)` before dispose, lines 523–524 | Deterministic fault injection | `ActiveSegmentFlushFailure_FailsClosedAndReopensTheCommittedMembership`; independent probe |
| 2. Active-stream disposal | `active.Dispose()` after `_stream = null`, lines 525–527 | Source-level only | `FileStream.Dispose` is not on `IDurableStorage`. Failure would still enter the rollover catch and `MarkWriterFailed` |
| 3. Next-segment creation | `CreateSegment` `FileMode.CreateNew`, lines 625–629 | Deterministic leftover-file injection | `NextSegmentCreationFailure_FailsClosedAndReopenMatchesTheLeftoverFile`; independent probe |
| 4. Header write | `stream.Write(header)`, line 627 | Nearby seam, not an independent `Write` failure | `HeaderWriteFailure_FailsClosedWithoutRepairingThePartialNextSegment` truncates at the subsequent header flush |
| 5. Header flush | `options.Storage.FlushFile(stream)`, line 628 | Deterministic fault injection | `HeaderFlushFailure_FailsClosedAndRecoveryFollowsTheDurableNextSegment`; independent probe observed a leftover 64-byte header and successful reopen |
| 6. Log-directory flush | `FlushDirectory(logDirectory)`, line 631 | Deterministic fault injection | `DirectoryFlushFailure_FailsClosedAndReopensTheHeaderOnlyNextSegment` |
| 7. New append-stream open | `OpenAppendStream`, lines 533 and 567–568 | Deterministic exclusive-hold injection | `NewAppendStreamOpenFailure_FailsClosedAndReopensTheHeaderOnlyNextSegment` |
| 8. After opening the replacement stream | `Position`, then publish `_stream` / `_segmentId` / `_segmentBytes`, lines 534–538 | Source-level only | `Position` and field publication have no `IDurableStorage` seam. Catch disposes a published replacement stream if a later rollover step fails |
| 9. Membership-frame append and flush | `CommitNew` write path after successful rollover, lines 476–485 | Deterministic fault injection | `AppendFlushFailureAfterSuccessfulRollover_FailsClosedWithoutLeakingTheNewStream` |

Source inspection is not treated as fault-injection coverage. Boundaries 2 and 8 remain source-level. They are not blocking: the fail-closed catch covers those throws, and the live writer cannot continue on a disposed stream.

---

## 6. Recovery-outcome matrix

Recovery was not weakened. `InspectLogDirectory`, first-segment identity 1, sequence continuity, sidecar watermark checks, and torn-tail rules remain in `LocatorShardStore.Recover` and `LocatorSegmentRecovery`.

| Durable state after failure | Expected reopen | Observed |
|---|---|---|
| No next segment created | Recover previous membership | Active-flush test and probe: segment 2 absent; first membership recovered |
| Empty recognised next-segment file | Fail closed; do not delete the leftover | Creation-failure test and probe: reopen reports shorter than 64-byte header; empty file remains |
| Partial header | Fail closed; previous segment unchanged | Header-write test leaves 10 bytes. Independent leftover 10-byte file fails closed and leaves segment 1 unchanged |
| Invalid complete header | Fail closed; previous segment unchanged | Independent leftover 64 zero bytes fails closed with `InvalidMagic`; segment 1 unchanged |
| Complete durable header, no frames | Accept header-only final segment | Directory-flush and open-failure tests recover the first membership and append the next frame to segment 2. Header-flush probe left a 64-byte segment and recovered one membership |
| Complete header plus valid membership frames | Recover every complete valid frame | Post-rollover append-flush test recovers the first membership and accepts the second if a complete frame remains |
| Failure after replacement stream opened | Live store failed; reopen follows leftover bytes | Append-flush test fails closed, releases handles, and recovers committed memberships |

Uncertain files are not deleted or rewritten to make reopen succeed.

---

## 7. F1/F2/F3 regression results

### F1 — Unrecognised segment names

`InspectLogDirectory` and `ListSegments` still reject unrecognised names (`LocatorShardStore.cs` lines 686–724). Recovery inspects the log directory before treating a shard as empty.

`InvalidOvllNameWithMissingSidecar_FailsClosedAndDoesNotCreateAnEmptyReplacement` asserts fail-closed open, unchanged original bytes, no replacement `0000000000000001.ovll`, and no rewritten sidecar.

Independent probe: `shard.ovll` with missing sidecar failed closed; no replacement segment; sidecar remained absent.

**F1 remains corrected.**

### F2 — Torn acknowledged tail

`LocatorSegmentRecovery.TruncateOrFail` checks the sidecar watermark before `SetLength` (`LocatorSegmentRecovery.cs` lines 183–190). `Recover` passes the sidecar watermark only for the last segment (`LocatorShardStore.cs` lines 351–357).

`TornAcknowledgedFinalFrame_FailsClosedBecauseTheSidecarWatermarkIsAhead` asserts watermark failure, unchanged segment bytes, unchanged sidecar bytes, and unchanged tree on a second failed open.

Independent probe: watermark 2 ahead of recovered sequence 1; log and sidecar bytes unchanged.

**F2 remains corrected.**

### F3 — Mutable lookup aliases

`Lookup` clones each reference (`LocatorShardStore.cs` lines 167–171). `LocatorMembershipReference` copies identity arrays on construction and again on property read (`LocatorMembershipReference.cs` lines 21–33).

`LookupResults_CannotMutateStoredIdentity` mutates returned Message-ID and newsgroup arrays, then asserts original lookup, mutated-id miss, `AlreadyPresent`, and conflict detection still work.

Independent probe: mutating a returned Message-ID array left the original lookup intact and made the mutated octets a miss.

**F3 remains corrected.**

---

## 8. Test and build results

Commands were run from the repository root.

| Command | Exit code | Result |
|---|---|---|
| `dotnet build tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64` | 0 | Succeeded. Warnings: 0. Errors: 0 |
| `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~VectorNNTPD.OverviewDbService.Tests.Locator"` | 0 | Passed: 63, Failed: 0, Skipped: 0 |
| First complete OverviewDB run: `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build` | 1 | Passed: 295, Failed: 1, Skipped: 0 |
| Isolated rerun of `PartitionConcurrencyTests.CrashAfterLogFlushBeforeProducerPersist_RecoversLeaderAndAllowsRetry` | 0 | Passed: 1, Failed: 0, Skipped: 0. Eight further isolated repeats also passed |
| Second complete OverviewDB run, same command | 0 | Passed: 296, Failed: 0, Skipped: 0 |
| `git diff --check` | 0 | No whitespace or conflict-marker errors |

The first complete-suite failure was:

`PartitionConcurrencyTests.CrashAfterLogFlushBeforeProducerPersist_RecoversLeaderAndAllowsRetry`

`Assert.Equal(2, reopened.RecordCount)` observed `1`. That test belongs to the partition catalogue, not the locator. Locator production code is not on that ingest path. The test starts two concurrent ingests and injects failure on flush count 5 through a non-interlocked counter (`PartitionConcurrencyTests.cs` lines 132–183). Isolated reruns passed. This is classified as an unrelated P3 test flake, not an F12/F13 regression.

Independent temporary probes, outside the repository, reproduced:

- original F12 header-flush fail-closed behaviour
- active-flush fail-closed behaviour with no next segment
- creation failure against a leftover empty next segment
- partial and invalid leftover headers failing closed without changing segment 1
- F1, F2, and F3

These probes are process-level evidence. They are not power-loss evidence.

---

## 9. Per-test rollover-failure audit

Common assertions in `AssertFailedLiveStoreAsync` (`LocatorShardRolloverFailureTests.cs` lines 239–251): subsequent lookup throws `LocatorShardException` containing `must be reopened`; subsequent upsert does the same; a second open fails because the writer lock is still held.

| Test | Injection point | Before or after durable step | Trigger exception | Lookup / upsert | Lock until dispose | Dispose releases | Reopen | Prior membership |
|---|---|---|---|---|---|---|---|---|
| Active flush | `FlushFile` of segment 1 append stream | Before active flush succeeds; before next segment exists | `LocatorShardException`, inner injected `IOException` | Fail closed | Yes | Yes | Succeeds; segment 2 absent | Recovered |
| Creation | Pre-created empty `0000000000000002.ovll` makes `CreateNew` fail | After active stream disposed; no production header written | `LocatorShardException`, inner `IOException` | Fail closed | Yes | Yes | Fails closed on short header | Segment 1 bytes unchanged |
| Header write | After `CreateSegment` write, header `FlushFile` truncates to 10 bytes and throws | Write completed; flush not successful | `LocatorShardException`, inner injected `IOException` | Fail closed | Yes | Yes | Fails closed; 10-byte file remains | Segment 1 bytes unchanged |
| Header flush | Header `FlushFile` of write-only segment 2 stream throws | After write; flush does not complete | `LocatorShardException`, inner injected `IOException` | Fail closed | Yes | Yes | Follows actual leftover header bytes | Segment 1 bytes unchanged; first membership recovered if header is valid |
| Directory flush | `FlushDirectory` of `log` after segment 2 exists | After header flush; directory flush fails | `LocatorShardException`, inner injected `IOException` | Fail closed | Yes | Yes | Header-only segment accepted; next append uses it | Recovered |
| Append open | After successful log-directory flush, exclusive hold on segment 2 | Header durable; open fails | `LocatorShardException`, inner sharing `IOException` | Fail closed | Yes | Yes, after hold released | Header-only segment accepted | Recovered |
| Post-rollover append flush | `FlushFile` of segment 2 append stream | After rollover published the new stream; frame write may be visible | `LocatorShardException`, inner injected `IOException` | Fail closed | Yes | Yes | Recovers first membership; second depends on leftover complete frame | First recovered |

These tests would fail if F12 returned: lookup would succeed, or a later upsert would throw `ObjectDisposedException` instead of `LocatorShardException`.

The header-write test does not inject a mid-`Write` failure. It proves that once `CreateSegment` has created the next file and reached header flush, a leftover partial header is not repaired and reopen fails closed.

---

## 10. Remaining limitations and unverified claims

| Limitation | Classification | Why |
|---|---|---|
| `FileStream.Dispose` failure is source-level only | Acceptable coverage gap | Not injectable through `IDurableStorage`. Source still marks the writer failed and does not reuse the disposed stream |
| Header `FileStream.Write` is not independently injectable | Acceptable coverage gap | Same abstraction limit. The nearby flush/truncate seam plus independent leftover-file probes cover recovery of a partial header |
| Header-write test truncates at the subsequent header flush | Acceptable, with the limitation stated | It does not prove a torn write, but it does prove live-store fail-closed behaviour and fail-closed recovery of a partial leftover |
| Process termination during a partial header write is not tested | Acceptable limitation | Independent leftover 10-byte and 64-byte invalid headers fail closed and preserve segment 1 |
| Power-loss durability beyond `IDurableStorage` | Unverified | Process-level flush and fault injection do not prove OS crash or device power loss |
| `MembershipCount` does not consult `_failure` | Informational | Pre-existing. Lookup and upsert fail closed. The F12 defect was successful lookup from a disposed writer |
| `DisposeAsync` releases the writer lock only after `_stream.Dispose()` returns | P3, pre-existing | If dispose of the remaining stream threw, the lock would remain held. Not introduced by F12/F13 |
| Catalogue concurrency test flake | P3, unrelated | First complete OverviewDB run failed; later runs passed. Not a locator defect |

Stage 2 remains local storage. Local `Inserted` is not membership ACK. Locator RPC, MySQL fencing, rebuild, and movement remain unimplemented and unauthorised by this audit.

---

## 11. Outstanding defects

No outstanding P0, P1, or P2 locator defect was found.

F12 and F13 are closed.

Non-blocking observations:

| ID | Severity | Status | Summary |
|---|---|---|---|
| F12 | P2 | Corrected | Rollover I/O failure now marks the writer failed |
| F13 | P3 | Corrected | Rollover I/O failure is reported as `LocatorShardException` |
| L1 | P3 | Open, unrelated | Catalogue crash-window concurrency test flaked once in the complete OverviewDB run |
| L2 | Informational | Coverage gap | Active-stream dispose and post-open rollover publication are source-level only |
| L3 | Informational | Accepted limitation | Power-loss durability remains unverified |

---

## 12. Stage 3 authorisation status

**PASS — READY FOR STAGE 3**

Stage 2 local locator store meets the acceptance criteria of this re-audit:

- F12/F13 are independently verified as corrected
- Meaningful injected rollover failures leave the live writer failed
- Subsequent operations do not surface delayed `ObjectDisposedException`
- Stream publication and cleanup are safe on the inspected paths
- Recovery matches the leftover durable bytes
- F1/F2/F3 remain corrected
- Locator regression tests assert the required fail-closed behaviour
- Release build and the locator test run passed; the complete OverviewDB suite passed on rerun after an unrelated flake

This PASS does **not** authorise starting Stage 3. Locator RPC, distributed lookup, shard ownership fencing, rebuild, movement, publisher integration, and membership ACK remain unauthorised until an explicit further instruction.

**STOP.** No production source, test, original audit, follow-up audit, correction report, implementation document, or roadmap was modified. The only repository file added is this re-audit report.

# OverviewDB D6 Stage 2 — Independent follow-up audit

**Date:** 2026-12-24
**Status:** Independent read-only re-audit of the corrected D6 Stage 2 local locator shard store. This document does not authorise Stage 3. D6 remains incomplete.
**Verdict:** **FAIL — NOT READY FOR STAGE 3**

The previous independent audit remains [`OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION-AUDIT.md`](OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION-AUDIT.md). That report's verdict was **FAIL — NOT READY FOR STAGE 3**. The corrective implementation claim is [`OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md`](OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md). Those two documents were treated as claims and historical record, not as evidence of correctness.

Authoritative contracts used for this re-audit:

- [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md)
- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)
- [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md)
- [`OVERVIEWDB-RECOVERY.md`](OVERVIEWDB-RECOVERY.md)
- [`OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION-AUDIT.md`](OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION-AUDIT.md)

This re-audit did not modify production source, tests, the original audit, the correction report, or any other document except this follow-up report. No defect found here was fixed.

---

## 1. Executive verdict

The three original Stage 2 defects are corrected in the current source. Unrecognised log files now fail closed. A torn acknowledged tail is no longer truncated before the sidecar watermark is consulted. Lookup no longer returns mutable aliases of stored identity. The added rotation, sidecar, crash-window, overflow, cleanup, duplicate-frame, and concurrency tests exist and passed on this machine.

Stage 2 is still not ready for Stage 3. An independent reproduction of a rotation I/O failure showed that `Rollover` can dispose the active append stream and then throw without marking the live store failed. Subsequent lookup still succeeds. A later upsert throws `ObjectDisposedException`. That violates the store's established write-failure fail-closed policy and leaves a live writer in an inconsistent state.

A passing OverviewDB test run does not close that gap. No rotation-failure test exists.

Stage 3 must not start. This re-audit does not implement the remaining correction.

---

## 2. Repository baseline and working-tree preservation

| Item | Value |
|---|---|
| Branch | `overviewdb` |
| HEAD | `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c` |
| Staged changes | none (`git diff --cached --stat` empty) |
| Unstaged tracked changes | 73 files, pre-existing D1–D5 Common, Reader, Transit, and docs work |
| Untracked work | D1–D5 OverviewDB/Common/Reader/Transit trees, Stage 2 locator files, D6 documents, the correction report, and this follow-up audit |

The expected previous baseline matches the current tree: branch `overviewdb`, HEAD `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c`.

Original audit identity recorded at the start of this re-audit:

- Path: `docs/overviewdb/OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION-AUDIT.md`
- SHA-256: `31EE40D63F40B16EA173A87B7DC37DB760CAC7E523E3513A0DA1366718D64B73`
- Last write time UTC: 2026-12-24 11:38:49
- Verdict text still present: **FAIL — NOT READY FOR STAGE 3**

This re-audit did not rewrite that file.

Stage 2 files distinguished from earlier work:

Production:

- `src/VectorNNTPD.OverviewDbService/Locator/LocatorLimits.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorHash.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorMembershipReference.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorUpsertStatus.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorShardException.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorShardOptions.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/ByteArrayComparer.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorRecordCodec.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorSegmentHeader.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorLogCodec.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorSegmentRecovery.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorShardState.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorShardStateCodec.cs`
- `src/VectorNNTPD.OverviewDbService/Locator/LocatorShardStore.cs`

Tests:

- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorHashTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorRecordCodecTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardStoreTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardRecoveryTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardWriterExclusivityTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardDirectoryTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardIdentityTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardSidecarTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardRotationTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardCrashWindowTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorShardConcurrencyTests.cs`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/LocatorTestSupport.cs`

Also inspected: `IDurableStorage`, `PlatformDurableStorage`, `DurableFileStore`, `ExclusiveWriterLock`, `Fingerprint.Compute`, `KillHost` `--kill-locator`, and the Stage 2 implementation, plan, and roadmap status text.

There is no OverviewDB `component-*.mdc` rule. OverviewDB contracts were taken from accepted D6 documents and current source.

The correction report and Stage 2 implementation document agree about the current recovery, directory, lookup, rotation, and limitation claims. Those documents remain claims. The remaining FAIL finding below is taken from current source and an independent probe, not from those documents.

---

## 3. Files inspected

Complete production locator types listed above were read, not only changed hunks. Recovery, directory inspection, lookup, upsert, rollover, sidecar decode, and cleanup paths were traced.

Durability primitives:

- `src/VectorNNTPD.OverviewDbService/Log/IDurableStorage.cs`
- `src/VectorNNTPD.OverviewDbService/Log/PlatformDurableStorage.cs`
- `src/VectorNNTPD.OverviewDbService/Catalogue/DurableFileStore.cs`
- `src/VectorNNTPD.OverviewDbService/Log/ExclusiveWriterLock.cs`
- `src/VectorNNTPD.OverviewDbService/Contracts/Fingerprint.cs`

All locator tests listed above were read for setup, injected failure, assertions, and cleanup.

---

## 4. Original audit findings and re-audit outcomes

### 4.1 P1 — Unrecognised locator segments can be ignored and replaced by an empty shard

**Original outcome:** Confirmed defect.
**Re-audit outcome:** Corrected.

Source evidence:

- `LocatorShardStore.OpenAsync` acquires `writer.ovlk` before recovery (`LocatorShardStore.cs` lines 113–127).
- `Recover` inspects the complete shard directory before deciding that a shard is empty (`LocatorShardStore.cs` lines 273, 573–595).
- Accepted shard-directory entries are `writer.ovlk`, `state.ovls`, leftover `state.ovls.tmp`, unused `index.ovli`, and the `log` subdirectory. Any other file or subdirectory fails closed.
- If `log/` exists, `InspectLogDirectory` enumerates every entry (`LocatorShardStore.cs` lines 294–297, 605–619). Subdirectories and any name that is not `{segmentId:x16}.ovll` fail closed.
- `ListSegments` no longer skips unrecognised names. It re-parses every file and fails closed on an unrecognised name or duplicate identity (`LocatorShardStore.cs` lines 622–643).
- The empty-shard path is reached only after that inspection, and only when the recognised segment list is empty and the sidecar is missing or has watermark zero (`LocatorShardStore.cs` lines 299–328).
- `TryParseSegmentFileName` requires exact lowercase `{id:x16}.ovll` (`LocatorShardStore.cs` lines 652–668).

`state.ovls.tmp` is accepted because `DurableFileStore.WriteAtomic` writes `path + ".tmp"` (`DurableFileStore.cs` lines 18–26). Ignoring that leftover does not ignore locator log data. `index.ovli` remains an unused derived file and does not override the log.

No alternative recovery path was found that can treat an unrecognised `*.ovll` as absent and create `0000000000000001.ovll`.

Test evidence, after reading setup and assertions:

- `InvalidOvllNameWithMissingSidecar_FailsClosedAndDoesNotCreateAnEmptyReplacement` reproduces the original P1 scenario: membership written, sidecar deleted, segment renamed to `shard.ovll`. It asserts fail-closed open, unchanged invalid-file bytes, no replacement segment, no sidecar rewrite, unchanged tree, and released handles.
- `InvalidOvllNameWithWatermarkZero_FailsClosedAndLeavesOriginalFilesUnchanged` keeps a recognised empty segment and adds `not-a-segment.ovll` beside watermark 0.
- `ValidSegmentBesideInvalidlyNamedSegment_FailsClosedWithoutReplacement` keeps a valid membership segment and adds `0001.ovll`.
- `UnexpectedLogDirectoryFile_FailsClosedAndLeavesOriginalFilesUnchanged` adds `notes.txt` and checks a second failed open.

Independent reproduction on this machine, outside the repository:

- Open failed closed: `Locator log directory contains unrecognised file 'shard.ovll'`.
- The renamed file was unchanged.
- No replacement `0000000000000001.ovll` was created.
- The sidecar remained absent.

### 4.2 P1 — Recovery truncates a torn acknowledged tail before failing closed

**Original outcome:** Confirmed defect.
**Re-audit outcome:** Corrected.

Source evidence and order of operations:

1. `Recover` decodes `state.ovls` before scanning segments (`LocatorShardStore.cs` lines 275–284).
2. The last segment is recovered with `committedWatermark` set from that sidecar (`LocatorShardStore.cs` lines 341, 351–357).
3. `LocatorSegmentRecovery.Recover` opens the segment, validates the header, and scans complete frames (`LocatorSegmentRecovery.cs` lines 62–130).
4. An incomplete last-segment suffix calls `TruncateOrFail` (`LocatorSegmentRecovery.cs` lines 94–96, 108–110).
5. `TruncateOrFail` refuses truncation when the sidecar watermark is ahead of the recovered last sequence, and only then calls `SetLength` (`LocatorSegmentRecovery.cs` lines 183–190).
6. After a successful scan, `Recover` still compares the sidecar watermark with the recovered last sequence before rewriting a behind sidecar (`LocatorShardStore.cs` lines 378–391).

A complete CRC-invalid frame throws before `TruncateOrFail` (`LocatorSegmentRecovery.cs` lines 116–119). A non-final incomplete frame fails closed without truncation (`LocatorSegmentRecovery.cs` lines 178–180).

If truncation is refused, `LocatorSegmentRecovery.Recover` disposes its scan stream through `using`. `LocatorShardStore.Recover` has not yet opened the append stream. `OpenAsync` then disposes the writer lock (`LocatorShardStore.cs` lines 129–137, 400–403).

An incomplete suffix beyond the watermark remains eligible for truncation. That matches the accepted torn-tail rule for unacknowledged bytes.

If the sidecar is missing, `committedWatermark` is null. Recovery then cannot know that a torn last frame was acknowledged, and the established missing-sidecar rule rebuilds from the recovered log. That is consistent with the accepted missing-sidecar contract. It is not the original defect, which occurred while the sidecar watermark was present and ahead.

Test evidence:

- `TornAcknowledgedFinalFrame_FailsClosedBecauseTheSidecarWatermarkIsAhead` now writes two memberships, shortens the last frame by three bytes, and asserts fail-closed open, unchanged segment bytes, unchanged sidecar bytes, no replacement segment, unchanged tree, released handles, and a second failed open that again leaves the tree unchanged.
- `IncompleteUnacknowledgedSuffix_IsTruncatedAndEarlierFramesReplay` still extends a clean two-membership log by three bytes and reopens. The test asserts membership count only. It does not itself assert that the file was shortened.
- `CorruptCompleteFinalFrame_FailsClosedAndIsNotTruncated` still asserts that complete CRC corruption is unmodified.

Independent reproduction:

- Torn acknowledged tail: open failed closed with `Locator sidecar watermark 2 is ahead of recovered log sequence 1. Recovery fails closed without truncating the torn acknowledged tail.`
- Segment bytes and sidecar bytes were unchanged.
- The segment could be reopened with `FileShare.None`.
- A second open failed the same way and left the segment unchanged.
- Unacknowledged three-byte suffix: reopen recovered both memberships, and the file length returned to the pre-extension length.

### 4.3 P2 — Lookup returns mutable aliases of stored identity

**Original outcome:** Confirmed defect.
**Re-audit outcome:** Corrected.

Source evidence:

- `LocatorMembershipReference` stores private `_messageId` and `_newsgroup` arrays, copies on construction, and returns a new copy from each `MessageId` and `Newsgroup` read (`LocatorMembershipReference.cs` lines 13–33).
- `Lookup` returns cloned references, not the internal index objects (`LocatorShardStore.cs` lines 167–173, `LocatorMembershipReference.cs` lines 85–86).
- The returned collection is a new array. `IReadOnlyList` is not the only protection.
- `UpsertAsync` constructs a new `LocatorMembershipReference` from caller spans before retaining anything (`LocatorShardStore.cs` line 208, `LocatorMembershipReference.cs` lines 21–26).
- Internal indexes use `MessageIdBytes` / `NewsgroupBytes` (`LocatorShardStore.cs` lines 213, 411–435, 491–503). Those members are internal, not public.
- Public APIs that return membership data are `Lookup` only. `UpsertAsync` accepts `ReadOnlyMemory<byte>` and does not return a stored reference.

Mutating a returned array therefore cannot change dictionary keys, conflict detection, or later lookup.

Test evidence:

- `LookupResults_CannotMutateStoredIdentity` mutates captured Message-ID and newsgroup copies, then checks original lookup, mutated lookup, identical retry, conflict, and dispose/reopen.
- `MutatingCallerOwnedUpsertArrays_DoesNotChangeStoredIdentity` mutates caller arrays after upsert and checks stored identity.

These tests would catch a reintroduction of shared mutable arrays.

---

## 5. Additional corrective work

### 5.1 Segment rotation and recovery

`MaxSegmentBytes` is the maximum size of one segment file, including the 64-byte header (`LocatorShardOptions.cs` lines 13–15). Open rejects a value smaller than one header plus one minimum frame (`LocatorShardStore.cs` lines 108–110).

`CommitNew` rolls over only when the active segment already contains at least one frame and the next frame would exceed the limit (`LocatorShardStore.cs` lines 452–455). A single oversized frame then fails closed (`LocatorShardStore.cs` lines 457–460).

`Rollover` flushes and disposes the current stream, increments the segment identity, creates the next header with `FirstLogSeq` equal to `_nextLogSeq`, and opens that new segment (`LocatorShardStore.cs` lines 513–524).

Recovery requires the first recognised segment identity to be 1 (`LocatorShardStore.cs` lines 330–334) and then requires sequential identities (`LocatorShardStore.cs` lines 343–349). First-log-sequence continuity is checked per segment (`LocatorShardStore.cs` lines 358–366).

Header-only final segment: a last segment with only a valid header recovers as zero frames. `NextLogSeq` remains `FirstLogSeq`, so the recovered last sequence is the previous committed sequence. The happy-path header-only leftover is therefore deterministic when `FirstLogSeq` matches.

Partial header: recovery fails closed if the file is shorter than 64 bytes (`LocatorSegmentRecovery.cs` lines 63–66). Complete but invalid header fails closed (`LocatorSegmentRecovery.cs` lines 70–79). Independent probes confirmed both cases. The first segment remained unchanged. The shard does not silently drop the earlier committed record. The store remains unopenable until the incomplete next segment is removed. That is fail-closed recovery, not silent data loss. Process termination during header write was not demonstrated by a repository test. The correction report correctly limits its claim to a durable header-only next segment.

Tests that exercise actual rotation by setting a one-frame `MaxSegmentBytes`:

- `SmallMaxSegmentBytes_RotatesRecoversAndAppendsOnTheActiveSegment` writes three records, checks three sequential segment files, reopens, recovers every membership, appends a fourth record, and checks that segment 3 remains one frame and segment 4 receives the new frame.
- `HeaderOnlyFinalSegment_RecoversAndAcceptsTheNextAppend` creates a real first segment, then a constructed header-only second segment, reopens, and appends into segment 2.
- `CorruptCompleteFrameInNonFinalSegment_FailsClosedWithoutModification`
- `IncompleteFrameInNonFinalSegment_FailsClosedWithoutTruncation`
- `InterruptedRotation_HeaderOnlyNextSegment_RecoversDeterministically` constructs the leftover after a real rotation; it does not kill a process during `CreateSegment`.
- `SegmentIdentityGap_FailsClosed`
- `FirstRecognisedSegmentIdentity_MustBeOne`
- `MissingSegmentIdentity_FailsClosedWithoutCreatingAReplacement`

The rotation tests do not decode `FirstLogSeq` from the created headers. Continuity is still required by source and is implied by successful multi-segment reopen.

The remaining untested process-kill during header write is an accepted Stage 2 limitation if recovery continues to fail closed and preserve earlier segments. It is not the reason for this FAIL verdict.

### 5.2 Log flush / sidecar replacement crash window

`CommitNew` write order, after overflow and size checks (`LocatorShardStore.cs` lines 469–488):

1. Append the frame.
2. `FlushFile` the log stream.
3. Atomically replace and durably flush `state.ovls`.
4. Publish the in-memory index.
5. Increment `_nextLogSeq` and return `Inserted` from `UpsertAsync`.

The crash-window test injects failure in `FlushFile` when `FileStream.Name` contains `state.ovls` (`LocatorShardCrashWindowTests.cs` lines 120–133). `DurableFileStore.WriteAtomic` writes `state.ovls.tmp` and flushes that stream before `File.Move` (`DurableFileStore.cs` lines 18–26). The injected failure therefore occurs after the log flush and before successful sidecar replacement.

The test then checks:

- the failed upsert throws
- live `MembershipCount` remains 1
- the second membership frame is present and CRC-valid
- the original sidecar watermark remains 1
- reopen recovers both memberships
- the sidecar advances to 2
- identical retry is `AlreadyPresent`
- conflicting retry fails closed

The test does not assert that a subsequent live upsert on the failed store throws. Source does mark `_failure` on that write path (`LocatorShardStore.cs` lines 476–484). That is a test gap, not evidence that the crash-window recovery claim is false.

This is process-level injected I/O failure, not power-loss evidence.

### 5.3 Sidecar recovery

Source behaviour:

| Case | Source result |
|---|---|
| Missing sidecar with valid non-empty log | Recover log, rewrite sidecar from recovered last sequence (`LocatorShardStore.cs` lines 275–284, 388–391) |
| Truncated sidecar | `LocatorShardStateCodec.Decode` throws before log mutation (`LocatorShardStateCodec.cs` lines 41–44) |
| CRC-invalid sidecar | Decode throws (`LocatorShardStateCodec.cs` lines 56–59) |
| Invalid version | Decode throws (`LocatorShardStateCodec.cs` lines 51–54) |
| Invalid identity | Decode succeeds, then shard identity check fails (`LocatorShardStore.cs` lines 281–284) |
| Watermark behind valid log | Recover log, advance sidecar |
| Watermark ahead of recovered log | Fail closed after scan (`LocatorShardStore.cs` lines 378–383), and earlier if a torn acknowledged tail would be required |

Corrupt or unreadable sidecars are decoded before segment recovery. Those paths do not rewrite the sidecar or create a replacement log.

Tests cover every case in the table and, except for the older `SidecarWatermarkAheadOfRecoveredLog_FailsClosed` test, also assert that authoritative log bytes remain unchanged. The newer ahead-watermark test asserts both log and sidecar bytes.

No recovery path was found that silently discards a complete CRC-valid log record in order to make open succeed.

### 5.4 Resource cleanup

Failed open paths:

- Lock acquisition failure never starts recovery (`LocatorShardStore.cs` lines 115–122).
- `Recover` owns any append stream in a local and disposes it in `finally` if ownership was not transferred (`LocatorShardStore.cs` lines 270, 400–403).
- Scan streams inside `LocatorSegmentRecovery.Recover` are `using`.
- `OpenAsync` disposes the writer lock on `LocatorShardException` and on unexpected recovery exceptions, wrapping the latter (`LocatorShardStore.cs` lines 124–138).

`FailedOpenAfterAppendStreamIsOpened_ReleasesHandlesAndTheWriterLock` deletes the sidecar, fails the recovery sidecar rewrite after the append stream is opened, then checks exclusive segment reopen and a later successful open. That path is real: recovery opens the stream before rewriting a missing sidecar (`LocatorShardStore.cs` lines 385–391).

Cleanup of the append stream happens in `finally`. If `Dispose` itself threw, it could hide the original recovery exception. That was not observed and is recorded only as an informational cleanup caveat.

A partially opened store is not returned. Failed recovery tests re-open and receive the same recovery failure, which also shows the lock was released.

### 5.5 Sequence overflow

`CommitNew` now rejects `_nextLogSeq == ulong.MaxValue` before rollover, append, or flush (`LocatorShardStore.cs` lines 446–450). The overflow throw marks `_failure`.

`SequenceOverflow_FailsBeforeAppendingAFrame` injects `ulong.MaxValue` through the internal test hook, asserts overflow, disposes, reopens, and checks that the second membership is absent. The test does not compare file bytes, but reopen membership count would increase if a second frame had been recovered.

### 5.6 Duplicate recovered frames

`ApplyRecovered` collapses an identical recovered identity and fails closed on a conflicting assignment (`LocatorShardStore.cs` lines 406–424). Duplicate collapse does not skip CRC, length, kind, or sequence checks. Each complete frame still advances the implicit sequence.

`DuplicateIdenticalRecoveryFrames_CollapseToOneMembership` appends a second identical frame, sets the sidecar watermark to 2, reopens, and checks `MembershipCount == 1` and later `AlreadyPresent`.

`RecoveredMembershipIdentityConflict_FailsClosed` still covers conflicting recovered assignments.

### 5.7 Concurrency and disposal

`_gate` serialises `MembershipCount`, `Lookup`, `UpsertAsync`, `DisposeAsync`, and the internal sequence hook (`LocatorShardStore.cs` lines 69–75, 151–174, 193–227, 234–253, 256–266).

`UpsertAsync` copies caller arrays and validates before taking the gate. Cancellation is checked only until that point, matching the documented contract. After the gate is taken, the durable write runs to completion or failure.

`ThrowIfUnavailable` takes the gate, and `UpsertAsync` / `Lookup` check again under the gate. Dispose racing with an operation therefore either finishes the in-flight operation first or causes the operation to observe a closed store.

The concurrency tests start overlapping tasks and assert sequential outcomes. They do not use a barrier, so they do not prove every interleaving. Source inspection of `_gate` is the stronger evidence. The tests would still catch a missing lock if two identical upserts both appended, or if lookup observed a torn identity.

`DisposeRacingWithUpsert_HasADeterministicSerialisedOutcome` accepts either `Inserted` plus recovered membership, or a closed-store throw plus empty reopen. That matches the documented contract. It does not force one of the two races.

Cancellation, disposal, and exceptions on the ordinary write path do not bypass the gate. The rotation-failure path in section 6 does bypass the failed-writer mark, but it still runs under the gate.

---

## 6. New finding

### P2 — Rotation I/O failure leaves a live store with a disposed append stream

- **Classification:** Confirmed defect
- **File and method:** `LocatorShardStore.CommitNew`, `LocatorShardStore.Rollover`
- **Lines:** `CommitNew` calls `Rollover` outside the write `try`/`catch` (`LocatorShardStore.cs` lines 452–455, 469–485). `Rollover` disposes `_stream` and then creates and reopens the next segment (`LocatorShardStore.cs` lines 513–524).
- **Failure window:** The active segment is full. The next upsert needs a new segment. `FlushFile`, header creation, header flush, directory flush, or reopen of the new segment fails after the old stream has been disposed.
- **Why this is not handled:** Ordinary append or sidecar failure sets `_failure` and later operations throw `LocatorShardException`. Rollover failure does not set `_failure`. Lookup still succeeds from the in-memory index. A later upsert uses the disposed stream.
- **Test evidence:** No repository test injects rotation I/O failure.
- **Independent reproduction:** A one-frame `MaxSegmentBytes` store wrote the first membership. The next upsert triggered rollover. `FlushFile` of `0000000000000002.ovll` threw `IOException`. The failed upsert did not return `Inserted`. `Lookup` of the first membership still returned one reference. A later upsert threw `ObjectDisposedException: Cannot access a closed file.`
- **Impact:** The live writer is no longer fail-closed after a durability failure on the rotation path. Callers can still observe lookup success from a store whose append stream is closed. A later write fails with an unexpected exception type. Acknowledged records already on disk are not rewritten by this path, and a later reopen can recover them if the leftover next segment is recoverable. The live-store contract is still broken.
- **Required correction:** Treat rotation I/O failure as a writer failure. Do not leave a disposed stream on an otherwise live store. Mark the store failed, wrap the error as `LocatorShardException`, and require reopen. Add a regression test that injects the failure and asserts that later lookup and upsert fail closed.
- **Blocks Stage 3:** Yes. This is an unresolved P2 write-path correctness gap in the required Stage 2 local store.

This finding does not reopen the three original defects. Those remain corrected.

---

## 7. Durable storage and crash-consistency assessment

`IDurableStorage.FlushFile` is specified as flushing file data to stable storage (`IDurableStorage.cs` lines 8–12). `PlatformDurableStorage.FlushFile` calls `FileStream.Flush(flushToDisk: true)` (`PlatformDurableStorage.cs` lines 20–23). `FlushDirectory` flushes the directory entry on Windows through `FlushFileBuffers` and on Unix through `fsync` (`PlatformDurableStorage.cs` lines 25–76).

`DurableFileStore.WriteAtomic` writes a temporary file, flushes it, replaces the destination, and flushes the directory (`DurableFileStore.cs` lines 14–27). Under that abstraction, sidecar replacement is the existing OverviewDB atomic durable replacement pattern. It is not a stronger guarantee than the rest of OverviewDB.

`CreateSegment` writes the 64-byte header, flushes the file, and flushes the log directory (`LocatorShardStore.cs` lines 544–550). Directory metadata durability for a new segment name is therefore attempted under the same contract.

`ExclusiveWriterLock.Acquire` creates the shard directory if needed and holds `writer.ovlk` with `FileShare.None` (`ExclusiveWriterLock.cs` lines 50–72). Recovery starts only after that lock is held. The lock remains held for the store lifetime and is released on dispose or failed open. The lock file is never deleted. The implementation assumes a local filesystem that honours mandatory sharing or `flock` (`ExclusiveWriterLock.cs` lines 19–22).

The store does not claim power-loss durability beyond that contract. Process-kill recovery is tested by `ProcessRestart_RecoversTheDurableMembership`. That test is process-crash evidence. It is not operating-system crash, power-loss, or storage-device failure evidence. This re-audit does not treat it as such.

The successful write path still reports `Inserted` only after log flush and sidecar replacement. The crash-window test demonstrates recovery of a flushed frame whose sidecar replacement failed. That is injected process-level I/O failure.

---

## 8. Architectural conformance

Verified against current source:

- Hash uses `Fingerprint.Compute`, which is `XxHash3.HashToUInt64` of the exact Message-ID octets with the default seed 0 (`Fingerprint.cs` lines 11–15, `LocatorHash.cs` lines 19–33).
- Hash is a lookup aid. Store identity is exact Message-ID octets. `HashCollision_DoesNotMergeMessageIdIdentity` and `CaseDifferentMessageIds_RemainDistinct` support that.
- Canonical newsgroup octets are stored and compared exactly.
- `PartitionId` and article number are encoded and decoded as unsigned 64-bit values (`LocatorRecordCodec.cs` lines 84–88, 157–160). Zero is rejected. `UnsignedArticleNumberBoundaries_SurviveReopen` covers `long.MaxValue + 1` and `ulong.MaxValue`.
- Locator payloads do not store overview text, article bodies, `ServerId`, generation, producer sequence, or fingerprint (`LocatorRecordCodec.cs` lines 75–89). A locator-source search for `ServerId` found no matches.
- Stage 2 remains a local store. Reader and Transit sources contain no `LocatorShardStore` or locator-directory integration.
- No MySQL shard ownership fencing, locator RPC, membership ACK change, replication, consensus, or second authoritative locator copy was found in the Stage 2 store.

Stage 1 named rebuild and movement sidecar fields. Stage 2 still omits them and documents that deferral. That remains an accepted Stage 2 limitation.

Stage 1 durable-update steps that require MySQL named-lock fencing are later-stage work. Stage 2 correctly does not claim them.

---

## 9. Independent verification

Executed on this machine against the current tree:

| Command | Result |
|---|---|
| `dotnet build tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64` | Succeeded. Warnings: 0. Errors: 0 |
| `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~VectorNNTPD.OverviewDbService.Tests.Locator"` | Passed: 56, Failed: 0, Skipped: 0 |
| `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build` | Passed: 289, Failed: 0, Skipped: 0 |

No locator or OverviewDB test failed or was skipped. Solution-wide tests were not required. The remaining FAIL finding was established by source inspection and an independent temporary probe, not by a failing repository test.

Independent temporary probes, executed outside the repository, reproduced:

- original P1 empty-shard scenario
- torn acknowledged tail preservation
- unacknowledged suffix truncation
- partial next-segment header fail-closed
- invalid complete next-segment header fail-closed
- rotation I/O failure leaving a live store with a disposed stream

---

## 10. Remaining limitations

- Stage 2 is local storage only. Local `Inserted` and `AlreadyPresent` are not distributed durability or membership ACK.
- Power-loss survival beyond the existing `IDurableStorage` contract remains unverified.
- Sidecar rebuild and movement metadata remain deferred.
- Duplicate identical frames are collapsed in memory and are not compacted on disk.
- No derived snapshot is written. A junk `index.ovli` does not override the log.
- Writer exclusivity assumes a local filesystem that honours `FileShare.None` / `flock`.
- Duplicate recognised segment identities cannot be created as two files with the same name on this filesystem. Source still fails closed if that condition is observed.
- Process termination during next-segment header write is not covered by a repository test. Independent probes show fail-closed recovery for a short or invalid leftover header, with the earlier segment preserved.
- `IncompleteUnacknowledgedSuffix_IsTruncatedAndEarlierFramesReplay` does not assert the truncated file length. Independent reproduction did observe truncation.
- Concurrency tests are weakly coordinated. The `_gate` contract is established by source inspection.
- Unexpected files in the shard directory itself, as distinct from `log/`, are rejected by source and are not given a dedicated test.

These limitations do not by themselves decide the verdict. The rotation fail-closed gap does.

---

## 11. Findings table

| ID | Severity | Status | Summary |
|---|---|---|---|
| F1 | P1 | Corrected | Unrecognised locator files can no longer be ignored and replaced by an empty shard |
| F2 | P1 | Corrected | Torn acknowledged tail is no longer truncated before the watermark check |
| F3 | P2 | Corrected | Lookup no longer returns mutable aliases of stored identity |
| F4 | P2 | Corrected by tests | Multi-segment rotation and recovery are now exercised |
| F5 | P2 | Corrected by tests | Log-flush to sidecar crash window is now demonstrated |
| F6 | P2 | Corrected by tests | Sidecar missing, corrupt, behind, and ahead cases are now tested |
| F7 | P3 | Corrected | Failed open disposes recovery streams and releases the writer lock |
| F8 | P3 | Corrected | Sequence overflow is checked before append |
| F9 | P3 | Corrected | First recognised segment identity must be 1 |
| F10 | P3 | Corrected | Thread-safety contract is documented and tested |
| F11 | P3 | Corrected | Duplicate identical recovery frames collapse |
| F12 | P2 | Open | Rotation I/O failure leaves a live store with a disposed append stream |
| F13 | P3 | Open | Rotation failure throws raw `IOException` rather than `LocatorShardException` |
| F14 | Informational | Accepted limitation | Process-kill during header write is not tested; leftover short or invalid headers fail closed |
| F15 | Informational | Accepted limitation | Power-loss durability is unverified beyond `IDurableStorage` |
| F16 | Informational | Accepted limitation | Stage 2 remains local and is not membership ACK |

No new P0 or P1 defect was found. F12 is an unresolved P2 that violates required Stage 2 write-failure fail-closed behaviour.

---

## 12. Stage 3 readiness verdict

**FAIL — NOT READY FOR STAGE 3**

The corrected store now fails closed on unrecognised log files, preserves a torn acknowledged tail, and returns immutable lookup identity. Multi-segment recovery, sidecar recovery, and the log-flush-to-sidecar crash window are now evidenced. The original three defects are corrected.

The live writer still does not fail closed when rotation I/O fails after the active stream has been disposed. Lookup continues, and a later upsert throws `ObjectDisposedException`. That is an unresolved P2 defect in required Stage 2 write-path behaviour.

A clean test run is not sufficient for acceptance. Stage 3 catalogue and fencing work is not authorised by this re-audit and should not begin on the current store. A later correction of F12 would still require a separate independent re-audit. A Stage 2 PASS, if later issued, would still not authorise Stage 3.

**STOP.** No Stage 3 work was started. No production source, test, SQL, configuration, original audit, correction report, plan, roadmap, or implementation document was modified by this re-audit. The only repository file added is this follow-up report.

# OverviewDB D6 Stage 2 — Independent implementation audit

**Date:** 2026-12-24
**Status:** Independent read-only audit of the reported Stage 2 local locator shard store. This document does not authorise Stage 3. D6 remains incomplete.
**Verdict:** **FAIL — NOT READY FOR STAGE 3**

Authoritative contracts used for this audit:

- [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md)
- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)
- [`OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md`](OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md`](OVERVIEWDB-D6-IMPLEMENTATION-READINESS-REVIEW.md)
- [`OVERVIEWDB-DISTRIBUTED-ROADMAP.md`](OVERVIEWDB-DISTRIBUTED-ROADMAP.md)
- [`OVERVIEWDB-RECOVERY.md`](OVERVIEWDB-RECOVERY.md)

The Stage 2 implementation report was treated as a claim, not as evidence. Findings below are taken from the current source, tests, and a fresh test run on this machine.

---

## 1. Executive verdict

Stage 2 implemented a recognisable local shard store: version 1 membership-reference codec, XxHash3 bucket helper, `writer.ovlk`, sibling `OVLL` log, `state.ovls` watermark, derived in-memory index, idempotent insert, and conflict fail-closed. The happy-path write order does not report `Inserted` until the log flush and sidecar replacement complete. A second writer is rejected. Exact Message-ID identity and `ulong` article numbers are preserved on the inspected live and reopen paths.

The store is not ready for Stage 3. Recovery can treat a shard whose log files are present but not recognised as `{16 hex}.ovll` as an empty shard and create a new empty log. Failed recovery of a torn acknowledged tail truncates that tail before the watermark check, then fails closed, so a later open sees a shorter clean log against the same watermark. Lookup returns the live index objects, whose public `byte[]` fields can mutate stored identity. Segment rotation exists but has no test. Several crash and sidecar cases required by this audit are untested.

A passing OverviewDB test run does not close those gaps.

Stage 3 must not start until the required corrections in section 15 are implemented and re-audited. This audit does not implement those corrections.

---

## 2. Repository baseline and working-tree preservation

| Item | Value |
|---|---|
| Branch | `overviewdb` |
| HEAD | `b953a12b2ead9e4e0dc09b897743cbd0da3a3f2c` |
| Staged changes | none (`git diff --cached --stat` empty) |
| Unstaged tracked changes | 73 files, including pre-existing D1–D5 Common, Reader, Transit, and docs work |
| Untracked work | D1–D5 OverviewDB/Common/Reader/Transit trees, plus Stage 2 locator files and D6 documents |

Stage 2 files distinguished from earlier work:

- `src/VectorNNTPD.OverviewDbService/Locator/*`
- `tests/VectorNNTPD.OverviewDbService.Tests/Locator/*`
- `docs/overviewdb/OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION.md`
- Stage 2 edits to `Program.cs`, `KillHost.cs`, the D6 plan, the distributed roadmap, and `docs/README.md`

The OverviewDB service and test trees were already untracked before Stage 2. This audit did not reset, clean, revert, stage, or commit any of that work.

This audit adds only this report.

---

## 3. Actual implementation inventory

Production types under `src/VectorNNTPD.OverviewDbService/Locator/`:

| File | Role verified |
|---|---|
| `LocatorLimits.cs` | Version 1 sizes, kind 1, reserved kind 2, 65,536 buckets |
| `LocatorHash.cs` | `Fingerprint.Compute` and `(ushort)(fingerprint & 0xFFFF)` |
| `LocatorMembershipReference.cs` | Copied identity octets; public mutable `byte[]` properties |
| `LocatorUpsertStatus.cs` | `Inserted` and `AlreadyPresent`, not membership `Durable` |
| `LocatorShardException.cs` | Fail-closed `IOException` |
| `LocatorShardOptions.cs` | Data directory, shard id, `MaxSegmentBytes`, `IDurableStorage` |
| `ByteArrayComparer.cs` | Content equality and span alternate lookup |
| `LocatorRecordCodec.cs` | Payload and CRC-32C frame codec |
| `LocatorSegmentHeader.cs` / `LocatorLogCodec.cs` | `OVLL` 64-byte header with shard identity |
| `LocatorSegmentRecovery.cs` | Last-segment torn-tail truncation; complete-frame fail-closed |
| `LocatorShardState.cs` / `LocatorShardStateCodec.cs` | `state.ovls` identity and watermark |
| `LocatorShardStore.cs` | Open, recover, lookup, upsert, dispose |

Reused primitives, inspected:

- `ExclusiveWriterLock` — `writer.ovlk`, `FileShare.None`, never deleted
- `IDurableStorage` / `PlatformDurableStorage` — `Flush(flushToDisk: true)` and directory flush
- `DurableFileStore.WriteAtomic` — temp file, flush, replace, directory flush
- `Crc32C.Compute`
- `DurableAppendLog.ListSegments` — same 16-hex filename filter as the locator store
- Partition recovery watermark in `OverviewPartition` — watermark ahead of recovered log fails closed

`LocatorShardStore` is referenced only from locator types, locator tests, and the `--kill-locator` helper. Membership receiver, membership RPC, publisher journal, Reader, Transit, MySQL schema, and NNTP overview commands do not call it.

`DurableAppendLog` was correctly not reused: it writes `OVLG` partition headers and overview payloads.

Stage 1 durable-update steps 2, 6, and 7 are MySQL named-lock and live-owner checks. Those are Stage 3/4 work. Their absence from Stage 2 is an accepted scope boundary, not a Stage 2 defect. Local `Inserted` / `AlreadyPresent` is not distributed locator durability.

---

## 4. Crash-consistency protocol

`LocatorShardStore.UpsertAsync` does the following, in order:

1. **Validation.** Cancellation is checked. The store must be open and not failed. `LocatorRecordCodec.Validate` checks Message-ID, canonical newsgroup, and rejects `PartitionId` 0 and article number 0.
2. **Copy.** `LocatorMembershipReference` copies caller octets.
3. **Lock.** `_gate` is taken. Availability and `writer.ovlk` are rechecked.
4. **In-memory conflict check.** `_byIdentity` lookup. Identical assignment returns `AlreadyPresent` without a new append. Different `PartitionId` or article number throws and does not write.
5. **Optional rotation.** If the current segment already has frames and the next frame would exceed `MaxSegmentBytes`, `Rollover` flushes and closes the old segment, creates the next `OVLL` header, and flushes the log directory.
6. **Frame construction.** `TryEncodeFrame` writes length, CRC-32C, and payload into a new `byte[]`.
7. **Log append.** `_stream.Write(frame)`.
8. **File flush.** `_options.Storage.FlushFile(_stream)` which is `Flush(flushToDisk: true)` on the platform implementation.
9. **Sidecar update.** `DurableFileStore.WriteAtomic` of `state.ovls` with `LastCommittedLogSeq = _nextLogSeq`.
10. **In-memory index publication.** `Index(reference)`.
11. **Sequence advance.** `_nextLogSeq++`.
12. **Return.** `Inserted`.

`AlreadyPresent` returns after the in-memory identity match. In this process the index is updated only after a successful flush and sidecar write. After reopen, the index is rebuilt from the log.

### Answers to the crash-consistency questions

| Question | Finding |
|---|---|
| Can `UpsertAsync` return success before the log record is durable? | No. `Inserted` is returned only after `FlushFile`. Process-termination tests show a reported upsert can be recovered. This is not a power-loss proof. |
| Can it return success before recovery metadata is durable? | No for `Inserted`. Sidecar `WriteAtomic` completes before `Index` and before return. |
| Can a failed sidecar update leave an acknowledged record that recovery subsequently rejects? | The caller is not told success if sidecar update throws. The live store fails closed. Recovery treats a log ahead of the sidecar as repairable and rewrites the sidecar. That extra frame was flushed but not acknowledged. |
| Can a retry after an ambiguous failure create a duplicate or conflicting logical reference? | After reopen, an identical retry is `AlreadyPresent`. Recovery collapses identical frames. A conflicting retry fails closed. The live process after a write failure refuses further writes until reopen. |
| Can an incomplete final frame be distinguished from corruption of a previously acknowledged record? | Incomplete last-segment bytes are truncated. A complete frame with a bad CRC fails closed and is not truncated. Truncation of an acknowledged last frame is detected only after truncation, by the sidecar watermark. |
| Can recovery truncate data that the caller was previously told was durable? | Yes, for a torn last acknowledged frame. `LocatorSegmentRecovery.Recover` truncates first. `LocatorShardStore.Recover` then fails closed because the watermark is ahead. The open fails, but the incomplete acknowledged tail has already been removed. |
| Is `state.ovls` authoritative, derived, or a recovery watermark? | Watermark plus shard identity. The `*.ovll` log is authoritative. A sidecar behind the log is rewritten. A sidecar ahead of the log fails closed. |
| Sidecar missing | Recover from the log and rewrite the sidecar, including an empty new shard. |
| Sidecar truncated or corrupt | `LocatorShardStateCodec.Decode` throws. Open fails closed. No dedicated test. |
| Sidecar ahead of the log | Fail closed. Tested. |
| Sidecar behind the log | Rewrite sidecar to the recovered last sequence. Untested crash window. |
| Is recovery deterministic after every interruption point? | The inspected code paths are deterministic for recognised segments. Unrecognised `*.ovll` names are ignored, so recovery of a damaged or misnamed log is not fail-closed. Torn acknowledged-tail recovery mutates the log before failing. |

### Durability boundary

The store reuses the existing OverviewDB contract: file `Flush(flushToDisk: true)` and directory flush after create or replace. [`OVERVIEWDB-RECOVERY.md`](OVERVIEWDB-RECOVERY.md) states that process-termination tests do not prove survival of power loss, controller cache loss, or firmware failure. This audit does not claim power-loss durability.

Distinguish:

- **Process termination:** `ProcessRestart_RecoversTheDurableMembership` kills a child after a reported upsert and reopens in the parent.
- **OS crash / power loss:** not independently verified here. Relies on the same `IDurableStorage` implementation as partition logs.
- **Storage-device failure:** out of the single-copy contract. Disk loss requires later rebuild.

---

## 5. Crash/failure matrix

| Crash/failure point | Possible on-disk state | Expected recovery result | Verified by test? |
|---|---|---|---|
| Before validation or before append | Log and sidecar unchanged | Previous membership set | No dedicated test. Clean reopen covers the idle case. |
| After append, before flush; last frame incomplete | Torn last-segment suffix; sidecar still at previous sequence | Truncate incomplete suffix; replay acknowledged prefix | Partially. `IncompleteUnacknowledgedSuffix_IsTruncatedAndEarlierFramesReplay` appends 3 extra bytes after close, which is not a live mid-write crash. |
| After flush, before sidecar update | Complete extra frame; sidecar behind | Recover extra frame; rewrite sidecar | No |
| After sidecar update, before index publication | Log and sidecar contain the new frame | Rebuild index from log | Process-restart and dispose/reopen tests cover the post-success case, not this exact in-process window. |
| After successful `Inserted` return, process kill | Durable log and sidecar | Same membership recovered | Yes. `ProcessRestart_RecoversTheDurableMembership` |
| Flush throws | Possibly complete or torn last frame; sidecar old; store failed | Torn tail truncated if incomplete; complete extra frame recovered if CRC-valid | No |
| Sidecar `WriteAtomic` throws after flush | Complete extra frame; sidecar old or previous; store failed | Rewrite sidecar from log | No |
| Identical retry after successful insert | No new frame | `AlreadyPresent` | Yes. `IdenticalRetry_IsIdempotentAndDoesNotCreateASecondLogicalMembership` |
| Conflicting retry | No overwrite | Throw; original assignment remains | Yes. `ConflictingAssignment_FailsClosedAndDoesNotOverwrite` |
| Torn last acknowledged frame | Last frame incomplete; sidecar still includes it | Fail closed. Current code truncates first, then fails on watermark. | Partially. `TornAcknowledgedFinalFrame_FailsClosedBecauseTheSidecarWatermarkIsAhead` checks the exception, not post-failure file contents or a second open. |
| Complete last frame CRC corrupt | Complete corrupt frame | Fail closed; file unchanged | Yes. `CorruptCompleteFinalFrame_FailsClosedAndIsNotTruncated` |
| Malformed complete record | Complete invalid payload | Fail closed | Yes. `MalformedCompleteRecord_FailsClosed` |
| Sidecar watermark ahead | Log shorter than watermark | Fail closed | Yes. `SidecarWatermarkAheadOfRecoveredLog_FailsClosed` |
| Sidecar missing, log present | Log only | Rebuild from log; rewrite sidecar | No dedicated test |
| Sidecar truncated or CRC-invalid | Unreadable sidecar | Fail closed | No |
| Recognised log missing, watermark > 0 | Sidecar only | Fail closed | Yes. `MissingLogWithCommittedWatermark_IsNotTreatedAsEmpty` |
| Only unrecognised `*.ovll` names present, sidecar missing | Unrecognised files remain | Should fail closed. Current code treats the shard as empty and creates `0000000000000001.ovll`. | No |
| Empty shard first open interrupted after header create, before sidecar | Header-only segment; no sidecar | Recover empty log; write sidecar 0 | No |
| Rotation interrupted after new header, before append | Empty last segment; sidecar at previous sequence | Recover both segments; continue | No |
| Non-final segment torn or corrupt | Earlier segment damaged | Fail closed; do not truncate | No |

---

## 6. Segment lifecycle and recovery findings

Creation, naming, enumeration, recovery, rotation, and disposal were traced in `LocatorShardStore` and `LocatorSegmentRecovery`.

Verified behaviour:

- Segment files are `{segmentId:x16}.ovll` under `log/`.
- Enumeration sorts by parsed identity.
- A gap in recognised identities fails closed.
- Header magic, version, reserved bytes, CRC, shard identity, and filename segment identity are checked.
- The first recovered segment must have `FirstLogSeq == 1`. Later segments must continue the previous `NextLogSeq`.
- Torn-tail truncation is allowed only on the last recognised segment.
- A complete corrupt frame fails closed.
- A non-final incomplete frame fails closed.
- Empty-shard open creates segment 1 and sidecar sequence 0.
- Dispose closes the segment stream and releases `writer.ovlk`. It does not delete the lock file or the log.

Rotation is implemented. `CommitNew` rolls when the current segment already contains frames and the next frame would exceed `MaxSegmentBytes`. The default is 256 MiB, matching the partition log. The Stage 2 implementation document does not mention rotation or the growth bound.

Defects and gaps:

- `ListSegments` silently skips every `*.ovll` whose stem is not 16 hex digits. That matches `DurableAppendLog`, but Stage 2 requires that a damaged authoritative log not be treated as an empty shard. If the only locator files are unrecognised names and the sidecar is missing or has watermark 0, `Recover` takes the empty-shard path and creates a new segment.
- Recognised segment identity is not required to start at 1 except indirectly through `FirstLogSeq`. A first file named `0000000000000002.ovll` with `FirstLogSeq == 1` would be accepted.
- Failed recovery of a torn acknowledged tail truncates before the watermark check.
- No test rotates a segment, recovers two segments, corrupts a non-final segment, or interrupts rotation.

`OpenAsync` releases the writer lock if `Recover` throws. It does not dispose a `FileStream` if `Recover` opened one and then threw. The current `Recover` paths open the append stream only at the end, after sidecar work, so the practical leak window is narrow. It is still incomplete cleanup.

---

## 7. Identity and index correctness

Durable and in-memory identity is `(canonical newsgroup, exact Message-ID octets)`.

Verified:

- Codec and store keep Message-ID octets unchanged, including case. `CaseDifferentMessageIds_RemainDistinct` covers live lookup.
- Comparison uses `SequenceEqual` on bytes. No culture-sensitive string compare was found on the identity path.
- `ByteArrayComparer` and `MembershipIdentity` hash and compare content.
- Upsert copies caller arrays into `LocatorMembershipReference`.
- Hash and bucket are not stored and are not used as store identity. `HashCollision_DoesNotMergeMessageIdIdentity` inserts two Message-IDs that share a bucket.
- One Message-ID can hold multiple newsgroups and partitions. `InsertLookupAndMultipleMemberships_AreIndependent`.
- Identical upserts are idempotent. Conflicts leave the original assignment in the live index.
- Recovery rebuilds the same logical set after dispose/reopen. `AppendDisposeReopen_ReconstructsTheSameLogicalIndex`.
- Recovery fails closed on a conflicting recovered identity. `RecoveredMembershipIdentityConflict_FailsClosed`.

Not verified by test, and not safe as currently coded:

- `Lookup` copies the list, then returns the same `LocatorMembershipReference` instances stored in `_byMessageId` and `_byIdentity`. Those objects expose writable `MessageId` and `Newsgroup` arrays. A caller can mutate stored identity in place. Dictionary keys would then be inconsistent with their hash codes. The durable log would still hold the original octets, so reopen would repair memory, but live lookup, conflict detection, and idempotency could be wrong until then.

Index updates occur under `_gate`. Concurrent callers in one process are serialised for lookup, upsert, count, and dispose. That protection is implemented. It is not documented as a thread-safety contract, and it is not tested.

---

## 8. Unsigned article-number correctness

Article numbers are `ulong` on `LocatorMembershipReference`, in the codec (`WriteUInt64` / `ReadUInt64`), in recovery, in equality, in conflict checks, and in lookup results. No `long` conversion was found on that path.

Coverage:

| Value | Codec | Disk persist, dispose, reopen, lookup |
|---|---|---|
| `long.MaxValue` | Not explicit | Not explicit |
| `long.MaxValue + 1` | Yes. `RoundTrip_PreservesEveryFieldIncludingCaseAndUnsignedBoundaries` | Yes. `UnsignedArticleNumberBoundaries_SurviveReopen` |
| `ulong.MaxValue` | Yes | Yes. Same reopen test |

The maximum value surviving encode, append, dispose, reopen, and lookup is tested. `long.MaxValue` itself is not named by a test. That is a coverage gap, not a demonstrated conversion defect.

`PartitionId` is also `ulong` end to end. Codec coverage includes `ulong.MaxValue` for `PartitionId`.

---

## 9. Writer-exclusivity findings

`OpenAsync` computes the shard path, then `ExclusiveWriterLock.Acquire` creates the shard directory if needed and opens `writer.ovlk` with `FileShare.None`. Recovery, sidecar reads, segment creation, and truncation happen after that lock. A failed lock does not recover or rewrite the log.

Verified:

- First writer creates `writer.ovlk`. `FirstWriter_OpensSuccessfullyAndCreatesTheLockFile`
- Second store instance in the same process is rejected. `SecondStoreInstance_CannotOpenTheSameShard`
- Second process is rejected. `SecondProcess_CannotOpenTheSameShardDirectory` starts `VectorNNTPD.OverviewDbService --kill-locator`.
- Lock is retained until dispose. `Lock_IsRetainedThroughoutStoreLifetimeAndReleasedAfterDisposal`
- Lock file remains after dispose. Same test.
- Reopen after clean dispose works. Same test.
- Failed recovery releases the lock: a second open fails with the corruption error, not a lock error. `FailedRecovery_ReleasesTheWriterLockAndDoesNotLeaveAWritableStore`
- Stale lock file without a live handle is not treated as a live lock. `ExclusiveWriterLock` uses the OS exclusive open.
- Stage 2 documentation correctly states that `writer.ovlk` is not `overviewdb:l:{shardId}`.

Dispose is idempotent under `_gate`. Concurrent dispose and upsert are serialised by the same gate. That is untested.

The process lock does not provide distributed ownership. Stage 3 remains responsible for the MySQL shard fence.

---

## 10. Input validation and failure behaviour

| Input | Handling |
|---|---|
| Message-ID length 5–250, brackets, no case fold | `ContractRules.IsAcceptableMessageId` |
| Newsgroup length 1–256, canonical lowercase | `ContractRules.IsCanonicalNewsgroup` |
| `PartitionId` 0 | Rejected as `InvalidField` |
| Article number 0 | Rejected as `InvalidField` |
| Payload length | Decode requires 29–529; recovery rejects 0 or > 529 before allocating a large frame |
| Frame length | Prefix plus bounded payload; max frame is 537 bytes |
| Segment header | 64 bytes, magic, version, reserved, CRC, shard and segment identity |
| Sidecar | Exact 26-byte length, magic, version, CRC, shard identity |
| Watermark | Ahead of recovered log fails closed |

Corrupt payload lengths cannot allocate unbounded frames. Recovery `ReadExactly` fails if a previously measured range ends early. Lookup of an invalid Message-ID throws; it does not return absence. Store failure throws; it is not converted to `AlreadyPresent` or an empty hit.

Remaining fail-open or incomplete cases:

- Unrecognised `*.ovll` names are ignored.
- Torn acknowledged-tail recovery mutates the file before failing closed.
- `LocatorShardOptions.ShardId` 0 is accepted. Stage 3 catalogue identity starts at 1. That is a later-stage check unless Stage 2 is required to reject it now.

No evidence was found of corruption being reported as an empty successful open when recognised segment files exist and fail validation.

---

## 11. Concurrency findings

Stage 2 remains local. Membership receiver, membership RPC, publisher journal completion, Reader/Transit publication, NNTP `240`, TAKETHIS `239`, MySQL placement authority, and partition fencing were not wired to the locator store.

`LocatorUpsertStatus.Inserted` and `AlreadyPresent` mean local log and sidecar durability only. They are not membership `Durable` / `AlreadyPresent` and not distributed locator confirmation.

The store serialises public operations with `_gate`. `UpsertAsync` is implemented as a synchronous critical section returned as `ValueTask`. Cancellation is honoured only before that section. After the write starts, the method runs to a durable result or a fail-closed store error.

Thread-safety assumptions are implicit in the lock, not stated on the public type. No concurrent upsert or lookup/upsert test exists.

---

## 12. Test evidence and gaps

Fresh run on this machine, after a Release x64 build of the OverviewDB test project:

| Command | Result |
|---|---|
| `dotnet build tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64` | Succeeded, 0 warnings, 0 errors |
| `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~VectorNNTPD.OverviewDbService.Tests.Locator"` | Passed 27, Failed 0, Skipped 0 |
| `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build` | Passed 260, Failed 0, Skipped 0 |

These results match the Stage 2 implementation report. They do not prove the untested recovery and lifecycle cases.

### What the existing tests prove

| Test | What it proves |
|---|---|
| `RoundTrip_PreservesEveryFieldIncludingCaseAndUnsignedBoundaries` | Payload/frame round-trip, case, `PartitionId` max, article `long.MaxValue+1` and `ulong.MaxValue` |
| `MinimumAndMaximumLengths_RoundTrip` | Minimum and maximum Message-ID and newsgroup lengths |
| `InvalidLengthsVersionsKindsAndCrc_AreRejected` | Invalid length, version, reserved kind, CRC, truncated header/payload |
| `KnownXxHash3Vector_MatchesUnseededHashToUInt64` | Known XxHash3 vector through `LocatorHash` |
| `GoldenOverviewDbMessageId_UsesFingerprintAndLow16BitBucket` | Golden Message-ID fingerprint and low 16-bit bucket |
| `HashCollision_DoesNotMergeMessageIdIdentity` | Same bucket does not merge two Message-IDs |
| `EmptyShard_OpensAndLooksUpMisses` | Empty open and miss |
| `InsertLookupAndMultipleMemberships_AreIndependent` | Multiple groups and partitions for one Message-ID |
| `IdenticalRetry_IsIdempotentAndDoesNotCreateASecondLogicalMembership` | Live idempotency |
| `ConflictingAssignment_FailsClosedAndDoesNotOverwrite` | Live conflict fail-closed |
| `CaseDifferentMessageIds_RemainDistinct` | Case is identity |
| `UnsignedArticleNumberBoundaries_SurviveReopen` | `long.MaxValue+1` and `ulong.MaxValue` survive dispose/reopen |
| `AppendDisposeReopen_ReconstructsTheSameLogicalIndex` | In-process reopen rebuilds the logical set |
| `IncompleteUnacknowledgedSuffix_IsTruncatedAndEarlierFramesReplay` | Extra incomplete suffix after close is truncated |
| `TornAcknowledgedFinalFrame_FailsClosedBecauseTheSidecarWatermarkIsAhead` | Shortened acknowledged tail fails open |
| `CorruptCompleteFinalFrame_FailsClosedAndIsNotTruncated` | Complete CRC failure fails closed and leaves bytes unchanged |
| `MalformedCompleteRecord_FailsClosed` | Complete invalid version fails closed |
| `SidecarWatermarkAheadOfRecoveredLog_FailsClosed` | Watermark ahead fails closed |
| `MissingLogWithCommittedWatermark_IsNotTreatedAsEmpty` | Deleted recognised segments plus watermark fail closed |
| `RecoveredMembershipIdentityConflict_FailsClosed` | Recovered conflict fails closed |
| `FailedRecovery_ReleasesTheWriterLockAndDoesNotLeaveAWritableStore` | Failed open does not keep the lock or return a store |
| `DerivedJunkSnapshot_DoesNotOverrideTheAuthoritativeLog` | Junk `index.ovli` is ignored |
| `FirstWriter_OpensSuccessfullyAndCreatesTheLockFile` | First writer and lock file |
| `SecondStoreInstance_CannotOpenTheSameShard` | Same-process second writer rejected |
| `SecondProcess_CannotOpenTheSameShardDirectory` | Actual second process rejected |
| `Lock_IsRetainedThroughoutStoreLifetimeAndReleasedAfterDisposal` | Lifetime, release, lock file retained, reopen |
| `ProcessRestart_RecoversTheDurableMembership` | Child process upsert, kill, parent reopen |

### Missing coverage required by this audit

- Multi-segment rotation and recovery
- Crash or injected failure between log flush and sidecar update
- Sidecar missing with log present
- Sidecar truncated or CRC-invalid
- Sidecar behind the log
- Failure during segment creation
- Failure during rotation
- Corruption of a non-final segment
- Concurrent upserts
- Concurrent lookup and upsert
- Caller mutation of upsert input arrays after return
- Mutation of arrays returned by lookup
- `long.MaxValue` across disk persistence
- Post-failure inspection of a torn acknowledged tail
- Unrecognised `*.ovll` names
- Duplicate identical frames on recovery

Existing append-log and partition writer-lock tests were not re-run as a separate filter in this audit. The full OverviewDB project, which contains those tests, passed.

---

## 13. Performance and resource observations

No throughput target is claimed.

Per new upsert, the inspected path allocates at least:

- one `LocatorMembershipReference` with copied Message-ID and newsgroup arrays
- one encoded frame `byte[]`
- sidecar encode buffer
- later index list growth

Lookup allocates a result array and uses span alternate lookup, so it does not allocate a temporary Message-ID key. It still returns shared reference objects.

Recovery scans each recognised segment once, allocates decoded references, and builds dictionaries. That is linear in frame count, not an obvious O(n²) scan. `ApplyRecovered` does a dictionary lookup per frame.

The store holds one append `FileStream` and one lock stream for its lifetime. All live operations take one process-wide store lock, so lookup waits behind flush. That is acceptable for Stage 2 correctness. It is not a measured contention result.

No speculative optimisation is recommended until the recovery defects are closed.

---

## 14. Findings classified by severity

No P0 finding was confirmed. The inspected successful-write path does not acknowledge before flush and sidecar update, and complete CRC corruption is not truncated.

### P1 — Unrecognised locator segments can be ignored and replaced by an empty shard

- **Classification:** Confirmed defect
- **File and method:** `LocatorShardStore.ListSegments`, `LocatorShardStore.Recover`
- **Code path:** `Directory.GetFiles(..., "*.ovll")` keeps only 16-hex stems. If that list is empty and the sidecar is missing or has watermark 0, `Recover` creates segment 1 and writes sidecar 0.
- **Failure scenario:** A shard directory contains locator frames in `log/shard.ovll` or another non-conforming name, and `state.ovls` is missing. Open succeeds as an empty shard. Later lookup reports absence.
- **Why the current implementation does not handle it:** Unrecognised names are skipped. Empty recognised-segment count is treated as a new shard unless the watermark is already greater than 0.
- **Existing tests:** `MissingLogWithCommittedWatermark_IsNotTreatedAsEmpty` covers deleted recognised files only when the sidecar watermark is non-zero.
- **Minimal correction:** Fail closed if `log/` contains any unexpected file, or any `*.ovll` name that is not a recognised segment. Do not create a new empty log while unrecognised locator files remain.
- **Blocks Stage 3:** Yes

### P1 — Recovery truncates a torn acknowledged tail before failing closed

- **Classification:** Confirmed defect
- **File and method:** `LocatorSegmentRecovery.TruncateOrFail`, then `LocatorShardStore.Recover`
- **Code path:** Last-segment incomplete frame is truncated and flushed. Only afterwards does the store compare sidecar watermark with recovered last sequence.
- **Failure scenario:** The last acknowledged frame is torn. First open truncates the torn bytes and throws because the watermark is ahead. The shard is now a clean shorter log. A later change that trusted a clean log, or a sidecar that was also damaged, would no longer see the torn acknowledged tail. Even with the sidecar intact, recovery has already discarded the incomplete acknowledged suffix instead of leaving the damaged bytes for diagnosis.
- **Why the current implementation does not handle it:** Torn-tail truncation is applied before the watermark distinguishes an unacknowledged incomplete suffix from a damaged acknowledged record. Partition recovery uses the same truncate-then-watermark pattern; Stage 2 still required fail-closed recovery of acknowledged data and no silent repair of a damaged authoritative log.
- **Existing tests:** `TornAcknowledgedFinalFrame_FailsClosedBecauseTheSidecarWatermarkIsAhead` asserts only the exception.
- **Minimal correction:** If the sidecar watermark is available, do not truncate a last-segment tail whose removal would put recovered sequence behind that watermark. Fail closed and leave the bytes unchanged. Add a test that the file is unmodified after the failed open.
- **Blocks Stage 3:** Yes

### P2 — Lookup returns mutable aliases of stored identity

- **Classification:** Confirmed defect
- **File and method:** `LocatorMembershipReference` properties; `LocatorShardStore.Lookup`; `LocatorShardStore.Index`
- **Code path:** Lookup copies the list of references, not the references or their arrays. Index stores those same instances and uses their arrays as dictionary keys.
- **Failure scenario:** A caller mutates `Lookup(...)[0].MessageId[1]`. Live lookup by the original Message-ID can miss. Conflict and idempotency checks can use the mutated identity. Dictionary hashes become stale.
- **Why the current implementation does not handle it:** The public type exposes writable arrays, and the store does not defensive-copy on return.
- **Existing tests:** None mutate returned arrays. Upsert input mutation is also untested, though the constructor copies inputs.
- **Minimal correction:** Return copies, or expose read-only memory and keep internal arrays private. Add mutation tests.
- **Blocks Stage 3:** Yes, before any later stage returns these objects to RPC or lookup callers. Stage 3 itself is catalogue work, but the local API is already unsafe to hand to another component.

### P2 — Segment rotation and multi-segment recovery are unimplemented by tests

- **Classification:** Missing test. Rotation code exists.
- **File and method:** `LocatorShardStore.Rollover`, `LocatorShardStore.Recover`
- **Failure scenario:** A defect in `FirstLogSeq` continuity, empty last-segment recovery, or rotation crash would not be caught by the current suite. Every recovery test uses a single segment.
- **Existing tests:** None set `MaxSegmentBytes` or create a second `.ovll`.
- **Minimal correction:** Add rotation, two-segment reopen, non-final-segment corruption, and interrupted-rotation tests. Document `MaxSegmentBytes` and rotation in the Stage 2 implementation note.
- **Blocks Stage 3:** Yes. This audit required multi-segment recovery coverage.

### P2 — Crash window between log flush and sidecar update is untested

- **Classification:** Missing test. Code path appears to recover by rewriting a sidecar that is behind the log.
- **File and method:** `LocatorShardStore.CommitNew`, `LocatorShardStore.Recover`
- **Failure scenario:** Process dies after `FlushFile` and before `WriteAtomic`. Reopen must keep the flushed frame and advance the sidecar. That is the intended watermark-behind rule and is not demonstrated.
- **Minimal correction:** Inject sidecar write failure or simulate a behind sidecar and prove reopen recovers the flushed membership.
- **Blocks Stage 3:** Yes

### P2 — Sidecar corruption and missing sidecar with a live log are untested

- **Classification:** Missing test. Decode fails closed on bad length or CRC.
- **File and method:** `LocatorShardStateCodec.Decode`, `LocatorShardStore.Recover`
- **Minimal correction:** Add truncated sidecar, CRC-invalid sidecar, and missing-sidecar-with-log tests.
- **Blocks Stage 3:** Yes

### P3 — Failed open cleanup does not dispose a recovery stream

- **Classification:** Confirmed limited defect
- **File and method:** `LocatorShardStore.OpenAsync` catch
- **Failure scenario:** If `Recover` later grows a path that opens the append stream and then throws, the lock is released and the stream can leak.
- **Existing tests:** Failed recovery checks lock release, not handle lifetime.
- **Minimal correction:** Make `Recover` own and dispose any stream it opens on failure.
- **Blocks Stage 3:** No, unless a leak is demonstrated on a current failure path.

### P3 — Sequence overflow is checked after the frame is flushed

- **Classification:** Confirmed limited defect
- **File and method:** `LocatorShardStore.CommitNew`
- **Failure scenario:** If `_nextLogSeq` were `ulong.MaxValue`, the frame would already be flushed before the overflow throw. Unreachable in practice for this format.
- **Minimal correction:** Check overflow before append.
- **Blocks Stage 3:** No

### P3 — First recognised segment file name is not required to be `0000000000000001.ovll`

- **Classification:** Limited defect / incomplete structural check
- **File and method:** `LocatorShardStore.Recover`
- **Failure scenario:** Continuity is enforced from the first recognised filename, plus `FirstLogSeq == 1`. A misnamed first file can still open if its header sequence starts at 1.
- **Minimal correction:** Require the first recognised segment identity to be 1.
- **Blocks Stage 3:** No, if unrecognised-file fail-closed landing is fixed first.

### Informational — Stage 2 local success is not distributed durability

Local `Inserted` / `AlreadyPresent` omit MySQL shard fencing. That matches Stage 2 scope. Later stages must not treat these results as membership ACK.

### Informational — Power-loss durability is unverified

The store uses the existing flush contract. Process-kill recovery is tested. Power loss is not.

### Informational — `long.MaxValue` is not an explicit disk test

`ulong` handling is otherwise consistent. Add the named boundary for completeness.

### Informational — Thread safety is implemented, not documented or tested

`_gate` serialises the public operations. Document the contract and add a concurrency test before exposing the store to concurrent Stage 4/5 callers.

### Informational — Duplicate identical recovery collapse is untested

`ApplyRecovered` skips an identical recovered identity. Stage 1 allows duplicate identical frames. No test writes two identical frames and reopens.

### Accepted limitation — Sidecar omits rebuild and movement metadata

Stage 1 named those fields. Stage 2 documented their deferral. Later stages must version the sidecar if they add them.

### Accepted limitation — No derived snapshot

`index.ovli` is unused. Recovery rebuilds from the log. That is acceptable for Stage 2.

### Accepted limitation — Local filesystem lock assumption

Same as the existing partition `writer.ovlk` contract.

---

## 15. Required corrections before Stage 3

Do not start Stage 3 until a separately authorised correction task has:

1. Failed closed on unrecognised or unexpected files in the shard log directory, including non-conforming `*.ovll` names, and refused to create an empty replacement log while those files remain.
2. Stopped truncating a last-segment tail when that truncation would put recovered sequence behind the sidecar watermark. Failed open must leave those bytes unchanged.
3. Stopped returning mutable aliases of stored Message-ID and newsgroup arrays.
4. Added tests for multi-segment rotation and recovery, non-final-segment corruption, flush-then-sidecar crash or injected sidecar failure, sidecar missing/corrupt/behind, returned-array mutation, and torn-tail file preservation.
5. Re-run the locator suite, the OverviewDB suite, and a follow-up audit of the corrected recovery paths.

P3 items should be fixed in the same correction task if they remain cheap, but they are not the reason for the FAIL verdict.

---

## 16. Stage 3 readiness verdict

**FAIL — NOT READY FOR STAGE 3**

Stage 2 meets a substantial part of the accepted local-store design: codec, hash helper, exclusive process lock, durable append of version 1 membership references, exact identity, unsigned article numbers on the tested paths, idempotency, conflict fail-closed, and several fail-closed recovery cases.

It does not yet meet the fail-closed recovery contract for misnamed or unrecognised log files, and it can mutate a torn acknowledged tail before rejecting the open. Lookup can corrupt live identity. Multi-segment recovery and the flush-to-sidecar crash window are unproven.

Stage 3 catalogue and fencing work is not authorised by this audit and should not begin on the current store.

**STOP.** No Stage 3 work was started. No source, test, SQL, configuration, or project file was modified by this audit.

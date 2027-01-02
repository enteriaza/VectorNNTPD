# OverviewDB D6 Stage 2 — Corrective implementation record

**Date:** 2026-12-24
**Status:** Stage 2 corrective implementation. This document records the corrections required by the independent Stage 2 audit. It does not rewrite that audit. It does not authorise Stage 3. D6 remains incomplete.

The historical audit remains [`OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION-AUDIT.md`](OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION-AUDIT.md). That report's verdict was **FAIL — NOT READY FOR STAGE 3**.

This record does not claim that Stage 2 has independently passed. A separate follow-up audit must verify the corrections.

## Findings addressed

| Audit item | Severity | Correction |
|---|---|---|
| Unrecognised locator segments ignored and replaced by an empty shard | P1 | Recovery inspects the complete shard and log directories and fails closed on unrecognised or unexpected entries |
| Torn acknowledged tail truncated before the watermark check | P1 | Truncation eligibility includes the sidecar watermark; acknowledged torn bytes are left unchanged |
| Lookup returns mutable aliases of stored identity | P2 | Lookup returns independent references; identity arrays are copied on read |
| Segment rotation and multi-segment recovery untested | P2 | Actual rotation and multi-segment recovery tests added; `MaxSegmentBytes` documented |
| Log-flush to sidecar crash window untested | P2 | Injected sidecar flush failure after log flush, then reopen recovery |
| Sidecar missing, corrupt, behind, and ahead untested | P2 | Sidecar recovery tests added against the accepted fail-closed and rebuild rules |
| Failed-open stream cleanup | P3 | Recovery disposes any opened append stream on failure; writer lock is released |
| Sequence overflow checked after flush | P3 | Overflow is checked before append |
| First recognised segment identity not required to be 1 | P3 | First recognised segment must be `0000000000000001.ovll` |
| Thread-safety contract undocumented and untested | P3 | Gate contract documented; concurrent upsert, lookup, and dispose tests added |
| Duplicate identical recovery frames untested | P3 | Recovery collapse and later `AlreadyPresent` retry tested |

## Root causes

- `ListSegments` silently skipped every `*.ovll` whose stem was not 16 hexadecimal characters. An empty recognised list with a missing sidecar or watermark zero created a new empty shard.
- `LocatorSegmentRecovery.TruncateOrFail` truncated an incomplete last-segment suffix before `Recover` compared the recovered sequence with the sidecar watermark.
- `Lookup` copied the list of internal `LocatorMembershipReference` instances. Those objects exposed writable identity arrays.
- Rotation existed, but recovery tests used a single segment. Sidecar and crash-window cases were likewise untested.
- Failed open released the writer lock but did not own a later append stream if recovery threw after opening it.
- `CommitNew` appended and flushed before checking `_nextLogSeq == ulong.MaxValue`.

## Changes made

Production:

- `LocatorShardStore` inspects accepted shard-directory and log-directory contents before deciding that a shard is empty.
- Accepted shard-directory entries: `writer.ovlk`, `state.ovls`, leftover `state.ovls.tmp`, unused `index.ovli`, and `log/`.
- Accepted log-directory entries: only `{segmentId:x16}.ovll`.
- First recognised segment identity must be 1. Identity gaps and duplicate identities fail closed.
- Last-segment torn-tail recovery receives the sidecar watermark and refuses truncation that would leave the recovered sequence behind that watermark.
- Lookup returns cloned references. Public identity getters return copies. Internal indexes keep private arrays.
- Recovery opens the append stream inside a `try`/`finally` that disposes the stream if open fails.
- Sequence overflow is rejected before a frame is written.
- Open wraps unexpected recovery I/O in `LocatorShardException` after releasing the writer lock.
- Public store operations remain serialised by `_gate`.

Tests and helpers were added under `tests/VectorNNTPD.OverviewDbService.Tests/Locator/`.

Accepted architecture was not changed: `*.ovll` remains the authoritative locator log; `state.ovls` remains the shard identity and recovery watermark; identity remains exact Message-ID octets and `(canonical newsgroup, exact Message-ID octets)`; article numbers remain `ulong`; hashing remains XxHash3 with 65,536 buckets.

No MySQL fencing, locator RPC, membership ACK integration, Reader/Transit change, rebuild, or movement was implemented.

## New and extended regression tests

Directory and empty-shard fail-closed:

- `InvalidOvllNameWithMissingSidecar_FailsClosedAndDoesNotCreateAnEmptyReplacement` — original P1 scenario
- `InvalidOvllNameWithWatermarkZero_FailsClosedAndLeavesOriginalFilesUnchanged`
- `ValidSegmentBesideInvalidlyNamedSegment_FailsClosedWithoutReplacement`
- `UnexpectedLogDirectoryFile_FailsClosedAndLeavesOriginalFilesUnchanged`

Torn acknowledged tail:

- `TornAcknowledgedFinalFrame_FailsClosedBecauseTheSidecarWatermarkIsAhead` now also checks unchanged segment bytes, unchanged sidecar bytes, no replacement segment, a second failed open, and released handles
- `IncompleteUnacknowledgedSuffix_IsTruncatedAndEarlierFramesReplay` remains
- `CorruptCompleteFinalFrame_FailsClosedAndIsNotTruncated` remains

Lookup identity:

- `LookupResults_CannotMutateStoredIdentity`
- `MutatingCallerOwnedUpsertArrays_DoesNotChangeStoredIdentity`

Rotation and multi-segment recovery:

- `SmallMaxSegmentBytes_RotatesRecoversAndAppendsOnTheActiveSegment`
- `HeaderOnlyFinalSegment_RecoversAndAcceptsTheNextAppend`
- `CorruptCompleteFrameInNonFinalSegment_FailsClosedWithoutModification`
- `IncompleteFrameInNonFinalSegment_FailsClosedWithoutTruncation`
- `InterruptedRotation_HeaderOnlyNextSegment_RecoversDeterministically`
- `SegmentIdentityGap_FailsClosed`
- `FirstRecognisedSegmentIdentity_MustBeOne`
- `MissingSegmentIdentity_FailsClosedWithoutCreatingAReplacement`

Crash window, sidecar, overflow, cleanup, duplicates, concurrency:

- `FailureAfterLogFlushBeforeSidecarReplace_RecoversTheFlushedMembership`
- `MissingSidecarWithValidLog_RebuildsWatermarkFromTheLog`
- `TruncatedSidecar_FailsClosedWithoutModifyingTheLog`
- `CrcInvalidSidecar_FailsClosedWithoutModifyingTheLog`
- `SidecarWithInvalidVersion_FailsClosedWithoutModifyingTheLog`
- `SidecarWithInvalidIdentity_FailsClosedWithoutModifyingTheLog`
- `SidecarWatermarkBehindValidLog_AdvancesWithoutDuplicateMembership`
- `SidecarWatermarkAheadOfRecoveredLog_FailsClosedWithoutModifyingAuthoritativeData`
- `FailedOpenAfterAppendStreamIsOpened_ReleasesHandlesAndTheWriterLock`
- `SequenceOverflow_FailsBeforeAppendingAFrame`
- `DuplicateIdenticalRecoveryFrames_CollapseToOneMembership`
- `ConcurrentDistinctUpserts_BothBecomeDurable`
- `ConcurrentIdenticalUpserts_ProduceOneLogicalMembership`
- `ConcurrentLookupAndUpsert_NeverObservesAPartialIdentity`
- `DisposeRacingWithUpsert_HasADeterministicSerialisedOutcome`

## Verification

Executed on this machine after the corrective implementation:

| Command | Result |
|---|---|
| `dotnet build tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64` | Succeeded. Warnings: 0. Errors: 0 |
| `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~VectorNNTPD.OverviewDbService.Tests.Locator"` | Passed: 56, Failed: 0, Skipped: 0 |
| `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build` | Passed: 289, Failed: 0, Skipped: 0 |

No locator or OverviewDB test was skipped. The solution-wide build was not re-run for this corrective task. Power-loss survival beyond the existing `IDurableStorage` contract remains unverified.

## Remaining limitations

- Stage 2 is still local storage only. Local `Inserted` and `AlreadyPresent` are not distributed durability or membership ACK.
- A separate independent re-audit is required before Stage 3 can be considered.
- Sidecar rebuild and movement metadata remain deferred.
- Compaction of duplicate identical frames is not implemented. Recovery collapses them in memory.
- No derived snapshot is written.
- Writer exclusivity still assumes a local filesystem that honours `FileShare.None` / `flock`.
- Duplicate segment identities cannot be created as two files with the same recognised name on this filesystem. Recovery still fails closed if that condition is observed.
- Interrupted rotation is recovered from the durable leftover of a header-only next segment. A crash in the middle of header write is covered by the existing fail-closed header validation, not by a process-kill during `CreateSegment`.

**STOP.** Stage 3 was not started.

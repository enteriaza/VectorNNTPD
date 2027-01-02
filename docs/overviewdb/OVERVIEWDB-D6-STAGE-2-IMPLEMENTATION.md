# OverviewDB D6 Stage 2 — Local locator shard store and recovery

**Date:** 2026-12-24
**Status:** Stage 2 local-store implementation, including the 2026-12-24 corrective pass after the independent Stage 2 audit and the later F12/F13 rollover fail-closed correction. The project owner authorised D6 Stage 2 only. This document records the implemented local shard store. It does not authorise Stage 3 or later D6 work, and it does not constitute independent Stage 2 acceptance. D6 remains incomplete. Membership ACK, locator RPC, MySQL schema, cluster lookup, rebuild, and movement are unchanged. The original independent audit remains [`OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION-AUDIT.md`](OVERVIEWDB-D6-STAGE-2-IMPLEMENTATION-AUDIT.md). The first corrective record is [`OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md`](OVERVIEWDB-D6-STAGE-2-CORRECTIONS.md). The follow-up audit that identified F12 and F13 remains [`OVERVIEWDB-D6-STAGE-2-FOLLOW-UP-AUDIT.md`](OVERVIEWDB-D6-STAGE-2-FOLLOW-UP-AUDIT.md).

Authoritative contracts:

- [`OVERVIEWDB-D6-STAGE-1-DESIGN.md`](OVERVIEWDB-D6-STAGE-1-DESIGN.md)
- [`OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md`](OVERVIEWDB-D6-IMPLEMENTATION-PLAN.md)
- [`OVERVIEWDB-D0-DECISION-REGISTER.md`](OVERVIEWDB-D0-DECISION-REGISTER.md)
- [`OVERVIEWDB-RECOVERY.md`](OVERVIEWDB-RECOVERY.md)

Stage 1 remains the selected design. This document describes what Stage 2 actually implemented.

## Scope

Stage 2 implements one local, single-copy, durable locator shard store:

- version 1 membership-reference codec
- XxHash3 fingerprint and virtual-bucket helper
- shard directory layout, exclusive `writer.ovlk`, durable `*.ovll` append, and `state.ovls` sidecar
- derived in-memory lookup index rebuilt from the log
- idempotent insert, conflict fail-closed, and exact Message-ID lookup
- recovery that fails closed on unrecognised log files, inspects the sidecar watermark before truncating a torn last-segment tail, and fails closed on corrupt complete records

Stage 2 does not map virtual buckets to physical shards, fence shards in MySQL, serve locator RPC, ACK memberships, rebuild, or move shards.

## Why `DurableAppendLog` was not reused

`DurableAppendLog` and `SegmentRecovery` are partition-log types. They encode `OVLG` magic, a partition identity in the segment header, overview `LogPayload` frames, and `*.ovlg` file names. `DurableAppendLog` also locks the log directory rather than a locator shard directory. Writing locator records through that API would mix locator membership references into partition membership logs.

Stage 2 therefore implements a sibling locator log that reuses:

- `ExclusiveWriterLock` and `writer.ovlk`
- `IDurableStorage` / `PlatformDurableStorage`
- CRC-32C
- `DurableFileStore.WriteAtomic`
- the existing torn-tail versus complete-frame recovery rule
- `Fingerprint.Compute`

## Implemented types and files

Production types live under `src/VectorNNTPD.OverviewDbService/Locator/`:

| Type | Role |
|---|---|
| `LocatorLimits` | Frozen version 1 sizes, kinds, and 65,536 virtual buckets |
| `LocatorHash` | `Fingerprint.Compute` plus `bucketId = (ushort)(fingerprint & 0xFFFF)` |
| `LocatorMembershipReference` | One independent membership reference |
| `LocatorRecordCodec` | Payload and CRC-32C frame encode/decode |
| `LocatorLogCodec` / `LocatorSegmentHeader` | `OVLL` segment headers with shard identity |
| `LocatorSegmentRecovery` | Scan, torn-tail truncation, fail-closed corruption |
| `LocatorShardState` / `LocatorShardStateCodec` | `state.ovls` sidecar |
| `LocatorShardStore` | Open, recover, lookup, upsert, dispose |
| `LocatorShardOptions` / `LocatorShardException` / `LocatorUpsertStatus` | Open configuration, fail-closed errors, durable upsert result |

Tests live under `tests/VectorNNTPD.OverviewDbService.Tests/Locator/`.

Test-only process helpers were added to `Program.cs` and `KillHost.cs` as `--kill-locator`, matching the existing `--kill-host` and `--kill-ingest` recovery helpers. Those helpers do not change D1–D5 publication behaviour.

## Hash and bucket selection

- Fingerprint: `Fingerprint.Compute`, which is `XxHash3.HashToUInt64` of the exact Message-ID octets with seed `0`.
- Virtual buckets: 65,536.
- `bucketId = (ushort)(fingerprint & 0xFFFF)`.
- Stage 2 does not implement physical shard placement or catalogue mapping.
- Hash and bucket are lookup aids. Exact Message-ID octets remain identity. Case is preserved.

Pinned vectors:

- `XxHash3.HashToUInt64("123456789") == 0x72DCB18B67A17DFF`
- OverviewDB golden Message-ID `<phase1@example.com>` fingerprint `adc8572c247116e1`

## Durable directory layout

```text
{DataDirectory}/locator/{shardId:x16}/
  writer.ovlk
  log/{segmentId:x16}.ovll
  state.ovls
```

Accepted shard-directory entries are:

- `writer.ovlk`
- `state.ovls`
- leftover `state.ovls.tmp` from an interrupted `DurableFileStore.WriteAtomic` sidecar replacement
- unused derived `index.ovli`
- the `log` subdirectory

The `log` directory may contain only recognised segment files named `{segmentId:x16}.ovll`. Recovery inspects the complete shard and log directories before treating a shard as empty. An unrecognised `*.ovll` name, any other file, a subdirectory, or another unexpected shard-directory entry fails closed. Open does not create a replacement empty segment or rewrite the sidecar while those entries remain. Original files are left unchanged.

`index.ovli` is not written. The derived index is rebuilt from the authoritative log on every open. A stray derived file does not override log data.

`writer.ovlk` is acquired on the shard directory before recovery and is never deleted on shutdown.

## Segment rotation

`MaxSegmentBytes` is the maximum size of one `*.ovll` file, including the 64-byte header. The default is 256 MiB. Open rejects a value smaller than one header plus one minimum frame.

When the active segment already contains at least one frame and the next frame would exceed `MaxSegmentBytes`, the store:

1. Flushes the active segment.
2. Closes that append stream.
3. Creates the next segment identity with `FirstLogSeq` equal to the next implicit log sequence.
4. Appends subsequent frames to the new segment.

A single frame larger than `MaxSegmentBytes` fails closed. Segment identities start at `0000000000000001.ovll` and increase by one with no gaps. Recovery requires the first recognised segment identity to be 1. A crash after the next header is durable and before any frame is appended leaves a header-only final segment. Recovery accepts that empty final segment and continues from the previous committed sequence.

The follow-up audit found that `CommitNew` invoked `Rollover` outside the write-failure `try`/`catch`. `Rollover` could dispose the active append stream and then throw a raw `IOException` without setting `_failure`. Lookup of previously committed memberships still succeeded, and a later upsert threw `ObjectDisposedException`.

Rollover I/O failure now uses the same writer-failure mechanism as an ordinary append or sidecar failure. The triggering upsert throws `LocatorShardException` and does not report `Inserted`. The original exception is preserved as the inner exception. `_stream` is cleared before the active stream is disposed, and the next segment identity and append stream are published only after the replacement stream has been opened. If the new stream is opened and a later rollover step fails, that stream is disposed during failure handling. Subsequent `Lookup` and `UpsertAsync` throw `LocatorShardException` until the store is disposed and reopened. Dispose remains safe, and the writer lock stays held until disposal. Lookup continues to succeed after ordinary successful writes. Validation errors that occur before I/O or mutation do not mark the store failed.

Rollover failure leaves one of these on-disk states. Recovery is not weakened to make a failed rollover reopen successfully, and an uncertain next segment is not deleted or truncated to force a later open:

| Failure boundary | On-disk outcome | Recovery |
|---|---|---|
| Active-segment flush fails | Previous segment remains authoritative. The next segment is not created. | Reopen recovers the previously committed membership. |
| Active-stream dispose fails | The previous segment remains on disk. The live store is failed. | Reopen follows the files actually present. |
| Next-segment creation fails | Previous segment remains intact. A leftover unusable next-segment name, if present, is left unchanged. | Open fails closed when that leftover cannot be recovered as a valid segment. The previous segment is not rewritten. |
| Header write leaves a partial next segment | Previous segment remains intact. The short next segment is left unchanged. | Open fails closed because the next segment is shorter than the 64-byte header. |
| Header flush fails | Previous segment remains intact. The next-segment bytes are whatever the failed flush actually left. | If the next header is complete and valid, reopen accepts the header-only final segment. If the header is absent, short, or invalid, open fails closed and leaves those bytes unchanged. |
| Log-directory flush fails after a durable header | A header-only next segment remains. | Reopen recovers the previous membership and appends the next frame to that header-only segment. |
| New append-stream open fails after a durable header | A header-only next segment remains. The old append stream is not reused. | Reopen recovers the header-only next segment and continues correctly. |
| Frame append or flush fails after rollover succeeded | The new segment is the active log. The live store is failed. | Reopen recovers every complete membership frame that remains valid in the log. |

`FileStream.Write` of the next-segment header and `FileStream.Dispose` of the active stream are not methods on `IDurableStorage`. The header-write regression therefore reaches `CreateSegment`, then truncates the create stream to a partial header at the subsequent header `FlushFile` and throws. Active-stream dispose failure is handled by the same fail-closed rollover path in source. The first durability operation after the new append stream is published is the membership-frame flush; that boundary is covered by a regression test.

## Durable record layout

One complete frame is:

| Field | Encoding |
|---|---|
| Payload length | `u32` little-endian |
| Frame CRC | CRC-32C of the payload |
| Record version | `u16` little-endian, version `1` |
| Record kind | `u8`, `1` = `MembershipReference` |
| Message-ID length | `u16` |
| Message-ID octets | raw bytes, 5–250 |
| Newsgroup length | `u16` |
| Canonical newsgroup octets | raw bytes, 1–256 |
| `PartitionId` | `u64` little-endian |
| Article number | `u64` little-endian |

The payload does not store overview text, article bodies, `ServerId`, generation, producer sequence, or fingerprint.

`PartitionId` and article number `0` are rejected. Article numbers remain `ulong`, including values above `long.MaxValue` and `ulong.MaxValue`.

Kind `2` (`MembershipReferenceReplaced`) is reserved for later D9 work. Stage 2 does not write it. A complete frame with that kind fails closed.

Log sequence is implicit: the first segment starts at sequence `1`, and each complete frame advances the sequence by one. The sequence is not stored inside the membership-reference payload.

## Sidecar

`state.ovls` version 1 records:

- magic `OVLS`
- format version `1`
- shard identity
- last committed locator log sequence
- CRC-32C of the preceding bytes

Stage 1 named rebuild and movement completion metadata as later sidecar content. Stage 2 does not implement rebuild or movement, so those fields are not written. A later stage that needs them must version the sidecar.

A missing sidecar with a valid non-empty log is rebuilt from the recovered log. If a crash leaves the recovered log ahead of the sidecar, recovery rewrites the sidecar from the log. A truncated sidecar, CRC-invalid sidecar, unsupported version, or shard-identity mismatch fails closed and does not rewrite the sidecar or mutate the log. If the sidecar watermark is ahead of the recovered log, open fails closed and leaves authoritative bytes unchanged.

## Open, write, and lookup

1. Acquire shard-directory `writer.ovlk`.
2. Recover every `*.ovll` segment in identity order.
3. Rebuild the derived Message-ID map and the membership-identity map.
4. Hold the lock until dispose.

`UpsertAsync` validates exact Message-ID octets and canonical newsgroup octets, then:

- returns `AlreadyPresent` when the identical `(Message-ID, newsgroup, PartitionId, article number)` is already durable
- throws `LocatorShardException` when the same membership identity already has a different `PartitionId` or article number
- appends a new frame, flushes with `FlushFile(flushToDisk: true)`, updates `state.ovls`, then updates the derived index

A successful insert is not reported until that durable flush and sidecar update have completed. Identical retries do not append a second logical membership. Last-write-wins is not used.

`Lookup` returns every membership reference whose stored Message-ID octets match exactly. A miss is an empty list from a recovered open store. Store failure is thrown; it is not converted into absence.

Returned membership references are independent copies. `MessageId` and `Newsgroup` each return a further copy of the stored octets. Mutating a returned array cannot change dictionary identity, conflict detection, or later lookup. `UpsertAsync` still copies caller-owned arrays before retaining them.

All public store operations, including `Lookup`, `UpsertAsync`, `MembershipCount`, and `DisposeAsync`, are serialised by one gate. Concurrent callers observe sequential outcomes. Dispose racing with an operation either lets that operation finish first or causes the operation to observe a closed store and throw.

## Recovery

Recovery reconstructs the derived index from complete CRC-valid frames.

- The sidecar watermark is consulted before any torn last-segment suffix is truncated. If truncation would leave the recovered log behind that watermark, open fails closed, the original log and sidecar bytes remain unchanged, and the writer lock is released.
- An incomplete last-segment suffix beyond the sidecar watermark may be truncated, matching the partition append-log torn-tail rule for unacknowledged bytes.
- A complete frame with an invalid CRC, version, kind, length, or field fails closed and is not skipped or truncated. The same fail-closed rule applies to a complete or incomplete frame in a non-final segment.
- Segment identity gaps, a first recognised segment whose identity is not 1, first-log-sequence contradictions, recovered membership-identity conflicts, sidecar CRC failure, sidecar shard mismatch, unrecognised log files, and a missing log with a non-zero watermark fail closed.
- A damaged or unrecognised log is never treated as an empty shard.
- Failed recovery disposes any opened append stream, disposes the writer lock, and does not return a writable store.
- Duplicate identical frames collapse to one logical membership.
- `_nextLogSeq` overflow is checked before a frame is appended.

A clean reopen reconstructs the same logical membership set as before shutdown.

## Writer exclusivity

The process lock is `writer.ovlk` in the shard directory. It is not the MySQL named lock `overviewdb:l:{shardId}` and does not provide distributed ownership protection.

- The first opener acquires the lock before recovery.
- A second store instance or process cannot open the same shard as a writer.
- The lock is retained for the store lifetime.
- Dispose and failed startup release the lock handle.
- The lock file remains after disposal.
- A new writer can open the shard after clean disposal or after the previous process exits.

## Test coverage

Focused tests cover codec round-trip and rejection, hash and bucket selection, store insert/lookup/idempotency/conflict, immutable lookup identity, recovery, unrecognised log files, sidecar cases, multi-segment rotation, rollover I/O failure, the log-flush-to-sidecar crash window, concurrency, and writer exclusivity.

The rollover-failure tests inject one boundary each: active-segment flush, next-segment creation against a leftover empty next-segment file, partial header write, header flush, log-directory flush, new append-stream open blocked by an exclusive hold after the directory flush, and membership-frame flush after a successful rollover. Each test asserts that the intended seam was reached, that the triggering upsert throws `LocatorShardException`, that later lookup and upsert fail closed without `ObjectDisposedException`, that the writer lock remains held until disposal, and that reopen follows the files actually present.

The earlier Stage 2 run recorded 27 locator tests and 260 OverviewDB tests. After the first corrective pass, the locator filter recorded 56 passed tests and the OverviewDB project recorded 289 passed tests. After the F12/F13 correction, executed on this machine:

| Command | Result |
|---|---|
| `dotnet build tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64` | Succeeded. Warnings: 0. Errors: 0 |
| `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build --filter "FullyQualifiedName~VectorNNTPD.OverviewDbService.Tests.Locator"` | Passed: 63, Failed: 0, Skipped: 0 |
| `dotnet test tests/VectorNNTPD.OverviewDbService.Tests/VectorNNTPD.OverviewDbService.Tests.csproj --configuration Release -p:Platform=x64 --no-build` | Passed: 296, Failed: 0, Skipped: 0 |

The process-restart test starts a child OverviewDB process, waits until that process reports a durable locator upsert, kills the child, and reopens the shard in the parent. Dispose/reopen tests are additional in-process evidence. Neither class of test proves power-loss survival beyond the existing `IDurableStorage` contract.

## Known limitations and unverified assumptions

- Stage 2 is local storage only. It is not on the production membership publication path.
- Bucket-to-shard mapping, MySQL catalogue schema, named shard locks, and `OVDL` RPC are Stage 3 and later.
- Sidecar rebuild and movement completion metadata are not implemented.
- Compaction of duplicate identical frames is not implemented. Recovery collapses them in memory.
- No derived snapshot is written.
- Writer exclusivity assumes a local filesystem that honours `FileShare.None` / `flock`, the same assumption as the existing partition lock.
- No throughput or latency claim is made.
- Process termination during next-segment header write is not covered by a repository test. A leftover short or invalid header fails closed, and the earlier segment remains intact.
- Power-loss survival beyond the existing `IDurableStorage` contract remains unverified. The rollover-failure tests inject process-level I/O failures.
- Stage 3 and later stages remain unauthorised by this document. Independent Stage 2 acceptance still requires a separate re-audit.

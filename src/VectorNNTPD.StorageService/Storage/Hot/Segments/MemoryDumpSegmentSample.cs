namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Per-segment fill + dump timing for attributing sustained ingestion vs bulk WriteAsync.
    /// </summary>
    /// <remarks>
    /// Wall-clock fields are UTC ticks (<see cref="DateTime.UtcNow"/>.<see cref="DateTime.Ticks"/>).
    /// Duration fields use <see cref="System.Diagnostics.Stopwatch"/> ticks.
    /// Fill rate uses append-work time (gate held constructing records, excluding dump-slot wait).
    /// Write throughput uses the dump WriteAsync window only.
    /// </remarks>
    public sealed class MemoryDumpSegmentSample
    {
        /// <summary>Creates an immutable sample for one successful sealed-segment dump.</summary>
        public MemoryDumpSegmentSample(
            uint segmentId,
            long bytesWritten,
            int articleCount,
            long activatedUtcTicks,
            long firstRecordUtcTicks,
            long lastRecordUtcTicks,
            long sealedUtcTicks,
            long writeStartedUtcTicks,
            long writeCompletedUtcTicks,
            long flushToDiskStartedUtcTicks,
            long flushToDiskCompletedUtcTicks,
            long renameCompletedUtcTicks,
            long bufferReleasedUtcTicks,
            long appendWorkStopwatchTicks,
            long appendGateWaitStopwatchTicks,
            long dumpSlotWaitStopwatchTicks,
            long writeStopwatchTicks,
            long flushManagedStopwatchTicks,
            long flushToDiskStopwatchTicks,
            long closeStopwatchTicks,
            long renameStopwatchTicks,
            long releaseStopwatchTicks,
            long totalDumpStopwatchTicks,
            MemoryDumpPersistenceMode persistenceMode,
            long handoffPublishedUtcTicks = 0,
            long dumpWorkerClaimedUtcTicks = 0,
            long sealStopwatchTicks = 0,
            long swapStopwatchTicks = 0,
            long handoffPublishStopwatchTicks = 0,
            long dumpScheduleDelayStopwatchTicks = 0,
            long openStopwatchTicks = 0)
        {
            SegmentId = segmentId;
            BytesWritten = bytesWritten;
            ArticleCount = articleCount;
            ActivatedUtcTicks = activatedUtcTicks;
            FirstRecordUtcTicks = firstRecordUtcTicks;
            LastRecordUtcTicks = lastRecordUtcTicks;
            SealedUtcTicks = sealedUtcTicks;
            WriteStartedUtcTicks = writeStartedUtcTicks;
            WriteCompletedUtcTicks = writeCompletedUtcTicks;
            FlushToDiskStartedUtcTicks = flushToDiskStartedUtcTicks;
            FlushToDiskCompletedUtcTicks = flushToDiskCompletedUtcTicks;
            RenameCompletedUtcTicks = renameCompletedUtcTicks;
            BufferReleasedUtcTicks = bufferReleasedUtcTicks;
            AppendWorkStopwatchTicks = appendWorkStopwatchTicks;
            AppendGateWaitStopwatchTicks = appendGateWaitStopwatchTicks;
            DumpSlotWaitStopwatchTicks = dumpSlotWaitStopwatchTicks;
            WriteStopwatchTicks = writeStopwatchTicks;
            FlushManagedStopwatchTicks = flushManagedStopwatchTicks;
            FlushToDiskStopwatchTicks = flushToDiskStopwatchTicks;
            CloseStopwatchTicks = closeStopwatchTicks;
            RenameStopwatchTicks = renameStopwatchTicks;
            ReleaseStopwatchTicks = releaseStopwatchTicks;
            TotalDumpStopwatchTicks = totalDumpStopwatchTicks;
            PersistenceMode = persistenceMode;
            HandoffPublishedUtcTicks = handoffPublishedUtcTicks;
            DumpWorkerClaimedUtcTicks = dumpWorkerClaimedUtcTicks;
            SealStopwatchTicks = sealStopwatchTicks;
            SwapStopwatchTicks = swapStopwatchTicks;
            HandoffPublishStopwatchTicks = handoffPublishStopwatchTicks;
            DumpScheduleDelayStopwatchTicks = dumpScheduleDelayStopwatchTicks;
            OpenStopwatchTicks = openStopwatchTicks;
        }

        /// <summary>Sealed segment id.</summary>
        public uint SegmentId { get; }

        /// <summary>Octets in the sealed buffer (header + records).</summary>
        public long BytesWritten { get; }

        /// <summary>Complete records appended before seal.</summary>
        public int ArticleCount { get; }

        /// <summary>UTC ticks when the buffer was activated for this generation.</summary>
        public long ActivatedUtcTicks { get; }

        /// <summary>UTC ticks of the first committed record (0 if empty).</summary>
        public long FirstRecordUtcTicks { get; }

        /// <summary>UTC ticks of the last committed record (0 if empty).</summary>
        public long LastRecordUtcTicks { get; }

        /// <summary>UTC ticks when the segment was sealed.</summary>
        public long SealedUtcTicks { get; }

        /// <summary>UTC ticks when sequential disk WriteAsync began.</summary>
        public long WriteStartedUtcTicks { get; }

        /// <summary>UTC ticks when the last WriteAsync completed.</summary>
        public long WriteCompletedUtcTicks { get; }

        /// <summary>UTC ticks when <c>Flush(true)</c> began (0 when skipped).</summary>
        public long FlushToDiskStartedUtcTicks { get; }

        /// <summary>UTC ticks when <c>Flush(true)</c> completed (0 when skipped).</summary>
        public long FlushToDiskCompletedUtcTicks { get; }

        /// <summary>UTC ticks when the temp→final rename completed.</summary>
        public long RenameCompletedUtcTicks { get; }

        /// <summary>UTC ticks when the sealed buffer was released for reuse.</summary>
        public long BufferReleasedUtcTicks { get; }

        /// <summary>Stopwatch ticks holding the append gate while constructing records.</summary>
        public long AppendWorkStopwatchTicks { get; }

        /// <summary>Stopwatch ticks producers spent waiting for the append gate during this fill.</summary>
        public long AppendGateWaitStopwatchTicks { get; }

        /// <summary>Stopwatch ticks waiting for the dump slot at seal (backpressure).</summary>
        public long DumpSlotWaitStopwatchTicks { get; }

        /// <summary>
        /// Stopwatch ticks creating the dump directory (if needed) and opening the temp FileStream
        /// (not included in <see cref="WriteStopwatchTicks"/>).
        /// </summary>
        public long OpenStopwatchTicks { get; }

        /// <summary>Stopwatch ticks spent in sequential WriteAsync.</summary>
        public long WriteStopwatchTicks { get; }

        /// <summary>Stopwatch ticks in managed <c>FlushAsync</c>.</summary>
        public long FlushManagedStopwatchTicks { get; }

        /// <summary>Stopwatch ticks in <c>Flush(true)</c> (0 when skipped).</summary>
        public long FlushToDiskStopwatchTicks { get; }

        /// <summary>Stopwatch ticks disposing the dump FileStream.</summary>
        public long CloseStopwatchTicks { get; }

        /// <summary>Stopwatch ticks in atomic rename.</summary>
        public long RenameStopwatchTicks { get; }

        /// <summary>Stopwatch ticks waiting for readers then releasing the buffer.</summary>
        public long ReleaseStopwatchTicks { get; }

        /// <summary>Stopwatch ticks for the complete dump operation.</summary>
        public long TotalDumpStopwatchTicks { get; }

        /// <summary>Persistence mode in effect for this dump.</summary>
        public MemoryDumpPersistenceMode PersistenceMode { get; }

        /// <summary>UTC ticks when the sealed buffer was published to the dump worker channel.</summary>
        public long HandoffPublishedUtcTicks { get; }

        /// <summary>UTC ticks when the dump worker dequeued/claimed the job.</summary>
        public long DumpWorkerClaimedUtcTicks { get; }

        /// <summary>Stopwatch ticks spent sealing the buffer under the append gate.</summary>
        public long SealStopwatchTicks { get; }

        /// <summary>Stopwatch ticks spent activating the free buffer and swapping ownership.</summary>
        public long SwapStopwatchTicks { get; }

        /// <summary>Stopwatch ticks spent publishing the job into the single-slot handoff channel.</summary>
        public long HandoffPublishStopwatchTicks { get; }

        /// <summary>Stopwatch ticks from handoff publish timestamp to dump-worker claim.</summary>
        public long DumpScheduleDelayStopwatchTicks { get; }

        /// <summary>Fill rate over append-work time only (MiB/s).</summary>
        public double FillMebibytesPerSecond => RateMibPerSec(BytesWritten, AppendWorkStopwatchTicks);

        /// <summary>Wall fill span from activation to seal (ms).</summary>
        public double FillWallMilliseconds =>
            ActivatedUtcTicks <= 0 || SealedUtcTicks <= 0
                ? 0
                : (SealedUtcTicks - ActivatedUtcTicks) / (double)TimeSpan.TicksPerMillisecond;

        /// <summary>WriteAsync-only throughput (MiB/s).</summary>
        public double WriteMebibytesPerSecond => RateMibPerSec(BytesWritten, WriteStopwatchTicks);

        /// <summary>Forced-persistence MiB/s over Flush(true) only (not a device transfer rate).</summary>
        public double PersistenceFlushMebibytesPerSecond =>
            RateMibPerSec(BytesWritten, FlushToDiskStopwatchTicks);

        /// <summary>End-to-end dump throughput (MiB/s).</summary>
        public double DumpPipelineMebibytesPerSecond => RateMibPerSec(BytesWritten, TotalDumpStopwatchTicks);

        /// <summary>Append-work elapsed in milliseconds.</summary>
        public double AppendWorkMilliseconds => TicksToMs(AppendWorkStopwatchTicks);

        /// <summary>Dump-slot wait at seal in milliseconds.</summary>
        public double DumpSlotWaitMilliseconds => TicksToMs(DumpSlotWaitStopwatchTicks);

        /// <summary>Temp-file open/create elapsed in milliseconds.</summary>
        public double OpenMilliseconds => TicksToMs(OpenStopwatchTicks);

        /// <summary>WriteAsync elapsed in milliseconds.</summary>
        public double WriteMilliseconds => TicksToMs(WriteStopwatchTicks);

        /// <summary>FileStream dispose/close elapsed in milliseconds.</summary>
        public double CloseMilliseconds => TicksToMs(CloseStopwatchTicks);

        /// <summary>Atomic rename elapsed in milliseconds.</summary>
        public double RenameMilliseconds => TicksToMs(RenameStopwatchTicks);

        /// <summary>Reader-drain + owner-release elapsed in milliseconds.</summary>
        public double ReleaseMilliseconds => TicksToMs(ReleaseStopwatchTicks);

        /// <summary><c>Flush(true)</c> elapsed in milliseconds.</summary>
        public double FlushToDiskMilliseconds => TicksToMs(FlushToDiskStopwatchTicks);

        /// <summary>Complete dump elapsed in milliseconds.</summary>
        public double TotalDumpMilliseconds => TicksToMs(TotalDumpStopwatchTicks);

        /// <summary>Dump-worker scheduling delay in milliseconds.</summary>
        public double DumpScheduleDelayMilliseconds => TicksToMs(DumpScheduleDelayStopwatchTicks);

        /// <summary>Handoff channel publish elapsed in milliseconds.</summary>
        public double HandoffPublishMilliseconds => TicksToMs(HandoffPublishStopwatchTicks);

        /// <summary>Converts stopwatch ticks to milliseconds.</summary>
        private static double TicksToMs(long ticks) =>
            ticks <= 0 ? 0 : ticks * 1000.0 / System.Diagnostics.Stopwatch.Frequency;

        /// <summary>MiB/s from bytes and stopwatch ticks.</summary>
        private static double RateMibPerSec(long bytes, long ticks)
        {
            if (bytes <= 0 || ticks <= 0)
            {
                return 0;
            }

            var seconds = ticks / (double)System.Diagnostics.Stopwatch.Frequency;
            return bytes / (1024.0 * 1024.0) / seconds;
        }
    }
}

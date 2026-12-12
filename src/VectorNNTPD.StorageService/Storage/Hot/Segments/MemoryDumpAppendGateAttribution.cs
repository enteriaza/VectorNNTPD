using System.Diagnostics;

namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>
    /// Diagnostic-only fine-grained timing for the framed publish path under the append gate.
    /// Disabled by default; when enabled, uses preallocated sample slots (no per-article heap alloc).
    /// </summary>
    /// <remarks>
    /// This type does not change append-gate semantics. It exists solely for controlled attribution benches.
    /// </remarks>
    public sealed class MemoryDumpAppendGateAttribution
    {
        /// <summary>Maximum per-article samples retained for percentile reporting.</summary>
        public const int MaxSamples = 2048;

        private readonly long[] _recheckSamples = new long[MaxSamples];
        private readonly long[] _capacitySamples = new long[MaxSamples];
        private readonly long[] _digestSamples = new long[MaxSamples];
        private readonly long[] _payloadCopySamples = new long[MaxSamples];
        private readonly long[] _crcSamples = new long[MaxSamples];
        private readonly long[] _headerSamples = new long[MaxSamples];
        private readonly long[] _metadataSamples = new long[MaxSamples];
        private readonly long[] _indexSamples = new long[MaxSamples];
        private readonly long[] _bookkeepingSamples = new long[MaxSamples];
        private readonly long[] _holdSamples = new long[MaxSamples];
        private readonly long[] _allocUnderGateSamples = new long[MaxSamples];
        private int _sampleCount;

        private long _recheckTicks;
        private long _capacityTicks;
        private long _digestTicks;
        private long _payloadCopyTicks;
        private long _crcTicks;
        private long _headerTicks;
        private long _metadataTicks;
        private long _indexTicks;
        private long _bookkeepingTicks;
        private long _holdTicks;
        private long _gateWaitTicks;
        private long _allocBytesUnderGate;
        private long _invocations;

        /// <summary>Creates an enabled attribution collector.</summary>
        public MemoryDumpAppendGateAttribution()
        {
        }

        /// <summary>Gets successful framed commits recorded.</summary>
        public long Invocations => Interlocked.Read(ref _invocations);

        /// <summary>Gets aggregate gate-wait ticks (acquisition, outside hold).</summary>
        public long GateWaitTicks => Interlocked.Read(ref _gateWaitTicks);

        /// <summary>Gets aggregate hold ticks (matches metrics hold after seal-wait exclusion).</summary>
        public long HoldTicks => Interlocked.Read(ref _holdTicks);

        /// <summary>Gets aggregate ticks for under-gate first-wins recheck.</summary>
        public long RecheckTicks => Interlocked.Read(ref _recheckTicks);

        /// <summary>Gets aggregate ticks for capacity check (excludes dump-slot wait).</summary>
        public long CapacityCheckTicks => Interlocked.Read(ref _capacityTicks);

        /// <summary>Gets aggregate ticks copying the message-id digest.</summary>
        public long DigestTicks => Interlocked.Read(ref _digestTicks);

        /// <summary>Gets aggregate ticks for payload memcpy into the active segment.</summary>
        public long PayloadCopyTicks => Interlocked.Read(ref _payloadCopyTicks);

        /// <summary>Gets aggregate ticks for CRC32 over the copied payload.</summary>
        public long CrcTicks => Interlocked.Read(ref _crcTicks);

        /// <summary>Gets aggregate ticks writing record header + trailer.</summary>
        public long HeaderWriteTicks => Interlocked.Read(ref _headerTicks);

        /// <summary>Gets aggregate ticks for buffer commit / first-last record metadata.</summary>
        public long MetadataTicks => Interlocked.Read(ref _metadataTicks);

        /// <summary>Gets aggregate ticks for index TryAdd.</summary>
        public long IndexTicks => Interlocked.Read(ref _indexTicks);

        /// <summary>Gets aggregate ticks for live-buffer map / counters / result construction.</summary>
        public long BookkeepingTicks => Interlocked.Read(ref _bookkeepingTicks);

        /// <summary>Gets bytes allocated on the publishing thread while holding the gate.</summary>
        public long AllocatedBytesUnderGate => Interlocked.Read(ref _allocBytesUnderGate);

        /// <summary>Records gate-wait ticks for one publish attempt.</summary>
        /// <param name="ticks">Stopwatch ticks spent waiting for the gate.</param>
        public void AddGateWait(long ticks)
        {
            if (ticks > 0)
            {
                Interlocked.Add(ref _gateWaitTicks, ticks);
            }
        }

        /// <summary>
        /// Records one successful framed commit's under-gate phase timings.
        /// </summary>
        public void RecordFramedCommit(
            long holdTicks,
            long recheckTicks,
            long capacityTicks,
            long digestTicks,
            long payloadCopyTicks,
            long crcTicks,
            long headerTicks,
            long metadataTicks,
            long indexTicks,
            long bookkeepingTicks,
            long allocatedBytesUnderGate)
        {
            Interlocked.Increment(ref _invocations);
            Interlocked.Add(ref _holdTicks, holdTicks);
            Interlocked.Add(ref _recheckTicks, recheckTicks);
            Interlocked.Add(ref _capacityTicks, capacityTicks);
            Interlocked.Add(ref _digestTicks, digestTicks);
            Interlocked.Add(ref _payloadCopyTicks, payloadCopyTicks);
            Interlocked.Add(ref _crcTicks, crcTicks);
            Interlocked.Add(ref _headerTicks, headerTicks);
            Interlocked.Add(ref _metadataTicks, metadataTicks);
            Interlocked.Add(ref _indexTicks, indexTicks);
            Interlocked.Add(ref _bookkeepingTicks, bookkeepingTicks);
            if (allocatedBytesUnderGate > 0)
            {
                Interlocked.Add(ref _allocBytesUnderGate, allocatedBytesUnderGate);
            }

            var i = Interlocked.Increment(ref _sampleCount) - 1;
            if ((uint)i >= MaxSamples)
            {
                return;
            }

            _holdSamples[i] = holdTicks;
            _recheckSamples[i] = recheckTicks;
            _capacitySamples[i] = capacityTicks;
            _digestSamples[i] = digestTicks;
            _payloadCopySamples[i] = payloadCopyTicks;
            _crcSamples[i] = crcTicks;
            _headerSamples[i] = headerTicks;
            _metadataSamples[i] = metadataTicks;
            _indexSamples[i] = indexTicks;
            _bookkeepingSamples[i] = bookkeepingTicks;
            _allocUnderGateSamples[i] = allocatedBytesUnderGate;
        }

        /// <summary>Builds a summary snapshot suitable for console/report emission.</summary>
        /// <returns>Immutable summary of totals and percentiles.</returns>
        public MemoryDumpAppendGateAttributionSummary CreateSummary()
        {
            var n = Math.Min(Volatile.Read(ref _sampleCount), MaxSamples);
            var freq = (double)Stopwatch.Frequency;
            PhaseStats Ms(long totalTicks, long[] samples) =>
                PhaseStats.From(totalTicks, samples, n, freq);

            var accounted =
                RecheckTicks + CapacityCheckTicks + DigestTicks + PayloadCopyTicks + CrcTicks +
                HeaderWriteTicks + MetadataTicks + IndexTicks + BookkeepingTicks;
            var hold = HoldTicks;
            var unaccounted = hold > accounted ? hold - accounted : 0;

            return new MemoryDumpAppendGateAttributionSummary(
                Invocations,
                TicksToMs(GateWaitTicks, freq),
                TicksToMs(hold, freq),
                TicksToMs(accounted, freq),
                TicksToMs(unaccounted, freq),
                AllocatedBytesUnderGate,
                Ms(RecheckTicks, _recheckSamples),
                Ms(CapacityCheckTicks, _capacitySamples),
                Ms(DigestTicks, _digestSamples),
                Ms(PayloadCopyTicks, _payloadCopySamples),
                Ms(CrcTicks, _crcSamples),
                Ms(HeaderWriteTicks, _headerSamples),
                Ms(MetadataTicks, _metadataSamples),
                Ms(IndexTicks, _indexSamples),
                Ms(BookkeepingTicks, _bookkeepingSamples),
                Ms(hold, _holdSamples));
        }

        private static double TicksToMs(long ticks, double freq) => ticks * 1000.0 / freq;
    }

    /// <summary>Percentile-capable stats for one append-gate phase (milliseconds).</summary>
    /// <param name="TotalMs">Aggregate milliseconds.</param>
    /// <param name="MeanPerArticleMs">Mean ms per recorded sample.</param>
    /// <param name="MedianMs">Median sample ms.</param>
    /// <param name="P95Ms">p95 sample ms.</param>
    /// <param name="P99Ms">p99 sample ms.</param>
    /// <param name="MaxMs">Maximum sample ms.</param>
    /// <param name="SampleCount">Number of samples used for percentiles.</param>
    public readonly record struct PhaseStats(
        double TotalMs,
        double MeanPerArticleMs,
        double MedianMs,
        double P95Ms,
        double P99Ms,
        double MaxMs,
        int SampleCount)
    {
        /// <summary>Builds stats from aggregate ticks and a sample prefix.</summary>
        internal static PhaseStats From(long totalTicks, long[] samples, int sampleCount, double frequency)
        {
            var totalMs = totalTicks * 1000.0 / frequency;
            if (sampleCount <= 0)
            {
                return new PhaseStats(totalMs, 0, 0, 0, 0, 0, 0);
            }

            var copy = new long[sampleCount];
            Array.Copy(samples, copy, sampleCount);
            Array.Sort(copy);
            double ToMs(long t) => t * 1000.0 / frequency;
            var mean = totalMs / sampleCount;
            return new PhaseStats(
                totalMs,
                mean,
                ToMs(Percentile(copy, 0.50)),
                ToMs(Percentile(copy, 0.95)),
                ToMs(Percentile(copy, 0.99)),
                ToMs(copy[^1]),
                sampleCount);
        }

        private static long Percentile(long[] sorted, double p)
        {
            if (sorted.Length == 1)
            {
                return sorted[0];
            }

            var idx = (int)Math.Ceiling(p * sorted.Length) - 1;
            if (idx < 0)
            {
                idx = 0;
            }

            if (idx >= sorted.Length)
            {
                idx = sorted.Length - 1;
            }

            return sorted[idx];
        }
    }

    /// <summary>Snapshot emitted after an attribution run.</summary>
    public sealed record MemoryDumpAppendGateAttributionSummary(
        long Invocations,
        double GateWaitTotalMs,
        double HoldTotalMs,
        double AccountedTotalMs,
        double UnaccountedTotalMs,
        long AllocatedBytesUnderGate,
        PhaseStats Recheck,
        PhaseStats CapacityCheck,
        PhaseStats Digest,
        PhaseStats PayloadCopy,
        PhaseStats Crc,
        PhaseStats HeaderWrite,
        PhaseStats Metadata,
        PhaseStats Index,
        PhaseStats Bookkeeping,
        PhaseStats Hold);
}

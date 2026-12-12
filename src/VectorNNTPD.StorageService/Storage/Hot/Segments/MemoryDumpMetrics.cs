namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Operational counters for the memory-dump segment store.</summary>
    public sealed class MemoryDumpMetrics
    {
        /// <summary>Maximum retained per-segment samples (oldest dropped when exceeded).</summary>
        public const int DefaultMaxSegmentSamples = 256;

        private readonly object _sampleGate = new();
        private readonly List<MemoryDumpSegmentSample> _samples;
        private readonly int _maxSegmentSamples;

        private long _backpressureWaitTicks;
        private long _backpressureEvents;
        private long _segmentsDumped;
        private long _dumpBytes;
        private long _dumpFailures;
        private long _articlesPublished;
        private long _dumpWriteTicks;
        private long _dumpFlushManagedTicks;
        private long _dumpFlushToDiskTicks;
        private long _dumpCloseTicks;
        private long _dumpRenameTicks;
        private long _dumpReleaseTicks;
        private long _dumpTotalTicks;
        private long _deferredFlushesCompleted;
        private long _deferredFlushesSkipped;
        private long _deferredFlushTicks;
        private long _appendGateWaitTicks;
        private long _appendGateHoldTicks;
        private long _appendGateAcquisitions;
        private long _fillAppendWorkTicks;
        private long _fillBytes;
        private long _sealTransitionTicks;
        private long _bufferSwapTicks;
        private long _handoffPublishTicks;
        private long _dumpScheduleDelayTicks;
        private long _bufferReuseWaitTicks;
        private long _maxDumpScheduleDelayTicks;
        private long _maxHandoffPublishTicks;
        private long _rotationsCreated;
        private long _rotationJoins;
        private long _rotationsCompleted;
        private long _rotationWaitTicks;
        private long _dumpSlotWaitOutsideGateTicks;
        private long _readerWaitOutsideGateTicks;
        private long _gateReacquisitionTicks;
        private long _rotationValidationRetries;

        /// <summary>Creates metrics with the default sample retention cap.</summary>
        public MemoryDumpMetrics()
            : this(DefaultMaxSegmentSamples)
        {
        }

        /// <summary>Creates metrics retaining at most <paramref name="maxSegmentSamples"/> per-segment rows.</summary>
        public MemoryDumpMetrics(int maxSegmentSamples)
        {
            ArgumentOutOfRangeException.ThrowIfLessThan(maxSegmentSamples, 1);
            _maxSegmentSamples = maxSegmentSamples;
            _samples = new List<MemoryDumpSegmentSample>(Math.Min(maxSegmentSamples, 64));
        }

        /// <summary>Stopwatch ticks spent waiting for the dump slot (bounded backpressure).</summary>
        public long BackpressureWaitTicks => Interlocked.Read(ref _backpressureWaitTicks);

        /// <summary>Number of times ingestion waited for a free segment buffer.</summary>
        public long BackpressureEvents => Interlocked.Read(ref _backpressureEvents);

        /// <summary>Sealed segments successfully written and renamed.</summary>
        public long SegmentsDumped => Interlocked.Read(ref _segmentsDumped);

        /// <summary>Total octets written by the dump path.</summary>
        public long DumpBytes => Interlocked.Read(ref _dumpBytes);

        /// <summary>Failed dump attempts (buffer retained).</summary>
        public long DumpFailures => Interlocked.Read(ref _dumpFailures);

        /// <summary>Articles logically published into memory.</summary>
        public long ArticlesPublished => Interlocked.Read(ref _articlesPublished);

        /// <summary>Cumulative ticks in sequential WriteAsync of sealed bytes.</summary>
        public long DumpWriteTicks => Interlocked.Read(ref _dumpWriteTicks);

        /// <summary>Cumulative ticks in managed FileStream flush (async) before optional disk flush.</summary>
        public long DumpFlushManagedTicks => Interlocked.Read(ref _dumpFlushManagedTicks);

        /// <summary>Cumulative ticks in <c>Flush(true)</c> on the dump path (zero when deferred/none).</summary>
        public long DumpFlushToDiskTicks => Interlocked.Read(ref _dumpFlushToDiskTicks);

        /// <summary>Cumulative ticks disposing/closing the dump FileStream.</summary>
        public long DumpCloseTicks => Interlocked.Read(ref _dumpCloseTicks);

        /// <summary>Cumulative ticks in atomic rename.</summary>
        public long DumpRenameTicks => Interlocked.Read(ref _dumpRenameTicks);

        /// <summary>Cumulative ticks waiting for readers then releasing the sealed buffer.</summary>
        public long DumpReleaseTicks => Interlocked.Read(ref _dumpReleaseTicks);

        /// <summary>Cumulative wall ticks for complete dump operations (successes).</summary>
        public long DumpTotalTicks => Interlocked.Read(ref _dumpTotalTicks);

        /// <summary>Deferred background <c>Flush(true)</c> completions.</summary>
        public long DeferredFlushesCompleted => Interlocked.Read(ref _deferredFlushesCompleted);

        /// <summary>Deferred flush requests dropped because the bounded queue was full.</summary>
        public long DeferredFlushesSkipped => Interlocked.Read(ref _deferredFlushesSkipped);

        /// <summary>Cumulative Stopwatch ticks spent in deferred background <c>Flush(true)</c>.</summary>
        public long DeferredFlushTicks => Interlocked.Read(ref _deferredFlushTicks);

        /// <summary>Cumulative ticks producers waited to acquire the append gate.</summary>
        public long AppendGateWaitTicks => Interlocked.Read(ref _appendGateWaitTicks);

        /// <summary>Cumulative ticks the append gate was held (record construction).</summary>
        public long AppendGateHoldTicks => Interlocked.Read(ref _appendGateHoldTicks);

        /// <summary>Number of successful append-gate acquisitions.</summary>
        public long AppendGateAcquisitions => Interlocked.Read(ref _appendGateAcquisitions);


        /// <summary>Cumulative append-work ticks attributed to completed dumps (fill rate).</summary>
        public long FillAppendWorkTicks => Interlocked.Read(ref _fillAppendWorkTicks);

        /// <summary>Bytes attributed to completed fills (same as dump bytes on success path).</summary>
        public long FillBytes => Interlocked.Read(ref _fillBytes);

        /// <summary>Cumulative Stopwatch ticks sealing buffers under the append gate.</summary>
        public long SealTransitionTicks => Interlocked.Read(ref _sealTransitionTicks);

        /// <summary>Cumulative Stopwatch ticks swapping active/dumping buffer ownership.</summary>
        public long BufferSwapTicks => Interlocked.Read(ref _bufferSwapTicks);

        /// <summary>Cumulative Stopwatch ticks publishing sealed jobs into the dump handoff channel.</summary>
        public long HandoffPublishTicks => Interlocked.Read(ref _handoffPublishTicks);

        /// <summary>Cumulative Stopwatch ticks from handoff publish to dump-worker claim.</summary>
        public long DumpScheduleDelayTicks => Interlocked.Read(ref _dumpScheduleDelayTicks);

        /// <summary>Cumulative Stopwatch ticks waiting for the free buffer to become reusable.</summary>
        public long BufferReuseWaitTicks => Interlocked.Read(ref _bufferReuseWaitTicks);

        /// <summary>Maximum observed dump schedule delay ticks for one handoff.</summary>
        public long MaxDumpScheduleDelayTicks => Interlocked.Read(ref _maxDumpScheduleDelayTicks);

        /// <summary>Maximum observed handoff publish ticks for one handoff.</summary>
        public long MaxHandoffPublishTicks => Interlocked.Read(ref _maxHandoffPublishTicks);

        /// <summary>Shared rotations created (seal under gate, availability wait outside).</summary>
        public long RotationsCreated => Interlocked.Read(ref _rotationsCreated);

        /// <summary>Publishers that joined an already-pending rotation.</summary>
        public long RotationJoins => Interlocked.Read(ref _rotationJoins);

        /// <summary>Successfully completed shared rotations.</summary>
        public long RotationsCompleted => Interlocked.Read(ref _rotationsCompleted);

        /// <summary>Cumulative ticks publishers spent participating in a shared rotation outside the gate.</summary>
        public long RotationWaitTicks => Interlocked.Read(ref _rotationWaitTicks);

        /// <summary>Cumulative dump-slot wait ticks accumulated outside the append gate.</summary>
        public long DumpSlotWaitOutsideGateTicks => Interlocked.Read(ref _dumpSlotWaitOutsideGateTicks);

        /// <summary>Cumulative reader-drain wait ticks outside the append gate.</summary>
        public long ReaderWaitOutsideGateTicks => Interlocked.Read(ref _readerWaitOutsideGateTicks);

        /// <summary>Cumulative ticks waiting to reacquire the append gate after rotation resource wait.</summary>
        public long GateReacquisitionTicks => Interlocked.Read(ref _gateReacquisitionTicks);

        /// <summary>Times rotation completion observed a changed segment state and retried validation.</summary>
        public long RotationValidationRetries => Interlocked.Read(ref _rotationValidationRetries);

        /// <summary>Mean dump duration in milliseconds across completed dumps (0 if none).</summary>
        public double MeanDumpMilliseconds
        {
            get
            {
                var n = SegmentsDumped;
                if (n <= 0)
                {
                    return 0;
                }

                return DumpTotalTicks * 1000.0 / (System.Diagnostics.Stopwatch.Frequency * n);
            }
        }

        /// <summary>Mean WriteAsync-only throughput in binary MiB/s across completed dumps.</summary>
        public double MeanWriteMebibytesPerSecond => RateMib(DumpBytes, DumpWriteTicks);

        /// <summary>Mean fill throughput over append-work ticks (MiB/s).</summary>
        public double MeanFillMebibytesPerSecond => RateMib(FillBytes, FillAppendWorkTicks);

        /// <summary>Mean forced-persistence MiB/s over dump-path Flush(true) (not device bandwidth).</summary>
        public double MeanPersistenceFlushMebibytesPerSecond => RateMib(DumpBytes, DumpFlushToDiskTicks);

        /// <summary>Records a backpressure wait of <paramref name="elapsedTicks"/>.</summary>
        internal void AddBackpressure(long elapsedTicks)
        {
            Interlocked.Increment(ref _backpressureEvents);
            Interlocked.Add(ref _backpressureWaitTicks, elapsedTicks);
        }

        /// <summary>Records append-gate wait and hold for one publish attempt.</summary>
        internal void AddAppendGate(long waitTicks, long holdTicks)
        {
            Interlocked.Increment(ref _appendGateAcquisitions);
            if (waitTicks > 0)
            {
                Interlocked.Add(ref _appendGateWaitTicks, waitTicks);
            }

            if (holdTicks > 0)
            {
                Interlocked.Add(ref _appendGateHoldTicks, holdTicks);
            }
        }

        /// <summary>Records a successful dump with cumulative phase timings and a per-segment sample.</summary>
        internal void AddDumpSuccess(MemoryDumpSegmentSample sample)
        {
            ArgumentNullException.ThrowIfNull(sample);

            Interlocked.Increment(ref _segmentsDumped);
            Interlocked.Add(ref _dumpBytes, sample.BytesWritten);
            Interlocked.Add(ref _fillBytes, sample.BytesWritten);
            Interlocked.Add(ref _dumpWriteTicks, sample.WriteStopwatchTicks);
            Interlocked.Add(ref _dumpFlushManagedTicks, sample.FlushManagedStopwatchTicks);
            Interlocked.Add(ref _dumpFlushToDiskTicks, sample.FlushToDiskStopwatchTicks);
            Interlocked.Add(ref _dumpCloseTicks, sample.CloseStopwatchTicks);
            Interlocked.Add(ref _dumpRenameTicks, sample.RenameStopwatchTicks);
            Interlocked.Add(ref _dumpReleaseTicks, sample.ReleaseStopwatchTicks);
            Interlocked.Add(ref _dumpTotalTicks, sample.TotalDumpStopwatchTicks);
            Interlocked.Add(ref _fillAppendWorkTicks, sample.AppendWorkStopwatchTicks);

            lock (_sampleGate)
            {
                if (_samples.Count >= _maxSegmentSamples)
                {
                    _samples.RemoveAt(0);
                }

                _samples.Add(sample);
            }
        }

        /// <summary>Returns a snapshot of retained per-segment dump samples (oldest first).</summary>
        public MemoryDumpSegmentSample[] GetSegmentSamples()
        {
            lock (_sampleGate)
            {
                return _samples.ToArray();
            }
        }

        /// <summary>Records a dump failure.</summary>
        internal void AddDumpFailure() => Interlocked.Increment(ref _dumpFailures);

        /// <summary>Records a logical publish.</summary>
        internal void AddPublished() => Interlocked.Increment(ref _articlesPublished);

        /// <summary>Records a completed deferred disk flush of <paramref name="elapsedTicks"/>.</summary>
        internal void AddDeferredFlushCompleted(long elapsedTicks)
        {
            Interlocked.Increment(ref _deferredFlushesCompleted);
            if (elapsedTicks > 0)
            {
                Interlocked.Add(ref _deferredFlushTicks, elapsedTicks);
            }
        }

        /// <summary>Records a skipped deferred flush (bounded queue full).</summary>
        internal void AddDeferredFlushSkipped() => Interlocked.Increment(ref _deferredFlushesSkipped);

        /// <summary>Records append-gate seal/swap/handoff publish timings (not dump I/O).</summary>
        internal void AddHandoff(long sealTicks, long swapTicks, long handoffPublishTicks)
        {
            if (sealTicks > 0)
            {
                Interlocked.Add(ref _sealTransitionTicks, sealTicks);
            }

            if (swapTicks > 0)
            {
                Interlocked.Add(ref _bufferSwapTicks, swapTicks);
            }

            if (handoffPublishTicks > 0)
            {
                Interlocked.Add(ref _handoffPublishTicks, handoffPublishTicks);
                UpdateMax(ref _maxHandoffPublishTicks, handoffPublishTicks);
            }
        }

        /// <summary>Records dump-worker scheduling delay after handoff publication.</summary>
        internal void AddDumpScheduleDelay(long scheduleDelayTicks)
        {
            if (scheduleDelayTicks <= 0)
            {
                return;
            }

            Interlocked.Add(ref _dumpScheduleDelayTicks, scheduleDelayTicks);
            UpdateMax(ref _maxDumpScheduleDelayTicks, scheduleDelayTicks);
        }

        /// <summary>Records wait for the free buffer to become reusable after dump-slot acquisition.</summary>
        internal void AddBufferReuseWait(long elapsedTicks)
        {
            if (elapsedTicks > 0)
            {
                Interlocked.Add(ref _bufferReuseWaitTicks, elapsedTicks);
            }
        }

        /// <summary>Records creation of a shared rotation (one seal).</summary>
        internal void AddRotationCreated() => Interlocked.Increment(ref _rotationsCreated);

        /// <summary>Records a publisher joining an existing pending rotation.</summary>
        internal void AddRotationJoin() => Interlocked.Increment(ref _rotationJoins);

        /// <summary>Records successful rotation completion (swap + dump handoff).</summary>
        internal void AddRotationCompleted() => Interlocked.Increment(ref _rotationsCompleted);

        /// <summary>Records time spent in shared rotation participation outside the append gate.</summary>
        internal void AddRotationWait(long elapsedTicks)
        {
            if (elapsedTicks > 0)
            {
                Interlocked.Add(ref _rotationWaitTicks, elapsedTicks);
            }
        }

        /// <summary>Records dump-slot wait that occurred outside the append gate.</summary>
        internal void AddDumpSlotWaitOutsideGate(long elapsedTicks)
        {
            if (elapsedTicks > 0)
            {
                Interlocked.Add(ref _dumpSlotWaitOutsideGateTicks, elapsedTicks);
            }
        }

        /// <summary>Records reader-ref drain wait outside the append gate.</summary>
        internal void AddReaderWaitOutsideGate(long elapsedTicks)
        {
            if (elapsedTicks > 0)
            {
                Interlocked.Add(ref _readerWaitOutsideGateTicks, elapsedTicks);
            }
        }

        /// <summary>Records append-gate reacquisition after an outside-gate rotation wait.</summary>
        internal void AddGateReacquisition(long elapsedTicks)
        {
            if (elapsedTicks > 0)
            {
                Interlocked.Add(ref _gateReacquisitionTicks, elapsedTicks);
            }
        }

        /// <summary>Records a rotation completion validation retry.</summary>
        internal void AddRotationValidationRetry() => Interlocked.Increment(ref _rotationValidationRetries);


        private static void UpdateMax(ref long location, long candidate)
        {
            while (true)
            {
                var current = Interlocked.Read(ref location);
                if (candidate <= current)
                {
                    return;
                }

                if (Interlocked.CompareExchange(ref location, candidate, current) == current)
                {
                    return;
                }
            }
        }

        private static double RateMib(long bytes, long ticks)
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

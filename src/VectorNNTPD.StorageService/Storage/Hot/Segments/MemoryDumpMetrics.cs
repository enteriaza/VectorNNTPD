namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Operational counters for the memory-dump segment store.</summary>
    public sealed class MemoryDumpMetrics
    {
        /// <summary>Maximum retained per-segment samples (oldest dropped when exceeded).</summary>
        public const int DefaultMaxSegmentSamples = 256;

        /// <summary>Serialises per-segment sample list mutations.</summary>
        private readonly object _sampleGate = new();
        /// <summary>Ring of recent <see cref="MemoryDumpSegmentSample"/> rows (capped by max samples).</summary>
        private readonly List<MemoryDumpSegmentSample> _samples;
        /// <summary>Maximum retained per-segment samples.</summary>
        private readonly int _maxSegmentSamples;

        /// <summary>Backing store for <see cref="BackpressureWaitTicks"/>.</summary>
        private long _backpressureWaitTicks;
        /// <summary>Backing store for <see cref="BackpressureEvents"/>.</summary>
        private long _backpressureEvents;
        /// <summary>Backing store for <see cref="SegmentsDumped"/>.</summary>
        private long _segmentsDumped;
        /// <summary>Backing store for <see cref="DumpBytes"/>.</summary>
        private long _dumpBytes;
        /// <summary>Backing store for <see cref="DumpFailures"/>.</summary>
        private long _dumpFailures;
        /// <summary>Backing store for <see cref="ArticlesPublished"/>.</summary>
        private long _articlesPublished;
        /// <summary>Backing store for <see cref="DumpWriteTicks"/>.</summary>
        private long _dumpWriteTicks;
        /// <summary>Backing store for <see cref="DumpFlushManagedTicks"/>.</summary>
        private long _dumpFlushManagedTicks;
        /// <summary>Backing store for <see cref="DumpFlushToDiskTicks"/>.</summary>
        private long _dumpFlushToDiskTicks;
        /// <summary>Backing store for <see cref="DumpCloseTicks"/>.</summary>
        private long _dumpCloseTicks;
        /// <summary>Backing store for <see cref="DumpRenameTicks"/>.</summary>
        private long _dumpRenameTicks;
        /// <summary>Backing store for <see cref="DumpReleaseTicks"/>.</summary>
        private long _dumpReleaseTicks;
        /// <summary>Backing store for <see cref="DumpTotalTicks"/>.</summary>
        private long _dumpTotalTicks;
        /// <summary>Backing store for <see cref="DeferredFlushesCompleted"/>.</summary>
        private long _deferredFlushesCompleted;
        /// <summary>Backing store for <see cref="DeferredFlushesSkipped"/>.</summary>
        private long _deferredFlushesSkipped;
        /// <summary>Backing store for <see cref="DeferredFlushTicks"/>.</summary>
        private long _deferredFlushTicks;
        /// <summary>Backing store for <see cref="AppendGateWaitTicks"/>.</summary>
        private long _appendGateWaitTicks;
        /// <summary>Backing store for <see cref="AppendGateHoldTicks"/>.</summary>
        private long _appendGateHoldTicks;
        /// <summary>Backing store for <see cref="AppendGateAcquisitions"/>.</summary>
        private long _appendGateAcquisitions;
        /// <summary>Backing store for <see cref="FillAppendWorkTicks"/>.</summary>
        private long _fillAppendWorkTicks;
        /// <summary>Backing store for <see cref="FillBytes"/>.</summary>
        private long _fillBytes;
        /// <summary>Backing store for <see cref="SealTransitionTicks"/>.</summary>
        private long _sealTransitionTicks;
        /// <summary>Backing store for <see cref="BufferSwapTicks"/>.</summary>
        private long _bufferSwapTicks;
        /// <summary>Backing store for <see cref="HandoffPublishTicks"/>.</summary>
        private long _handoffPublishTicks;
        /// <summary>Backing store for <see cref="DumpScheduleDelayTicks"/>.</summary>
        private long _dumpScheduleDelayTicks;
        /// <summary>Backing store for <see cref="BufferReuseWaitTicks"/>.</summary>
        private long _bufferReuseWaitTicks;
        /// <summary>Backing store for <see cref="MaxDumpScheduleDelayTicks"/>.</summary>
        private long _maxDumpScheduleDelayTicks;
        /// <summary>Backing store for <see cref="MaxHandoffPublishTicks"/>.</summary>
        private long _maxHandoffPublishTicks;
        /// <summary>Backing store for <see cref="RotationsCreated"/>.</summary>
        private long _rotationsCreated;
        /// <summary>Backing store for <see cref="RotationJoins"/>.</summary>
        private long _rotationJoins;
        /// <summary>Backing store for <see cref="RotationsCompleted"/>.</summary>
        private long _rotationsCompleted;
        /// <summary>Backing store for <see cref="RotationWaitTicks"/>.</summary>
        private long _rotationWaitTicks;
        /// <summary>Backing store for <see cref="DumpSlotWaitOutsideGateTicks"/>.</summary>
        private long _dumpSlotWaitOutsideGateTicks;
        /// <summary>Backing store for <see cref="ReaderWaitOutsideGateTicks"/>.</summary>
        private long _readerWaitOutsideGateTicks;
        /// <summary>Backing store for <see cref="GateReacquisitionTicks"/>.</summary>
        private long _gateReacquisitionTicks;
        /// <summary>Backing store for <see cref="RotationValidationRetries"/>.</summary>
        private long _rotationValidationRetries;
        /// <summary>Backing store for <see cref="SegmentOpenFaultUnindexed"/>.</summary>
        private long _segmentOpenFaultUnindexed;
        /// <summary>Backing store for <see cref="OsForceFlushCompletions"/>.</summary>
        private long _osForceFlushCompletions;

        /// <summary>Serialises sealed undumped backlog map mutations.</summary>
        private readonly object _sealedBacklogGate = new();

        /// <summary>Sealed segments not yet successfully dump-published (awaiting or in progress).</summary>
        private readonly Dictionary<uint, SealedBacklogEntry> _sealedBacklog = new();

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

        /// <summary>
        /// Times a disk open I/O fault for an indexed segment caused path-map removal, RAM unindex,
        /// and (when SQLite is open) durable <c>Missing</c> marking.
        /// </summary>
        /// <remarks>
        /// Observability for the RAM-presence / ARTICLE-retrievability gap: a positive
        /// <c>ContainsPublished</c> / <c>cache.requests</c> hit may precede this counter increment
        /// when the only physical copy becomes unreadable.
        /// </remarks>
        public long SegmentOpenFaultUnindexed => Interlocked.Read(ref _segmentOpenFaultUnindexed);

        /// <summary>
        /// Successful opt-in <c>Flush(flushToDisk: true)</c> completions before rename.
        /// Zero when <see cref="MemoryDumpPersistenceMode.NoForcedFlush"/> (the production default).
        /// </summary>
        /// <remarks>
        /// Counts OS flush requests that returned successfully. Does not prove device power-loss
        /// durability or parent-directory fsync after rename.
        /// </remarks>
        public long OsForceFlushCompletions => Interlocked.Read(ref _osForceFlushCompletions);

        /// <summary>Sealed segments awaiting dump-worker claim (not yet in progress).</summary>
        public int SealedAwaitingDumpCount
        {
            get
            {
                lock (_sealedBacklogGate)
                {
                    var n = 0;
                    using var loopEnumerator44 = (_sealedBacklog.Values).GetEnumerator();
                    while (loopEnumerator44.MoveNext())
                    {
                        var entry = loopEnumerator44.Current;
                        if (entry.Phase == SealedBacklogPhase.Awaiting)
                        {
                            n++;
                        }
                    }

                    return n;
                }
            }
        }

        /// <summary>Aggregate sealed buffer octets awaiting dump-worker claim.</summary>
        public long SealedAwaitingDumpBytes
        {
            get
            {
                lock (_sealedBacklogGate)
                {
                    long bytes = 0;
                    using var loopEnumerator43 = (_sealedBacklog.Values).GetEnumerator();
                    while (loopEnumerator43.MoveNext())
                    {
                        var entry = loopEnumerator43.Current;
                        if (entry.Phase == SealedBacklogPhase.Awaiting)
                        {
                            bytes += entry.Bytes;
                        }
                    }

                    return bytes;
                }
            }
        }

        /// <summary>Segments currently owned by the dump worker write/rename path (0 or 1).</summary>
        public int DumpInProgressCount
        {
            get
            {
                lock (_sealedBacklogGate)
                {
                    var n = 0;
                    using var loopEnumerator42 = (_sealedBacklog.Values).GetEnumerator();
                    while (loopEnumerator42.MoveNext())
                    {
                        var entry = loopEnumerator42.Current;
                        if (entry.Phase == SealedBacklogPhase.InProgress)
                        {
                            n++;
                        }
                    }

                    return n;
                }
            }
        }

        /// <summary>Octets of dump-in-progress sealed buffer(s).</summary>
        public long DumpInProgressBytes
        {
            get
            {
                lock (_sealedBacklogGate)
                {
                    long bytes = 0;
                    using var loopEnumerator41 = (_sealedBacklog.Values).GetEnumerator();
                    while (loopEnumerator41.MoveNext())
                    {
                        var entry = loopEnumerator41.Current;
                        if (entry.Phase == SealedBacklogPhase.InProgress)
                        {
                            bytes += entry.Bytes;
                        }
                    }

                    return bytes;
                }
            }
        }

        /// <summary>Total sealed segments not yet successfully dump-published.</summary>
        public int SealedUndumpedCount
        {
            get
            {
                lock (_sealedBacklogGate)
                {
                    return _sealedBacklog.Count;
                }
            }
        }

        /// <summary>Aggregate article counts of sealed undumped segments.</summary>
        public long SealedUndumpedArticles
        {
            get
            {
                lock (_sealedBacklogGate)
                {
                    long articles = 0;
                    foreach (var entry in _sealedBacklog.Values)
                    {
                        articles += entry.Articles;
                    }

                    return articles;
                }
            }
        }

        /// <summary>Aggregate octets of sealed undumped segments.</summary>
        public long SealedUndumpedBytes
        {
            get
            {
                lock (_sealedBacklogGate)
                {
                    long bytes = 0;
                    foreach (var entry in _sealedBacklog.Values)
                    {
                        bytes += entry.Bytes;
                    }

                    return bytes;
                }
            }
        }

        /// <summary>
        /// UTC ticks of the oldest sealed undumped segment; 0 when the backlog is empty.
        /// </summary>
        public long OldestSealedUndumpedUtcTicks
        {
            get
            {
                lock (_sealedBacklogGate)
                {
                    long oldest = 0;
                    using var loopEnumerator40 = (_sealedBacklog.Values).GetEnumerator();
                    while (loopEnumerator40.MoveNext())
                    {
                        var entry = loopEnumerator40.Current;
                        if (oldest == 0 || entry.SealedUtcTicks < oldest)
                        {
                            oldest = entry.SealedUtcTicks;
                        }
                    }

                    return oldest;
                }
            }
        }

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

                return DumpTotalTicks * 1000.0 / ((double)System.Diagnostics.Stopwatch.Frequency * n);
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

        /// <summary>Records one open-fault-to-unindex event for an indexed segment.</summary>
        internal void AddSegmentOpenFaultUnindexed() => Interlocked.Increment(ref _segmentOpenFaultUnindexed);

        /// <summary>Records a successful opt-in OS force-flush completion (not hardware durability).</summary>
        internal void AddOsForceFlushCompletion() => Interlocked.Increment(ref _osForceFlushCompletions);

        /// <summary>
        /// Records that <paramref name="segmentId"/> is sealed and awaiting dump publication.
        /// Idempotent for the same segment (keeps the earliest seal timestamp).
        /// </summary>
        internal void NoteSealedAwaitingDump(uint segmentId, long bytes, long sealedUtcTicks, long articles = 0)
        {
            ArgumentOutOfRangeException.ThrowIfNegative(bytes);
            ArgumentOutOfRangeException.ThrowIfNegative(articles);
            ArgumentOutOfRangeException.ThrowIfNegativeOrZero(sealedUtcTicks);
            lock (_sealedBacklogGate)
            {
                if (_sealedBacklog.TryGetValue(segmentId, out var existing))
                {
                    var sealedUtc = existing.SealedUtcTicks <= 0
                        ? sealedUtcTicks
                        : Math.Min(existing.SealedUtcTicks, sealedUtcTicks);
                    _sealedBacklog[segmentId] = existing with
                    {
                        Bytes = bytes > 0 ? bytes : existing.Bytes,
                        Articles = articles > 0 ? articles : existing.Articles,
                        SealedUtcTicks = sealedUtc,
                    };
                    return;
                }

                _sealedBacklog[segmentId] = new SealedBacklogEntry(
                    bytes,
                    articles,
                    sealedUtcTicks,
                    SealedBacklogPhase.Awaiting);
            }
        }

        /// <summary>Marks a previously sealed segment as actively dumping (write/rename in progress).</summary>
        internal void NoteDumpInProgress(uint segmentId)
        {
            lock (_sealedBacklogGate)
            {
                if (_sealedBacklog.TryGetValue(segmentId, out var existing))
                {
                    _sealedBacklog[segmentId] = existing with { Phase = SealedBacklogPhase.InProgress };
                    return;
                }

                // Solo / recovery path without a prior awaiting note — still observe in-progress work.
                _sealedBacklog[segmentId] = new SealedBacklogEntry(
                    Bytes: 0,
                    Articles: 0,
                    SealedUtcTicks: DateTime.UtcNow.Ticks,
                    Phase: SealedBacklogPhase.InProgress);
            }
        }

        /// <summary>
        /// Removes a sealed segment from the undumped backlog after successful rename/SQLite bookkeeping.
        /// </summary>
        internal void NoteDumpPublished(uint segmentId)
        {
            lock (_sealedBacklogGate)
            {
                _sealedBacklog.Remove(segmentId);
            }
        }

        /// <summary>Atomically raises <paramref name="location"/> when <paramref name="candidate"/> is larger.</summary>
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

        /// <summary>MiB/s from byte count and stopwatch ticks (0 when ticks are non-positive).</summary>
        private static double RateMib(long bytes, long ticks)
        {
            if (bytes <= 0 || ticks <= 0)
            {
                return 0;
            }

            var seconds = ticks / (double)System.Diagnostics.Stopwatch.Frequency;
            return bytes / (1024.0 * 1024.0) / seconds;
        }

        /// <summary>Lifecycle phase for a sealed segment in the undumped backlog.</summary>
        private enum SealedBacklogPhase
        {
            /// <summary>Sealed; dump worker has not claimed the job yet.</summary>
            Awaiting = 0,

            /// <summary>Dump worker is writing/renaming (or fault-retained after failure).</summary>
            InProgress = 1,
        }

        /// <summary>One sealed undumped segment tracked for durability-exposure gauges.</summary>
        /// <param name="Bytes">Sealed buffer octets.</param>
        /// <param name="Articles">Article count in the sealed buffer.</param>
        /// <param name="SealedUtcTicks">UTC ticks when the segment was sealed.</param>
        /// <param name="Phase">Awaiting dump claim or dump in progress.</param>
        private readonly record struct SealedBacklogEntry(
            long Bytes,
            long Articles,
            long SealedUtcTicks,
            SealedBacklogPhase Phase);
    }
}

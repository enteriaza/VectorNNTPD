using System.Collections.Concurrent;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Publication
{
    /// <summary>
    /// Bounded outbound batch builder with linger and partial-batch publication.
    /// </summary>
    /// <remarks>
    /// Each routing key has one live lane. A lane publishes when the record-count limit, estimated byte limit, or linger
    /// interval is reached. Publication succeeds only when the confirm-publish attempt settles
    /// <see cref="PublicationAttemptStatus.Succeeded"/>. Any other terminal status throws
    /// <see cref="PublicationUncertainException"/> so the caller retries the same numbers. Disposal cancels the linger
    /// loop; callers flush pending batches before dispose.
    /// </remarks>
    internal sealed class OutboundBatchPublisher : IAsyncDisposable
    {
        /// <summary>Confirm-publish pool used for every outbound batch.</summary>
        private readonly ConfirmPublishPool _pool;

        /// <summary>Destination exchange for result and membership batches.</summary>
        private readonly string _exchange;

        /// <summary>Maximum encoded batch body bytes. A completed encode that exceeds this bound fails the flush.</summary>
        private readonly int _maxBytes;

        /// <summary>Maximum records accumulated before a lane flushes.</summary>
        private readonly int _maxRecords;

        /// <summary>Linger interval in milliseconds, clamped to at least 0. The linger loop waits at least 1 ms.</summary>
        private readonly int _lingerMs;

        /// <summary>Clock used for linger measurement.</summary>
        private readonly TimeProvider _timeProvider;

        /// <summary>Optional metrics for linger wait and outbound flush.</summary>
        private readonly Diagnostics.NumberingMetrics? _metrics;

        /// <summary>Live lanes keyed by routing key.</summary>
        private readonly ConcurrentDictionary<string, BatchLane> _lanes = new(StringComparer.Ordinal);

        /// <summary>Cancellation source for the linger loop.</summary>
        private readonly CancellationTokenSource _cts = new();

        /// <summary>Background linger scanner started by the constructor.</summary>
        private readonly Task _lingerLoop;

        /// <summary>Monotonic batch sequence written into encoded NMRB and NMOB bodies and used as the AMQP message id.</summary>
        private ulong _batchSequence;

        /// <summary>Set to 1 after the first dispose.</summary>
        private int _disposed;

        /// <summary>Creates the publisher.</summary>
        /// <param name="pool">Confirm-publish pool. Publication settlement is the pool handle completion.</param>
        /// <param name="exchange">Destination exchange.</param>
        /// <param name="maxBytes">Maximum encoded batch body bytes.</param>
        /// <param name="maxRecords">Maximum records in one outbound batch.</param>
        /// <param name="lingerMs">Linger before a partial batch is published. Negative values become 0.</param>
        /// <param name="timeProvider">Clock used for linger measurement.</param>
        /// <param name="metrics">Optional metrics sink.</param>
        internal OutboundBatchPublisher(
            ConfirmPublishPool pool,
            string exchange,
            int maxBytes,
            int maxRecords,
            int lingerMs,
            TimeProvider timeProvider,
            Diagnostics.NumberingMetrics? metrics = null)
        {
            _pool = pool;
            _exchange = exchange;
            _maxBytes = maxBytes;
            _maxRecords = maxRecords;
            _lingerMs = Math.Max(0, lingerMs);
            _timeProvider = timeProvider;
            _metrics = metrics;
            _lingerLoop = RunLingerAsync(_cts.Token);
        }

        /// <summary>Enqueues one NMRB record and returns a task that completes on publication settlement.</summary>
        /// <param name="routingKey">Producer reply key. Selects the result lane.</param>
        /// <param name="record">Result record included in the next NMRB batch for <paramref name="routingKey"/>.</param>
        /// <param name="cancellationToken">Cancels waiting for enqueue or settlement.</param>
        /// <returns>
        /// A task that completes when the batch containing <paramref name="record"/> settles successfully.
        /// Uncertain or failed publication faults the task with <see cref="PublicationUncertainException"/>.
        /// </returns>
        internal Task EnqueueResultAsync(string routingKey, NmrbRecord record, CancellationToken cancellationToken) =>
            EnqueueAsync(routingKey, BatchKind.Result, record, cancellationToken);

        /// <summary>Enqueues one NMOB record and returns a task that completes on publication settlement.</summary>
        /// <param name="record">Membership record published to <see cref="NumberingTopologyRouting.OverviewDbInput"/>.</param>
        /// <param name="cancellationToken">Cancels waiting for enqueue or settlement.</param>
        /// <returns>
        /// A task that completes when the batch containing <paramref name="record"/> settles successfully.
        /// Uncertain or failed publication faults the task with <see cref="PublicationUncertainException"/>.
        /// </returns>
        internal Task EnqueueMembershipAsync(NmobRecord record, CancellationToken cancellationToken) =>
            EnqueueAsync(NumberingTopologyRouting.OverviewDbInput, BatchKind.Membership, record, cancellationToken);

        /// <summary>Enqueues one record onto the live lane for <paramref name="routingKey"/>, replacing a retired lane.</summary>
        /// <param name="routingKey">Lane identity.</param>
        /// <param name="kind">Result or membership encoding used when the lane flushes.</param>
        /// <param name="record">NMRB or NMOB record.</param>
        /// <param name="cancellationToken">Cancels waiting for enqueue or settlement.</param>
        /// <returns>A task that completes after the containing batch settles successfully.</returns>
        private async Task EnqueueAsync(string routingKey, BatchKind kind, object record, CancellationToken cancellationToken)
        {
            while (true)
            {
                var lane = Lane(routingKey, kind);
                if (await lane.TryEnqueueAsync(record, cancellationToken).ConfigureAwait(false))
                {
                    return;
                }
            }
        }

        /// <summary>Publishes every pending partial batch.</summary>
        /// <param name="cancellationToken">Cancels an in-flight publish wait.</param>
        /// <returns>A task that completes after every live lane has flushed its pending records.</returns>
        internal async Task FlushAsync(CancellationToken cancellationToken)
        {
            foreach (var lane in _lanes.Values)
            {
                await lane.FlushAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        /// <summary>Cancels the linger loop. Pending batches are the caller's responsibility to flush first.</summary>
        /// <returns>A task that completes after the linger loop observes cancellation. A second dispose is a no-op.</returns>
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            await _cts.CancelAsync().ConfigureAwait(false);
            try
            {
                await _lingerLoop.ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
            }

            _cts.Dispose();
        }

        /// <summary>Returns the live lane for <paramref name="routingKey"/>, dropping a retired lane and creating a replacement.</summary>
        /// <param name="routingKey">Lane identity.</param>
        /// <param name="kind">Kind stored on a newly created lane.</param>
        /// <returns>A lane that has not been retired.</returns>
        private BatchLane Lane(string routingKey, BatchKind kind)
        {
            while (true)
            {
                var lane = _lanes.GetOrAdd(routingKey, key => new BatchLane(this, key, kind));
                if (!lane.IsRetired)
                {
                    return lane;
                }

                _lanes.TryRemove(new KeyValuePair<string, BatchLane>(routingKey, lane));
            }
        }

        /// <summary>Retires and removes <paramref name="lane"/> when it has no records, waiters, or active flushes.</summary>
        /// <param name="routingKey">Lane identity.</param>
        /// <param name="lane">Lane that just finished a flush.</param>
        private void TryDropIdleLane(string routingKey, BatchLane lane)
        {
            if (!lane.TryRetireIfIdle())
            {
                return;
            }

            _lanes.TryRemove(new KeyValuePair<string, BatchLane>(routingKey, lane));
        }

        /// <summary>Flushes lanes whose linger interval, record count, or estimated bytes require publication.</summary>
        /// <param name="cancellationToken">Cancels the loop.</param>
        /// <returns>A task that completes when cancellation is observed.</returns>
        private async Task RunLingerAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(Math.Max(1, _lingerMs)), _timeProvider, cancellationToken).ConfigureAwait(false);
                    foreach (var lane in _lanes.Values)
                    {
                        await lane.FlushIfLingeringAsync(cancellationToken).ConfigureAwait(false);
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        /// <summary>Allocates the next monotonic batch sequence.</summary>
        /// <returns>The incremented sequence, starting at 1 for the first published batch.</returns>
        private ulong NextSequence() => Interlocked.Increment(ref _batchSequence);

        /// <summary>Outbound batch encoding selected when a lane is created.</summary>
        private enum BatchKind
        {
            /// <summary>Producer result batch encoded as NMRB.</summary>
            Result,

            /// <summary>OverviewDB membership batch encoded as NMOB.</summary>
            Membership,
        }

        /// <summary>Per-routing-key accumulation, waiter list, and flush serialization for one batch kind.</summary>
        private sealed class BatchLane
        {
            /// <summary>Owning publisher that supplies limits, pool, and sequence allocation.</summary>
            private readonly OutboundBatchPublisher _owner;

            /// <summary>Routing key used for this lane's publications.</summary>
            private readonly string _routingKey;

            /// <summary>Encoding used when this lane flushes.</summary>
            private readonly BatchKind _kind;

            /// <summary>Serializes enqueue, flush snapshot, retirement, and linger checks.</summary>
            private readonly Lock _gate = new();

            /// <summary>Records waiting for the next flush.</summary>
            private readonly List<object> _records = [];

            /// <summary>Waiters completed when the corresponding flush settles.</summary>
            private readonly List<TaskCompletionSource> _waiters = [];

            /// <summary>Estimated encoded size of <see cref="_records"/>.</summary>
            private int _bytes;

            /// <summary>Flushes that have snapshotted records and have not yet finished settlement.</summary>
            private int _activeFlushes;

            /// <summary>Timestamp of the first record in the current accumulation window.</summary>
            private long _firstEnqueueTicks;

            /// <summary>Set when the lane is idle-retired and must not accept further records.</summary>
            private bool _retired;

            /// <summary>Creates a lane for one routing key and batch kind.</summary>
            /// <param name="owner">Owning publisher.</param>
            /// <param name="routingKey">Lane routing key.</param>
            /// <param name="kind">Result or membership encoding.</param>
            internal BatchLane(OutboundBatchPublisher owner, string routingKey, BatchKind kind)
            {
                _owner = owner;
                _routingKey = routingKey;
                _kind = kind;
            }

            /// <summary>Adds a record and waiter, flushing immediately when the size or count bound is reached.</summary>
            /// <param name="record">NMRB or NMOB record.</param>
            /// <param name="cancellationToken">Cancels waiting for flush or settlement.</param>
            /// <returns>
            /// <see langword="true"/> after settlement. <see langword="false"/> when the lane was already retired and the
            /// caller must select a replacement lane.
            /// </returns>
            internal async Task<bool> TryEnqueueAsync(object record, CancellationToken cancellationToken)
            {
                var waiter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                bool flush;
                lock (_gate)
                {
                    if (_retired)
                    {
                        return false;
                    }

                    if (_records.Count == 0)
                    {
                        _firstEnqueueTicks = _owner._timeProvider.GetTimestamp();
                    }

                    _records.Add(record);
                    _waiters.Add(waiter);
                    _bytes += Estimate(record);
                    flush = _records.Count >= _owner._maxRecords || _bytes >= _owner._maxBytes;
                }

                if (flush)
                {
                    await FlushAsync(cancellationToken).ConfigureAwait(false);
                }

                await waiter.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                return true;
            }

            /// <summary>Flushes when linger has elapsed or a size or count bound is already reached.</summary>
            /// <param name="cancellationToken">Cancels the publish wait.</param>
            /// <returns>A completed task when nothing is pending or linger has not elapsed; otherwise the flush task.</returns>
            internal Task FlushIfLingeringAsync(CancellationToken cancellationToken)
            {
                lock (_gate)
                {
                    if (_records.Count == 0)
                    {
                        return Task.CompletedTask;
                    }

                    var lingeredMs = _owner._timeProvider.GetElapsedTime(_firstEnqueueTicks).TotalMilliseconds;
                    if (lingeredMs < _owner._lingerMs && _records.Count < _owner._maxRecords && _bytes < _owner._maxBytes)
                    {
                        return Task.CompletedTask;
                    }
                }

                return FlushAsync(cancellationToken);
            }

            /// <summary>Publishes the current accumulation as one AMQP message and settles every waiter from that outcome.</summary>
            /// <param name="cancellationToken">Cancels the confirm-publish wait.</param>
            /// <returns>A task that completes after waiters are completed or faulted.</returns>
            /// <remarks>
            /// Success requires <see cref="PublicationAttemptStatus.Succeeded"/>. Any other status, encode overflow, or
            /// publish exception faults every waiter. Retry of those logical records must reuse the same numbers.
            /// </remarks>
            internal async Task FlushAsync(CancellationToken cancellationToken)
            {
                object[] records;
                TaskCompletionSource[] waiters;
                lock (_gate)
                {
                    if (_records.Count == 0)
                    {
                        return;
                    }

                    records = [.. _records];
                    waiters = [.. _waiters];
                    _records.Clear();
                    _waiters.Clear();
                    _bytes = 0;
                    _activeFlushes++;
                    if (_owner._lingerMs > 0)
                    {
                        var lingered = _owner._timeProvider.GetElapsedTime(_firstEnqueueTicks);
                        _owner._metrics?.RecordLingerWait((long)(lingered.TotalSeconds * System.Diagnostics.Stopwatch.Frequency));
                    }
                }

                try
                {
                    var sequence = _owner.NextSequence();
                    byte[] body;
                    if (_kind == BatchKind.Result)
                    {
                        body = NmrbCodec.Encode(sequence, [.. records.Cast<NmrbRecord>()]);
                    }
                    else
                    {
                        body = NmobCodec.Encode(sequence, [.. records.Cast<NmobRecord>()]);
                    }

                    if (body.Length > _owner._maxBytes)
                    {
                        throw new InvalidOperationException("Outbound batch exceeds the configured maximum.");
                    }

                    var handle = await _owner._pool.PublishAsync(
                            _owner._exchange,
                            _routingKey,
                            sequence.ToString(System.Globalization.CultureInfo.InvariantCulture),
                            "numbering",
                            body,
                            records,
                            cancellationToken)
                        .ConfigureAwait(false);
                    var outcome = await handle.Completion.ConfigureAwait(false);
                    _owner._metrics?.RecordOutboundFlush(_kind == BatchKind.Membership, records.Length);
                    if (outcome.Status != PublicationAttemptStatus.Succeeded)
                    {
                        throw new PublicationUncertainException(outcome.Status);
                    }

                    foreach (var waiter in waiters)
                    {
                        waiter.TrySetResult();
                    }
                }
                catch (Exception ex)
                {
                    foreach (var waiter in waiters)
                    {
                        waiter.TrySetException(ex);
                    }
                }
                finally
                {
                    lock (_gate)
                    {
                        _activeFlushes--;
                    }

                    _owner.TryDropIdleLane(_routingKey, this);
                }
            }

            /// <summary>Retires the lane when it has no pending records, waiters, or active flushes.</summary>
            /// <returns><see langword="true"/> when this call marked the lane retired.</returns>
            internal bool TryRetireIfIdle()
            {
                lock (_gate)
                {
                    if (_records.Count != 0 || _waiters.Count != 0 || _activeFlushes != 0 || _retired)
                    {
                        return false;
                    }

                    _retired = true;
                    return true;
                }
            }

            /// <summary>Gets whether this lane has been idle-retired.</summary>
            /// <value><see langword="true"/> after <see cref="TryRetireIfIdle"/> succeeds.</value>
            internal bool IsRetired
            {
                get
                {
                    lock (_gate)
                    {
                        return _retired;
                    }
                }
            }

            /// <summary>Estimates encoded bytes so a lane can flush before the configured body bound.</summary>
            /// <param name="record">NMRB or NMOB record, or an unexpected type counted as 64 bytes.</param>
            /// <returns>Estimated contribution of <paramref name="record"/> to the batch body.</returns>
            private static int Estimate(object record) =>
                record switch
                {
                    NmrbRecord result => 64 + result.RejectReason.Length + (result.Memberships.Count * 64),
                    NmobRecord membership => 128 + membership.GroupOctets.Length + membership.OverviewPayload.Length,
                    _ => 64,
                };
        }
    }

    /// <summary>Publication outcome was not a complete success. Retry must reuse the same numbers.</summary>
    internal sealed class PublicationUncertainException : Exception
    {
        /// <summary>Creates the exception.</summary>
        /// <param name="status">Serialized attempt status that was not <see cref="PublicationAttemptStatus.Succeeded"/>.</param>
        internal PublicationUncertainException(PublicationAttemptStatus status)
            : base("Publication did not succeed: " + status)
        {
            Status = status;
        }

        /// <summary>Gets the serialized attempt status.</summary>
        /// <value>The non-success status that caused the batch flush to fail.</value>
        internal PublicationAttemptStatus Status { get; }
    }

    /// <summary>Routing keys used by the outbound publisher.</summary>
    internal static class NumberingTopologyRouting
    {
        /// <summary>OverviewDB numbering input routing key for NMOB membership batches.</summary>
        internal const string OverviewDbInput = "overviewdb.numbering.input";
    }
}

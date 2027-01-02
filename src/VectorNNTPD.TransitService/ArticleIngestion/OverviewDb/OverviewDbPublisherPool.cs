using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.TransitService.ArticleIngestion;
using VectorNNTPD.TransitService.Configuration;
using VectorNNTPD.TransitService.Diagnostics;

namespace VectorNNTPD.TransitService.ArticleIngestion.OverviewDb
{
    /// <summary>
    /// Single ordered OverviewDB publisher that drains pending journal submissions and
    /// publishes frozen memberships through <see cref="IOverviewDbMembershipSink"/>.
    /// </summary>
    /// <remarks>
    /// One worker preserves producer-sequence order. Publication identity and payload come
    /// from the lowest pending journal sequence. RabbitMQ confirmation is not OverviewDB
    /// membership durability and is not used to acknowledge a logical article.
    /// </remarks>
    internal sealed class OverviewDbPublisherPool
    {
        private readonly IOverviewDbWorkQueue _queue;
        private readonly IOverviewDbHandoffPublisher _publisher;
        private readonly OverviewPublisherJournal? _journal;
        private readonly IOverviewDbMembershipSink _membershipSink;
        private readonly NumberingMembershipHandoff? _numbering;
        private readonly ArticleIngestionOptions _options;
        private readonly ILogger _logger;
        private readonly IngestionPipelineMetrics? _pipeline;
        private readonly TimeProvider _time;
        private readonly object _gate = new();
        private readonly List<Worker> _workers = [];
        private int _highPressureStreak;
        private int _lowPressureStreak;
        private int _scaleUps;
        private int _scaleDowns;

        /// <summary>Initializes a new OverviewDB publisher pool.</summary>
        public OverviewDbPublisherPool(
            IOverviewDbWorkQueue queue,
            IOverviewDbHandoffPublisher publisher,
            ArticleIngestionOptions options,
            ILogger logger,
            IOverviewDbMembershipSink membershipSink,
            IngestionPipelineMetrics? pipelineMetrics = null,
            TimeProvider? timeProvider = null,
            OverviewPublisherJournal? journal = null,
            NumberingMembershipHandoff? numbering = null)
        {
            ArgumentNullException.ThrowIfNull(queue);
            ArgumentNullException.ThrowIfNull(publisher);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentNullException.ThrowIfNull(membershipSink);
            _queue = queue;
            _publisher = publisher;
            _journal = journal;
            _membershipSink = membershipSink;
            _numbering = numbering;
            _options = options;
            _logger = logger;
            _pipeline = pipelineMetrics;
            _time = timeProvider ?? TimeProvider.System;
        }

        /// <summary>Gets the current publisher worker count.</summary>
        public int WorkerCount
        {
            get
            {
                lock (_gate)
                {
                    return _workers.Count;
                }
            }
        }

        /// <summary>Gets scale-up count (tests).</summary>
        public int ScaleUpCount => Volatile.Read(ref _scaleUps);

        /// <summary>Gets scale-down count (tests).</summary>
        public int ScaleDownCount => Volatile.Read(ref _scaleDowns);

        /// <summary>Runs publisher workers and the scaler until cancelled.</summary>
        public async Task RunAsync(CancellationToken cancellationToken)
        {
            OverviewDbPublisherPoolLogMessages.PoolStarting(
                _logger,
                1,
                1,
                _options.OverviewDbPublisherBatchSize);

            // One ordered publisher stream preserves producer-sequence order.
            AddWorker(cancellationToken);

            PublishPoolObservation();

            var scaler = Task.Run(() => ScaleLoopAsync(cancellationToken), CancellationToken.None);
            try
            {
                await scaler.ConfigureAwait(false);
            }
            finally
            {
                List<Worker> snapshot;
                lock (_gate)
                {
                    snapshot = [.. _workers];
                    _workers.Clear();
                }

                foreach (var worker in snapshot)
                {
                    await worker.Cts.CancelAsync().ConfigureAwait(false);
                }

                var drainTimeout = TimeSpan.FromSeconds(
                    Math.Max(1, _options.OverviewDbPublisherShutdownSeconds));
                using var drainCts = new CancellationTokenSource(drainTimeout);
                foreach (var worker in snapshot)
                {
                    try
                    {
                        await worker.Execution.WaitAsync(drainCts.Token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException ex)
                    {
                        _ = ex; // observed; intentionally ignored at this boundary
                    }
                    // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        OverviewDbPublisherPoolLogMessages.WorkerFaulted(_logger, ex);
                    }
                    finally
                    {
                        worker.Cts.Dispose();
                    }
                }

                // Bounded shutdown: abandon any remaining outstanding confirms.
                _publisher.AbandonOutstanding();
                PublishPoolObservation();
                OverviewDbPublisherPoolLogMessages.PoolStopped(_logger, snapshot.Count);
            }
        }

        /// <summary>Applies one scaling decision (tests).</summary>
        internal void ApplyScaleDecisionForTests(IngestionPressureSnapshot snapshot, CancellationToken workerToken)
        {
            ApplyScaleDecision(snapshot, workerToken);
            PublishPoolObservation();
        }

        private async Task ScaleLoopAsync(CancellationToken cancellationToken)
        {
            var interval = TimeSpan.FromSeconds(Math.Max(1, _options.ScaleIntervalSeconds));
            using var timer = new PeriodicTimer(interval, _time);
            try
            {
                while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
                {
                    ApplyScaleDecision(SamplePressure(), cancellationToken);
                    PublishPoolObservation();
                }
            }
            catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
            {
                _ = ex; // observed; intentionally ignored at this boundary
            }
        }

        private IngestionPressureSnapshot SamplePressure()
        {
            var limit = _queue.MemoryLimitBytes;
            var bytes = _queue.QueuedBytes;
            var waiting = _queue.WaitingProducerCount;
            var utilisation = limit <= 0 ? 0d : Math.Clamp(bytes / (double)limit, 0d, 1d);
            var waitingSignal = waiting > 0 ? 1d : 0d;
            return new IngestionPressureSnapshot(
                Math.Max(utilisation, waitingSignal),
                bytes,
                limit,
                _queue.Count,
                waiting);
        }

        private void ApplyScaleDecision(IngestionPressureSnapshot snapshot, CancellationToken workerToken)
        {
            if (snapshot.Pressure >= _options.ScaleUpPressureThreshold)
            {
                _highPressureStreak++;
                _lowPressureStreak = 0;
                if (_highPressureStreak >= _options.ScaleUpConsecutiveIntervals)
                {
                    _highPressureStreak = 0;
                    if (TryAddWorker(workerToken))
                    {
                        Interlocked.Increment(ref _scaleUps);
                        _pipeline?.RecordOverviewDbPublisherScaleUp();
                        OverviewDbPublisherPoolLogMessages.ScaledUp(_logger, WorkerCount, snapshot.Pressure);
                    }
                }

                return;
            }

            if (snapshot.Pressure <= _options.ScaleDownPressureThreshold)
            {
                _lowPressureStreak++;
                _highPressureStreak = 0;
                if (_lowPressureStreak >= _options.ScaleDownConsecutiveIntervals)
                {
                    _lowPressureStreak = 0;
                    if (TryRemoveWorker())
                    {
                        Interlocked.Increment(ref _scaleDowns);
                        _pipeline?.RecordOverviewDbPublisherScaleDown();
                        OverviewDbPublisherPoolLogMessages.ScaledDown(_logger, WorkerCount, snapshot.Pressure);
                    }
                }

                return;
            }

            _highPressureStreak = 0;
            _lowPressureStreak = 0;
        }

        private bool TryAddWorker(CancellationToken workerToken)
        {
            lock (_gate)
            {
                // One ordered stream. Configured min/max cannot create a second publisher worker.
                if (_workers.Count >= 1)
                {
                    return false;
                }

                AddWorkerAlreadyLocked(workerToken);
                return true;
            }
        }

        private void AddWorker(CancellationToken workerToken)
        {
            lock (_gate)
            {
                AddWorkerAlreadyLocked(workerToken);
            }
        }

        private void AddWorkerAlreadyLocked(CancellationToken workerToken)
        {
            var cts = CancellationTokenSource.CreateLinkedTokenSource(workerToken);
            var worker = new Worker(cts) { Execution = Task.CompletedTask };
            worker.Execution = Task.Run(() => WorkerLoopAsync(worker, cts.Token), CancellationToken.None);
            _workers.Add(worker);
        }

        private bool TryRemoveWorker()
        {
            Worker? victim;
            lock (_gate)
            {
                if (_workers.Count <= 1)
                {
                    return false;
                }

                victim = _workers[^1];
                _workers.RemoveAt(_workers.Count - 1);
            }

            _ = RetireWorkerAsync(victim);
            return true;
        }

        private async Task RetireWorkerAsync(Worker worker)
        {
            try
            {
                await worker.Cts.CancelAsync().ConfigureAwait(false);
                await worker.Execution.ConfigureAwait(false);
            }
            catch (OperationCanceledException ex)
            {
                _ = ex; // observed; intentionally ignored at this boundary
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                OverviewDbPublisherPoolLogMessages.WorkerFaulted(_logger, ex);
            }
            finally
            {
                worker.Cts.Dispose();
                PublishPoolObservation();
            }
        }

        private async Task WorkerLoopAsync(Worker worker, CancellationToken cancellationToken)
        {
            try
            {
                while (true)
                {
                    DrainPublishFailures();

                    if (_journal is not null && _journal.GetPending().Length > 0)
                    {
                        if (_queue.Count > 0)
                        {
                            _ = await _queue.DequeueAsync(cancellationToken).ConfigureAwait(false);
                        }

                        await PublishJournalHeadAsync(cancellationToken).ConfigureAwait(false);
                        DrainPublishFailures();
                        continue;
                    }

                    OverviewDbWorkItem? item;
                    try
                    {
                        item = await _queue.DequeueAsync(cancellationToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        if (!_queue.IsAccepting)
                        {
                            await DrainRemainingAsync().ConfigureAwait(false);
                        }

                        DrainPublishFailures();
                        break;
                    }

                    if (item is null)
                    {
                        DrainPublishFailures();
                        await PublishRemainingJournalAsync(CancellationToken.None).ConfigureAwait(false);
                        break;
                    }

                    await PublishOneAsync(item, cancellationToken).ConfigureAwait(false);
                    DrainPublishFailures();

                    if (cancellationToken.IsCancellationRequested && _queue.Count == 0)
                    {
                        break;
                    }
                }
            }
            catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
            {
                _ = ex; // observed; intentionally ignored at this boundary
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                OverviewDbPublisherPoolLogMessages.WorkerFaulted(_logger, ex);
            }
        }

        private async Task DrainRemainingAsync()
        {
            while (true)
            {
                DrainPublishFailures();
                OverviewDbWorkItem? item;
                try
                {
                    // Channel is completed; None only ends the read when the writer is done and empty.
                    item = await _queue.DequeueAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    break;
                }

                if (item is null)
                {
                    break;
                }

                await PublishAcceptedDuringDrainAsync(item).ConfigureAwait(false);
            }

            var drainSeconds = Math.Max(1, _options.OverviewDbPublisherShutdownSeconds);
            using var journalDrainCts = new CancellationTokenSource(TimeSpan.FromSeconds(drainSeconds));
            try
            {
                await PublishRemainingJournalAsync(journalDrainCts.Token).ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                OverviewDbHandoffLogMessages.PublishFailed(
                    _logger,
                    ex,
                    "journal-drain",
                    0);
            }

            DrainPublishFailures();
        }

        private async Task PublishOneAsync(OverviewDbWorkItem item, CancellationToken cancellationToken)
        {
            try
            {
                await PublishAndAwaitConfirmAsync(item, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested && _queue.IsAccepting)
            {
                _ = ex; // observed; intentionally ignored at this boundary
                // Queue still accepting: cooperative cancel abandons this in-flight publish.
                // Do not claim the OverviewDB work queue is unavailable — cancellation is not
                // a queue-admission failure.
            }
            catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested && !_queue.IsAccepting)
            {
                _ = ex; // observed; intentionally ignored at this boundary
                // Queue completed: this item was already dequeued. DrainRemainingAsync only
                // covers items still in the channel; finish this one under the drain budget.
                await PublishAcceptedDuringDrainAsync(item).ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Local serialization / publish-write failures (e.g. WireFormattingException)
                // never reached the broker; treat as publish failure + in-memory requeue.
                OverviewDbHandoffLogMessages.PublishFailed(_logger, ex, item.MessageId, item.ByteLength);
                await TryRequeueFailureAsync(item).ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Publishes one accepted item after <see cref="IOverviewDbWorkQueue.Complete"/> using the
        /// configured OverviewDB publisher shutdown budget instead of an uncancellable token.
        /// </summary>
        private async Task PublishAcceptedDuringDrainAsync(OverviewDbWorkItem item)
        {
            var drainSeconds = Math.Max(1, _options.OverviewDbPublisherShutdownSeconds);
            using var drainCts = new CancellationTokenSource(TimeSpan.FromSeconds(drainSeconds));
            try
            {
                await PublishAndAwaitConfirmAsync(item, drainCts.Token).ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                // Timed-out or failed drain publish: requeue only while still accepting; otherwise log.
                OverviewDbHandoffLogMessages.PublishFailed(_logger, ex, item.MessageId, item.ByteLength);
                await TryRequeueFailureAsync(item).ConfigureAwait(false);
            }
        }

        private void DrainPublishFailures()
        {
            while (_publisher.TryDequeuePublishFailure(out var failed))
            {
                OverviewDbHandoffLogMessages.PublishFailed(
                    _logger,
                    new InvalidOperationException("OverviewDB publish was nacked or returned."),
                    failed.MessageId,
                    failed.ByteLength);
                // Fire-and-forget requeue onto the in-process work queue while accepting.
                _ = TryRequeueFailureAsync(failed);
            }
        }

        private async Task PublishAndAwaitConfirmAsync(OverviewDbWorkItem item, CancellationToken cancellationToken)
        {
            _ = item;
            if (_journal is not null)
            {
                var pending = _journal.GetPending();
                if (pending.Length == 0)
                {
                    return;
                }

                var head = pending[0];
                var decoded = OverviewArticleV1Codec.Decode(head.Payload);
                var started = _time.GetTimestamp();
                if (_numbering is not null)
                {
                    await _numbering.PublishPendingAsync(cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    var publication = new OverviewMembershipPublication(_journal, _membershipSink);
                    await publication.PublishPendingAsync(cancellationToken).ConfigureAwait(false);
                }
                var complete = _journal.GetLogical(head.ProducerSeq) is null
                    || Array.TrueForAll(_journal.GetMemberships(head.ProducerSeq), static membership => membership.IsComplete);
                LogMembershipState(head, decoded);
                _pipeline?.RecordOverviewDbMembershipAttempt(_time.GetElapsedTime(started));
                if (!complete)
                {
                    _pipeline?.RecordOverviewDbMembershipFailure();
                    await Task.Delay(TimeSpan.FromMilliseconds(250), _time, cancellationToken).ConfigureAwait(false);
                    return;
                }

                _pipeline?.RecordOverviewDbLogicalComplete();
                return;
            }

            throw new InvalidOperationException("OverviewDB publisher journal is required.");
        }

        private void LogMembershipState(OverviewJournalEntry head, OverviewArticleV1 decoded)
        {
            var memberships = _journal!.GetMemberships(head.ProducerSeq);
            for (var i = 0; i < memberships.Length; i++)
            {
                var membership = memberships[i];
                OverviewDbPublisherPoolLogMessages.MembershipState(
                    _logger,
                    head.ProducerId,
                    head.ProducerSeq,
                    System.Text.Encoding.ASCII.GetString(decoded.MessageId),
                    System.Text.Encoding.ASCII.GetString(membership.Newsgroup),
                    membership.PartitionId,
                    membership.ServerId,
                    membership.Generation,
                    membership.ArticleNumber,
                    membership.ProducerSeq,
                    membership.State.ToString(),
                    membership.RetryCount,
                    membership.LastFailure ?? string.Empty,
                    membership.IsComplete);
            }
        }

        private Task PublishJournalHeadAsync(CancellationToken cancellationToken)
        {
            var pending = _journal!.GetPending();
            if (pending.Length == 0)
            {
                return Task.CompletedTask;
            }

            var head = pending[0];
            var decoded = OverviewArticleV1Codec.Decode(head.Payload);
            var item = new OverviewDbWorkItem(
                head.Payload,
                System.Text.Encoding.ASCII.GetString(decoded.MessageId),
                head.ProducerSeq);
            return PublishOneAsync(item, cancellationToken);
        }

        private async Task PublishRemainingJournalAsync(CancellationToken cancellationToken)
        {
            if (_journal is null)
            {
                return;
            }

            while (_journal.GetPending().Length > 0)
            {
                cancellationToken.ThrowIfCancellationRequested();
                await PublishJournalHeadAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        private async Task TryRequeueFailureAsync(OverviewDbWorkItem item)
        {
            if (!_queue.IsAccepting)
            {
                OverviewDbHandoffLogMessages.RequeueUnavailable(_logger, item.MessageId);
                return;
            }

            var result = await _queue.EnqueueAsync(item, CancellationToken.None).ConfigureAwait(false);
            if (result == ArticleEnqueueResult.Accepted)
            {
                OverviewDbHandoffLogMessages.Requeued(_logger, item.MessageId);
                return;
            }

            if (result == ArticleEnqueueResult.Unavailable)
            {
                OverviewDbHandoffLogMessages.RequeueUnavailable(_logger, item.MessageId);
                return;
            }

            // Rejected (e.g. oversized) — not an OverviewDB work-queue unavailable condition.
            OverviewDbHandoffLogMessages.PublishFailed(
                _logger,
                new InvalidOperationException($"OverviewDB work-queue rejected requeue ({result})."),
                item.MessageId,
                item.ByteLength);
        }

        private void PublishPoolObservation()
        {
            _pipeline?.ObserveOverviewDbPublisherPool(
                WorkerCount,
                _options.OverviewDbMinPublisherWorkers,
                _options.OverviewDbMaxPublisherWorkers);
            _pipeline?.ObserveOverviewDbWorkQueue(_queue.Count, _queue.QueuedBytes, _queue.WaitingProducerCount);
        }

        private sealed class Worker(CancellationTokenSource cts)
        {
            public CancellationTokenSource Cts { get; } = cts;

            public Task Execution { get; set; } = Task.CompletedTask;
        }
    }
}

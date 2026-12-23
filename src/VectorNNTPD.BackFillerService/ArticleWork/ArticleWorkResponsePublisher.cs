using System.Diagnostics;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Diagnostics;
using VectorNNTPD.BackFillerService.Logging;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.ArticleWork
{
    /// <summary>
    /// Hosts the confirm-enabled Article Work response publisher. Does not own the RabbitMQ connection.
    /// </summary>
    /// <remarks>
    /// Startup fails if a publishing channel cannot be opened on the current generation.
    /// After start, connection replacement and independent publish-channel faults rebuild the publisher channel
    /// on the current connection generation. This type does not implement a second connection-recovery loop
    /// and never ACK/NACKs deliveries.
    /// Completing <see cref="PublishAsync"/> means the broker confirmed and the publication generation was still current afterward.
    /// Confirmation is not permission to ACK the original delivery.
    /// Up to <see cref="MaxConcurrentConfirmedPublications"/> publications may hold <see cref="_publishGate"/> while overlapping
    /// broker confirmation waits on the shared tracking-enabled channel. The confirmation wait is cancelled by the caller token,
    /// disposal, or the configured confirmation timeout.
    /// </remarks>
    internal sealed class ArticleWorkResponsePublisher : IArticleWorkResponsePublisher, IHostedService, IAsyncDisposable
    {
        /// <summary>
        /// Maximum concurrent confirmed publications on the shared channel.
        /// Matches <see cref="RabbitMqPublisherConfirmLimits.MaxOutstandingConfirmations"/> used when opening
        /// the confirm-tracked publish channel. The client serializes publish-sequence assignment and frame send,
        /// then overlaps per-message confirm waits; this bound prevents unbounded app-level in-flight confirms
        /// and enables dispose drain.
        /// </summary>
        internal const int MaxConcurrentConfirmedPublications =
            RabbitMqPublisherConfirmLimits.MaxOutstandingConfirmations;

        /// <summary>Process RabbitMQ connection owner. This publisher opens channels on it and does not open another connection.</summary>
        private readonly IRabbitMqService _connections;

        /// <summary>Validated runtime snapshot. Supplies the publisher-confirm timeout.</summary>
        private readonly BackFillerRuntimeOptions _runtime;

        /// <summary>Publisher logger. This type does not write response bodies or credentials.</summary>
        private readonly ILogger<ArticleWorkResponsePublisher> _logger;

        /// <summary>Guards the publication channel, lifecycle state, the stopping flag, and the replacement task.</summary>
        private readonly Lock _gate = new();

        /// <summary>
        /// Bounds concurrent confirmed publications.
        /// Disposed only after every admitted <see cref="PublishAsync"/> has released both this gate and its admission count.
        /// </summary>
        private readonly SemaphoreSlim _publishGate;

        /// <summary>Configured maximum concurrent confirmed publications (production default matches the const).</summary>
        private readonly int _maxConcurrentConfirmedPublications;

        /// <summary>Serializes startup, channel replacement, and disposal of the publication channel.</summary>
        private readonly SemaphoreSlim _replaceGate = new(1, 1);

        /// <summary>Cancelled when disposal begins. Linked into each confirmation wait. Disposed with the publisher.</summary>
        private readonly CancellationTokenSource _runCts = new();

        /// <summary>Installed a confirm-enabled publication channel. Null before a successful installation and after disposal clears it.</summary>
        private IRabbitMqPublishChannel? _channel;

        /// <summary>Latest connection-replacement rebuild. Callers do not await a task that a later replacement overwrote.</summary>
        private Task _replaceTask = Task.CompletedTask;

        /// <summary>
        /// Shared disposal task. Concurrent and repeated <see cref="DisposeAsync"/> callers await this one operation.
        /// Null until disposal begins. Mutations under <see cref="_gate"/>.
        /// </summary>
        private Task? _disposeTask;

        /// <summary>
        /// Completed when <see cref="_admittedPublications"/> reaches zero after disposal has stopped admission.
        /// Null when disposal has not started or when no admissions remained at the stop-admission boundary.
        /// </summary>
        private TaskCompletionSource? _admittedDrain;

        /// <summary>Local lifecycle. Mutations are made under <see cref="_gate"/>.</summary>
        private ArticleWorkResponsePublisherState _state = ArticleWorkResponsePublisherState.Created;

        /// <summary>One after <see cref="StartAsync"/> has entered startup. Reset to zero when that attempt fails.</summary>
        private int _started;

        /// <summary>Serializes publication of <see cref="_startTask"/>.</summary>
        private readonly Lock _startGate = new();

        /// <summary>In-flight or completed publisher start shared by early and hosted startup.</summary>
        private Task? _startTask;

        /// <summary>
        /// Count of <see cref="PublishAsync"/> calls that passed admission and have not yet finished their cleanup
        /// (including those still waiting for <see cref="_publishGate"/>). Mutations under <see cref="_gate"/>.
        /// </summary>
        private int _admittedPublications;

        /// <summary>Set under <see cref="_gate"/> when disposal has begun. Blocks new publications and replacement scheduling.</summary>
        private bool _stopping;

        /// <summary>
        /// Initializes a new response publisher.
        /// </summary>
        /// <param name="connections">Sole connection owner.</param>
        /// <param name="runtime">Validated runtime snapshot.</param>
        /// <param name="logger">Publisher logger.</param>
        /// <param name="maxConcurrentConfirmedPublications">
        /// Concurrent confirmed-publication bound. Production uses <see cref="MaxConcurrentConfirmedPublications"/>.
        /// Tests may pass <c>1</c> to force semaphore waiters without filling the production depth.
        /// </param>
        /// <exception cref="ArgumentNullException">
        /// Thrown when <paramref name="connections"/>, <paramref name="runtime"/>, or <paramref name="logger"/> is null.
        /// </exception>
        /// <exception cref="ArgumentOutOfRangeException">
        /// Thrown when <paramref name="maxConcurrentConfirmedPublications"/> is less than 1.
        /// </exception>
        /// <remarks>Does not open a channel. <see cref="State"/> remains <see cref="ArticleWorkResponsePublisherState.Created"/>.</remarks>
        internal ArticleWorkResponsePublisher(
            IRabbitMqService connections,
            BackFillerRuntimeOptions runtime,
            ILogger<ArticleWorkResponsePublisher> logger,
            int maxConcurrentConfirmedPublications = MaxConcurrentConfirmedPublications)
        {
            ArgumentNullException.ThrowIfNull(connections);
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentOutOfRangeException.ThrowIfLessThan(maxConcurrentConfirmedPublications, 1);
            _connections = connections;
            _runtime = runtime;
            _logger = logger;
            _maxConcurrentConfirmedPublications = maxConcurrentConfirmedPublications;
            _publishGate = new SemaphoreSlim(
                maxConcurrentConfirmedPublications,
                maxConcurrentConfirmedPublications);
        }

        /// <inheritdoc />
        public bool CompletesSuccessPublication => true;

        /// <summary>Gets the current local lifecycle state.</summary>
        internal ArticleWorkResponsePublisherState State
        {
            get
            {
                lock (_gate)
                {
                    return _state;
                }
            }
        }

        /// <summary>Gets the publish-channel generation or zero before start.</summary>
        internal long Generation
        {
            get
            {
                lock (_gate)
                {
                    return _channel?.Generation ?? 0;
                }
            }
        }

        /// <summary>Gets the caller-owned publishing channel while the publisher is live (tests).</summary>
        internal IRabbitMqPublishChannel? Channel
        {
            get
            {
                lock (_gate)
                {
                    return _channel;
                }
            }
        }

        /// <summary>
        /// Gets the number of admitted <see cref="PublishAsync"/> operations that have not finished cleanup (tests).
        /// </summary>
        internal int AdmittedPublicationCount
        {
            get
            {
                lock (_gate)
                {
                    return _admittedPublications;
                }
            }
        }

        /// <summary>Gets the concurrent confirmed-publication bound used by this instance (tests).</summary>
        internal int MaxConcurrentPublications => _maxConcurrentConfirmedPublications;

        /// <summary>
        /// Opens a confirm-enabled publication channel on the current connection and subscribes to connection replacement.
        /// </summary>
        /// <param name="cancellationToken">
        /// Cancels the replacement-gate wait and the initial channel open.
        /// A second call returns without waiting for an in-progress start.
        /// </param>
        /// <returns>
        /// A task that completes when the publisher is <see cref="ArticleWorkResponsePublisherState.Running"/>,
        /// or immediately when start has already been entered.
        /// </returns>
        /// <exception cref="InvalidOperationException">
        /// Thrown when the connection is not ready or the opened channel's generation is no longer current.
        /// </exception>
        /// <remarks>
        /// On failure the replacement subscription is removed, any installed channel is disposed, state becomes
        /// <see cref="ArticleWorkResponsePublisherState.Stopped"/>, the start flag is cleared so a later call can retry, and the exception propagates.
        /// Other exceptions from channel creation propagate after that clean-up.
        /// </remarks>
        public Task StartAsync(CancellationToken cancellationToken)
        {
            lock (_startGate)
            {
                if (_startTask is { IsCompleted: false })
                {
                    return _startTask.WaitAsync(cancellationToken);
                }

                if (_startTask is { IsCompletedSuccessfully: true } && Volatile.Read(ref _started) == 1)
                {
                    return _startTask;
                }

                _startTask = StartCoreAsync(cancellationToken);
                return _startTask;
            }
        }

        /// <summary>Starts the publisher channel. Concurrent callers share one attempt through <see cref="StartAsync"/>.</summary>
        private async Task StartCoreAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            lock (_gate)
            {
                _state = ArticleWorkResponsePublisherState.Starting;
            }

            await _replaceGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                _connections.ConnectionReplaced += OnConnectionReplaced;
                await ReplaceChannelAsync(startup: true, cancellationToken).ConfigureAwait(false);
                lock (_gate)
                {
                    _state = ArticleWorkResponsePublisherState.Running;
                }

                ArticleWorkLogMessages.PublisherRunning(_logger, Generation);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ArticleWorkLogMessages.PublisherStartFailed(_logger, ex.Message);
                _connections.ConnectionReplaced -= OnConnectionReplaced;
                await DisposeChannelAsync().ConfigureAwait(false);
                lock (_gate)
                {
                    _state = ArticleWorkResponsePublisherState.Stopped;
                }

                Interlocked.Exchange(ref _started, 0);
                throw;
            }
            finally
            {
                _replaceGate.Release();
            }
        }

        /// <summary>Disposes the publisher.</summary>
        /// <param name="cancellationToken">Not observed. Shutdown uses the publisher's own disposal sequence.</param>
        /// <returns>A task that completes when <see cref="DisposeAsync"/> completes.</returns>
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            await DisposeAsync().ConfigureAwait(false);
        }

        /// <summary>
        /// Stops accepting publications, cancels in-flight confirm waits, drains admitted publications, then disposes the channel and gates.
        /// </summary>
        /// <returns>
        /// A task that completes when the publisher is <see cref="ArticleWorkResponsePublisherState.Stopped"/>.
        /// Concurrent and repeated callers await the same disposal operation.
        /// </returns>
        /// <remarks>
        /// Stop-admission is atomic under <see cref="_gate"/> with respect to <see cref="TryAdmitPublication"/>.
        /// Disposal then cancels <see cref="_runCts"/> (unblocking gate waiters and confirm waits), awaits the tracked
        /// replacement task, disposes the publish channel, waits until every admitted publication has finished its
        /// <see cref="_publishGate"/> release and admission decrement, and only then disposes the semaphores.
        /// The stopped log reads <see cref="Generation"/> after the channel is cleared, so that value is zero.
        /// </remarks>
        public ValueTask DisposeAsync()
        {
            lock (_gate)
            {
                if (_disposeTask is not null)
                {
                    return new ValueTask(_disposeTask);
                }

                _stopping = true;
                _state = ArticleWorkResponsePublisherState.Retiring;
                if (_admittedPublications > 0)
                {
                    _admittedDrain = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                }

                // Incomplete sentinel so concurrent callers share one task before DisposeCore is scheduled.
                var started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _disposeTask = started.Task;
                _ = RunDisposeCoreAsync(started);
                return new ValueTask(_disposeTask);
            }
        }

        /// <summary>
        /// Runs <see cref="DisposeCoreAsync"/> outside <see cref="_gate"/> and completes the shared disposal sentinel.
        /// </summary>
        /// <param name="started">Sentinel observed by concurrent <see cref="DisposeAsync"/> callers.</param>
        private async Task RunDisposeCoreAsync(TaskCompletionSource started)
        {
            try
            {
                await DisposeCoreAsync().ConfigureAwait(false);
                started.TrySetResult();
            }
            // codeql[cs/catch-of-all-exceptions] Disposal failures must complete the shared sentinel for concurrent waiters.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                started.TrySetException(ex);
            }
        }

        /// <summary>
        /// Performs the single disposal sequence started by the first <see cref="DisposeAsync"/> caller.
        /// </summary>
        /// <returns>A task that completes when the publisher is stopped and shutdown handles are disposed.</returns>
        /// <remarks>
        /// Invoked only via <see cref="RunDisposeCoreAsync"/> after <see cref="DisposeAsync"/> has released <see cref="_gate"/>.
        /// </remarks>
        private async Task DisposeCoreAsync()
        {
            ArticleWorkLogMessages.PublisherRetiring(_logger, Generation);
            _connections.ConnectionReplaced -= OnConnectionReplaced;
            DetachPublishChannelFaultHandler();
            await _runCts.CancelAsync().ConfigureAwait(false);

            Task replace;
            Task? admittedDrain;
            lock (_gate)
            {
                replace = _replaceTask;
                admittedDrain = _admittedDrain?.Task;
            }

            try
            {
                await replace.ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] A publish or replacement failure must not escape this publisher boundary.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ArticleWorkLogMessages.PublisherReplaceFailed(_logger, ex.Message);
            }

            await _replaceGate.WaitAsync().ConfigureAwait(false);
            try
            {
                await DisposeChannelAsync().ConfigureAwait(false);
            }
            finally
            {
                _replaceGate.Release();
            }

            if (admittedDrain is not null)
            {
                await admittedDrain.ConfigureAwait(false);
            }

            DisposeShutdownHandles();
            lock (_gate)
            {
                _state = ArticleWorkResponsePublisherState.Stopped;
            }

            ArticleWorkLogMessages.PublisherStopped(_logger, Generation);
        }

        /// <summary>Releases the replacement gate, the publish gate, and the run cancellation source.</summary>
        private void DisposeShutdownHandles()
        {
            _replaceGate.Dispose();
            _publishGate.Dispose();
            _runCts.Dispose();
        }

        /// <summary>
        /// Publishes one terminal response to the default exchange and waits until the broker confirms.
        /// </summary>
        /// <param name="intent">Response identities and outcome. Correlation id and reply-to must both be non-whitespace.</param>
        /// <param name="cancellationToken">
        /// Cancels the gate wait and the confirmation wait. Linked with disposal and cancelled again after
        /// <see cref="BackFillerRabbitMqRuntimeOptions.PublishConfirmTimeoutSeconds"/>.
        /// </param>
        /// <returns>
        /// A task that completes when the broker has confirmed and the same open channel is still the current generation.
        /// Completion is not permission to ACK the original delivery.
        /// </returns>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="intent"/> is null.</exception>
        /// <exception cref="InvalidOperationException">
        /// Thrown when the publisher is not <see cref="ArticleWorkResponsePublisherState.Running"/>,
        /// no open publication channel is installed, the connection generation is no longer the channel generation, or that check fails again after confirmation.
        /// </exception>
        /// <exception cref="ArticleWorkResponseValidationException">
        /// Thrown when correlation id / ReplyTo are missing or invalid, or
        /// <see cref="ArticleWorkResponseWireProtocol.SerializeV1"/> rejects the intent. Logged as Event 5331 before rethrow.
        /// </exception>
        /// <exception cref="OperationCanceledException">
        /// Thrown when <paramref name="cancellationToken"/>, disposal, or the confirmation timeout cancels the attempt.
        /// That exception is not written as a publication-failed log.
        /// </exception>
        /// <remarks>
        /// Publications on this instance share one confirm-tracked channel. Up to
        /// <see cref="MaxConcurrentConfirmedPublications"/> may await confirmation concurrently;
        /// <see cref="_publishGate"/> bounds that depth (it does not serialize confirm waits to one).
        /// The AMQP message id is a new GUID, not the request id. App id is null. Delivery is non-persistent and mandatory.
        /// The routing key is <see cref="ArticleWorkResponseIntent.ReplyTo"/> and the exchange is empty.
        /// Content type, expiration, and body come from <see cref="ArticleWorkResponseWireProtocol"/>.
        /// The request-id header is the intent request id in <c>D</c> format, or null when the intent has no request id.
        /// Any other publication exception is logged with <see cref="Exception.Message"/> and rethrown. This method does not ACK or NACK.
        /// </remarks>
        public async Task PublishAsync(ArticleWorkResponseIntent intent, CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(intent);
            try
            {
                if (string.IsNullOrWhiteSpace(intent.CorrelationId) || !ArticleWorkReplyQueueName.IsValid(intent.ReplyTo))
                {
                    throw new ArticleWorkResponseValidationException(
                        "Response publication requires CorrelationId and an Article Work reply queue name in ReplyTo.");
                }

                var serializeStarted = ArticleWorkStageProfiler.IsEnabled ? Stopwatch.GetTimestamp() : 0;
                var body = ArticleWorkResponseWireProtocol.SerializeV1(intent);
                ArticleWorkStageProfiler.Installed?.Record(ArticleWorkStageId.ReplySerialize, serializeStarted);

                TryAdmitPublication();
                try
                {
                    using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _runCts.Token);
                    linked.CancelAfter(TimeSpan.FromSeconds(_runtime.RabbitMq.PublishConfirmTimeoutSeconds));
                    try
                    {
                        var gateWaitStarted = ArticleWorkStageProfiler.IsEnabled ? Stopwatch.GetTimestamp() : 0;
                        await _publishGate.WaitAsync(linked.Token).ConfigureAwait(false);
                        ArticleWorkStageProfiler.Installed?.Record(ArticleWorkStageId.ReplyPublishGateWait, gateWaitStarted);

                        var generation = 0L;
                        var confirmStarted = Stopwatch.GetTimestamp();
                        try
                        {
                            ThrowIfNotRunning();
                            await EnsureOpenPublishChannelAsync(linked.Token).ConfigureAwait(false);
                            var channel = CurrentOpenChannelOrThrow();
                            generation = channel.Generation;
                            if (!IsPublisherGenerationCurrent(generation))
                            {
                                throw new InvalidOperationException("RabbitMQ publish generation is no longer current.");
                            }

                            var publication = new BackFillerRabbitMqPublication(
                                intent.ReplyTo,
                                intent.CorrelationId,
                                ArticleWorkResponseWireProtocol.JsonContentType,
                                Guid.NewGuid().ToString("D"),
                                intent.RequestId?.ToString("D"),
                                ArticleWorkResponseWireProtocol.ExpirationMilliseconds,
                                body);

                            // RabbitMQ.Client 7.x with publisherConfirmationTrackingEnabled: BasicPublishAsync
                            // completes only after broker confirm (or return). Confirm wait is not separable.
                            await channel.PublishConfirmedAsync(
                                    new RabbitMqConfirmedPublication(
                                        Exchange: string.Empty,
                                        RoutingKey: publication.ReplyTo,
                                        MessageId: publication.MessageId,
                                        AppId: null,
                                        CorrelationId: publication.CorrelationId,
                                        ContentType: publication.ContentType,
                                        RequestIdHeader: publication.RequestIdHeader,
                                        ExpirationMilliseconds: publication.ExpirationMilliseconds,
                                        Persistent: false,
                                        Mandatory: true,
                                        Body: publication.Body),
                                    linked.Token)
                                .ConfigureAwait(false);

                            if (!IsPublisherGenerationCurrent(generation) || !channel.IsOpen || !ReferenceEquals(Channel, channel))
                            {
                                throw new InvalidOperationException(
                                    "RabbitMQ publish generation became invalid during confirmation.");
                            }

                            var backbone = string.IsNullOrWhiteSpace(intent.Backbone) ? "unknown" : intent.Backbone;
                            var metrics = BackFillerPrometheusMetrics.Current;
                            metrics.RecordReplyPublished(backbone);
                            metrics.ObserveReplyConfirmSeconds(
                                backbone,
                                Stopwatch.GetElapsedTime(confirmStarted).TotalSeconds);

                            if (_logger.IsEnabled(LogLevel.Debug))
                            {
                                var requestId = intent.RequestId?.ToString("D") ?? "(none)";
                                var outcome = ArticleWorkResponseWireProtocol.OutcomeName(intent.Outcome);
                                ArticleWorkLogMessages.PublicationConfirmed(
                                    _logger,
                                    generation,
                                    requestId,
                                    intent.CorrelationId,
                                    outcome);
                            }
                        }
                        catch (RabbitMqPublicationUnroutableException ex)
                        {
                            // Permanent missing ReplyTo: article may already be retrieved; RPC delivery failed.
                            // NACK without requeue discards the work message (no DLX). Log identity fields for recovery.
                            BackFillerPrometheusMetrics.Current.RecordReplyPublishFailure(
                                string.IsNullOrWhiteSpace(intent.Backbone) ? "unknown" : intent.Backbone);
                            ArticleWorkLogMessages.ReplyUnroutableTerminal(
                                _logger,
                                generation,
                                intent.RequestId?.ToString("D") ?? "(none)",
                                string.IsNullOrWhiteSpace(intent.MessageId) ? "(none)" : intent.MessageId,
                                string.IsNullOrWhiteSpace(intent.Backbone) ? "(none)" : intent.Backbone,
                                intent.CorrelationId,
                                intent.ReplyTo,
                                intent.Outcome.ToString(),
                                ex.Message);
                            throw;
                        }
                        catch (Exception ex) when (ex is not OperationCanceledException)
                        {
                            BackFillerPrometheusMetrics.Current.RecordReplyPublishFailure(
                                string.IsNullOrWhiteSpace(intent.Backbone) ? "unknown" : intent.Backbone);
                            ArticleWorkLogMessages.PublicationFailed(
                                _logger,
                                generation,
                                intent.RequestId?.ToString("D") ?? "(none)",
                                intent.Outcome.ToString(),
                                ex.Message);
                            throw;
                        }
                        finally
                        {
                            ArticleWorkStageProfiler.Installed?.Record(ArticleWorkStageId.ReplyPublishConfirm, confirmStarted);
                            _publishGate.Release();
                        }
                    }
                    finally
                    {
                        // Disarm confirm timeout so a late CancelAfter cannot cancel unrelated work.
                        linked.CancelAfter(Timeout.InfiniteTimeSpan);
                    }
                }
                finally
                {
                    ReleaseAdmission();
                }
            }
            catch (ArticleWorkResponseValidationException ex)
            {
                ArticleWorkLogMessages.ReplyValidationTerminal(
                    _logger,
                    intent.RequestId?.ToString("D") ?? "(none)",
                    string.IsNullOrWhiteSpace(intent.MessageId) ? "(none)" : intent.MessageId,
                    string.IsNullOrWhiteSpace(intent.Backbone) ? "(none)" : intent.Backbone,
                    string.IsNullOrWhiteSpace(intent.CorrelationId) ? "(none)" : intent.CorrelationId,
                    string.IsNullOrWhiteSpace(intent.ReplyTo) ? "(none)" : intent.ReplyTo,
                    intent.Outcome.ToString(),
                    ex.Message);
                throw;
            }
        }

        /// <summary>
        /// Installs <paramref name="candidate"/> only when it is not older than the current channel.
        /// A stale candidate is disposed and cannot replace or dispose of a newer channel.
        /// </summary>
        /// <param name="candidate">Channel opened against a connection generation. The caller transfers ownership of it.</param>
        /// <returns>
        /// A task that completes after a rejected candidate or a replaced channel has been disposed of.
        /// Completes immediately when no channel is disposed.
        /// </returns>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="candidate"/> is null.</exception>
        /// <remarks>
        /// A candidate is stale only when its generation is strictly less than the installed channel's generation.
        /// An equal or newer generation replaces the installed channel.
        /// </remarks>
        internal async Task InstallPublishChannelAsync(IRabbitMqPublishChannel candidate)
        {
            ArgumentNullException.ThrowIfNull(candidate);
            IRabbitMqPublishChannel? replaced = null;
            IRabbitMqPublishChannel? stale = null;
            lock (_gate)
            {
                if (_channel is { } current && current.Generation > candidate.Generation)
                {
                    stale = candidate;
                }
                else
                {
                    replaced = _channel;
                    if (replaced is not null)
                    {
                        replaced.ChannelFaulted -= OnPublishChannelFaulted;
                    }

                    candidate.ChannelFaulted += OnPublishChannelFaulted;
                    _channel = candidate;
                }
            }

            if (stale is not null)
            {
                await stale.DisposeAsync().ConfigureAwait(false);
                return;
            }

            if (replaced is not null && !ReferenceEquals(replaced, candidate))
            {
                await replaced.DisposeAsync().ConfigureAwait(false);
            }
        }

        /// <summary>Schedules a publish-channel rebuild when the event is a connection replacement and disposal has not started.</summary>
        /// <param name="sender">Event sender. Not used.</param>
        /// <param name="eventArgs">Replacement notice. Non-replacement events are ignored.</param>
        /// <remarks>
        /// The scheduled task replaces <see cref="_replaceTask"/>. An earlier rebuild that is still running is no longer tracked.
        /// </remarks>
        private void OnConnectionReplaced(object? sender, RabbitMqConnectionReplacedEventArgs eventArgs)
        {
            if (!eventArgs.IsReplacement)
            {
                return;
            }

            ScheduleChannelRebuild();
        }

        /// <summary>
        /// Schedules a publish-channel rebuild when the installed channel faults independently of connection replacement.
        /// </summary>
        /// <param name="sender">Faulted channel. Ignored when it is not the installed channel.</param>
        /// <param name="eventArgs">Fault classification and reason.</param>
        private void OnPublishChannelFaulted(object? sender, RabbitMqChannelFaultedEventArgs eventArgs)
        {
            long generation;
            lock (_gate)
            {
                if (_stopping || _channel is null || !ReferenceEquals(_channel, sender))
                {
                    return;
                }

                generation = _channel.Generation;
            }

            ArticleWorkLogMessages.PublisherChannelFaulted(
                _logger,
                generation,
                eventArgs.Kind,
                eventArgs.Reason);
            ScheduleChannelRebuild();
        }

        /// <summary>
        /// Chains a non-cancelling rebuild after any in-flight rebuild when disposal has not started.
        /// </summary>
        /// <remarks>
        /// Overwriting <see cref="_replaceTask"/> with a sibling <see cref="RebuildPublishChannelAsync"/> left prior
        /// waiters on <see cref="_replaceGate"/> unobserved; disposal could then dispose the semaphore while those
        /// waiters were still queued. Chaining keeps every rebuild on the task Dispose awaits.
        /// </remarks>
        private void ScheduleChannelRebuild()
        {
            lock (_gate)
            {
                if (_stopping)
                {
                    return;
                }

                _replaceTask = ContinueRebuildAsync(_replaceTask);
            }
        }

        /// <summary>
        /// Awaits <paramref name="previous"/> then runs one rebuild so later connection or channel-fault requests are not dropped.
        /// </summary>
        /// <param name="previous">
        /// Earlier rebuild or completed task. Non-fatal failures are ignored here because
        /// <see cref="RebuildPublishChannelAsync"/> already logged them; <see cref="ExceptionHelpers.IsFatal"/> failures propagate.
        /// </param>
        /// <returns>A task that completes when the follow-on rebuild finishes.</returns>
        private async Task ContinueRebuildAsync(Task previous)
        {
            try
            {
                await previous.ConfigureAwait(false);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                // Prior rebuild logged at RebuildPublishChannelAsync; continue so a later request is not dropped.
            }

            await RebuildPublishChannelAsync().ConfigureAwait(false);
        }

        /// <summary>Rebuilds the publication channel on the current connection unless startup never succeeded or disposal has started.</summary>
        /// <returns>A task that completes when the rebuild attempt finishes. Failures are logged and not rethrown.</returns>
        /// <remarks>
        /// Waits on <see cref="_replaceGate"/> without a cancellation token, then opens the channel with <see cref="_runCts"/>.
        /// Used for both connection replacement and independent channel faults.
        /// </remarks>
        private async Task RebuildPublishChannelAsync()
        {
            await _replaceGate.WaitAsync().ConfigureAwait(false);
            try
            {
                bool stopping;
                lock (_gate)
                {
                    stopping = _stopping;
                }

                if (stopping || Volatile.Read(ref _started) == 0)
                {
                    return;
                }

                await ReplaceChannelAsync(startup: false, _runCts.Token).ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] A publish or replacement failure must not escape this publisher boundary.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ArticleWorkLogMessages.PublisherReplaceFailed(_logger, ex.Message);
            }
            finally
            {
                _replaceGate.Release();
            }
        }

        /// <summary>
        /// Waits for any in-flight rebuild and, when the installed channel is closed, schedules another rebuild on the current connection.
        /// </summary>
        /// <param name="cancellationToken">Cancels the wait for an in-flight rebuild.</param>
        /// <remarks>
        /// Does not take <see cref="_replaceGate"/> while holding <see cref="_publishGate"/>; it only awaits the tracked rebuild task.
        /// </remarks>
        private async Task EnsureOpenPublishChannelAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            Task replace;
            var open = false;
            lock (_gate)
            {
                if (_channel is { IsOpen: true })
                {
                    open = true;
                    replace = Task.CompletedTask;
                }
                else if (_stopping)
                {
                    replace = Task.CompletedTask;
                }
                else if (!_replaceTask.IsCompleted)
                {
                    replace = _replaceTask;
                }
                else
                {
                    _replaceTask = ContinueRebuildAsync(_replaceTask);
                    replace = _replaceTask;
                }
            }

            if (open)
            {
                return;
            }

            await replace.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        /// <summary>Opens a publication channel on the current connection and installs it when the generation is still current.</summary>
        /// <param name="startup">
        /// <see langword="true"/> when the caller is <see cref="StartAsync"/>. A missing connection then throws.
        /// A missing connection during replacement returns and leaves the installed channel unchanged.
        /// </param>
        /// <param name="cancellationToken">Cancels channel creation.</param>
        /// <returns>A task that completes when the candidate is installed or, on a non-startup miss, when the method returns without a channel.</returns>
        /// <exception cref="InvalidOperationException">
        /// Thrown on startup when no current connection exists, or when the opened channel's generation does not match the current connection.
        /// </exception>
        /// <remarks>A channel that fails the generation check or installation is disposed before the exception propagates.</remarks>
        private async Task ReplaceChannelAsync(bool startup, CancellationToken cancellationToken)
        {
            if (!_connections.TryGetCurrent(out var handle))
            {
                if (startup)
                {
                    throw new InvalidOperationException("RabbitMQ connection is not ready for Article Work response publication.");
                }

                return;
            }

            ArticleWorkLogMessages.PublisherStarting(_logger, handle.Generation);
            var channel = await handle.Connection
                .CreatePublishChannelAsync(handle.Generation, cancellationToken)
                .ConfigureAwait(false);
            await using var ownership = new AsyncDisposableOwnership<IRabbitMqPublishChannel>(channel);
            if (!handle.IsCurrent || ownership.Resource.Generation != handle.Generation)
            {
                throw new InvalidOperationException("RabbitMQ publish channel generation is no longer current.");
            }

            // Install either stores the channel or disposes it as stale; Transfer after success
            // so this ownership does not dispose again.
            await InstallPublishChannelAsync(ownership.Resource).ConfigureAwait(false);
            ownership.Transfer();
        }

        /// <summary>Clears and disposes the installed publication channel.</summary>
        /// <returns>A task that completes when the channel is disposed, or immediately when none is installed.</returns>
        private async Task DisposeChannelAsync()
        {
            IRabbitMqPublishChannel? channel;
            lock (_gate)
            {
                channel = _channel;
                if (channel is not null)
                {
                    channel.ChannelFaulted -= OnPublishChannelFaulted;
                }

                _channel = null;
            }

            if (channel is not null)
            {
                await channel.DisposeAsync().ConfigureAwait(false);
            }
        }

        /// <summary>Unsubscribes the fault handler from the installed channel without disposing it.</summary>
        private void DetachPublishChannelFaultHandler()
        {
            lock (_gate)
            {
                if (_channel is not null)
                {
                    _channel.ChannelFaulted -= OnPublishChannelFaulted;
                }
            }
        }

        /// <summary>
        /// Atomically admits one publication when the publisher is still running and disposal has not begun.
        /// </summary>
        /// <exception cref="InvalidOperationException">Thrown when the publisher is not accepting publications.</exception>
        /// <remarks>
        /// Admission happens before <see cref="_publishGate"/> wait so dispose can account for waiters.
        /// Pair every successful call with exactly one <see cref="ReleaseAdmission"/>.
        /// </remarks>
        private void TryAdmitPublication()
        {
            lock (_gate)
            {
                if (_stopping || _state != ArticleWorkResponsePublisherState.Running)
                {
                    throw new InvalidOperationException("Article Work response publisher is not accepting publications.");
                }

                _admittedPublications++;
            }
        }

        /// <summary>
        /// Decrements the admitted-publication count and signals disposal drain when the last admission completes after stop-admission.
        /// </summary>
        private void ReleaseAdmission()
        {
            TaskCompletionSource? drain = null;
            lock (_gate)
            {
                _admittedPublications--;
                if (_stopping && _admittedPublications == 0)
                {
                    drain = _admittedDrain;
                }
            }

            drain?.TrySetResult();
        }

        /// <summary>Returns the installed channel when it reports itself open.</summary>
        /// <returns>The current open publication channel.</returns>
        /// <exception cref="InvalidOperationException">Thrown when no channel is installed or the installed channel is not open.</exception>
        private IRabbitMqPublishChannel CurrentOpenChannelOrThrow()
        {
            lock (_gate)
            {
                if (_channel is not { IsOpen: true } channel)
                {
                    throw new InvalidOperationException("Article Work response publisher has no open publish channel.");
                }

                return channel;
            }
        }

        /// <summary>Returns whether <paramref name="generation"/> is still the process's current connection generation.</summary>
        /// <param name="generation">Publish-channel generation captured for the attempt.</param>
        /// <returns>
        /// <see langword="true"/> when a current connection handle exists, its generation equals <paramref name="generation"/>, and that handle is current.
        /// </returns>
        private bool IsPublisherGenerationCurrent(long generation) =>
            _connections.TryGetCurrent(out var handle)
            && handle.Generation == generation
            && handle.IsCurrent;

        /// <summary>Rejects publication when disposal has started or the state is not running.</summary>
        /// <exception cref="InvalidOperationException">Thrown when the publisher is not accepting publications.</exception>
        private void ThrowIfNotRunning()
        {
            lock (_gate)
            {
                if (_stopping || _state != ArticleWorkResponsePublisherState.Running)
                {
                    throw new InvalidOperationException("Article Work response publisher is not accepting publications.");
                }
            }
        }

        /// <summary>
        /// One confirm-enabled Article Work response publication. Distinct from the consumer settlement channel.
        /// </summary>
        /// <param name="ReplyTo">Request ReplyTo used as the default-exchange routing key.</param>
        /// <param name="CorrelationId">Request CorrelationId echoed on the response.</param>
        /// <param name="ContentType">
        /// AMQP content type supplied by the caller. Article Work responses use <c>application/json</c>.
        /// This record does not validate the value.
        /// </param>
        /// <param name="MessageId">
        /// Caller-supplied AMQP message id. The Article Work publisher passes a new UUID string on each attempt.
        /// </param>
        /// <param name="RequestIdHeader">Logical request UUID when known. Not the CorrelationId.</param>
        /// <param name="ExpirationMilliseconds">
        /// Caller-supplied AMQP expiration, in milliseconds, as text. Article Work responses use <c>1000</c>.
        /// This record does not validate the value.
        /// </param>
        /// <param name="Body">UTF-8 JSON response. Never article bytes.</param>
        private sealed record BackFillerRabbitMqPublication(
            string ReplyTo,
            string CorrelationId,
            string ContentType,
            string MessageId,
            string? RequestIdHeader,
            string ExpirationMilliseconds,
            ReadOnlyMemory<byte> Body);
    }
}

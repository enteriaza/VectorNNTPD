using RabbitMQ.Client.Events;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.NumberingService.Logging;

namespace VectorNNTPD.NumberingService.Publication
{
    /// <summary>
    /// Owns one confirm-publish channel generation, serialized attempt tracking, timeout retirement,
    /// tombstones, and callback quiescence.
    /// </summary>
    /// <remarks>
    /// Channel operations stay single-threaded from the caller. Confirm callbacks only update
    /// correlation state. Detach and dispose begin retirement; cleanup waits for callback quiescence.
    /// The operational confirm timeout is 5 seconds and the operational tombstone limit is 256; both values are
    /// supplied by the caller. When the tombstone bound is reached, this generation is retired before further
    /// publication. An uncorrelated mandatory return also retires the generation.
    /// </remarks>
    internal sealed class ConfirmPublishSession : IAsyncDisposable
    {
        /// <summary>Process RabbitMQ service used to create the current confirm-publish channel.</summary>
        private readonly IRabbitMqService _rabbitMq;

        /// <summary>Per-attempt confirm deadline. Operational default is 5 seconds.</summary>
        private readonly TimeSpan _confirmTimeout;

        /// <summary>Maximum tombstones retained on one live generation. Operational default is 256.</summary>
        private readonly int _tombstoneLimit;

        /// <summary>Clock used for confirm deadlines and the timeout scanner.</summary>
        private readonly TimeProvider _timeProvider;

        /// <summary>Optional logger for generation, nack, return, uncertain, and tombstone events.</summary>
        private readonly ILogger? _logger;

        /// <summary>Serializes channel open, publish, and retirement for this session.</summary>
        private readonly SemaphoreSlim _publishGate = new(1, 1);

        /// <summary>Bounds outstanding confirms on this session to the configured window, at most 128.</summary>
        private readonly SemaphoreSlim _window;

        /// <summary>Current confirm-publish channel, or <see langword="null"/> when no generation is open.</summary>
        private IRabbitMqAsyncConfirmPublishChannel? _channel;

        /// <summary>Tracker for the current publisher-channel generation, including a retiring generation.</summary>
        private PublicationAttemptTracker? _tracker;

        /// <summary>Ack callback attached to the current channel.</summary>
        private AsyncEventHandler<BasicAckEventArgs>? _ackHandler;

        /// <summary>Nack callback attached to the current channel.</summary>
        private AsyncEventHandler<BasicNackEventArgs>? _nackHandler;

        /// <summary>Mandatory-return callback attached to the current channel.</summary>
        private AsyncEventHandler<BasicReturnEventArgs>? _returnHandler;

        /// <summary>Monotonic local publisher-channel generation. Incremented when a new channel is attached.</summary>
        private long _nextPublisherChannelGeneration;

        /// <summary>Timeout scanner started by <see cref="Start"/>.</summary>
        private Task? _timeoutLoop;

        /// <summary>Cancellation source for the timeout scanner.</summary>
        private CancellationTokenSource? _timeoutCts;

        /// <summary>Set to 1 after the first dispose. Subsequent publishes throw.</summary>
        private int _disposed;

        /// <summary>Creates a confirm-publish session.</summary>
        /// <param name="rabbitMq">Process RabbitMQ service. Must not be <see langword="null"/>.</param>
        /// <param name="confirmTimeout">Per-attempt confirm deadline. Operational default is 5 seconds.</param>
        /// <param name="tombstoneLimit">Maximum tombstones on one live generation. Operational default is 256.</param>
        /// <param name="confirmWindow">Outstanding confirm window. Must be 1 through 128.</param>
        /// <param name="timeProvider">Clock used by confirm deadlines and timeout scans.</param>
        /// <param name="logger">Optional logger.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="rabbitMq"/> is <see langword="null"/>.</exception>
        /// <exception cref="ArgumentOutOfRangeException">
        /// Thrown when <paramref name="confirmWindow"/> is outside 1 through 128.
        /// </exception>
        internal ConfirmPublishSession(
            IRabbitMqService rabbitMq,
            TimeSpan confirmTimeout,
            int tombstoneLimit,
            int confirmWindow,
            TimeProvider timeProvider,
            ILogger? logger = null)
        {
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentOutOfRangeException.ThrowIfLessThan(confirmWindow, 1);
            ArgumentOutOfRangeException.ThrowIfGreaterThan(confirmWindow, RabbitMqPublisherConfirmLimits.MaxOutstandingConfirmations);
            _rabbitMq = rabbitMq;
            _confirmTimeout = confirmTimeout;
            _tombstoneLimit = tombstoneLimit;
            _timeProvider = timeProvider;
            _logger = logger;
            _window = new SemaphoreSlim(confirmWindow, confirmWindow);
        }

        /// <summary>Gets the current tracker, if a channel is open or retiring.</summary>
        /// <value>The tracker for the current generation, or <see langword="null"/> after quiescence cleanup.</value>
        internal PublicationAttemptTracker? CurrentTracker => Volatile.Read(ref _tracker);

        /// <summary>Gets outstanding active attempts on the current generation.</summary>
        /// <value>Active attempt count, or 0 when no tracker is present.</value>
        internal int OutstandingCount => CurrentTracker?.ActiveCount ?? 0;

        /// <summary>Starts the timeout scanner.</summary>
        /// <remarks>
        /// The scanner polls every 50 milliseconds. Timed-out attempts settle as
        /// <see cref="PublicationAttemptStatus.Failed"/> when a return was already seen, otherwise
        /// <see cref="PublicationAttemptStatus.Uncertain"/>. Reaching the tombstone bound retires the current generation.
        /// </remarks>
        internal void Start()
        {
            _timeoutCts ??= new CancellationTokenSource();
            _timeoutLoop ??= RunTimeoutLoopAsync(_timeoutCts.Token);
        }

        /// <summary>
        /// Retires the current publisher-channel generation after connection loss or consumer recovery.
        /// Outstanding attempts settle as uncertain. Tombstones remain until quiescence.
        /// </summary>
        /// <param name="cancellationToken">Cancels waiting for the publish gate or callback quiescence.</param>
        /// <returns>A task that completes after the current generation is detached, disposed, and quiescent.</returns>
        /// <exception cref="ObjectDisposedException">Thrown when the session is already disposed.</exception>
        internal async Task RetireOpenChannelAsync(CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            await _publishGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                await RetireCurrentChannelAlreadyLockedAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                _publishGate.Release();
            }
        }

        /// <summary>
        /// Publishes one mandatory message and returns a handle that completes on the serialized terminal transition.
        /// </summary>
        /// <param name="exchange">Destination exchange.</param>
        /// <param name="routingKey">Destination routing key.</param>
        /// <param name="messageId">AMQP message id.</param>
        /// <param name="appId">AMQP app-id.</param>
        /// <param name="body">Message body.</param>
        /// <param name="logicalPublication">Caller-owned logical publication identity.</param>
        /// <param name="cancellationToken">Cancels waiting for a window slot, the publish gate, or the write.</param>
        /// <returns>
        /// A handle whose completion is the first serialized terminal outcome. A write failure retires the generation
        /// after the attempt is registered.
        /// </returns>
        /// <exception cref="ObjectDisposedException">Thrown when the session is already disposed.</exception>
        /// <exception cref="InvalidOperationException">Thrown when the RabbitMQ connection is not ready.</exception>
        internal async Task<PublicationAttemptHandle> PublishAsync(
            string exchange,
            string routingKey,
            string messageId,
            string appId,
            ReadOnlyMemory<byte> body,
            object logicalPublication,
            CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            await _window.WaitAsync(cancellationToken).ConfigureAwait(false);
            var slotHeld = true;
            try
            {
                await _publishGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                try
                {
                    var (channel, tracker) = await EnsureChannelAlreadyLockedAsync(cancellationToken).ConfigureAwait(false);
                    if (tracker.TombstoneBoundReached)
                    {
                        await RetireCurrentChannelAlreadyLockedAsync(cancellationToken).ConfigureAwait(false);
                        (channel, tracker) = await EnsureChannelAlreadyLockedAsync(cancellationToken).ConfigureAwait(false);
                    }

                    var sequence = await channel.GetNextPublishSequenceNumberAsync(cancellationToken).ConfigureAwait(false);
                    var handle = tracker.Register(sequence, logicalPublication);
                    AttachCompletion(handle);
                    slotHeld = false;
                    try
                    {
                        await channel.PublishAsync(
                                exchange,
                                routingKey,
                                messageId,
                                appId,
                                expiration: string.Empty,
                                sequence,
                                body,
                                cancellationToken)
                            .ConfigureAwait(false);
                    }
                    catch
                    {
                        _ = tracker.Retire();
                        throw;
                    }

                    return handle;
                }
                finally
                {
                    _publishGate.Release();
                }
            }
            finally
            {
                if (slotHeld)
                {
                    ReleaseWindow();
                }
            }
        }

        /// <summary>
        /// Cancels the timeout scanner, retires the current generation, waits for callback quiescence, and disposes gates.
        /// </summary>
        /// <returns>A task that completes after retirement cleanup. A second dispose is a no-op.</returns>
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            if (_timeoutCts is not null)
            {
                await _timeoutCts.CancelAsync().ConfigureAwait(false);
            }

            if (_timeoutLoop is not null)
            {
                try
                {
                    await _timeoutLoop.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                }
            }

            await _publishGate.WaitAsync().ConfigureAwait(false);
            try
            {
                await RetireCurrentChannelAlreadyLockedAsync(CancellationToken.None).ConfigureAwait(false);
            }
            finally
            {
                _publishGate.Release();
            }

            _publishGate.Dispose();
            _window.Dispose();
            _timeoutCts?.Dispose();
        }

        /// <summary>Releases one confirm-window slot when the attempt reaches its serialized terminal transition.</summary>
        /// <param name="handle">Registered attempt whose completion releases the slot.</param>
        private void AttachCompletion(PublicationAttemptHandle handle)
        {
            _ = handle.Completion.ContinueWith(
                static (_, state) => ((ConfirmPublishSession)state!).ReleaseWindow(),
                this,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
        }

        /// <summary>
        /// Returns the live channel and tracker, retiring a closed or retired generation and creating a new one.
        /// </summary>
        /// <param name="cancellationToken">Cancels channel creation or retirement wait.</param>
        /// <returns>The open channel and its tracker.</returns>
        /// <exception cref="InvalidOperationException">Thrown when the RabbitMQ connection is not ready.</exception>
        /// <remarks>The caller must hold <see cref="_publishGate"/>.</remarks>
        private async Task<(IRabbitMqAsyncConfirmPublishChannel Channel, PublicationAttemptTracker Tracker)> EnsureChannelAlreadyLockedAsync(
            CancellationToken cancellationToken)
        {
            var existingChannel = _channel;
            var existingTracker = _tracker;
            if (existingChannel is not null
                && existingTracker is not null
                && existingChannel.IsOpen
                && !existingTracker.IsRetired)
            {
                return (existingChannel, existingTracker);
            }

            if (existingChannel is not null)
            {
                await RetireCurrentChannelAlreadyLockedAsync(cancellationToken).ConfigureAwait(false);
            }

            if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent)
            {
                throw new InvalidOperationException("RabbitMQ connection is not ready for numbering publication.");
            }

            var created = await handle.Connection
                .CreateAsyncConfirmPublishChannelAsync(handle.Generation, cancellationToken)
                .ConfigureAwait(false);
            var generation = Interlocked.Increment(ref _nextPublisherChannelGeneration);
            var tracker = new PublicationAttemptTracker(generation, _confirmTimeout, _tombstoneLimit, _timeProvider);
            Attach(created, tracker);
            _channel = created;
            _tracker = tracker;
            if (_logger is not null)
            {
                NumberingLogMessages.PublisherChannelCreated(_logger, generation);
            }

            return (created, tracker);
        }

        /// <summary>Attaches confirm, nack, and return callbacks for <paramref name="tracker"/>.</summary>
        /// <param name="channel">Channel that will deliver publisher events.</param>
        /// <param name="tracker">Tracker bound to this publisher-channel generation.</param>
        private void Attach(IRabbitMqAsyncConfirmPublishChannel channel, PublicationAttemptTracker tracker)
        {
            _ackHandler = (_, args) => OnAckAsync(tracker, args);
            _nackHandler = (_, args) => OnNackAsync(tracker, args);
            _returnHandler = (_, args) => OnReturnAsync(tracker, args);
            channel.BasicAcksAsync += _ackHandler;
            channel.BasicNacksAsync += _nackHandler;
            channel.BasicReturnAsync += _returnHandler;
        }

        /// <summary>Detaches confirm callbacks. In-flight callbacks still enter and leave the tracker.</summary>
        /// <param name="channel">Channel whose handlers are removed.</param>
        private void Detach(IRabbitMqAsyncConfirmPublishChannel channel)
        {
            if (_ackHandler is not null)
            {
                channel.BasicAcksAsync -= _ackHandler;
            }

            if (_nackHandler is not null)
            {
                channel.BasicNacksAsync -= _nackHandler;
            }

            if (_returnHandler is not null)
            {
                channel.BasicReturnAsync -= _returnHandler;
            }

            _ackHandler = null;
            _nackHandler = null;
            _returnHandler = null;
        }

        /// <summary>Applies a positive confirm to the generation tracker.</summary>
        /// <param name="tracker">Tracker captured when the callback was attached.</param>
        /// <param name="args">Ack delivery tag and multiple flag.</param>
        /// <returns>A completed task. Correlation updates run inline on the callback.</returns>
        private static Task OnAckAsync(PublicationAttemptTracker tracker, BasicAckEventArgs args)
        {
            tracker.EnterCallback();
            try
            {
                _ = tracker.ProcessConfirm(args.DeliveryTag, args.Multiple);
            }
            finally
            {
                tracker.ExitCallback();
            }

            return Task.CompletedTask;
        }

        /// <summary>Applies a negative confirm and logs each settled nack.</summary>
        /// <param name="tracker">Tracker captured when the callback was attached.</param>
        /// <param name="args">Nack delivery tag and multiple flag.</param>
        /// <returns>A completed task.</returns>
        private Task OnNackAsync(PublicationAttemptTracker tracker, BasicNackEventArgs args)
        {
            tracker.EnterCallback();
            try
            {
                var nacks = tracker.ProcessNack(args.DeliveryTag, args.Multiple);
                if (_logger is not null)
                {
                    foreach (var outcome in nacks)
                    {
                        NumberingLogMessages.PublicationNacked(_logger, tracker.PublisherChannelGeneration, outcome.PublishSequence);
                    }
                }
            }
            finally
            {
                tracker.ExitCallback();
            }

            return Task.CompletedTask;
        }

        /// <summary>
        /// Correlates a mandatory return by publish-sequence header. An uncorrelated return retires the generation.
        /// </summary>
        /// <param name="tracker">Tracker captured when the callback was attached.</param>
        /// <param name="args">Returned message properties.</param>
        /// <returns>A completed task. Uncorrelated retirement is observed asynchronously after the callback returns.</returns>
        private Task OnReturnAsync(PublicationAttemptTracker tracker, BasicReturnEventArgs args)
        {
            tracker.EnterCallback();
            try
            {
                if (!PublishSequenceHeader.TryRead(args.BasicProperties, out var sequence)
                    || tracker.ProcessReturn(sequence) is null)
                {
                    if (_logger is not null)
                    {
                        NumberingLogMessages.UncorrelatedReturn(_logger, tracker.PublisherChannelGeneration);
                    }

                    _ = tracker.Retire();
                    _ = ObserveRetireFromCallbackAsync();
                    return Task.CompletedTask;
                }

                if (_logger is not null)
                {
                    NumberingLogMessages.PublicationReturned(_logger, tracker.PublisherChannelGeneration, sequence);
                }
            }
            finally
            {
                tracker.ExitCallback();
            }

            return Task.CompletedTask;
        }

        /// <summary>Observes channel retirement started from a return callback. Non-fatal failures are swallowed.</summary>
        /// <returns>A task that completes when retirement finishes or a non-fatal exception is observed.</returns>
        private async Task ObserveRetireFromCallbackAsync()
        {
            try
            {
                await RetireFromCallbackAsync().ConfigureAwait(false);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                _ = ex;
            }
        }

        /// <summary>Retires the current generation from a callback after taking the publish gate.</summary>
        /// <returns>A task that completes after retirement or after a non-fatal exception is observed.</returns>
        private async Task RetireFromCallbackAsync()
        {
            try
            {
                await _publishGate.WaitAsync().ConfigureAwait(false);
                try
                {
                    await RetireCurrentChannelAlreadyLockedAsync(CancellationToken.None).ConfigureAwait(false);
                }
                finally
                {
                    _publishGate.Release();
                }
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                _ = ex;
            }
        }

        /// <summary>
        /// Retires the current generation: marks unresolved attempts uncertain, detaches handlers, disposes the channel,
        /// and waits until callbacks are quiescent before dropping correlation state.
        /// </summary>
        /// <param name="cancellationToken">Cancels the quiescence wait.</param>
        /// <returns>A task that completes after cleanup. A missing channel is a no-op.</returns>
        /// <exception cref="InvalidOperationException">Thrown when cleanup runs before callback quiescence.</exception>
        /// <remarks>The caller must hold <see cref="_publishGate"/>.</remarks>
        private async Task RetireCurrentChannelAlreadyLockedAsync(CancellationToken cancellationToken)
        {
            var channel = _channel;
            var tracker = _tracker;
            _channel = null;
            if (channel is null || tracker is null)
            {
                return;
            }

            _ = tracker.Retire();
            if (_logger is not null)
            {
                NumberingLogMessages.PublisherChannelRetired(_logger, tracker.PublisherChannelGeneration);
            }

            Detach(channel);
            tracker.MarkHandlersDetached();
            try
            {
                await channel.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                _ = ex;
            }

            tracker.MarkChannelDisposed();
            await tracker.WaitForQuiescenceAsync(cancellationToken).ConfigureAwait(false);
            if (!tracker.TryCleanupAfterQuiescence())
            {
                throw new InvalidOperationException("Publisher-channel correlation cleanup ran before callback quiescence.");
            }

            _tracker = null;
        }

        /// <summary>Polls confirm deadlines and retires a generation that has reached the tombstone bound.</summary>
        /// <param name="cancellationToken">Cancels the loop when the session is disposed.</param>
        /// <returns>A task that completes when cancellation is observed.</returns>
        private async Task RunTimeoutLoopAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(50), _timeProvider, cancellationToken).ConfigureAwait(false);
                    var tracker = _tracker;
                    if (tracker is null)
                    {
                        continue;
                    }

                    var timedOut = tracker.ProcessTimeouts();
                    if (_logger is not null)
                    {
                        foreach (var outcome in timedOut)
                        {
                            if (outcome.Status == PublicationAttemptStatus.Uncertain)
                            {
                                NumberingLogMessages.PublicationUncertain(_logger, tracker.PublisherChannelGeneration, outcome.PublishSequence);
                            }
                        }
                    }

                    if (tracker.TombstoneBoundReached)
                    {
                        if (_logger is not null)
                        {
                            NumberingLogMessages.TombstoneBoundReached(_logger, tracker.PublisherChannelGeneration);
                        }

                        await _publishGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                        try
                        {
                            await RetireCurrentChannelAlreadyLockedAsync(cancellationToken).ConfigureAwait(false);
                        }
                        finally
                        {
                            _publishGate.Release();
                        }
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        /// <summary>Releases one confirm-window slot. Disposal and over-release are ignored.</summary>
        private void ReleaseWindow()
        {
            try
            {
                _window.Release();
            }
            catch (ObjectDisposedException)
            {
            }
            catch (SemaphoreFullException)
            {
            }
        }
    }
}

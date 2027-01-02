using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Redis;
using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Hosting;
using VectorNNTPD.NumberingService.Logging;

namespace VectorNNTPD.NumberingService.Heartbeat
{
    /// <summary>
    /// Publishes the NumberingService Redis heartbeat on a dedicated loop.
    /// Redis publication is not on the allocation path.
    /// </summary>
    /// <param name="redis">Redis client used for <c>SET</c> with native TTL and key delete on shutdown fallback.</param>
    /// <param name="logger">Logger for heartbeat diagnostics.</param>
    /// <param name="runtime">Runtime readiness source, or <see langword="null"/> for simulator-only hosting.</param>
    /// <param name="timeProvider">Clock, or <see langword="null"/> to use <see cref="TimeProvider.System"/>.</param>
    /// <param name="metrics">Optional process-local heartbeat publication counters, or <see langword="null"/> when export is unused.</param>
    /// <remarks>
    /// The key is <c>nntpd:numbering:hb</c>, the loop interval is 1,000 ms, and Redis native TTL is 2 seconds.
    /// Those timing values are settled <see cref="NumberingHeartbeatCodec"/> constants.
    /// A failed publication does not rewrite the previous Redis value. A readiness transition publishes immediately.
    /// Graceful shutdown publishes <see cref="NumberingHeartbeatReadiness.Unavailable"/> or deletes the key.
    /// </remarks>
    internal sealed class NumberingHeartbeatService(
        IRedisService redis,
        ILogger<NumberingHeartbeatService> logger,
        NumberingRuntime? runtime = null,
        TimeProvider? timeProvider = null,
        NumberingMetrics? metrics = null) : IApplicationService, IAsyncDisposable
    {
        /// <summary>Redis client used for heartbeat <c>SET</c> with native TTL.</summary>
        private readonly IRedisService _redis = redis;

        /// <summary>
        /// Runtime that supplies owner generation and readiness. <see langword="null"/> in simulator-only hosting,
        /// where readiness stays <see cref="NumberingHeartbeatReadiness.Starting"/> until stop.
        /// </summary>
        private readonly NumberingRuntime? _runtime = runtime;

        /// <summary>Logger for readiness changes, publication failure, and shutdown.</summary>
        private readonly ILogger<NumberingHeartbeatService> _logger = logger;

        /// <summary>Clock used for publication timestamps and the 1,000 ms interval delay.</summary>
        private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;

        /// <summary>Optional process-local heartbeat publication counters.</summary>
        private readonly NumberingMetrics? _metrics = metrics;

        /// <summary>Process identity written into every heartbeat payload.</summary>
        private readonly Guid _instanceId = Guid.NewGuid();

        /// <summary>
        /// Dedicated loop cancellation. Independent of the ApplicationLifecycle startup token, which is disposed after
        /// <see cref="StartAsync"/>.
        /// </summary>
        private CancellationTokenSource? _runCts;

        /// <summary>Heartbeat loop started by <see cref="StartAsync"/>.</summary>
        private Task? _execution;

        /// <summary>Set to 1 after the first successful start.</summary>
        private int _started;

        /// <summary>Set to 1 after the first stop.</summary>
        private int _stopped;

        /// <summary>Set during stop so <see cref="CurrentReadiness"/> reports <see cref="NumberingHeartbeatReadiness.Stopping"/>.</summary>
        private volatile bool _stopping;

        /// <summary>Last readiness value that produced a heartbeat log line.</summary>
        private NumberingHeartbeatReadiness _lastLoggedReadiness = NumberingHeartbeatReadiness.None;

        /// <summary>Gets the application-service name.</summary>
        /// <value><c>NumberingHeartbeat</c>.</value>
        public string Name => "NumberingHeartbeat";

        /// <summary>Gets the heartbeat loop task, or <see langword="null"/> before start.</summary>
        /// <value>The dedicated publication loop started by <see cref="StartAsync"/>.</value>
        public Task? Execution => _execution;

        /// <summary>Gets the number of successful heartbeat publications (tests).</summary>
        /// <value>Count of Redis <c>SET</c> operations that completed successfully from <see cref="PublishOnceAsync"/>.</value>
        internal int SuccessfulPublishCount { get; private set; }

        /// <summary>Gets the number of failed heartbeat publications (tests).</summary>
        /// <value>Count of cooldown rejections and non-fatal Redis publication failures from <see cref="PublishOnceAsync"/>.</value>
        internal int FailedPublishCount { get; private set; }

        /// <summary>Starts the dedicated heartbeat loop and logs the initial readiness.</summary>
        /// <param name="cancellationToken">Startup cancellation. The running loop does not share this token.</param>
        /// <returns>A completed task. A second start is a no-op.</returns>
        /// <exception cref="OperationCanceledException">Thrown when <paramref name="cancellationToken"/> is already cancelled.</exception>
        /// <remarks>
        /// ApplicationLifecycle disposes the startup token source after StartAsync
        /// returns. The heartbeat loop must not share that source.
        /// </remarks>
        public Task StartAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return Task.CompletedTask;
            }

            // ApplicationLifecycle disposes the startup token source after StartAsync
            // returns. The heartbeat loop must not share that source.
            _runCts = new CancellationTokenSource();
            _runtime?.ReadinessChanged += OnReadinessChanged;

            _execution = RunAsync(_runCts.Token);
            var initial = CurrentReadiness();
            NumberingLogMessages.HeartbeatReadinessChanged(
                _logger,
                NumberingHeartbeatReadiness.None,
                initial,
                _runtime?.OwnerGeneration ?? 0UL);
            _lastLoggedReadiness = initial;
            return Task.CompletedTask;
        }

        /// <summary>
        /// Stops the heartbeat loop and then publishes Unavailable or deletes the heartbeat key.
        /// </summary>
        /// <param name="cancellationToken">Cancels waiting for the loop to exit. Shutdown publication uses this token.</param>
        /// <returns>A task that completes after shutdown publication or key delete. A second stop is a no-op.</returns>
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _stopped, 1) == 1)
            {
                return;
            }

            _stopping = true;
            _runtime?.ReadinessChanged -= OnReadinessChanged;

            if (_runCts is not null)
            {
                await _runCts.CancelAsync().ConfigureAwait(false);
            }

            if (_execution is not null)
            {
                try
                {
                    await _execution.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                }
            }

            await PublishShutdownAsync(cancellationToken).ConfigureAwait(false);
        }

        /// <summary>Stops the service if needed and disposes the loop cancellation source.</summary>
        /// <returns>A task that completes after stop and disposal of the loop cancellation source.</returns>
        public async ValueTask DisposeAsync()
        {
            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            _runCts?.Dispose();
        }

        /// <summary>Publishes the current heartbeat once. Failed publication does not rewrite Redis.</summary>
        /// <param name="cancellationToken">Cancels the Redis <c>SET</c>.</param>
        /// <returns>A task that completes after a successful set, a recorded failure, or cooldown rejection.</returns>
        /// <exception cref="OperationCanceledException">Thrown when <paramref name="cancellationToken"/> is cancelled during Redis I/O.</exception>
        /// <remarks>
        /// Accepting batches is true only when readiness is <see cref="NumberingHeartbeatReadiness.Healthy"/> and the
        /// runtime, if present, also reports accepting batches. Redis cooldown and set failure increment
        /// <see cref="FailedPublishCount"/> and leave the previous key value in place.
        /// </remarks>
        internal async Task PublishOnceAsync(CancellationToken cancellationToken)
        {
            var readiness = CurrentReadiness();
            var accepting = readiness == NumberingHeartbeatReadiness.Healthy
                && (_runtime is null || _runtime.CurrentReadiness().AcceptingBatches);
            var ownerGeneration = _runtime is null ? 0UL : _runtime.OwnerGeneration;
            var payload = NumberingHeartbeatCodec.Encode(
                _instanceId,
                ownerGeneration,
                readiness,
                accepting,
                _timeProvider.GetUtcNow().ToUnixTimeMilliseconds());

            if (!_redis.TryBeginOperation(out var isRecoveryProbe))
            {
                FailedPublishCount++;
                _metrics?.RecordHeartbeatPublishFailure();
                NumberingLogMessages.HeartbeatPublishFailed(_logger, "Redis cooldown");
                return;
            }

            try
            {
                await _redis.SetAsync(
                        NumberingHeartbeatCodec.Key,
                        payload,
                        NumberingHeartbeatCodec.Ttl,
                        cancellationToken)
                    .ConfigureAwait(false);
                _redis.CompleteOperation(isRecoveryProbe, succeeded: true);
                SuccessfulPublishCount++;
                _metrics?.RecordHeartbeatPublishSuccess();
                if (readiness != _lastLoggedReadiness)
                {
                    NumberingLogMessages.HeartbeatReadinessChanged(
                        _logger,
                        _lastLoggedReadiness,
                        readiness,
                        ownerGeneration);
                    _lastLoggedReadiness = readiness;
                }
            }
            catch (OperationCanceledException)
            {
                _redis.AbandonOperation(isRecoveryProbe);
                throw;
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                _redis.CompleteOperation(isRecoveryProbe, succeeded: false, ex);
                FailedPublishCount++;
                _metrics?.RecordHeartbeatPublishFailure();
                NumberingLogMessages.HeartbeatPublishFailed(_logger, ex.Message);
            }
        }

        /// <summary>Publishes immediately, then waits the settled 1,000 ms interval, until cancelled.</summary>
        /// <param name="cancellationToken">Loop cancellation owned by this service.</param>
        /// <returns>A task that completes when cancellation is observed.</returns>
        private async Task RunAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await PublishOnceAsync(cancellationToken).ConfigureAwait(false);
                    await Task.Delay(NumberingHeartbeatCodec.Interval, _timeProvider, cancellationToken)
                        .ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        /// <summary>Computes the readiness written into the next heartbeat payload.</summary>
        /// <returns>
        /// <see cref="NumberingHeartbeatReadiness.Stopping"/> during stop;
        /// <see cref="NumberingHeartbeatReadiness.Starting"/> when no runtime is attached;
        /// otherwise the runtime heartbeat readiness.
        /// </returns>
        private NumberingHeartbeatReadiness CurrentReadiness()
        {
            if (_stopping)
            {
                return NumberingHeartbeatReadiness.Stopping;
            }

            if (_runtime is null)
            {
                return NumberingHeartbeatReadiness.Starting;
            }

            return _runtime.CurrentReadiness().Heartbeat;
        }

        /// <summary>Publishes immediately when runtime readiness changes, unless stop has begun.</summary>
        private void OnReadinessChanged()
        {
            var cts = _runCts;
            if (cts is null || _stopping)
            {
                return;
            }

            _ = PublishImmediateAsync(cts.Token);
        }

        /// <summary>Publishes one heartbeat after a readiness change. Cancellation and non-fatal failures are observed.</summary>
        /// <param name="cancellationToken">Loop cancellation. Cancellation is ignored; other non-fatal failures are logged.</param>
        /// <returns>A task that completes after the publication attempt.</returns>
        private async Task PublishImmediateAsync(CancellationToken cancellationToken)
        {
            try
            {
                await PublishOnceAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                NumberingLogMessages.HeartbeatPublishFailed(_logger, ex.Message);
            }
        }

        /// <summary>
        /// Publishes <see cref="NumberingHeartbeatReadiness.Unavailable"/> with accepting batches false.
        /// Falls back to deleting the key when Redis is in cooldown or the set fails.
        /// </summary>
        /// <param name="cancellationToken">Cancels the Redis set or delete.</param>
        /// <returns>A task that completes after unavailable publication or the delete fallback.</returns>
        private async Task PublishShutdownAsync(CancellationToken cancellationToken)
        {
            if (_redis.TryBeginOperation(out var isRecoveryProbe))
            {
                try
                {
                    var payload = NumberingHeartbeatCodec.Encode(
                        _instanceId,
                        _runtime?.OwnerGeneration ?? 0UL,
                        NumberingHeartbeatReadiness.Unavailable,
                        acceptingBatches: false,
                        _timeProvider.GetUtcNow().ToUnixTimeMilliseconds());
                    await _redis.SetAsync(
                            NumberingHeartbeatCodec.Key,
                            payload,
                            NumberingHeartbeatCodec.Ttl,
                            cancellationToken)
                        .ConfigureAwait(false);
                    _redis.CompleteOperation(isRecoveryProbe, succeeded: true);
                    NumberingLogMessages.HeartbeatShutdown(_logger, "Unavailable");
                    return;
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    _redis.CompleteOperation(isRecoveryProbe, succeeded: false, ex);
                }
            }

            await DeleteHeartbeatKeyAsync(cancellationToken).ConfigureAwait(false);
        }

        /// <summary>Deletes the heartbeat key so producers cannot observe a stale Healthy value.</summary>
        /// <param name="cancellationToken">Cancels the Redis delete.</param>
        /// <returns>A task that completes after the delete attempt. Non-fatal failures are logged.</returns>
        private async Task DeleteHeartbeatKeyAsync(CancellationToken cancellationToken)
        {
            try
            {
                _ = await _redis.KeyDeleteAsync(NumberingHeartbeatCodec.Key, cancellationToken)
                    .ConfigureAwait(false);
                NumberingLogMessages.HeartbeatShutdown(_logger, "Deleted");
            }
            catch (Exception deleteEx) when (!ExceptionHelpers.IsFatal(deleteEx))
            {
                NumberingLogMessages.HeartbeatPublishFailed(_logger, deleteEx.Message);
            }
        }
    }
}

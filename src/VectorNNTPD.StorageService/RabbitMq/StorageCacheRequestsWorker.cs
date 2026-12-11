using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// One shared-queue consumer: owns a manual-ack consume channel for <c>cache.{fqdn}</c>.
    /// </summary>
    /// <remarks>
    /// Channels are not shared across workers. Prefetch matches BackFiller
    /// (<see cref="RabbitMqOptions.ConsumerPrefetchCount"/> or <c>1</c>). Settlement exclusivity is
    /// per delivery via a single-flight gate so concurrent broker callbacks cannot double-settle.
    /// Deliveries are dispatched by originating exchange to request or advertisement processors.
    /// </remarks>
    internal sealed class StorageCacheRequestsWorker : IAsyncDisposable
    {
        private readonly int _workerIndex;
        private readonly string _queueName;
        private readonly ushort _prefetch;
        private readonly IStorageFleetRegistry _registry;
        private readonly Func<string> _localFqdn;
        private readonly TimeProvider _timeProvider;
        private readonly ILogger _logger;
        private readonly SemaphoreSlim _settlementGate = new(1, 1);
        private IRabbitMqManualAckChannel? _consumeChannel;
        private string? _consumerTag;
        private int _disposed;
        private CancellationTokenSource? _shutdownCts;
        private TaskCompletionSource? _fault;

        /// <summary>Initializes one worker for <paramref name="queueName"/>.</summary>
        internal StorageCacheRequestsWorker(
            int workerIndex,
            string queueName,
            ushort prefetch,
            IStorageFleetRegistry registry,
            Func<string> localFqdn,
            TimeProvider timeProvider,
            ILogger logger)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(queueName);
            ArgumentNullException.ThrowIfNull(registry);
            ArgumentNullException.ThrowIfNull(localFqdn);
            ArgumentNullException.ThrowIfNull(timeProvider);
            ArgumentNullException.ThrowIfNull(logger);
            _workerIndex = workerIndex;
            _queueName = queueName;
            _prefetch = prefetch;
            _registry = registry;
            _localFqdn = localFqdn;
            _timeProvider = timeProvider;
            _logger = logger;
        }

        /// <summary>Gets a task that completes when the worker faults unexpectedly.</summary>
        internal Task Completion =>
            _fault?.Task ?? Task.CompletedTask;

        /// <summary>
        /// Opens a consume channel on <paramref name="handle"/>, starts the consumer, and arms fault observation.
        /// </summary>
        internal async Task StartAsync(RabbitMqConnectionHandle handle, CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);

            _shutdownCts = new CancellationTokenSource();
            _fault = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            _consumeChannel = await handle.Connection
                .CreateManualAckChannelAsync(handle.Generation, cancellationToken)
                .ConfigureAwait(false);
            _consumeChannel.ChannelFaulted += OnChannelFaulted;

            _consumerTag = await _consumeChannel.BasicConsumeAsync(
                    _queueName,
                    _prefetch,
                    OnDeliveryAsync,
                    cancellationToken)
                .ConfigureAwait(false);
        }

        /// <summary>Cancels the consumer and disposes the owned consume channel.</summary>
        internal async Task StopAsync(CancellationToken cancellationToken)
        {
            var cts = _shutdownCts;
            if (cts is not null)
            {
                try
                {
                    await cts.CancelAsync().ConfigureAwait(false);
                }
                // codeql[cs/catch-of-all-exceptions] Shutdown must continue even when cancel races with disposal.
                catch (Exception)
                {
                }
            }

            var consume = _consumeChannel;
            var tag = _consumerTag;
            if (consume is not null && !string.IsNullOrWhiteSpace(tag) && consume.IsOpen)
            {
                try
                {
                    await consume.BasicCancelAsync(tag, cancellationToken).ConfigureAwait(false);
                }
                // codeql[cs/catch-of-all-exceptions] Best-effort cancel during shutdown.
                catch (Exception)
                {
                }
            }

            await DisposeAsync().ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            var consume = Interlocked.Exchange(ref _consumeChannel, null);
            if (consume is not null)
            {
                consume.ChannelFaulted -= OnChannelFaulted;
                await consume.DisposeAsync().ConfigureAwait(false);
            }

            _shutdownCts?.Dispose();
            _settlementGate.Dispose();
            _fault?.TrySetResult();
        }

        private async Task OnDeliveryAsync(RabbitMqManualAckDelivery delivery)
        {
            var shutdown = _shutdownCts?.Token ?? CancellationToken.None;
            if (shutdown.IsCancellationRequested || Volatile.Read(ref _disposed) == 1)
            {
                return;
            }

            await _settlementGate.WaitAsync(shutdown).ConfigureAwait(false);
            try
            {
                if (shutdown.IsCancellationRequested
                    || Volatile.Read(ref _disposed) == 1
                    || _consumeChannel is not { IsOpen: true } consume)
                {
                    return;
                }

                await StorageCacheDeliveryDispatcher.DispatchAsync(
                        delivery,
                        consume,
                        _registry,
                        _localFqdn(),
                        _timeProvider,
                        _logger,
                        shutdown)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (shutdown.IsCancellationRequested)
            {
            }
            // codeql[cs/catch-of-all-exceptions] Delivery faults must not tear down the host callback thread silently.
            catch (Exception ex)
            {
                StorageCacheRequestsLogMessages.WorkerFailed(_logger, ex, _workerIndex, _queueName);
                _fault?.TrySetException(ex);
            }
            finally
            {
                try
                {
                    _settlementGate.Release();
                }
                catch (ObjectDisposedException)
                {
                }
            }
        }

        private void OnChannelFaulted(object? sender, RabbitMqChannelFaultedEventArgs e)
        {
            var fault = new InvalidOperationException(
                $"cache shared-queue worker {_workerIndex} channel faulted ({e.Kind}): {e.Reason}");
            StorageCacheRequestsLogMessages.WorkerFailed(_logger, fault, _workerIndex, _queueName);
            _fault?.TrySetException(fault);
        }
    }
}

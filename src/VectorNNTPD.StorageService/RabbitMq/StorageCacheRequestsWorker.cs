using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// One shared-queue consumer: owns a manual-ack consume channel and a confirm publish channel
    /// for <c>cache.{fqdn}</c>.
    /// </summary>
    /// <remarks>
    /// Channels are not shared across workers. Prefetch matches BackFiller
    /// (<see cref="RabbitMqOptions.ConsumerPrefetchCount"/> or <c>1</c>). Settlement exclusivity is
    /// per delivery via a single-flight gate so concurrent broker callbacks cannot double-settle.
    /// Deliveries are dispatched by originating exchange to request or advertisement processors.
    /// Request replies use the publish channel with <c>mandatory: true</c>; settlement outcomes
    /// (including unroutable NACK without requeue) are applied by the processors on the consume channel.
    /// </remarks>
    internal sealed class StorageCacheRequestsWorker : IAsyncDisposable
    {
        /// <summary>Zero-based index used in failure diagnostics and log correlation.</summary>
        private readonly int _workerIndex;
        /// <summary>Exclusive <c>cache.{fqdn}</c> queue this worker consumes.</summary>
        private readonly string _queueName;
        /// <summary>BasicQoS prefetch applied when the consume channel is opened.</summary>
        private readonly ushort _prefetch;
        /// <summary>Fleet registry for <c>cache.broadcast</c> advertisement deliveries.</summary>
        private readonly IStorageFleetRegistry _registry;
        /// <summary>Hot store for RAM-presence lookups on request deliveries.</summary>
        private readonly IHotArticleStore _store;
        /// <summary>Lazy accessor for the published StorageServer runtime snapshot.</summary>
        private readonly Func<StorageServerRuntimeOptions> _runtime;
        /// <summary>Listener-accepting gate used when deciding silence-on-miss replies.</summary>
        private readonly Func<bool> _isRetrievalEndpointReady;
        /// <summary>UTC clock forwarded to the broadcast advertisement processor.</summary>
        private readonly TimeProvider _timeProvider;
        /// <summary>Bound for mandatory reply publisher-confirm waits.</summary>
        private readonly TimeSpan _publishConfirmTimeout;
        /// <summary>Structured logger shared with request and broadcast processors.</summary>
        private readonly ILogger _logger;
        /// <summary>Single-flight gate ensuring one delivery settles at a time on this worker.</summary>
        private readonly SemaphoreSlim _settlementGate = new(1, 1);
        /// <summary>Manual-ack consume channel owned exclusively by this worker; null when idle.</summary>
        private IRabbitMqManualAckChannel? _consumeChannel;
        /// <summary>Confirm publish channel for mandatory ReplyTo responses; null when idle.</summary>
        private IRabbitMqPublishChannel? _publishChannel;
        /// <summary>Active consumer tag registered with the broker; null when not consuming.</summary>
        private string? _consumerTag;
        /// <summary>0 while live; 1 after <see cref="DisposeAsync"/> has begun (idempotent dispose).</summary>
        private int _disposed;
        /// <summary>Cancelled when the owning consumer service stops this worker.</summary>
        private CancellationTokenSource? _shutdownCts;
        /// <summary>Completes exceptionally when an unexpected worker fault is observed.</summary>
        private TaskCompletionSource? _fault;

        /// <summary>Initializes one worker for <paramref name="queueName"/>.</summary>
        /// <param name="workerIndex">Zero-based worker index used in failure diagnostics.</param>
        /// <param name="queueName">Exclusive <c>cache.{fqdn}</c> queue this worker consumes.</param>
        /// <param name="prefetch">BasicQoS prefetch applied to the consume channel.</param>
        /// <param name="registry">Fleet registry for broadcast deliveries.</param>
        /// <param name="store">Hot store for RAM presence lookups on request deliveries.</param>
        /// <param name="runtime">Lazy accessor for the published runtime options snapshot.</param>
        /// <param name="isRetrievalEndpointReady">Listener-accepting gate for silence-on-miss.</param>
        /// <param name="timeProvider">UTC clock forwarded to the broadcast processor.</param>
        /// <param name="publishConfirmTimeout">
        /// Bound for reply <c>PublishConfirmedAsync</c> (<c>RabbitMQ:PublishConfirmTimeoutSeconds</c>).
        /// </param>
        /// <param name="logger">Structured logger shared with processors.</param>
        internal StorageCacheRequestsWorker(
            int workerIndex,
            string queueName,
            ushort prefetch,
            IStorageFleetRegistry registry,
            IHotArticleStore store,
            Func<StorageServerRuntimeOptions> runtime,
            Func<bool> isRetrievalEndpointReady,
            TimeProvider timeProvider,
            TimeSpan publishConfirmTimeout,
            ILogger logger)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(queueName);
            ArgumentNullException.ThrowIfNull(registry);
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(isRetrievalEndpointReady);
            ArgumentNullException.ThrowIfNull(timeProvider);
            ArgumentNullException.ThrowIfNull(logger);
            _workerIndex = workerIndex;
            _queueName = queueName;
            _prefetch = prefetch;
            _registry = registry;
            _store = store;
            _runtime = runtime;
            _isRetrievalEndpointReady = isRetrievalEndpointReady;
            _timeProvider = timeProvider;
            _publishConfirmTimeout = publishConfirmTimeout;
            _logger = logger;
        }

        /// <summary>Gets a task that completes when the worker faults unexpectedly.</summary>
        /// <value>Fault observation task; completed when disposed without fault.</value>
        internal Task Completion =>
            _fault?.Task ?? Task.CompletedTask;

        /// <summary>
        /// Opens consume and publish channels on <paramref name="handle"/>, starts the consumer, and arms fault observation.
        /// </summary>
        /// <param name="handle">Non-owning current RabbitMQ connection handle.</param>
        /// <param name="cancellationToken">Cancels channel creation or <c>basic.consume</c>.</param>
        /// <exception cref="ObjectDisposedException">Thrown when the worker was already disposed.</exception>
        internal async Task StartAsync(RabbitMqConnectionHandle handle, CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);

            _shutdownCts = new CancellationTokenSource();
            _fault = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            _consumeChannel = await handle.Connection
                .CreateManualAckChannelAsync(handle.Generation, cancellationToken)
                .ConfigureAwait(false);
            _consumeChannel.ChannelFaulted += OnChannelFaulted;

            _publishChannel = await handle.Connection
                .CreatePublishChannelAsync(handle.Generation, cancellationToken)
                .ConfigureAwait(false);
            _publishChannel.ChannelFaulted += OnChannelFaulted;

            _consumerTag = await _consumeChannel.BasicConsumeAsync(
                    _queueName,
                    _prefetch,
                    OnDeliveryAsync,
                    cancellationToken)
                .ConfigureAwait(false);
        }

        /// <summary>Cancels the consumer and disposes the owned channels.</summary>
        /// <param name="cancellationToken">Token for best-effort <c>basic.cancel</c>.</param>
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
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Shutdown must continue even when cancel races with disposal.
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
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cancel during shutdown.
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

            var publish = Interlocked.Exchange(ref _publishChannel, null);
            if (publish is not null)
            {
                publish.ChannelFaulted -= OnChannelFaulted;
                await publish.DisposeAsync().ConfigureAwait(false);
            }

            _shutdownCts?.Dispose();
            _settlementGate.Dispose();
            _fault?.TrySetResult();
        }

        /// <summary>
        /// Broker delivery callback: dispatches under the settlement gate, never double-settling.
        /// </summary>
        /// <param name="delivery">Manual-ack delivery from <c>cache.{fqdn}</c>.</param>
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
                    || _consumeChannel is not { IsOpen: true } consume
                    || _publishChannel is not { IsOpen: true } publish)
                {
                    return;
                }

                var runtime = _runtime();
                await StorageCacheDeliveryDispatcher.DispatchAsync(
                        delivery,
                        consume,
                        publish,
                        _store,
                        runtime,
                        _isRetrievalEndpointReady,
                        _registry,
                        runtime.Fqdn,
                        _timeProvider,
                        _logger,
                        _publishConfirmTimeout,
                        shutdown)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (shutdown.IsCancellationRequested)
            {
                // Cancellation is the expected outcome of this wait.
            }
            // codeql[cs/catch-of-all-exceptions] Delivery faults must not tear down the host callback thread silently.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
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
                    // The resource is already disposed; teardown continues.
                }
            }
        }

        /// <summary>
        /// Surfaces consume or publish channel faults through <see cref="Completion"/>.
        /// </summary>
        /// <param name="sender">Faulting channel.</param>
        /// <param name="e">Broker channel fault details.</param>
        private void OnChannelFaulted(object? sender, RabbitMqChannelFaultedEventArgs e)
        {
            var fault = new InvalidOperationException(
                $"cache shared-queue worker {_workerIndex} channel faulted ({e.Kind}): {e.Reason}");
            StorageCacheRequestsLogMessages.WorkerFailed(_logger, fault, _workerIndex, _queueName);
            _fault?.TrySetException(fault);
        }
    }
}

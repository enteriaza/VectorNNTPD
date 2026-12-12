using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// Declares shared cache topology and runs configurable workers on <c>cache.{fqdn}</c>.
    /// </summary>
    /// <remarks>
    /// Startup: resolve runtime FQDN → declare <c>cache.requests</c> and <c>cache.broadcast</c>
    /// fanouts → declare one exclusive auto-delete queue (<c>durable: false</c>,
    /// <c>exclusive: true</c>, <c>autoDelete: true</c>) on the shared RabbitMQ connection →
    /// bind both exchanges → start <see cref="StorageServerOptions.CacheRequestsWorkerCount"/>
    /// workers on that same connection. RabbitMQ exclusive-queue semantics reject a second live
    /// owner of the same FQDN before any consume begins; the queue is deleted when the owning
    /// connection disappears (offline requests are not retained). Each worker owns an independent
    /// consume channel and a confirm publish channel, and dispatches by AMQP exchange to request
    /// (RAM presence RPC via <see cref="IHotArticleStore.ContainsPublished"/>) or advertisement
    /// processors. Mandatory ReplyTo failures settle as documented on
    /// <see cref="StorageCacheRequestsProcessor"/>. Connection replacement redeclares both
    /// exchanges, the exclusive queue, and both bindings before restarting workers.
    /// </remarks>
    public sealed class StorageCacheRequestsConsumerService : IApplicationService
    {
        /// <summary>Shared RabbitMQ connectivity used to declare topology and open worker channels.</summary>
        private readonly IRabbitMqService _rabbitMq;
        /// <summary>Host runtime-options source; null when constructed with a fixed test snapshot.</summary>
        private readonly StorageServerRuntimeOptionsSource? _runtimeSource;
        /// <summary>Bound RabbitMQ options (prefetch and related consumer knobs).</summary>
        private readonly IOptions<RabbitMqOptions> _rabbitMqOptions;
        /// <summary>Bound StorageServer options (cache-request worker count).</summary>
        private readonly IOptions<StorageServerOptions> _storageOptions;
        /// <summary>Fleet registry updated from <c>cache.broadcast</c> deliveries.</summary>
        private readonly IStorageFleetRegistry _registry;
        /// <summary>Hot store used for RAM-presence replies on <c>cache.requests</c>.</summary>
        private readonly IHotArticleStore _store;
        /// <summary>Returns whether the NNTP listener is accepting connections (gates miss silence).</summary>
        private readonly Func<bool> _isRetrievalEndpointReady;
        /// <summary>Clock forwarded to broadcast processors for peer timestamp handling.</summary>
        private readonly TimeProvider _timeProvider;
        /// <summary>Structured logger for consumer lifecycle and topology events.</summary>
        private readonly ILogger<StorageCacheRequestsConsumerService> _logger;
        /// <summary>Published runtime snapshot (FQDN, ports); set at start or via the test constructor.</summary>
        private StorageServerRuntimeOptions? _runtime;
        /// <summary>Live workers currently attached to the exclusive <c>cache.{fqdn}</c> queue.</summary>
        private readonly List<StorageCacheRequestsWorker> _workers = [];
        /// <summary>Serializes mutations of <see cref="_workers"/> across start/stop/reattach.</summary>
        private readonly Lock _workersSync = new();
        /// <summary>Linked CTS cancelled when the service stops; signals workers to exit.</summary>
        private CancellationTokenSource? _shutdownCts;
        /// <summary>Background task that owns connection reattach and worker supervision.</summary>
        private Task? _execution;
        /// <summary>Completes exceptionally when the supervised execution loop faults fatally.</summary>
        private TaskCompletionSource? _executionFault;
        /// <summary>0 = not started / stopped; 1 = started (guards re-entrancy and reattach).</summary>
        private int _started;
        /// <summary>Exclusive auto-delete queue name (<c>cache.{fqdn}</c>) declared for this process.</summary>
        private string _queueName = string.Empty;

        /// <summary>Test constructor with a published runtime snapshot.</summary>
        /// <param name="rabbitMq">Shared RabbitMQ connectivity service.</param>
        /// <param name="runtime">Already-published StorageServer runtime options.</param>
        /// <param name="rabbitMqOptions">RabbitMQ options (prefetch and Article Work queue knobs).</param>
        /// <param name="storageOptions">StorageServer options (worker count).</param>
        /// <param name="registry">Peer fleet registry for broadcast deliveries.</param>
        /// <param name="logger">Structured consumer lifecycle logger.</param>
        /// <param name="store">Optional hot store override; defaults to unavailable stub.</param>
        /// <param name="isRetrievalEndpointReady">Optional listener-ready gate; defaults to false.</param>
        /// <param name="timeProvider">Optional clock; defaults to <see cref="TimeProvider.System"/>.</param>
        internal StorageCacheRequestsConsumerService(
            IRabbitMqService rabbitMq,
            StorageServerRuntimeOptions runtime,
            IOptions<RabbitMqOptions> rabbitMqOptions,
            IOptions<StorageServerOptions> storageOptions,
            IStorageFleetRegistry registry,
            ILogger<StorageCacheRequestsConsumerService> logger,
            IHotArticleStore? store = null,
            Func<bool>? isRetrievalEndpointReady = null,
            TimeProvider? timeProvider = null)
        {
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(rabbitMqOptions);
            ArgumentNullException.ThrowIfNull(storageOptions);
            ArgumentNullException.ThrowIfNull(registry);
            ArgumentNullException.ThrowIfNull(logger);
            _rabbitMq = rabbitMq;
            _runtime = runtime;
            _rabbitMqOptions = rabbitMqOptions;
            _storageOptions = storageOptions;
            _registry = registry;
            _store = store ?? UnavailableHotArticleStore.Instance;
            _isRetrievalEndpointReady = isRetrievalEndpointReady ?? (() => false);
            _logger = logger;
            _timeProvider = timeProvider ?? TimeProvider.System;
        }

        /// <summary>Host constructor. Runtime options are read at <see cref="StartAsync"/>.</summary>
        /// <param name="rabbitMq">Shared RabbitMQ connectivity service.</param>
        /// <param name="runtimeSource">Source of the validated StorageServer runtime snapshot.</param>
        /// <param name="rabbitMqOptions">RabbitMQ options (prefetch and Article Work queue knobs).</param>
        /// <param name="storageOptions">StorageServer options (worker count).</param>
        /// <param name="registry">Peer fleet registry for broadcast deliveries.</param>
        /// <param name="store">Production hot article store for RAM presence lookups.</param>
        /// <param name="listener">NNTP feed listener; <see cref="StorageNntpListenerService.IsAcceptingConnections"/> gates replies.</param>
        /// <param name="logger">Structured consumer lifecycle logger.</param>
        /// <param name="timeProvider">Optional clock; defaults to <see cref="TimeProvider.System"/>.</param>
        public StorageCacheRequestsConsumerService(
            IRabbitMqService rabbitMq,
            StorageServerRuntimeOptionsSource runtimeSource,
            IOptions<RabbitMqOptions> rabbitMqOptions,
            IOptions<StorageServerOptions> storageOptions,
            IStorageFleetRegistry registry,
            IHotArticleStore store,
            StorageNntpListenerService listener,
            ILogger<StorageCacheRequestsConsumerService> logger,
            TimeProvider? timeProvider = null)
        {
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentNullException.ThrowIfNull(runtimeSource);
            ArgumentNullException.ThrowIfNull(rabbitMqOptions);
            ArgumentNullException.ThrowIfNull(storageOptions);
            ArgumentNullException.ThrowIfNull(registry);
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(listener);
            ArgumentNullException.ThrowIfNull(logger);
            _rabbitMq = rabbitMq;
            _runtimeSource = runtimeSource;
            _rabbitMqOptions = rabbitMqOptions;
            _storageOptions = storageOptions;
            _registry = registry;
            _store = store;
            _isRetrievalEndpointReady = () => listener.IsAcceptingConnections;
            _logger = logger;
            _timeProvider = timeProvider ?? TimeProvider.System;
        }

        /// <inheritdoc />
        public string Name => "StorageCacheConsumer";

        /// <inheritdoc />
        public Task? Execution => _execution;

        /// <summary>Gets the declared exclusive <c>cache.{fqdn}</c> queue name after a successful start (tests).</summary>
        /// <value>Queue name, or empty before start.</value>
        internal string QueueName => _queueName;

        /// <summary>Gets the live worker count after a successful start (tests).</summary>
        /// <value>Number of workers currently held under <see cref="_workersSync"/>.</value>
        internal int WorkerCount
        {
            get
            {
                lock (_workersSync)
                {
                    return _workers.Count;
                }
            }
        }

        /// <inheritdoc />
        /// <remarks>
        /// Fails closed if FQDN is missing or the exclusive queue cannot be claimed. Subscribes to
        /// connection replacement before topology declare so a mid-start replacement can reattach.
        /// </remarks>
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            _runtime ??= _runtimeSource?.Current
                ?? throw new InvalidOperationException("StorageServer runtime options have not been published.");
            if (string.IsNullOrWhiteSpace(_runtime.Fqdn))
            {
                throw new InvalidOperationException(
                    "StorageServer FQDN is required before cache shared-queue consumers can start.");
            }

            _queueName = StorageCacheRequestsTopology.BuildQueueName(_runtime.Fqdn);
            _shutdownCts = new CancellationTokenSource();
            _executionFault = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _rabbitMq.ConnectionReplaced += OnConnectionReplaced;

            try
            {
                // Exclusive queue declare fails closed before any consume when another owner exists.
                await EnsureTopologyAndWorkersAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                _rabbitMq.ConnectionReplaced -= OnConnectionReplaced;
                await StopWorkersAsync(CancellationToken.None).ConfigureAwait(false);
                Interlocked.Exchange(ref _started, 0);
                throw;
            }

            _execution = ObserveUntilStoppedOrFaultedAsync(_shutdownCts.Token);
            var workerCount = WorkerCount;
            var prefetch = ResolvePrefetch(_rabbitMqOptions.Value);
            StorageCacheRequestsLogMessages.ConsumerStarted(_logger, _queueName, workerCount, prefetch);
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            StorageCacheRequestsLogMessages.ConsumerStopping(_logger, _queueName);
            _rabbitMq.ConnectionReplaced -= OnConnectionReplaced;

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

            await StopWorkersAsync(cancellationToken).ConfigureAwait(false);

            _executionFault?.TrySetResult();
            if (_execution is not null)
            {
                try
                {
                    await _execution.ConfigureAwait(false);
                }
                // codeql[cs/catch-of-all-exceptions] Execution observation may already be faulted during shutdown.
                catch (Exception)
                {
                }
            }

            _execution = null;
            cts?.Dispose();
            Interlocked.Exchange(ref _started, 0);
            StorageCacheRequestsLogMessages.ConsumerStopped(_logger, _queueName);
        }

        /// <summary>
        /// Declares exclusive shared-queue topology on the current connection and starts workers.
        /// </summary>
        /// <param name="cancellationToken">Cancels declare or worker start; partial workers are disposed.</param>
        /// <exception cref="InvalidOperationException">
        /// Thrown when the RabbitMQ connection is not ready or is replaced mid-start.
        /// </exception>
        private async Task EnsureTopologyAndWorkersAsync(CancellationToken cancellationToken)
        {
            if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent)
            {
                throw new InvalidOperationException("RabbitMQ connection is not ready for cache shared-queue topology.");
            }

            var rabbitMq = _rabbitMqOptions.Value;
            await using (var declareChannel = await handle.Connection
                       .CreateManualAckChannelAsync(handle.Generation, cancellationToken)
                       .ConfigureAwait(false))
            {
                await StorageCacheRequestsTopology.DeclareAsync(
                        declareChannel,
                        _runtime!.Fqdn,
                        rabbitMq,
                        cancellationToken)
                    .ConfigureAwait(false);
            }

            StorageCacheRequestsLogMessages.ExchangeDeclared(
                _logger,
                StorageCacheRequestsTopology.RequestsExchangeName,
                CacheFleetTopology.FanoutExchangeType);
            StorageCacheRequestsLogMessages.ExchangeDeclared(
                _logger,
                StorageCacheRequestsTopology.BroadcastExchangeName,
                CacheFleetTopology.FanoutExchangeType);
            StorageCacheRequestsLogMessages.QueueDeclared(
                _logger,
                _queueName,
                StorageCacheRequestsTopology.ClassicQueueType,
                rabbitMq.Hosts?.Length ?? 0);
            StorageCacheRequestsLogMessages.QueueBound(
                _logger,
                _queueName,
                StorageCacheRequestsTopology.RequestsExchangeName);
            StorageCacheRequestsLogMessages.QueueBound(
                _logger,
                _queueName,
                StorageCacheRequestsTopology.BroadcastExchangeName);

            var workerCount = ResolveWorkerCount(_storageOptions.Value);
            var prefetch = ResolvePrefetch(rabbitMq);
            var workers = new List<StorageCacheRequestsWorker>(workerCount);
            try
            {
                for (var index = 0; index < workerCount; index++)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    if (!_rabbitMq.TryGetCurrent(out handle) || !handle.IsCurrent)
                    {
                        throw new InvalidOperationException(
                            "RabbitMQ connection was replaced while starting cache shared-queue workers.");
                    }

                    var worker = new StorageCacheRequestsWorker(
                        index,
                        _queueName,
                        prefetch,
                        _registry,
                        _store,
                        () => _runtime!,
                        _isRetrievalEndpointReady,
                        _timeProvider,
                        _logger);
                    await worker.StartAsync(handle, cancellationToken).ConfigureAwait(false);
                    workers.Add(worker);
                }
            }
            catch
            {
                foreach (var worker in workers)
                {
                    await worker.DisposeAsync().ConfigureAwait(false);
                }

                throw;
            }

            lock (_workersSync)
            {
                _workers.Clear();
                _workers.AddRange(workers);
            }
        }

        /// <summary>Stops and clears all workers under <see cref="_workersSync"/>.</summary>
        /// <param name="cancellationToken">Forwarded to each worker <c>StopAsync</c>.</param>
        private async Task StopWorkersAsync(CancellationToken cancellationToken)
        {
            StorageCacheRequestsWorker[] snapshot;
            lock (_workersSync)
            {
                snapshot = _workers.ToArray();
                _workers.Clear();
            }

            foreach (var worker in snapshot)
            {
                try
                {
                    await worker.StopAsync(cancellationToken).ConfigureAwait(false);
                }
                // codeql[cs/catch-of-all-exceptions] Best-effort worker stop during shutdown or reattach.
                catch (Exception)
                {
                    await worker.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        /// <summary>
        /// Completes when any worker faults or when <paramref name="cancellationToken"/> cancels.
        /// </summary>
        /// <param name="cancellationToken">Shutdown token that ends observation.</param>
        private async Task ObserveUntilStoppedOrFaultedAsync(CancellationToken cancellationToken)
        {
            var workers = ObserveWorkersAsync(cancellationToken);
            var fault = _executionFault?.Task
                ?? Task.Delay(Timeout.Infinite, cancellationToken);
            var completed = await Task.WhenAny(workers, fault).ConfigureAwait(false);
            await completed.ConfigureAwait(false);
        }

        /// <summary>Awaits the first worker <see cref="StorageCacheRequestsWorker.Completion"/> fault.</summary>
        /// <param name="cancellationToken">Stops polling when cancelled.</param>
        private async Task ObserveWorkersAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    Task[] completions;
                    lock (_workersSync)
                    {
                        completions = _workers.Select(static worker => worker.Completion).ToArray();
                    }

                    if (completions.Length == 0)
                    {
                        await Task.Delay(50, cancellationToken).ConfigureAwait(false);
                        continue;
                    }

                    var completed = await Task.WhenAny(completions).ConfigureAwait(false);
                    await completed.ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        /// <summary>
        /// Connection-replacement handler; fire-and-forget reattach when still started.
        /// </summary>
        /// <param name="sender">RabbitMQ service raising the event.</param>
        /// <param name="e">Replacement generation details.</param>
        private void OnConnectionReplaced(object? sender, RabbitMqConnectionReplacedEventArgs e)
        {
            if (!e.IsReplacement || Volatile.Read(ref _started) != 1)
            {
                return;
            }

            _ = ReattachAsync(e.ConnectionGeneration);
        }

        /// <summary>
        /// Stops workers, redeclares exclusive topology, and restarts workers after connection replacement.
        /// </summary>
        /// <param name="generation">New connection generation recorded in diagnostics.</param>
        private async Task ReattachAsync(long generation)
        {
            try
            {
                await StopWorkersAsync(CancellationToken.None).ConfigureAwait(false);
                await EnsureTopologyAndWorkersAsync(CancellationToken.None).ConfigureAwait(false);
                StorageCacheRequestsLogMessages.ConsumersReattached(_logger, generation, _queueName);
            }
            // codeql[cs/catch-of-all-exceptions] Reattach failure must surface through Execution monitoring.
            catch (Exception ex)
            {
                StorageCacheRequestsLogMessages.ConsumersReattachFailed(_logger, ex, generation, _queueName);
                _executionFault?.TrySetException(ex);
            }
        }

        /// <summary>Resolves worker count from options (default 1).</summary>
        /// <param name="options">Bound StorageServer options.</param>
        /// <returns>Positive worker count from options, or the StorageServer default.</returns>
        internal static int ResolveWorkerCount(StorageServerOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            return options.CacheRequestsWorkerCount is { } count and > 0
                ? count
                : StorageServerOptions.DefaultCacheRequestsWorkerCount;
        }

        /// <summary>Resolves prefetch from RabbitMQ options (default 1), matching BackFiller.</summary>
        /// <param name="options">Bound RabbitMQ options.</param>
        /// <returns>Positive prefetch, or <c>1</c> when unset or non-positive.</returns>
        internal static ushort ResolvePrefetch(RabbitMqOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            return options.ConsumerPrefetchCount is { } configured and > 0
                ? configured
                : (ushort)1;
        }
    }
}

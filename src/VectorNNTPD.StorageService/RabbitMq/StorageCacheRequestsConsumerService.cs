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
    /// fanouts → declare one exclusive auto-delete queue on the shared RabbitMQ connection →
    /// bind both exchanges → start <see cref="StorageServerOptions.CacheRequestsWorkerCount"/>
    /// workers on that same connection. RabbitMQ exclusive-queue semantics reject a second live
    /// owner of the same FQDN before any consume begins. Each worker owns an independent consume
    /// channel and a confirm publish channel, and dispatches by AMQP exchange to request (presence
    /// RPC) or advertisement processors. Connection replacement redeclares both exchanges, the
    /// exclusive queue, and both bindings before restarting workers.
    /// </remarks>
    public sealed class StorageCacheRequestsConsumerService : IApplicationService
    {
        private readonly IRabbitMqService _rabbitMq;
        private readonly StorageServerRuntimeOptionsSource? _runtimeSource;
        private readonly IOptions<RabbitMqOptions> _rabbitMqOptions;
        private readonly IOptions<StorageServerOptions> _storageOptions;
        private readonly IStorageFleetRegistry _registry;
        private readonly IHotArticleStore _store;
        private readonly Func<bool> _isRetrievalEndpointReady;
        private readonly TimeProvider _timeProvider;
        private readonly ILogger<StorageCacheRequestsConsumerService> _logger;
        private StorageServerRuntimeOptions? _runtime;
        private readonly List<StorageCacheRequestsWorker> _workers = [];
        private readonly Lock _workersSync = new();
        private CancellationTokenSource? _shutdownCts;
        private Task? _execution;
        private TaskCompletionSource? _executionFault;
        private int _started;
        private string _queueName = string.Empty;

        /// <summary>Test constructor with a published runtime snapshot.</summary>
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

        /// <summary>Gets the declared queue name after a successful start (tests).</summary>
        internal string QueueName => _queueName;

        /// <summary>Gets the live worker count after a successful start (tests).</summary>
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

        private async Task ObserveUntilStoppedOrFaultedAsync(CancellationToken cancellationToken)
        {
            var workers = ObserveWorkersAsync(cancellationToken);
            var fault = _executionFault?.Task
                ?? Task.Delay(Timeout.Infinite, cancellationToken);
            var completed = await Task.WhenAny(workers, fault).ConfigureAwait(false);
            await completed.ConfigureAwait(false);
        }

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

        private void OnConnectionReplaced(object? sender, RabbitMqConnectionReplacedEventArgs e)
        {
            if (!e.IsReplacement || Volatile.Read(ref _started) != 1)
            {
                return;
            }

            _ = ReattachAsync(e.ConnectionGeneration);
        }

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
        internal static int ResolveWorkerCount(StorageServerOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            return options.CacheRequestsWorkerCount is { } count and > 0
                ? count
                : StorageServerOptions.DefaultCacheRequestsWorkerCount;
        }

        /// <summary>Resolves prefetch from RabbitMQ options (default 1), matching BackFiller.</summary>
        internal static ushort ResolvePrefetch(RabbitMqOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);
            return options.ConsumerPrefetchCount is { } configured and > 0
                ? configured
                : (ushort)1;
        }
    }
}

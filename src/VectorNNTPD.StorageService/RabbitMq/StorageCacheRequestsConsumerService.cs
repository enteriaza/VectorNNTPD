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
        /// <summary>Serializes scheduling of the single-flight reattach loop.</summary>
        private readonly Lock _reattachScheduleGate = new();
        /// <summary>Ensures at most one reattach body runs at a time.</summary>
        private readonly SemaphoreSlim _reattachGate = new(1, 1);
        /// <summary>Linked CTS cancelled when the service stops; signals workers and reattach to exit.</summary>
        private CancellationTokenSource? _shutdownCts;
        /// <summary>Background task that owns connection reattach and worker supervision.</summary>
        private Task? _execution;
        /// <summary>Completes exceptionally when the supervised execution loop faults fatally.</summary>
        private TaskCompletionSource? _executionFault;
        /// <summary>0 = not started / stopped; 1 = started (guards re-entrancy and reattach).</summary>
        private int _started;
        /// <summary>1 once <see cref="StopAsync"/> begins; blocks new and in-flight reattach progress.</summary>
        private int _stopping;
        /// <summary>Latest connection generation requested by <see cref="OnConnectionReplaced"/>.</summary>
        private long _desiredGeneration;
        /// <summary>Last generation for which topology/workers were successfully applied.</summary>
        private long _appliedGeneration;
        /// <summary>In-flight single-flight reattach loop task (completed or running).</summary>
        private Task? _reattachTask;
        /// <summary>
        /// 1 when stop proceeded after the reattach quiesce budget expired while work was still running.
        /// The abandoned task must still honour <see cref="IsLive"/> and must not access disposed CTS state.
        /// </summary>
        private int _reattachAbandoned;
        /// <summary>Counts <see cref="StopWorkersAsync"/> entries (tests).</summary>
        private int _stopWorkersEntryCount;
        /// <summary>Exclusive auto-delete queue name (<c>cache.{fqdn}</c>) declared for this process.</summary>
        private string _queueName = string.Empty;

        /// <summary>
        /// Test seam: awaited at the start of each reattach attempt (before stopping workers).
        /// Honours cancellation so stop can unblock the hook.
        /// </summary>
        internal Func<CancellationToken, Task>? TestBeforeReattachStopWorkersAsync { get; set; }

        /// <summary>
        /// Test seam: awaited after reattach stops workers and before topology declare/worker start.
        /// </summary>
        internal Func<CancellationToken, Task>? TestAfterReattachStopWorkersBeforeTopologyAsync { get; set; }

        /// <summary>
        /// Test seam: awaited after a stop-workers snapshot is claimed and before each worker is stopped.
        /// </summary>
        internal Func<StorageCacheRequestsWorker[], CancellationToken, Task>? TestAfterStopWorkersSnapshotAsync
        {
            get;
            set;
        }

        /// <summary>
        /// Test seam: awaited immediately before <see cref="StorageCacheRequestsTopology.DeclareAsync"/>.
        /// </summary>
        internal Func<CancellationToken, Task>? TestBeforeDeclareTopologyAsync { get; set; }

        /// <summary>
        /// Test seam: awaited after topology declare/bind and before worker channel/consumer start.
        /// </summary>
        internal Func<CancellationToken, Task>? TestAfterDeclareTopologyBeforeWorkersAsync { get; set; }

        /// <summary>
        /// Test seam: awaited after workers are started locally and before they are installed into
        /// <see cref="_workers"/> (the publication boundary).
        /// </summary>
        internal Func<CancellationToken, Task>? TestBeforeInstallWorkersAsync { get; set; }

        /// <summary>
        /// Test seam: awaited immediately before each worker <c>StartAsync</c> (consumer registration).
        /// </summary>
        internal Func<CancellationToken, Task>? TestBeforeWorkerStartAsync { get; set; }

        /// <summary>Test observation: number of <see cref="StopWorkersAsync"/> entries.</summary>
        internal int TestStopWorkersEntryCount => Volatile.Read(ref _stopWorkersEntryCount);

        /// <summary>Test observation: latest desired replacement generation.</summary>
        internal long TestDesiredGeneration => Volatile.Read(ref _desiredGeneration);

        /// <summary>Test observation: last successfully applied replacement generation.</summary>
        internal long TestAppliedGeneration => Volatile.Read(ref _appliedGeneration);

        /// <summary>Test observation: whether <see cref="StopAsync"/> has begun.</summary>
        internal bool TestIsStopping => Volatile.Read(ref _stopping) == 1;

        /// <summary>Test observation: whether the service is still marked started.</summary>
        internal bool TestIsStarted => Volatile.Read(ref _started) == 1;

        /// <summary>Test observation: in-flight reattach task when present.</summary>
        internal Task? TestReattachTask => Volatile.Read(ref _reattachTask);

        /// <summary>
        /// Test observation: stop continued after the reattach quiesce budget expired with work still running.
        /// </summary>
        internal bool TestReattachAbandoned => Volatile.Read(ref _reattachAbandoned) == 1;

        /// <summary>
        /// Optional test override for the reattach quiesce budget. When null, uses
        /// <see cref="StorageServerOptions.GracefulShutdownTimeout"/>.
        /// </summary>
        internal TimeSpan? TestReattachQuiesceBudgetOverride { get; set; }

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

            Interlocked.Exchange(ref _stopping, 0);
            Interlocked.Exchange(ref _reattachAbandoned, 0);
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
                await EnsureTopologyAndWorkersAsync(cancellationToken, requiredGeneration: null)
                    .ConfigureAwait(false);
                if (_rabbitMq.TryGetCurrent(out var handle) && handle.IsCurrent)
                {
                    var generation = handle.Generation;
                    Interlocked.Exchange(ref _appliedGeneration, generation);
                    Interlocked.Exchange(ref _desiredGeneration, generation);
                }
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

            // Invalidate reattach before unsubscription so already-dispatched callbacks cannot progress.
            Interlocked.Exchange(ref _stopping, 1);
            Interlocked.Increment(ref _desiredGeneration);
            _rabbitMq.ConnectionReplaced -= OnConnectionReplaced;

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

            // Host token already cancelled must not skip lifecycle cleanup; quiesce uses its own budget.
            var quiesced = await QuiesceReattachAsync().ConfigureAwait(false);

            // Prefer the host token when still usable; otherwise best-effort worker stop with none.
            var workerStopToken = cancellationToken.IsCancellationRequested
                ? CancellationToken.None
                : cancellationToken;
            await StopWorkersAsync(workerStopToken).ConfigureAwait(false);

            _executionFault?.TrySetResult();
            if (_execution is not null)
            {
                try
                {
                    await _execution.ConfigureAwait(false);
                }
                // codeql[cs/catch-of-all-exceptions] Execution observation may already be faulted during shutdown.
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Execution observation may already be faulted during shutdown.
                }
            }

            _execution = null;

            // Never dispose the shutdown CTS under an abandoned reattach task that may still observe it.
            if (quiesced)
            {
                cts?.Dispose();
                if (ReferenceEquals(Volatile.Read(ref _shutdownCts), cts))
                {
                    _shutdownCts = null;
                }
            }

            Interlocked.Exchange(ref _started, 0);
            StorageCacheRequestsLogMessages.ConsumerStopped(_logger, _queueName);
        }

        /// <summary>
        /// Declares exclusive shared-queue topology on the current connection and starts workers.
        /// </summary>
        /// <param name="cancellationToken">Cancels declare or worker start; partial workers are disposed.</param>
        /// <param name="requiredGeneration">
        /// When set, workers are installed only if <see cref="_desiredGeneration"/> still equals this
        /// value under <see cref="_workersSync"/> (prevents a superseded reattach from publishing).
        /// Startup passes <see langword="null"/>.
        /// </param>
        /// <exception cref="InvalidOperationException">
        /// Thrown when the RabbitMQ connection is not ready or is replaced mid-start.
        /// </exception>
        private async Task EnsureTopologyAndWorkersAsync(
            CancellationToken cancellationToken,
            long? requiredGeneration)
        {
            ThrowIfNotLiveForReattach(cancellationToken);

            if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent)
            {
                throw new InvalidOperationException("RabbitMQ connection is not ready for cache shared-queue topology.");
            }

            var rabbitMq = _rabbitMqOptions.Value;
            await using (var declareChannel = await handle.Connection
                       .CreateManualAckChannelAsync(handle.Generation, cancellationToken)
                       .ConfigureAwait(false))
            {
                ThrowIfNotLiveForReattach(cancellationToken);
                var beforeDeclare = TestBeforeDeclareTopologyAsync;
                if (beforeDeclare is not null)
                {
                    await beforeDeclare(cancellationToken).ConfigureAwait(false);
                    ThrowIfNotLiveForReattach(cancellationToken);
                }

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

            ThrowIfNotLiveForReattach(cancellationToken);
            var afterDeclare = TestAfterDeclareTopologyBeforeWorkersAsync;
            if (afterDeclare is not null)
            {
                await afterDeclare(cancellationToken).ConfigureAwait(false);
                ThrowIfNotLiveForReattach(cancellationToken);
            }

            var workerCount = ResolveWorkerCount(_storageOptions.Value);
            var prefetch = ResolvePrefetch(rabbitMq);
            var workers = new List<StorageCacheRequestsWorker>(workerCount);
            try
            {
                for (var index = 0; index < workerCount; index++)
                {
                    ThrowIfNotLiveForReattach(cancellationToken);
                    if (!_rabbitMq.TryGetCurrent(out handle) || !handle.IsCurrent)
                    {
                        throw new InvalidOperationException(
                            "RabbitMQ connection was replaced while starting cache shared-queue workers.");
                    }

                    var beforeWorkerStart = TestBeforeWorkerStartAsync;
                    if (beforeWorkerStart is not null)
                    {
                        await beforeWorkerStart(cancellationToken).ConfigureAwait(false);
                        ThrowIfNotLiveForReattach(cancellationToken);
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
                        StoragePublishConfirm.ResolveConfirmTimeout(rabbitMq),
                        _logger);
                    await worker.StartAsync(handle, cancellationToken).ConfigureAwait(false);
                    workers.Add(worker);
                }
            }
            catch
            {
                await DisposeWorkerListAsync(workers).ConfigureAwait(false);
                throw;
            }

            var beforeInstall = TestBeforeInstallWorkersAsync;
            if (beforeInstall is not null)
            {
                try
                {
                    await beforeInstall(cancellationToken).ConfigureAwait(false);
                }
                catch
                {
                    await DisposeWorkerListAsync(workers).ConfigureAwait(false);
                    throw;
                }
            }

            // Install under the workers lock with live + generation checks in the same critical section
            // so (1) stop that began after the last ThrowIfNotLive cannot lose to a late AddRange, and
            // (2) a superseded reattach cannot publish or Clear workers belonging to a newer attempt.
            var installed = false;
            lock (_workersSync)
            {
                var generationOk = requiredGeneration is null
                    || Volatile.Read(ref _desiredGeneration) == requiredGeneration.Value;
                if (IsLive() && generationOk)
                {
                    _workers.Clear();
                    _workers.AddRange(workers);
                    installed = true;
                }
            }

            if (!installed)
            {
                await DisposeWorkerListAsync(workers).ConfigureAwait(false);
                if (!IsLive())
                {
                    throw new OperationCanceledException(
                        "Storage cache consumer is stopping; refusing worker installation.",
                        cancellationToken);
                }

                // Still live but superseded: unpublished workers are disposed; caller retries.
            }
        }

        /// <summary>
        /// Stops and clears all workers under <see cref="_workersSync"/>.
        /// </summary>
        /// <remarks>
        /// Concurrent callers are safe: each call claims a disjoint snapshot under the lock and clears
        /// the shared list. An abandoned reattach that is mid-stop therefore cannot share the same
        /// worker instances with <see cref="StopAsync"/>'s later <see cref="StopWorkersAsync"/>.
        /// Do not wait on another caller's stop foreach — that would defeat bounded quiescence.
        /// </remarks>
        /// <param name="cancellationToken">Forwarded to each worker <c>StopAsync</c>.</param>
        private async Task StopWorkersAsync(CancellationToken cancellationToken)
        {
            Interlocked.Increment(ref _stopWorkersEntryCount);
            StorageCacheRequestsWorker[] snapshot;
            lock (_workersSync)
            {
                snapshot = _workers.ToArray();
                _workers.Clear();
            }

            var afterClaim = TestAfterStopWorkersSnapshotAsync;
            if (afterClaim is not null)
            {
                await afterClaim(snapshot, cancellationToken).ConfigureAwait(false);
            }

            foreach (var worker in snapshot)
            {
                try
                {
                    await worker.StopAsync(cancellationToken).ConfigureAwait(false);
                }
                // codeql[cs/catch-of-all-exceptions] Best-effort worker stop during shutdown or reattach.
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    await worker.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        /// <summary>Disposes every worker in <paramref name="workers"/> (best-effort).</summary>
        private static async Task DisposeWorkerListAsync(List<StorageCacheRequestsWorker> workers)
        {
            foreach (var worker in workers)
            {
                try
                {
                    await worker.DisposeAsync().ConfigureAwait(false);
                }
                // codeql[cs/catch-of-all-exceptions] Best-effort dispose of unpublished workers.
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort dispose of unpublished workers.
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
                // Cancellation is the expected outcome of this wait.
            }
        }

        /// <summary>
        /// Connection-replacement handler; schedules single-flight reattach when still live.
        /// </summary>
        /// <param name="sender">RabbitMQ service raising the event.</param>
        /// <param name="e">Replacement generation details.</param>
        private void OnConnectionReplaced(object? sender, RabbitMqConnectionReplacedEventArgs e)
        {
            if (!e.IsReplacement)
            {
                return;
            }

            ScheduleReattach(e.ConnectionGeneration);
        }

        /// <summary>
        /// Test seam: invokes the same path as <see cref="OnConnectionReplaced"/> for a replacement generation.
        /// </summary>
        /// <param name="generation">Replacement connection generation.</param>
        internal void NotifyConnectionReplacedForTests(long generation) =>
            OnConnectionReplaced(null, new RabbitMqConnectionReplacedEventArgs(generation, IsReplacement: true));

        /// <summary>
        /// Records <paramref name="generation"/> as desired and ensures a single-flight reattach loop is running.
        /// </summary>
        /// <param name="generation">Broker connection generation to attach.</param>
        private void ScheduleReattach(long generation)
        {
            lock (_reattachScheduleGate)
            {
                if (!IsLive())
                {
                    return;
                }

                // Monotonic desired generation: never move backwards for an older notification.
                while (true)
                {
                    var current = Volatile.Read(ref _desiredGeneration);
                    if (generation <= current)
                    {
                        break;
                    }

                    if (Interlocked.CompareExchange(ref _desiredGeneration, generation, current) == current)
                    {
                        break;
                    }
                }

                if (_reattachTask is { IsCompleted: false })
                {
                    return;
                }

                _reattachTask = ReattachLoopAsync();
            }
        }

        /// <summary>
        /// Single-flight loop: attaches the latest desired generation while the service remains live.
        /// </summary>
        private async Task ReattachLoopAsync()
        {
            try
            {
                await _reattachGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (ObjectDisposedException)
            {
                return;
            }

            try
            {
                while (IsLive())
                {
                    var desired = Volatile.Read(ref _desiredGeneration);
                    var applied = Volatile.Read(ref _appliedGeneration);
                    if (desired <= applied)
                    {
                        return;
                    }

                    var token = _shutdownCts?.Token ?? CancellationToken.None;
                    try
                    {
                        await RunOneReattachAttemptAsync(desired, token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (!IsLive() || token.IsCancellationRequested)
                    {
                        return;
                    }
                    // codeql[cs/catch-of-all-exceptions] Reattach failure must surface through Execution monitoring when still live.
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        if (!IsLive())
                        {
                            return;
                        }

                        StorageCacheRequestsLogMessages.ConsumersReattachFailed(
                            _logger,
                            ex,
                            desired,
                            _queueName);
                        _executionFault?.TrySetException(ex);
                        return;
                    }
                }
            }
            finally
            {
                _reattachGate.Release();
            }
        }

        /// <summary>
        /// Stops workers and redeclares topology for <paramref name="generation"/> when still current and live.
        /// </summary>
        /// <param name="generation">Desired generation captured for this attempt.</param>
        /// <param name="cancellationToken">Shutdown / supersede cancellation.</param>
        private async Task RunOneReattachAttemptAsync(long generation, CancellationToken cancellationToken)
        {
            if (!IsLive())
            {
                return;
            }

            var beforeStop = TestBeforeReattachStopWorkersAsync;
            if (beforeStop is not null)
            {
                await beforeStop(cancellationToken).ConfigureAwait(false);
            }

            if (!IsLive())
            {
                return;
            }

            await StopWorkersAsync(cancellationToken).ConfigureAwait(false);

            if (!IsLive())
            {
                return;
            }

            if (Volatile.Read(ref _desiredGeneration) != generation)
            {
                // A newer replacement arrived; the loop will retry with the latest generation.
                return;
            }

            var afterStop = TestAfterReattachStopWorkersBeforeTopologyAsync;
            if (afterStop is not null)
            {
                await afterStop(cancellationToken).ConfigureAwait(false);
            }

            if (!IsLive())
            {
                return;
            }

            if (Volatile.Read(ref _desiredGeneration) != generation)
            {
                return;
            }

            await EnsureTopologyAndWorkersAsync(cancellationToken, generation).ConfigureAwait(false);

            if (!IsLive())
            {
                await StopWorkersAsync(CancellationToken.None).ConfigureAwait(false);
                return;
            }

            if (Volatile.Read(ref _desiredGeneration) != generation)
            {
                // Topology attempt was superseded; EnsureTopology refuses install for a stale generation.
                return;
            }

            Interlocked.Exchange(ref _appliedGeneration, generation);
            StorageCacheRequestsLogMessages.ConsumersReattached(_logger, generation, _queueName);
        }

        /// <summary>
        /// Awaits in-flight reattach within <see cref="StorageServerOptions.GracefulShutdownTimeout"/>
        /// (or <see cref="TestReattachQuiesceBudgetOverride"/>). Does not use the host stop token as the
        /// sole wait bound: an already-cancelled host token must not skip cleanup.
        /// </summary>
        /// <returns>
        /// <see langword="true"/> when reattach has fully released the gate (safe to dispose the shutdown CTS);
        /// <see langword="false"/> when the budget expired while work may still be running — the live fence
        /// (<see cref="_stopping"/>) remains the mutation barrier and the CTS is left cancelled but undisposed.
        /// </returns>
        private async Task<bool> QuiesceReattachAsync()
        {
            var budget = ResolveReattachQuiesceBudget();
            using var budgetCts = new CancellationTokenSource();
            if (budget > TimeSpan.Zero)
            {
                budgetCts.CancelAfter(budget);
            }
            else
            {
                await budgetCts.CancelAsync().ConfigureAwait(false);
            }

            var waitToken = budgetCts.Token;

            Task? reattach;
            lock (_reattachScheduleGate)
            {
                reattach = _reattachTask;
            }

            if (reattach is not null)
            {
                try
                {
                    await reattach.WaitAsync(waitToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (waitToken.IsCancellationRequested)
                {
                    MarkReattachAbandoned(budget);
                    return false;
                }
                // codeql[cs/catch-of-all-exceptions] Reattach may already be faulted; shutdown continues.
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Reattach may already be faulted; shutdown continues.
                }
            }

            try
            {
                // Bound the gate wait too — never use CancellationToken.None here.
                // WaitAsync(0, alreadyCancelled) throws OCE; treat that as budget expiry (idempotent
                // repeated StopAsync after an abandon with a zero/expired budget).
                bool acquired;
                try
                {
                    acquired = await _reattachGate.WaitAsync(0, waitToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (waitToken.IsCancellationRequested)
                {
                    MarkReattachAbandoned(budget);
                    return false;
                }

                if (!acquired)
                {
                    try
                    {
                        await _reattachGate.WaitAsync(waitToken).ConfigureAwait(false);
                        acquired = true;
                    }
                    catch (OperationCanceledException) when (waitToken.IsCancellationRequested)
                    {
                        MarkReattachAbandoned(budget);
                        return false;
                    }
                }

                if (acquired)
                {
                    _reattachGate.Release();
                }

                return true;
            }
            catch (ObjectDisposedException)
            {
                return true;
            }
        }

        /// <summary>Records that stop continued without a fully quiesced reattach loop.</summary>
        /// <param name="budget">Budget that elapsed.</param>
        private void MarkReattachAbandoned(TimeSpan budget)
        {
            if (Interlocked.Exchange(ref _reattachAbandoned, 1) == 1)
            {
                return;
            }

            StorageCacheRequestsLogMessages.ConsumersReattachQuiesceBudgetExceeded(
                _logger,
                _queueName,
                (long)Math.Max(0, budget.TotalMilliseconds));
        }

        /// <summary>
        /// Resolves the reattach quiesce budget from the test override or
        /// <see cref="StorageServerOptions.GracefulShutdownTimeout"/>.
        /// </summary>
        private TimeSpan ResolveReattachQuiesceBudget()
        {
            if (TestReattachQuiesceBudgetOverride is { } overrideBudget)
            {
                return overrideBudget < TimeSpan.Zero ? TimeSpan.Zero : overrideBudget;
            }

            var configured = _storageOptions.Value.GracefulShutdownTimeout;
            return configured < TimeSpan.Zero ? TimeSpan.Zero : configured;
        }

        /// <summary>True when started and not stopping.</summary>
        private bool IsLive() =>
            Volatile.Read(ref _started) == 1 && Volatile.Read(ref _stopping) == 0;

        /// <summary>
        /// Throws when shutdown has begun or <paramref name="cancellationToken"/> is cancelled,
        /// so topology/worker creation cannot revive a stopped service.
        /// </summary>
        private void ThrowIfNotLiveForReattach(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!IsLive())
            {
                throw new OperationCanceledException(
                    "Storage cache consumer is stopping; refusing topology or worker creation.",
                    cancellationToken);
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

using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.OverviewDbService.Logging;

namespace VectorNNTPD.OverviewDbService.RabbitMq
{
    /// <summary>
    /// Declares the existing <c>overviewdb.queue</c> topology on the Common process connection.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This service uses <see cref="IRabbitMqService"/> only as a non-owning connection
    /// source. It creates a short-lived <see cref="IRabbitMqTopologyChannel"/>, declares
    /// the publisher-compatible queue, and disposes the channel. It never creates a
    /// second broker connection, never disposes the Common connection, and never
    /// consumes, publishes, deletes, or recreates broker resources.
    /// </para>
    /// <para>
    /// Initial declaration must succeed before the Common lifecycle reports Running.
    /// After start, a replacement generation is not treated as topology-ready until
    /// declaration succeeds on that generation. Common owns reconnect. This service
    /// re-declares; it does not open another recovery loop.
    /// </para>
    /// <para>
    /// An incompatible existing queue fails closed. The broker exception is preserved,
    /// and the existing queue is left untouched.
    /// </para>
    /// </remarks>
    internal sealed class OverviewDbRabbitMqTopologyService : IApplicationService
    {
        private readonly IRabbitMqService _rabbitMq;
        private readonly ILogger<OverviewDbRabbitMqTopologyService> _logger;
        private readonly object _scheduleGate = new();
        private readonly SemaphoreSlim _declareGate = new(1, 1);
        private readonly object _appliedWaitersGate = new();
        private readonly List<TaskCompletionSource<long>> _appliedWaiters = [];
        private CancellationTokenSource? _shutdownCts;
        private TaskCompletionSource? _executionFault;
        private Task? _execution;
        private Task? _declareTask;
        private long _desiredGeneration;
        private long _appliedGeneration;
        private int _started;
        private int _stopping;
        private int _subscribed;
        private int _startupDeclaring;
        private int _declareInFlight;

        /// <summary>Creates the topology service over the Common connection owner.</summary>
        /// <param name="rabbitMq">Common connection owner. This service never disposes it.</param>
        /// <param name="logger">Topology logger.</param>
        public OverviewDbRabbitMqTopologyService(
            IRabbitMqService rabbitMq,
            ILogger<OverviewDbRabbitMqTopologyService> logger)
        {
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentNullException.ThrowIfNull(logger);
            _rabbitMq = rabbitMq;
            _logger = logger;
        }

        /// <inheritdoc />
        public string Name => "RabbitMqTopology";

        /// <inheritdoc />
        public Task? Execution => _execution;

        /// <summary>Gets the generation on which topology last declared successfully, or zero.</summary>
        internal long AppliedGeneration => Volatile.Read(ref _appliedGeneration);

        /// <summary>Gets the number of times this service subscribed to <see cref="IRabbitMqService.ConnectionReplaced"/>.</summary>
        internal int SubscribeCount { get; private set; }

        /// <summary>Gets whether the service currently holds a connection-replacement subscription.</summary>
        internal bool IsSubscribed => Volatile.Read(ref _subscribed) == 1;

        /// <summary>Gets the number of overlapping declaration attempts observed. Production serializes to at most one.</summary>
        internal int MaxConcurrentDeclarations { get; private set; }

        /// <summary>
        /// Test seam: invokes the same path as <see cref="OnConnectionReplaced"/> for a replacement generation.
        /// </summary>
        /// <param name="generation">Replacement connection generation.</param>
        internal void NotifyConnectionReplacedForTests(long generation) =>
            OnConnectionReplaced(null, new RabbitMqConnectionReplacedEventArgs(generation, IsReplacement: true));

        /// <inheritdoc />
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            Interlocked.Exchange(ref _stopping, 0);
            Interlocked.Exchange(ref _startupDeclaring, 1);
            _shutdownCts = new CancellationTokenSource();
            _executionFault = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            Volatile.Write(ref _appliedGeneration, 0);
            Volatile.Write(ref _desiredGeneration, 0);

            if (!_rabbitMq.IsReady)
            {
                Interlocked.Exchange(ref _started, 0);
                Interlocked.Exchange(ref _startupDeclaring, 0);
                OverviewDbTopologyLogMessages.ConnectionNotReady(_logger);
                throw new InvalidOperationException("RabbitMQ connection is not ready for topology declaration.");
            }

            // Subscribe before the initial declare so a mid-start replacement cannot be missed.
            Subscribe();

            try
            {
                using var linked = CancellationTokenSource.CreateLinkedTokenSource(
                    cancellationToken,
                    _shutdownCts.Token);
                await EnsureTopologyForCurrentGenerationAsync(linked.Token).ConfigureAwait(false);
            }
            catch
            {
                await StopCoreAsync().ConfigureAwait(false);
                throw;
            }
            finally
            {
                Interlocked.Exchange(ref _startupDeclaring, 0);
            }

            _execution = ObserveUntilStoppedOrFaultedAsync(_shutdownCts.Token);
        }

        /// <inheritdoc />
        public Task StopAsync(CancellationToken cancellationToken)
        {
            _ = cancellationToken;
            return StopCoreAsync();
        }

        /// <summary>
        /// Waits until topology has been declared successfully on <paramref name="generation"/>.
        /// </summary>
        /// <param name="generation">Connection generation that must become topology-ready.</param>
        /// <param name="cancellationToken">Cancels the wait.</param>
        /// <returns>A task that completes when <see cref="AppliedGeneration"/> is at least <paramref name="generation"/>.</returns>
        internal async Task WaitForAppliedGenerationAsync(long generation, CancellationToken cancellationToken)
        {
            if (AppliedGeneration >= generation)
            {
                return;
            }

            var waiter = new TaskCompletionSource<long>(TaskCreationOptions.RunContinuationsAsynchronously);
            lock (_appliedWaitersGate)
            {
                if (AppliedGeneration >= generation)
                {
                    return;
                }

                _appliedWaiters.Add(waiter);
            }

            using var registration = cancellationToken.Register(
                static state => ((TaskCompletionSource<long>)state!).TrySetCanceled(),
                waiter);
            var applied = await waiter.Task.ConfigureAwait(false);
            if (applied < generation)
            {
                await WaitForAppliedGenerationAsync(generation, cancellationToken).ConfigureAwait(false);
            }
        }

        private void Subscribe()
        {
            if (Interlocked.Exchange(ref _subscribed, 1) == 1)
            {
                return;
            }

            _rabbitMq.ConnectionReplaced += OnConnectionReplaced;
            SubscribeCount++;
        }

        private void Unsubscribe()
        {
            if (Interlocked.Exchange(ref _subscribed, 0) == 0)
            {
                return;
            }

            _rabbitMq.ConnectionReplaced -= OnConnectionReplaced;
        }

        private void OnConnectionReplaced(object? sender, RabbitMqConnectionReplacedEventArgs args)
        {
            if (!args.IsReplacement || !IsLive())
            {
                return;
            }

            OverviewDbTopologyLogMessages.ReplacementRequiresRedeclare(_logger, args.ConnectionGeneration);
            ScheduleDeclare(args.ConnectionGeneration);
        }

        /// <summary>
        /// Records <paramref name="generation"/> as desired and starts the single-flight declare loop.
        /// </summary>
        private void ScheduleDeclare(long generation)
        {
            lock (_scheduleGate)
            {
                if (!IsLive())
                {
                    return;
                }

                AdvanceDesiredGeneration(generation);

                if (_declareTask is { IsCompleted: false })
                {
                    return;
                }

                _declareTask = DeclareLoopAsync();
            }
        }

        /// <summary>
        /// Declares topology until the current generation is applied or startup is cancelled.
        /// </summary>
        private async Task EnsureTopologyForCurrentGenerationAsync(CancellationToken cancellationToken)
        {
            if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent)
            {
                OverviewDbTopologyLogMessages.ConnectionNotReady(_logger);
                throw new InvalidOperationException("RabbitMQ connection is not ready for topology declaration.");
            }

            ScheduleDeclare(handle.Generation);

            while (true)
            {
                cancellationToken.ThrowIfCancellationRequested();
                Task? declareTask;
                lock (_scheduleGate)
                {
                    declareTask = _declareTask;
                }

                if (declareTask is null)
                {
                    throw new InvalidOperationException("OverviewDB topology declaration did not start.");
                }

                await declareTask.WaitAsync(cancellationToken).ConfigureAwait(false);

                if (!_rabbitMq.TryGetCurrent(out handle) || !handle.IsCurrent)
                {
                    OverviewDbTopologyLogMessages.ConnectionNotReady(_logger);
                    throw new InvalidOperationException("RabbitMQ connection is not ready for topology declaration.");
                }

                if (AppliedGeneration >= handle.Generation)
                {
                    return;
                }

                ScheduleDeclare(handle.Generation);
            }
        }

        /// <summary>
        /// Single-flight loop that declares the latest desired generation while the service remains live.
        /// </summary>
        private async Task DeclareLoopAsync()
        {
            try
            {
                await _declareGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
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
                        await DeclareGenerationAsync(desired, token).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (!IsLive() || token.IsCancellationRequested)
                    {
                        return;
                    }
                    catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                    {
                        if (!IsLive())
                        {
                            return;
                        }

                        if (!_rabbitMq.TryGetCurrent(out var current) || current.Generation != desired)
                        {
                            // The generation was replaced while declaring; the loop retries the latest.
                            if (_rabbitMq.TryGetCurrent(out current))
                            {
                                AdvanceDesiredGeneration(current.Generation);
                            }

                            continue;
                        }

                        if (Volatile.Read(ref _startupDeclaring) == 1)
                        {
                            throw;
                        }

                        OverviewDbTopologyLogMessages.RedeclareFailed(
                            _logger,
                            ex,
                            OverviewDbTopology.QueueName,
                            desired);
                        _executionFault?.TrySetException(ex);
                        return;
                    }
                }
            }
            finally
            {
                _declareGate.Release();
            }
        }

        private void AdvanceDesiredGeneration(long generation)
        {
            while (true)
            {
                var current = Volatile.Read(ref _desiredGeneration);
                if (generation <= current)
                {
                    return;
                }

                if (Interlocked.CompareExchange(ref _desiredGeneration, generation, current) == current)
                {
                    return;
                }
            }
        }

        /// <summary>
        /// Declares <c>overviewdb.queue</c> on <paramref name="generation"/> using a short-lived channel.
        /// </summary>
        private async Task DeclareGenerationAsync(long generation, CancellationToken cancellationToken)
        {
            if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent || handle.Generation != generation)
            {
                throw new InvalidOperationException(
                    $"RabbitMQ connection generation {generation} is not current for topology declaration.");
            }

            var concurrent = Interlocked.Increment(ref _declareInFlight);
            if (concurrent > MaxConcurrentDeclarations)
            {
                MaxConcurrentDeclarations = concurrent;
            }

            IRabbitMqTopologyChannel? channel = null;
            var stage = "create-channel";
            try
            {
                OverviewDbTopologyLogMessages.DeclarationStarting(
                    _logger,
                    OverviewDbTopology.QueueName,
                    handle.Generation);

                channel = await handle.Connection
                    .CreateTopologyChannelAsync(cancellationToken)
                    .ConfigureAwait(false);

                stage = "queue-declare";
                await channel.QueueDeclareAsync(
                        OverviewDbTopology.QueueName,
                        OverviewDbTopology.QueueDurable,
                        OverviewDbTopology.QueueExclusive,
                        OverviewDbTopology.QueueAutoDelete,
                        OverviewDbTopology.QueueArguments,
                        cancellationToken)
                    .ConfigureAwait(false);

                if (!handle.IsCurrent
                    || !_rabbitMq.TryGetCurrent(out var current)
                    || current.Generation != handle.Generation)
                {
                    throw new InvalidOperationException(
                        $"RabbitMQ connection generation {handle.Generation} was replaced during topology declaration.");
                }

                var previousApplied = Volatile.Read(ref _appliedGeneration);
                Interlocked.Exchange(ref _appliedGeneration, handle.Generation);
                NotifyApplied(handle.Generation);

                if (previousApplied == 0)
                {
                    OverviewDbTopologyLogMessages.QueueDeclared(
                        _logger,
                        OverviewDbTopology.QueueName,
                        handle.Generation);
                }
                else
                {
                    OverviewDbTopologyLogMessages.RedeclareSucceeded(
                        _logger,
                        OverviewDbTopology.QueueName,
                        handle.Generation);
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                OverviewDbTopologyLogMessages.DeclarationFailed(
                    _logger,
                    ex,
                    OverviewDbTopology.QueueName,
                    generation,
                    stage);
                throw;
            }
            finally
            {
                Interlocked.Decrement(ref _declareInFlight);
                if (channel is not null)
                {
                    await channel.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        private void NotifyApplied(long generation)
        {
            TaskCompletionSource<long>[] waiters;
            lock (_appliedWaitersGate)
            {
                waiters = [.. _appliedWaiters];
                _appliedWaiters.Clear();
            }

            foreach (var waiter in waiters)
            {
                waiter.TrySetResult(generation);
            }
        }

        private async Task ObserveUntilStoppedOrFaultedAsync(CancellationToken cancellationToken)
        {
            var fault = _executionFault
                ?? throw new InvalidOperationException("Topology execution fault source is missing.");
            using var delayCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            var delay = Task.Delay(Timeout.Infinite, delayCts.Token);
            var completed = await Task.WhenAny(fault.Task, delay).ConfigureAwait(false);
            if (completed == fault.Task)
            {
                await delayCts.CancelAsync().ConfigureAwait(false);
                await fault.Task.ConfigureAwait(false);
                return;
            }

            cancellationToken.ThrowIfCancellationRequested();
        }

        private async Task StopCoreAsync()
        {
            OverviewDbTopologyLogMessages.Stopping(_logger);
            Interlocked.Exchange(ref _stopping, 1);
            Unsubscribe();

            var cts = _shutdownCts;
            if (cts is not null)
            {
                try
                {
                    await cts.CancelAsync().ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    // Shutdown must continue even when cancel races with disposal.
                }
            }

            Task? declareTask;
            lock (_scheduleGate)
            {
                declareTask = _declareTask;
            }

            if (declareTask is not null)
            {
                try
                {
                    await declareTask.ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    // In-flight declaration is cancelled or already failed; shutdown continues.
                }
            }

            _executionFault?.TrySetResult();
            if (_execution is not null)
            {
                try
                {
                    await _execution.ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    // Execution observation may already be faulted during shutdown.
                }
            }

            _execution = null;
            cts?.Dispose();
            if (ReferenceEquals(_shutdownCts, cts))
            {
                _shutdownCts = null;
            }

            CancelAppliedWaiters();
            Interlocked.Exchange(ref _started, 0);
            OverviewDbTopologyLogMessages.Stopped(_logger);
        }

        private void CancelAppliedWaiters()
        {
            TaskCompletionSource<long>[] waiters;
            lock (_appliedWaitersGate)
            {
                waiters = [.. _appliedWaiters];
                _appliedWaiters.Clear();
            }

            foreach (var waiter in waiters)
            {
                waiter.TrySetCanceled();
            }
        }

        private bool IsLive() =>
            Volatile.Read(ref _started) == 1 && Volatile.Read(ref _stopping) == 0;
    }
}

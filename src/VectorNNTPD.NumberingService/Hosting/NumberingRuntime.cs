using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Callbacks;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Checkpoint;
using VectorNNTPD.NumberingService.Configuration;
using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Heartbeat;
using VectorNNTPD.NumberingService.Logging;
using VectorNNTPD.NumberingService.Publication;

namespace VectorNNTPD.NumberingService.Hosting
{
    /// <summary>
    /// NumberingService runtime: ownership, checkpoint recovery, topology, batched input, publication, and callbacks.
    /// </summary>
    /// <param name="options">Validated numbering options.</param>
    /// <param name="rabbitMq">Started RabbitMQ connection owner.</param>
    /// <param name="catalogue">Numbering catalogue used for ownership, reservation, and watermarks.</param>
    /// <param name="allocator">In-memory allocator.</param>
    /// <param name="checkpoints">Partitioned checkpoint store.</param>
    /// <param name="callbacks">Callback applier.</param>
    /// <param name="identities">Membership index.</param>
    /// <param name="metrics">Process-local counters.</param>
    /// <param name="logger">Structured logger.</param>
    /// <param name="timeProvider">Optional clock. Production uses <see cref="TimeProvider.System"/>.</param>
    /// <remarks>
    /// Startup takes a fenced owner lease, recovers allocator cursors from checkpoints and
    /// <c>reserved_high</c>, declares numbering topology, starts confirm publication, and consumes
    /// NMIB input and NMCB callbacks. Input ACK happens only after NMRB and NMOB publication settle
    /// and does not wait for OverviewDB. Lease renewal, checkpoint flush, identity expiry, catalogue
    /// refresh, and consumer recovery run as background loops. Graceful stop rejects new allocation,
    /// drains workers, writes a final checkpoint, and releases ownership for the matching instance
    /// and generation.
    /// Ownership, recovery, and consumers start later in <see cref="StartAsync"/>.
    /// </remarks>
    internal sealed class NumberingRuntime(
        IOptions<NumberingOptions> options,
        IRabbitMqService rabbitMq,
        INumberingCatalogue catalogue,
        NumberingAllocator allocator,
        NumberingCheckpointStore checkpoints,
        NumberingCallbackApplier callbacks,
        MembershipIndex identities,
        NumberingMetrics metrics,
        ILogger<NumberingRuntime> logger,
        TimeProvider? timeProvider = null) : IApplicationService, IAsyncDisposable
    {
        /// <summary>Validated numbering options snapshot.</summary>
        private readonly NumberingOptions _options = options.Value;

        /// <summary>Process-wide RabbitMQ connection owner.</summary>
        private readonly IRabbitMqService _rabbitMq = rabbitMq;

        /// <summary>Fenced catalogue used for ownership, reservation, and watermarks.</summary>
        private readonly INumberingCatalogue _catalogue = catalogue;

        /// <summary>In-memory partitioned allocator.</summary>
        private readonly NumberingAllocator _allocator = allocator;

        /// <summary>Partitioned checkpoint store.</summary>
        private readonly NumberingCheckpointStore _checkpoints = checkpoints;

        /// <summary>Applies OverviewDB callbacks to identity and availability state.</summary>
        private readonly NumberingCallbackApplier _callbacks = callbacks;

        /// <summary>Durable membership index used for duplicate replay. Production retention is permanent.</summary>
        private readonly MembershipIndex _identities = identities;

        /// <summary>Process-local counters used by tests and benchmarks.</summary>
        private readonly NumberingMetrics _metrics = metrics;


        /// <summary>Structured runtime logger. Message-IDs and payloads are never written.</summary>
        private readonly ILogger<NumberingRuntime> _logger = logger;

        /// <summary>Clock used for lease, checkpoint, identity, and catalogue loops.</summary>
        private readonly TimeProvider _timeProvider = timeProvider ?? TimeProvider.System;

        /// <summary>Process instance identity presented to owner fencing.</summary>
        private readonly Guid _instanceId = Guid.NewGuid();

        /// <summary>Serializes consumer recovery so only one recovery runs at a time.</summary>
        private readonly SemaphoreSlim _recoverGate = new(1, 1);

        /// <summary>Serializes input acknowledgements on the shared consumer channel.</summary>
        private readonly SemaphoreSlim _inputSettle = new(1, 1);

        /// <summary>Serializes callback acknowledgements on the shared consumer channel.</summary>
        private readonly SemaphoreSlim _callbackSettle = new(1, 1);

        /// <summary>Confirm-publish pool created after topology declaration.</summary>
        private ConfirmPublishPool? _publisher;

        /// <summary>Outbound NMRB/NMOB batch publisher.</summary>
        private OutboundBatchPublisher? _outbound;

        /// <summary>Manual-ack channel for numbering input.</summary>
        private IRabbitMqManualAckChannel? _inputChannel;

        /// <summary>Manual-ack channel for OverviewDB callbacks.</summary>
        private IRabbitMqManualAckChannel? _callbackChannel;

        /// <summary>Consumer tag for the input queue.</summary>
        private string? _inputConsumerTag;

        /// <summary>Consumer tag for the callback queue.</summary>
        private string? _callbackConsumerTag;

        /// <summary>Bounded input work channel.</summary>
        private Channel<InputWork>? _inputWork;

        /// <summary>Bounded callback work channel.</summary>
        private Channel<CallbackWork>? _callbackWork;

        /// <summary>Cancellation source for background loops and workers.</summary>
        private CancellationTokenSource? _runCts;

        /// <summary>Combined execution of background loops and workers.</summary>
        private Task? _execution;

        /// <summary>Owner-lease renewal loop.</summary>
        private Task? _leaseLoop;

        /// <summary>Checkpoint flush and compaction loop.</summary>
        private Task? _checkpointLoop;

        /// <summary>Consumer-recovery loop.</summary>
        private Task? _recoverLoop;

        /// <summary>Identity-map expiry loop.</summary>
        private Task? _identityLoop;

        /// <summary>Known-group catalogue refresh loop.</summary>
        private Task? _catalogueLoop;

        /// <summary>Input worker tasks.</summary>
        private Task[]? _inputWorkers;

        /// <summary>Callback worker tasks.</summary>
        private Task[]? _callbackWorkers;

        /// <summary>Current owner lease. Generation 0 means ownership has not been taken.</summary>
        private OwnerLease _lease;

        /// <summary>1 after <see cref="StartAsync"/> begins; start is not re-entered.</summary>
        private int _started;

        /// <summary>1 after <see cref="StopAsync"/> begins; stop is not re-entered.</summary>
        private int _stopped;

        /// <summary>Outstanding callback deliveries not yet settled.</summary>
        private int _callbackBacklog;

        /// <summary>Whether callback backlog currently exceeds <c>CallbackBacklogLimit</c>.</summary>
        private volatile bool _callbacksStalled;

        /// <summary>Whether this process currently holds the owner lease.</summary>
        private volatile bool _ownershipHeld;

        /// <summary>Whether recovery and consumer start completed successfully.</summary>
        private volatile bool _recoveryComplete;

        /// <summary>Whether checkpoint writes currently succeed.</summary>
        private volatile bool _checkpointWritable;

        /// <summary>RabbitMQ connection generation of the current consumers.</summary>
        private long _consumerGeneration;

        /// <summary>1 when consumer recovery has been requested.</summary>
        private int _recoverRequested;

        /// <summary>Last heartbeat readiness that was logged and raised.</summary>
        private NumberingHeartbeatReadiness _lastReadiness = NumberingHeartbeatReadiness.Starting;

        /// <summary>Gets the lifecycle name <c>NumberingRuntime</c>.</summary>
        public string Name => "NumberingRuntime";

        /// <summary>
        /// Gets the combined lease, checkpoint, recovery, identity, catalogue, input, and callback loops.
        /// A faulted lease-renewal loop is unexpected service termination.
        /// </summary>
        public Task? Execution => _execution;

        /// <summary>Raised when producer-visible readiness changes.</summary>
        internal event Action? ReadinessChanged;

        /// <summary>Gets the current owner generation, or 0 before ownership is taken.</summary>
        internal ulong OwnerGeneration => _lease.Generation;

        /// <summary>Gets outstanding publisher confirms across the current numbering publish pool.</summary>
        internal int OutstandingConfirms => _publisher?.OutstandingCount ?? 0;

        /// <summary>Gets NMIB deliveries currently queued for input workers.</summary>
        internal int InputQueueDepth => _inputWork?.Reader.Count ?? 0;

        /// <summary>Gets the started input worker count, or 0 before work queues start.</summary>
        internal int InputWorkerCount => _inputWorkers?.Length ?? 0;

        /// <summary>Gets the started callback worker count, or 0 before work queues start.</summary>
        internal int CallbackWorkerCount => _callbackWorkers?.Length ?? 0;

        /// <summary>Gets whether callback backlog currently pauses input admission.</summary>
        internal bool CallbacksStalled => _callbacksStalled;

        /// <summary>Snapshots remaining reserved capacity for background metrics.</summary>
        internal ReservationCapacity ReservationCapacity => _allocator.SnapshotCapacity();

        /// <summary>Gets whether allocation and publication are currently ready.</summary>
        internal bool IsReady => CurrentReadiness().Heartbeat == NumberingHeartbeatReadiness.Healthy;

        /// <summary>
        /// Computes producer-visible readiness from ownership, recovery, RabbitMQ channels,
        /// allocation capacity, callback backlog, identity memory, and checkpoint writability.
        /// </summary>
        /// <returns>Current readiness snapshot used by the heartbeat publisher.</returns>
        internal NumberingReadiness CurrentReadiness()
        {
            var rabbitReady = _rabbitMq.IsReady
                && _inputChannel is { IsOpen: true }
                && _callbackChannel is { IsOpen: true };
            var membershipStoreHealthy = _identities.IsHealthy;
            var allocationReady = _ownershipHeld
                && _recoveryComplete
                && _checkpointWritable
                && !_callbacksStalled
                && membershipStoreHealthy
                && !_identities.IsExhausted
                && _allocator.ReservationBlockedGroups == 0
                && !_allocator.HasExhaustedActiveGroup;
            var healthy = allocationReady && rabbitReady;
            var heartbeat = !_ownershipHeld && _started == 1
                ? NumberingHeartbeatReadiness.Unavailable
                : healthy
                    ? NumberingHeartbeatReadiness.Healthy
                    : _recoveryComplete
                        ? NumberingHeartbeatReadiness.Degraded
                        : NumberingHeartbeatReadiness.Starting;
            return new NumberingReadiness(
                heartbeat,
                healthy,
                _ownershipHeld,
                _recoveryComplete,
                rabbitReady,
                allocationReady,
                _checkpointWritable,
                membershipStoreHealthy,
                _identities.BloomComplete);
        }

        /// <summary>
        /// Takes ownership, recovers checkpoints, declares topology, and starts consumers and background loops.
        /// A start failure stops the runtime so an acquired lease is released.
        /// </summary>
        /// <param name="cancellationToken">Startup cancellation.</param>
        /// <returns>A task that completes when ownership, recovery, topology, consumers, and background loops have started.</returns>
        /// <exception cref="InvalidOperationException">The checkpoint directory is unwritable, RabbitMQ is not ready, or ownership cannot be taken.</exception>
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            _checkpointWritable = _checkpoints.DirectoryWritable();
            if (!_checkpointWritable)
            {
                throw new InvalidOperationException("Checkpoint directory is unwritable.");
            }

            try
            {
                await _catalogue.EnsureSchemaAsync(cancellationToken).ConfigureAwait(false);
                NumberingLogMessages.SchemaVerified(_logger);
                try
                {
                    _lease = await _catalogue.TakeOwnershipAsync(_instanceId, TimeSpan.FromSeconds(_options.LeaseSeconds), cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    NumberingLogMessages.OwnershipAcquisitionFailed(_logger, ex);
                    throw;
                }

                _allocator.SetLease(_lease);
                _ownershipHeld = true;
                NumberingLogMessages.OwnershipAcquired(_logger, _lease.Generation, _options.LeaseSeconds);
                await RecoverAsync(cancellationToken).ConfigureAwait(false);
                await DeclareTopologyAsync(cancellationToken).ConfigureAwait(false);
                _publisher = new ConfirmPublishPool(
                    _rabbitMq,
                    _options.PublishConfirmTimeout!.Value,
                    _options.PublicationTombstoneLimit!.Value,
                    _options.PublishConfirmWindow,
                    sessionCount: 4,
                    _timeProvider,
                    _logger);
                _publisher.Start();
                _outbound = new OutboundBatchPublisher(
                    _publisher,
                    NumberingTopology.Exchange,
                    _options.MaxNmobBodyBytes!.Value,
                    _options.MaxBatchRecords,
                    _options.BatchLingerMs,
                    _timeProvider,
                    _metrics);
                _runCts = new CancellationTokenSource();
                StartWorkQueues();
                await StartConsumersAsync(cancellationToken).ConfigureAwait(false);
                await RequestGroupSnapshotsAsync(cancellationToken).ConfigureAwait(false);
                _rabbitMq.ConnectionReplaced += OnConnectionReplaced;
                _leaseLoop = RunLeaseAsync(_runCts.Token);
                _checkpointLoop = RunCheckpointAsync(_runCts.Token);
                _recoverLoop = RunRecoverAsync(_runCts.Token);
                _identityLoop = RunIdentityAsync(_runCts.Token);
                _catalogueLoop = RunCatalogueAsync(_runCts.Token);
                _execution = Task.WhenAll(
                    [_leaseLoop, _checkpointLoop, _recoverLoop, _identityLoop, _catalogueLoop, .. _inputWorkers!, .. _callbackWorkers!]);
                _recoveryComplete = true;
                NotifyReadiness();
                NumberingLogMessages.RuntimeStarted(_logger, _lease.Generation);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                try
                {
                    await StopAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception stopEx) when (!ExceptionHelpers.IsFatal(stopEx))
                {
                    NumberingLogMessages.RuntimeFailed(_logger, stopEx);
                }

                throw;
            }
        }

        /// <summary>
        /// Stops allocation, drains work, writes a final checkpoint, disposes publishers and consumers,
        /// and releases ownership for the matching instance and generation.
        /// Repeated stop is ignored.
        /// </summary>
        /// <param name="cancellationToken">Shutdown cancellation for consumer cancel and worker wait.</param>
        /// <returns>A task that completes when shutdown, checkpoint write, and ownership release have been attempted.</returns>
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _stopped, 1) == 1)
            {
                return;
            }

            NumberingLogMessages.RuntimeStopping(_logger, _lease.Generation);
            _allocator.SetAccepting(false);
            _recoveryComplete = false;
            _ownershipHeld = false;
            NotifyReadiness();
            _rabbitMq.ConnectionReplaced -= OnConnectionReplaced;
            if (_runCts is not null)
            {
                await _runCts.CancelAsync().ConfigureAwait(false);
            }

            if (_inputChannel is not null && _inputConsumerTag is not null)
            {
                try
                {
                    await _inputChannel.BasicCancelAsync(_inputConsumerTag, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    NumberingLogMessages.RuntimeFailed(_logger, ex);
                }
            }

            if (_callbackChannel is not null && _callbackConsumerTag is not null)
            {
                try
                {
                    await _callbackChannel.BasicCancelAsync(_callbackConsumerTag, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    NumberingLogMessages.RuntimeFailed(_logger, ex);
                }
            }

            _inputWork?.Writer.TryComplete();
            _callbackWork?.Writer.TryComplete();
            if (_execution is not null)
            {
                try
                {
                    await _execution.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    NumberingLogMessages.RuntimeFailed(_logger, ex);
                }
            }

            if (_outbound is not null)
            {
                try
                {
                    await _outbound.FlushAsync(CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    NumberingLogMessages.RuntimeFailed(_logger, ex);
                }

                await _outbound.DisposeAsync().ConfigureAwait(false);
            }

            try
            {
                await WriteCheckpointsAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                NumberingLogMessages.RuntimeFailed(_logger, ex);
            }

            if (_publisher is not null)
            {
                await _publisher.DisposeAsync().ConfigureAwait(false);
            }

            await DisposeConsumersAsync().ConfigureAwait(false);

            if (_lease.Generation != 0)
            {
                try
                {
                    var released = await _catalogue.ReleaseOwnershipAsync(_lease, CancellationToken.None).ConfigureAwait(false);
                    NumberingLogMessages.OwnershipReleased(_logger, _lease.Generation, released);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    NumberingLogMessages.RuntimeFailed(_logger, ex);
                }
            }
        }

        /// <summary>Stops the runtime if it is still running, then disposes cancellation and settlement gates.</summary>
        /// <returns>A value task that completes when stop and disposal have finished.</returns>
        public async ValueTask DisposeAsync()
        {
            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            _runCts?.Dispose();
            _recoverGate.Dispose();
            _inputSettle.Dispose();
            _callbackSettle.Dispose();
            _identities.Dispose();
        }

        /// <summary>Creates bounded input and callback work channels and starts the worker pools.</summary>
        private void StartWorkQueues()
        {
            var inputBound = Math.Max(1, Math.Max(_options.MaxInFlight, (int)_options.Prefetch));
            var callbackBound = Math.Max(1, (int)_options.Prefetch);
            _inputWork = Channel.CreateBounded<InputWork>(new BoundedChannelOptions(inputBound)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleReader = false,
                SingleWriter = true,
            });
            _callbackWork = Channel.CreateBounded<CallbackWork>(new BoundedChannelOptions(callbackBound)
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleReader = false,
                SingleWriter = true,
            });
            var inputWorkers = Math.Clamp(Math.Max(_options.PublishConfirmWindow * 4, 64), 1, 512);
            var callbackWorkers = Math.Clamp(callbackBound, 1, 512);
            _inputWorkers = new Task[inputWorkers];
            for (var i = 0; i < inputWorkers; i++)
            {
                _inputWorkers[i] = RunInputWorkerAsync(_runCts!.Token);
            }

            _callbackWorkers = new Task[callbackWorkers];
            for (var i = 0; i < callbackWorkers; i++)
            {
                _callbackWorkers[i] = RunCallbackWorkerAsync(_runCts!.Token);
            }
        }

        /// <summary>
        /// Restores allocator state from durable reservation watermarks, checkpoint files, and membership article numbers.
        /// Unprovable ranges are abandoned; possibly exposed numbers are never reused.
        /// A trustworthy checkpoint that lags membership is raised to the membership high-water.
        /// </summary>
        /// <param name="cancellationToken">Startup or recovery cancellation.</param>
        private async Task RecoverAsync(CancellationToken cancellationToken)
        {
            var recoveryStart = System.Diagnostics.Stopwatch.GetTimestamp();
            try
            {
                var durable = await _catalogue.LoadAllCheckpointsAsync(cancellationToken).ConfigureAwait(false);
                var loaded = _checkpoints.LoadLatest(out var corruptPartitions);
                var recovered = NumberingRecovery.Recover(
                    durable,
                    loaded,
                    _lease.Generation,
                    _timeProvider.GetUtcNow().ToUnixTimeMilliseconds());
                NumberingRecovery.RaiseCursorsFromMembership(recovered, _identities.LoadAllocatedHighByGroup());
                foreach (var group in recovered)
                {
                    _allocator.RestoreGroup(group);
                }

                await _allocator.ReserveExhaustedGroupsAsync(cancellationToken).ConfigureAwait(false);
                await _catalogue.RewriteAvailabilityWatermarksAsync(cancellationToken).ConfigureAwait(false);
                _identities.RebuildBloom();
                _metrics.SetOperationsUnsettled(_identities.CountIncompleteArticles());

                NumberingLogMessages.JournalLossRecovered(_logger, recovered.Count, loaded.Count, corruptPartitions);
                _metrics.RecordRecovery(System.Diagnostics.Stopwatch.GetTimestamp() - recoveryStart, success: true);
            }
            catch
            {
                _metrics.RecordRecovery(System.Diagnostics.Stopwatch.GetTimestamp() - recoveryStart, success: false);
                throw;
            }
        }

        /// <summary>Publishes an NMSR group-snapshot request for every recovered group and waits for confirm settlement.</summary>
        /// <param name="cancellationToken">Startup or consumer-recovery cancellation.</param>
        private async Task RequestGroupSnapshotsAsync(CancellationToken cancellationToken)
        {
            foreach (var group in _allocator.SnapshotGroups())
            {
                var request = NmsrCodec.Encode(NmsrRequestKind.GroupSnapshot, 0, group.GroupHash, group.GroupOctets);
                var handle = await _publisher!.PublishAsync(
                        NumberingTopology.Exchange,
                        NumberingTopology.SnapshotQueue,
                        Convert.ToHexString(group.GroupHash).ToLowerInvariant(),
                        _options.ApplicationName,
                        request,
                        group.GroupHash,
                        cancellationToken)
                    .ConfigureAwait(false);
                _ = await handle.Completion.ConfigureAwait(false);
            }
        }

        /// <summary>Declares numbering exchanges, quorum queues, bindings, and the input dead-letter path.</summary>
        /// <param name="cancellationToken">Startup or consumer-recovery cancellation.</param>
        /// <exception cref="InvalidOperationException">Thrown when RabbitMQ is not ready for topology declaration.</exception>
        private async Task DeclareTopologyAsync(CancellationToken cancellationToken)
        {
            if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent)
            {
                throw new InvalidOperationException("RabbitMQ is not ready for numbering topology declaration.");
            }

            await using var topology = await handle.Connection.CreateTopologyChannelAsync(cancellationToken).ConfigureAwait(false);
            await topology.ExchangeDeclareAsync(NumberingTopology.Exchange, "direct", true, false, null, cancellationToken).ConfigureAwait(false);
            await topology.ExchangeDeclareAsync(NumberingTopology.DeadLetterExchange, "direct", true, false, null, cancellationToken).ConfigureAwait(false);
            await topology.QueueDeclareAsync(NumberingTopology.DeadLetterQueue, true, false, false, NumberingTopology.QuorumArguments, cancellationToken).ConfigureAwait(false);
            await topology.QueueBindAsync(NumberingTopology.DeadLetterQueue, NumberingTopology.DeadLetterExchange, NumberingTopology.DeadLetterQueue, null, cancellationToken).ConfigureAwait(false);
            await topology.QueueDeclareAsync(NumberingTopology.InputQueue, true, false, false, NumberingTopology.InputQueueArguments, cancellationToken).ConfigureAwait(false);
            await topology.QueueBindAsync(NumberingTopology.InputQueue, NumberingTopology.Exchange, NumberingTopology.InputQueue, null, cancellationToken).ConfigureAwait(false);
            await topology.QueueDeclareAsync(NumberingTopology.OverviewDbInputQueue, true, false, false, NumberingTopology.QuorumArguments, cancellationToken).ConfigureAwait(false);
            await topology.QueueBindAsync(NumberingTopology.OverviewDbInputQueue, NumberingTopology.Exchange, NumberingTopology.OverviewDbInputQueue, null, cancellationToken).ConfigureAwait(false);
            await topology.QueueDeclareAsync(NumberingTopology.CallbackQueue, true, false, false, NumberingTopology.QuorumArguments, cancellationToken).ConfigureAwait(false);
            await topology.QueueBindAsync(NumberingTopology.CallbackQueue, NumberingTopology.Exchange, NumberingTopology.CallbackQueue, null, cancellationToken).ConfigureAwait(false);
            await topology.QueueDeclareAsync(NumberingTopology.SnapshotQueue, true, false, false, NumberingTopology.QuorumArguments, cancellationToken).ConfigureAwait(false);
            await topology.QueueBindAsync(NumberingTopology.SnapshotQueue, NumberingTopology.Exchange, NumberingTopology.SnapshotQueue, null, cancellationToken).ConfigureAwait(false);
            NumberingLogMessages.TopologyDeclared(_logger);
        }

        /// <summary>Opens manual-ack input and callback channels on the current RabbitMQ connection generation.</summary>
        /// <param name="cancellationToken">Startup or consumer-recovery cancellation.</param>
        /// <exception cref="InvalidOperationException">Thrown when RabbitMQ is not ready for numbering consumers.</exception>
        private async Task StartConsumersAsync(CancellationToken cancellationToken)
        {
            if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent)
            {
                throw new InvalidOperationException("RabbitMQ is not ready for numbering consumers.");
            }

            _inputChannel = await handle.Connection.CreateManualAckChannelAsync(handle.Generation, cancellationToken).ConfigureAwait(false);
            _callbackChannel = await handle.Connection.CreateManualAckChannelAsync(handle.Generation, cancellationToken).ConfigureAwait(false);
            _inputChannel.ChannelFaulted += OnChannelFaulted;
            _callbackChannel.ChannelFaulted += OnChannelFaulted;
            _inputConsumerTag = await _inputChannel.BasicConsumeAsync(NumberingTopology.InputQueue, _options.Prefetch, OnInputAsync, cancellationToken).ConfigureAwait(false);
            _callbackConsumerTag = await _callbackChannel.BasicConsumeAsync(NumberingTopology.CallbackQueue, _options.Prefetch, OnCallbackAsync, cancellationToken).ConfigureAwait(false);
            _consumerGeneration = handle.Generation;
            NumberingLogMessages.ConsumersStarted(_logger, handle.Generation);
        }

        /// <summary>Requests consumer recovery when RabbitMQ reports a replacement connection.</summary>
        /// <param name="sender">Event source. Unused.</param>
        /// <param name="args">Replacement notification. Recovery is requested only when <see cref="RabbitMqConnectionReplacedEventArgs.IsReplacement"/> is true.</param>
        private void OnConnectionReplaced(object? sender, RabbitMqConnectionReplacedEventArgs args)
        {
            if (args.IsReplacement)
            {
                Interlocked.Exchange(ref _recoverRequested, 1);
                NotifyReadiness();
            }
        }

        /// <summary>Requests consumer recovery after a numbering consume channel faults.</summary>
        /// <param name="sender">Event source. Unused.</param>
        /// <param name="args">Fault details. The current implementation logs and requests recovery without inspecting them.</param>
        private void OnChannelFaulted(object? sender, RabbitMqChannelFaultedEventArgs args)
        {
            _ = args;
            NumberingLogMessages.ChannelFaulted(_logger);
            Interlocked.Exchange(ref _recoverRequested, 1);
            NotifyReadiness();
        }

        /// <summary>
        /// Copies one NMIB delivery onto the bounded input work channel.
        /// The delivery is not acknowledged here; workers settle it after allocation and publication.
        /// </summary>
        /// <param name="delivery">Manual-ack NMIB delivery. The body is copied so the AMQP buffer can be released.</param>
        private async Task OnInputAsync(RabbitMqManualAckDelivery delivery)
        {
            var channel = _inputChannel;
            if (channel is null || _inputWork is null)
            {
                return;
            }

            await _inputWork.Writer.WriteAsync(new InputWork(channel, delivery.DeliveryTag, delivery.Body.ToArray(), System.Diagnostics.Stopwatch.GetTimestamp())).ConfigureAwait(false);
            _metrics.RecordInputBatchReceived();
        }

        /// <summary>
        /// Copies one NMCB delivery onto the bounded callback work channel and increments the callback backlog.
        /// The delivery is not acknowledged here; workers settle it after callback apply.
        /// </summary>
        /// <param name="delivery">Manual-ack NMCB delivery. The body is copied so the AMQP buffer can be released.</param>
        private async Task OnCallbackAsync(RabbitMqManualAckDelivery delivery)
        {
            var channel = _callbackChannel;
            if (channel is null || _callbackWork is null)
            {
                return;
            }

            Interlocked.Increment(ref _callbackBacklog);
            _metrics.SetCallbackBacklog(_callbackBacklog);
            await _callbackWork.Writer.WriteAsync(new CallbackWork(channel, delivery.DeliveryTag, delivery.Body.ToArray(), System.Diagnostics.Stopwatch.GetTimestamp())).ConfigureAwait(false);
        }

        /// <summary>Drains the input work channel until cancellation or writer completion.</summary>
        /// <param name="cancellationToken">Runtime cancellation. Cancellation of this token ends the worker without treating it as a fault.</param>
        private async Task RunInputWorkerAsync(CancellationToken cancellationToken)
        {
            try
            {
                await foreach (var work in _inputWork!.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
                {
                    await ProcessInputAsync(work).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        /// <summary>Drains the callback work channel until cancellation or writer completion.</summary>
        /// <param name="cancellationToken">Runtime cancellation. Cancellation of this token ends the worker without treating it as a fault.</param>
        private async Task RunCallbackWorkerAsync(CancellationToken cancellationToken)
        {
            try
            {
                await foreach (var work in _callbackWork!.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
                {
                    await ProcessCallbackAsync(work).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        /// <summary>
        /// Decodes one NMIB batch, allocates or rejects each record, persists the assigned memberships,
        /// publishes NMRB/NMOB results, and acknowledges the input delivery only after publication settlement.
        /// Allocation, membership persist, or publication failure requeues the delivery.
        /// </summary>
        /// <param name="work">Copied input delivery, including the channel that must settle it.</param>
        private async Task ProcessInputAsync(InputWork work)
        {
            _metrics.RecordInputQueueWait(System.Diagnostics.Stopwatch.GetTimestamp() - work.EnqueuedTimestamp);
            try
            {
                if (_callbacksStalled || !_ownershipHeld)
                {
                    await SettleInputAsync(work, ack: false, requeue: true, reject: false).ConfigureAwait(false);
                    _metrics.RecordInputNack();
                    return;
                }

                if (!NmibCodec.TryDecode(work.Body, _options.MaxNmibBodyBytes!.Value, out var batch, out var error) || batch is null)
                {
                    NumberingLogMessages.InputRejected(_logger, error);
                    _metrics.RecordDeadLetter();
                    await SettleInputAsync(work, ack: false, requeue: false, reject: true).ConfigureAwait(false);
                    return;
                }

                NumberingLogMessages.InputBatchAccepted(_logger, batch.Records.Count);
                _metrics.RecordInputRecords(batch.Records.Count);
                _metrics.RecordOperationsReceived(batch.Records.Count);
                _metrics.AddOperationsInflight(batch.Records.Count);
                try
                {
                    var publications = new List<Task>();
                    var assigned = new List<(NmibRecord Record, AllocationBatch Allocated)>();
                    var pendingMemberships = new List<AllocationRecord>();
                    try
                    {
                        foreach (var record in batch.Records)
                        {
                            if (!record.IsValid)
                            {
                                NumberingLogMessages.InputRejected(_logger, record.Error ?? "rejected");
                                _metrics.RecordAllocationRejected();
                                _metrics.RecordOperationRejected();
                                publications.Add(PublishRejectionAsync(record, record.Error ?? "rejected"));
                                continue;
                            }

                            var allocateStart = System.Diagnostics.Stopwatch.GetTimestamp();
                            AllocationBatch allocated;
                            _metrics.RecordAllocationRequested();
                            try
                            {
                                allocated = await _allocator.AllocateAsync(
                                        record.ProducerId,
                                        record.ProducerSeq,
                                        record.OverviewPayload,
                                        record.Overview!.Newsgroups,
                                        record.Overview.MessageId,
                                        CancellationToken.None,
                                        persistMembership: false)
                                    .ConfigureAwait(false);
                            }
                            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                            {
                                NumberingLogMessages.AllocationFailed(_logger, ex, "Allocate");
                                _metrics.RecordAllocationFailure();
                                _metrics.RecordOperationsFailed(batch.Records.Count);
                                AbandonPending(pendingMemberships, ex);
                                await SettleInputAsync(work, ack: false, requeue: true, reject: false).ConfigureAwait(false);
                                _metrics.RecordInputNack();
                                NotifyReadiness();
                                return;
                            }

                            _metrics.RecordAllocate(System.Diagnostics.Stopwatch.GetTimestamp() - allocateStart);
                            if (allocated.Unsettled)
                            {
                                _metrics.RecordAllocationUnsettled();
                                _metrics.RecordOperationsFailed(batch.Records.Count);
                                AbandonPending(pendingMemberships, new InvalidOperationException(allocated.RejectReason ?? "unsettled"));
                                await SettleInputAsync(work, ack: false, requeue: true, reject: false).ConfigureAwait(false);
                                _metrics.RecordInputNack();
                                NotifyReadiness();
                                return;
                            }

                            if (allocated.Rejected)
                            {
                                NumberingLogMessages.InputRejected(_logger, allocated.RejectReason ?? "rejected");
                                _metrics.RecordAllocationRejected();
                                _metrics.RecordOperationRejected();
                                publications.Add(PublishRejectionAsync(record, allocated.RejectReason ?? "rejected"));
                                continue;
                            }

                            if (!allocated.Duplicate)
                            {
                                pendingMemberships.AddRange(allocated.Allocations);
                                _metrics.AddOperationsUnsettled(1);
                            }

                            assigned.Add((record, allocated));
                        }

                        try
                        {
                            _allocator.PersistAssigned(pendingMemberships);
                            pendingMemberships.Clear();
                        }
                        catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                        {
                            NumberingLogMessages.AllocationFailed(_logger, ex, "Persist");
                            _metrics.RecordAllocationFailure();
                            _metrics.RecordOperationsFailed(batch.Records.Count);
                            await SettleInputAsync(work, ack: false, requeue: true, reject: false).ConfigureAwait(false);
                            _metrics.RecordInputNack();
                            NotifyReadiness();
                            return;
                        }

                        foreach (var item in assigned)
                        {
                            publications.Add(PublishArticleAsync(item.Record, item.Allocated));
                        }
                    }
                    catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                    {
                        AbandonPending(pendingMemberships, ex);
                        throw;
                    }

                    try
                    {
                        var publishStart = System.Diagnostics.Stopwatch.GetTimestamp();
                        await Task.WhenAll(publications).ConfigureAwait(false);
                        _metrics.RecordPublishWait(System.Diagnostics.Stopwatch.GetTimestamp() - publishStart);
                    }
                    catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                    {
                        NumberingLogMessages.PublicationUnsuccessful(_logger, ex.Message);
                        _metrics.RecordPublicationFailure();
                        _metrics.RecordOperationsFailed(batch.Records.Count);
                        await SettleInputAsync(work, ack: false, requeue: true, reject: false).ConfigureAwait(false);
                        _metrics.RecordInputNack();
                        return;
                    }

                    await SettleInputAsync(work, ack: true, requeue: false, reject: false).ConfigureAwait(false);
                    _metrics.RecordInputAck();
                }
                finally
                {
                    _metrics.AddOperationsInflight(-batch.Records.Count);
                }
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                NumberingLogMessages.RuntimeFailed(_logger, ex);
                try
                {
                    await SettleInputAsync(work, ack: false, requeue: true, reject: false).ConfigureAwait(false);
                    _metrics.RecordInputNack();
                }
                catch (Exception nackEx) when (!ExceptionHelpers.IsFatal(nackEx))
                {
                    NumberingLogMessages.RuntimeFailed(_logger, nackEx);
                }
            }
        }

        /// <summary>Completes in-flight membership waits when a deferred input-batch insert will not run.</summary>
        /// <param name="records">Fresh memberships assigned with <c>persistMembership: false</c>.</param>
        /// <param name="error">Failure that prevented the covering insert.</param>
        private void AbandonPending(List<AllocationRecord> records, Exception error)
        {
            if (records.Count == 0)
            {
                return;
            }

            _allocator.AbandonAssigned(records, error);
            records.Clear();
        }

        /// <summary>
        /// Publishes an NMRB rejection to the producer reply key.
        /// An empty reply key skips publication; the input batch can still ACK after other records settle.
        /// </summary>
        /// <param name="record">Input record being rejected. Producer identity and sequence are copied into the result.</param>
        /// <param name="reason">UTF-8 rejection reason encoded into the NMRB record.</param>
        private async Task PublishRejectionAsync(NmibRecord record, string reason)
        {
            if (record.ReplyKey.Length == 0)
            {
                return;
            }

            var result = new NmrbRecord
            {
                ProducerId = record.ProducerId,
                ProducerSeq = record.ProducerSeq,
                Status = NmrbStatus.Rejected,
                RejectReason = Encoding.UTF8.GetBytes(reason),
                Memberships = [],
            };
            await _outbound!.EnqueueResultAsync(Encoding.ASCII.GetString(record.ReplyKey), result, CancellationToken.None).ConfigureAwait(false);
        }

        /// <summary>
        /// Publishes the complete NMRB membership result and one NMOB record per membership,
        /// then marks those allocations as membership-published.
        /// </summary>
        /// <param name="record">Originating NMIB record, including the producer reply key.</param>
        /// <param name="allocated">Fresh allocation or live duplicate replay. Duplicate replay uses NMRB status 2.</param>
        private async Task PublishArticleAsync(NmibRecord record, AllocationBatch allocated)
        {
            var memberships = new List<NmrbMembership>(allocated.Allocations.Count);
            var nmob = new List<Task>(allocated.Allocations.Count);
            foreach (var allocation in allocated.Allocations)
            {
                memberships.Add(new NmrbMembership
                {
                    GroupOctets = allocation.GroupOctets,
                    ArticleNumber = allocation.ArticleNumber,
                    AllocationGeneration = allocation.AllocationGeneration,
                    OwnerGeneration = allocation.OwnerGeneration,
                });
                nmob.Add(_outbound!.EnqueueMembershipAsync(
                    new NmobRecord
                    {
                        OwnerGeneration = allocation.OwnerGeneration,
                        AllocationGeneration = allocation.AllocationGeneration,
                        ArticleNumber = allocation.ArticleNumber,
                        GroupHash = allocation.GroupHash,
                        MessageIdHash = allocation.MessageIdHash,
                        GroupOctets = allocation.GroupOctets,
                        OverviewPayload = allocation.OverviewPayload,
                    },
                    CancellationToken.None));
            }

            var result = new NmrbRecord
            {
                ProducerId = record.ProducerId,
                ProducerSeq = record.ProducerSeq,
                Status = allocated.Duplicate ? NmrbStatus.DuplicateReplay : NmrbStatus.Allocated,
                RejectReason = [],
                Memberships = memberships,
            };
            var nmrb = _outbound!.EnqueueResultAsync(Encoding.ASCII.GetString(record.ReplyKey), result, CancellationToken.None);
            await Task.WhenAll([nmrb, .. nmob]).ConfigureAwait(false);
            foreach (var allocation in allocated.Allocations)
            {
                allocation.State = AllocationState.MembershipPublished;
            }

            _metrics.RecordPublicationSuccess();
        }

        /// <summary>
        /// Applies every NMCB record in one callback batch and ACKs after durable confirmation.
        /// Invalid batches are NACKed without requeue. Apply or settlement failure NACKs with requeue.
        /// Callback ACK follows the membership confirmation commit. It does not wait for a WAL checkpoint.
        /// </summary>
        /// <param name="work">Copied callback delivery, including the channel that must settle it.</param>
        private async Task ProcessCallbackAsync(CallbackWork work)
        {
            _metrics.RecordCallbackQueueWait(System.Diagnostics.Stopwatch.GetTimestamp() - work.EnqueuedTimestamp);
            try
            {
                if (!NmcbCodec.TryDecode(work.Body, _options.MaxNmcbBodyBytes!.Value, out var batch, out _) || batch is null)
                {
                    _metrics.RecordCallbackNackNoRequeue();
                    await SettleCallbackAsync(work, ack: false, requeue: false).ConfigureAwait(false);
                    return;
                }

                _metrics.RecordCallbackBatch();
                var callbackStart = System.Diagnostics.Stopwatch.GetTimestamp();
                var applied = _callbacks.ApplyBatch(batch.Records);
                var applyTicks = System.Diagnostics.Stopwatch.GetTimestamp() - callbackStart;
                var nowUnixMs = _timeProvider.GetUtcNow().ToUnixTimeMilliseconds();
                foreach (var result in applied)
                {
                    _metrics.RecordCallbackApply(applyTicks / Math.Max(1, applied.Length));
                    _metrics.RecordCallbackApplied();
                    if (!result.LookedUpIdentity)
                    {
                        continue;
                    }

                    if (result.Confirmed)
                    {
                        _metrics.RecordCallbackConfirmed();
                    }
                    else
                    {
                        _metrics.RecordCallbackUnmatched();
                    }

                    if (!result.ArticleCompleted)
                    {
                        continue;
                    }

                    _metrics.RecordOperationCompleted();
                    _metrics.AddOperationsUnsettled(-1);
                    if (result.AllocatedUnixMs > 0)
                    {
                        _metrics.RecordOperationDuration(Math.Max(0, (nowUnixMs - result.AllocatedUnixMs) / 1000.0));
                    }
                }

                await SettleCallbackAsync(work, ack: true, requeue: false).ConfigureAwait(false);
                _metrics.RecordCallbackAck();
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                NumberingLogMessages.RuntimeFailed(_logger, ex);
                _metrics.RecordCallbackNackRequeue();
                await SettleCallbackAsync(work, ack: false, requeue: true).ConfigureAwait(false);
            }
            finally
            {
                var remaining = Interlocked.Decrement(ref _callbackBacklog);
                _metrics.SetCallbackBacklog(remaining);
                var stalled = remaining > _options.CallbackBacklogLimit;
                if (stalled != _callbacksStalled)
                {
                    _callbacksStalled = stalled;
                    if (stalled)
                    {
                        NumberingLogMessages.CallbackBacklogPaused(_logger, remaining, _options.CallbackBacklogLimit);
                    }

                    NotifyReadiness();
                }
            }
        }

        /// <summary>
        /// Settles one input delivery under <see cref="_inputSettle"/>.
        /// ACK follows successful allocation and NMRB/NMOB publication. Reject without requeue dead-letters an invalid envelope.
        /// NACK with requeue is used when allocation or publication cannot settle.
        /// </summary>
        /// <param name="work">Delivery to settle on its originating channel.</param>
        /// <param name="ack">When true, acknowledges the delivery.</param>
        /// <param name="requeue">Requeue flag used by reject or NACK.</param>
        /// <param name="reject">When true and <paramref name="ack"/> is false, rejects instead of NACKing.</param>
        private async Task SettleInputAsync(InputWork work, bool ack, bool requeue, bool reject)
        {
            await _inputSettle.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            try
            {
                if (ack)
                {
                    await work.Channel.BasicAckAsync(work.DeliveryTag, CancellationToken.None).ConfigureAwait(false);
                }
                else if (reject)
                {
                    await work.Channel.BasicRejectAsync(work.DeliveryTag, requeue, CancellationToken.None).ConfigureAwait(false);
                }
                else
                {
                    await work.Channel.BasicNackAsync(work.DeliveryTag, requeue, CancellationToken.None).ConfigureAwait(false);
                }
            }
            finally
            {
                _inputSettle.Release();
            }
        }

        /// <summary>
        /// Settles one callback delivery under <see cref="_callbackSettle"/>.
        /// ACK follows successful decode and durable confirmation apply. Invalid batches NACK without requeue.
        /// </summary>
        /// <param name="work">Delivery to settle on its originating channel.</param>
        /// <param name="ack">When true, acknowledges the delivery.</param>
        /// <param name="requeue">Requeue flag used when <paramref name="ack"/> is false.</param>
        private async Task SettleCallbackAsync(CallbackWork work, bool ack, bool requeue)
        {
            await _callbackSettle.WaitAsync(CancellationToken.None).ConfigureAwait(false);
            try
            {
                if (ack)
                {
                    await work.Channel.BasicAckAsync(work.DeliveryTag, CancellationToken.None).ConfigureAwait(false);
                }
                else
                {
                    await work.Channel.BasicNackAsync(work.DeliveryTag, requeue, CancellationToken.None).ConfigureAwait(false);
                }
            }
            finally
            {
                _callbackSettle.Release();
            }
        }

        /// <summary>
        /// Renews the owner lease every <c>LeaseSeconds / 3</c>.
        /// A failed renewal stops allocation and fails the loop so ownership is treated as lost.
        /// </summary>
        /// <param name="cancellationToken">Runtime cancellation.</param>
        /// <exception cref="InvalidOperationException">Thrown when the owner lease cannot be renewed.</exception>
        private async Task RunLeaseAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(TimeSpan.FromSeconds(Math.Max(1, _options.LeaseSeconds / 3)), _timeProvider, cancellationToken).ConfigureAwait(false);
                    if (!await _catalogue.TryRenewLeaseAsync(_lease, TimeSpan.FromSeconds(_options.LeaseSeconds), cancellationToken).ConfigureAwait(false))
                    {
                        _ownershipHeld = false;
                        _allocator.SetAccepting(false);
                        NotifyReadiness();
                        NumberingLogMessages.LeaseRenewalFailed(_logger, _lease.Generation);
                        throw new InvalidOperationException("NumberingService owner lease renewal failed.");
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        /// <summary>
        /// Flushes durable checkpoint records on <c>CheckpointIntervalMs</c> and compact partitions
        /// on <c>CheckpointCompactionIntervalMs</c>. Write failure marks the checkpoint directory unwritable.
        /// </summary>
        /// <param name="cancellationToken">Runtime cancellation.</param>
        private async Task RunCheckpointAsync(CancellationToken cancellationToken)
        {
            var lastCompact = _timeProvider.GetUtcNow();
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(Math.Max(1, _options.CheckpointIntervalMs)), _timeProvider, cancellationToken).ConfigureAwait(false);
                    if (!_ownershipHeld)
                    {
                        continue;
                    }

                    var checkpointStart = System.Diagnostics.Stopwatch.GetTimestamp();
                    var groupCount = await WriteCheckpointsAsync(cancellationToken).ConfigureAwait(false);
                    var elapsed = System.Diagnostics.Stopwatch.GetTimestamp() - checkpointStart;
                    _metrics.RecordCheckpointDuration(elapsed);
                    _metrics.SetLastCheckpointUnixMs(_timeProvider.GetUtcNow().ToUnixTimeMilliseconds());
                    NumberingLogMessages.CheckpointFlushed(
                        _logger,
                        groupCount,
                        (long)(elapsed * 1000.0 / System.Diagnostics.Stopwatch.Frequency));
                    if (_timeProvider.GetUtcNow() - lastCompact >= TimeSpan.FromMilliseconds(_options.CheckpointCompactionIntervalMs))
                    {
                        CompactCheckpoints();
                        lastCompact = _timeProvider.GetUtcNow();
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                NumberingLogMessages.CheckpointWriteFailed(_logger, ex);
                _metrics.RecordCheckpointWriteFailure();
                _checkpointWritable = false;
                NotifyReadiness();
            }
        }

        /// <summary>
        /// Appends a durable checkpoint for every active group and writes availability watermarks
        /// when this process still holds ownership and the group has availability evidence.
        /// </summary>
        /// <param name="cancellationToken">Checkpoint-loop or shutdown cancellation.</param>
        /// <returns>Number of groups checkpointed.</returns>
        private async Task<int> WriteCheckpointsAsync(CancellationToken cancellationToken)
        {
            var now = (ulong)_timeProvider.GetUtcNow().ToUnixTimeMilliseconds();
            var holdsOwnership = await _catalogue.HoldsOwnershipAsync(_lease, cancellationToken).ConfigureAwait(false);
            var groups = _allocator.SnapshotGroups();
            foreach (var group in groups)
            {
                _checkpoints.Append(CheckpointRecord.FromState(group, now));
                _metrics.RecordCheckpoint();
                if (holdsOwnership && group.AvailabilityVersion > 0)
                {
                    await _catalogue.WriteAvailabilityAsync(
                            _lease,
                            new AllocatorCheckpoint
                            {
                                GroupOctets = group.GroupOctets,
                                GroupHash = group.GroupHash,
                                ReservedHigh = group.ReservedHigh,
                                AllocatedHigh = group.AllocatedHigh,
                                PublishedHigh = group.PublishedHigh,
                                AvailableHigh = group.AvailableHigh,
                                NextAllocationGeneration = group.NextAllocationGeneration,
                                AvailabilityVersion = group.AvailabilityVersion,
                                NextRangeSize = group.NextRangeSize,
                            },
                            cancellationToken)
                        .ConfigureAwait(false);
                }
            }

            return groups.Count;
        }

        /// <summary>Rewrites each checkpoint partition to the latest record per group.</summary>
        private void CompactCheckpoints()
        {
            var groups = _allocator.SnapshotGroups();
            var now = (ulong)_timeProvider.GetUtcNow().ToUnixTimeMilliseconds();
            for (var partition = 0; partition < _options.CheckpointPartitionCount; partition++)
            {
                var latest = groups
                    .Where(group => _checkpoints.Partition(group.GroupHash) == partition)
                    .Select(group => CheckpointRecord.FromState(group, now))
                    .ToArray();
                if (latest.Length > 0)
                {
                    _checkpoints.Compact(partition, latest);
                    _metrics.RecordCompaction();
                    NumberingLogMessages.CheckpointCompacted(_logger, partition, latest.Length);
                }
            }
        }

        /// <summary>Expires membership-index entries every second and re-evaluates readiness.</summary>
        /// <param name="cancellationToken">Runtime cancellation.</param>
        private async Task RunIdentityAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(TimeSpan.FromSeconds(1), _timeProvider, cancellationToken).ConfigureAwait(false);
                    try
                    {
                        _identities.Expire();
                    }
                    catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                    {
                        NumberingLogMessages.MembershipRetentionFailed(_logger, ex);
                        _metrics.RecordMembershipCleanupFailure();
                    }

                    NotifyReadiness();
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        /// <summary>
        /// Reloads known <c>nntpgroups</c> names every five seconds.
        /// A refresh failure logs and ends this loop; it does not by itself release ownership.
        /// </summary>
        /// <param name="cancellationToken">Runtime cancellation.</param>
        private async Task RunCatalogueAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(TimeSpan.FromSeconds(5), _timeProvider, cancellationToken).ConfigureAwait(false);
                    await _catalogue.RefreshKnownGroupsAsync(cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                NumberingLogMessages.RuntimeFailed(_logger, ex);
            }
        }

        /// <summary>
        /// Polls every 250 ms for a requested recovery, a changed RabbitMQ generation, or a closed consume channel.
        /// Recovery waits while RabbitMQ is not ready and then restarts consumers.
        /// </summary>
        /// <param name="cancellationToken">Runtime cancellation.</param>
        private async Task RunRecoverAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(250), _timeProvider, cancellationToken).ConfigureAwait(false);
                    var generationChanged = _rabbitMq.TryGetCurrent(out var handle)
                        && handle.IsCurrent
                        && handle.Generation != _consumerGeneration;
                    var channelClosed = _inputChannel is null || !_inputChannel.IsOpen || _callbackChannel is null || !_callbackChannel.IsOpen;
                    if (Interlocked.Exchange(ref _recoverRequested, 0) == 0 && !generationChanged && !channelClosed)
                    {
                        continue;
                    }

                    if (!_rabbitMq.IsReady)
                    {
                        Interlocked.Exchange(ref _recoverRequested, 1);
                        NotifyReadiness();
                        continue;
                    }

                    await RecoverConsumersAsync(cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        /// <summary>
        /// Retires publisher channels, restarts consumers on the current connection generation,
        /// and re-requests group snapshots. Outstanding confirms settle as uncertain.
        /// </summary>
        /// <param name="cancellationToken">Runtime cancellation.</param>
        private async Task RecoverConsumersAsync(CancellationToken cancellationToken)
        {
            await _recoverGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent)
                {
                    Interlocked.Exchange(ref _recoverRequested, 1);
                    return;
                }

                NumberingLogMessages.ConsumersRecovering(_logger, handle.Generation);
                if (_publisher is not null)
                {
                    await _publisher.RetireOpenChannelsAsync(cancellationToken).ConfigureAwait(false);
                }

                await DisposeConsumersAsync().ConfigureAwait(false);
                await DeclareTopologyAsync(cancellationToken).ConfigureAwait(false);
                await StartConsumersAsync(cancellationToken).ConfigureAwait(false);
                await RequestGroupSnapshotsAsync(cancellationToken).ConfigureAwait(false);
                _metrics.RecordReconnect();
                NumberingLogMessages.ConsumersRecovered(_logger, handle.Generation);
                NotifyReadiness();
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                NumberingLogMessages.RuntimeFailed(_logger, ex);
                Interlocked.Exchange(ref _recoverRequested, 1);
                NotifyReadiness();
            }
            finally
            {
                _recoverGate.Release();
            }
        }

        /// <summary>Unsubscribes fault handlers and disposes the input and callback consume channels.</summary>
        private async Task DisposeConsumersAsync()
        {
            if (_inputChannel is not null)
            {
                _inputChannel.ChannelFaulted -= OnChannelFaulted;
                await _inputChannel.DisposeAsync().ConfigureAwait(false);
                _inputChannel = null;
            }

            if (_callbackChannel is not null)
            {
                _callbackChannel.ChannelFaulted -= OnChannelFaulted;
                await _callbackChannel.DisposeAsync().ConfigureAwait(false);
                _callbackChannel = null;
            }

            _inputConsumerTag = null;
            _callbackConsumerTag = null;
        }

        /// <summary>
        /// Logs and raises <see cref="ReadinessChanged"/> when producer-visible heartbeat readiness changes.
        /// Duplicate readiness values are ignored so the heartbeat loop is not notified on every timer tick.
        /// </summary>
        private void NotifyReadiness()
        {
            var readiness = CurrentReadiness().Heartbeat;
            if (readiness == _lastReadiness)
            {
                return;
            }

            var previous = _lastReadiness;
            _lastReadiness = readiness;
            NumberingLogMessages.HeartbeatReadinessChanged(
                _logger,
                previous,
                readiness,
                _lease.Generation);
            ReadinessChanged?.Invoke();
        }

        /// <summary>Queued input delivery. The body is copied so the AMQP buffer can be released.</summary>
        /// <param name="Channel">Manual-ack channel that must settle <paramref name="DeliveryTag"/>.</param>
        /// <param name="DeliveryTag">AMQP delivery tag captured at consume time.</param>
        /// <param name="Body">Copied NMIB body.</param>
        /// <param name="EnqueuedTimestamp">Stopwatch timestamp used to measure queue wait.</param>
        private readonly record struct InputWork(IRabbitMqManualAckChannel Channel, ulong DeliveryTag, byte[] Body, long EnqueuedTimestamp);

        /// <summary>Queued callback delivery. The body is copied so the AMQP buffer can be released.</summary>
        /// <param name="Channel">Manual-ack channel that must settle <paramref name="DeliveryTag"/>.</param>
        /// <param name="DeliveryTag">AMQP delivery tag captured at consume time.</param>
        /// <param name="Body">Copied NMCB body.</param>
        /// <param name="EnqueuedTimestamp">Stopwatch timestamp used to measure queue wait.</param>
        private readonly record struct CallbackWork(IRabbitMqManualAckChannel Channel, ulong DeliveryTag, byte[] Body, long EnqueuedTimestamp);
    }
}

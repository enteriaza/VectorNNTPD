using System.Threading.Channels;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.NumberingService.Configuration;
using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Logging;
using VectorNNTPD.NumberingService.Publication;

namespace VectorNNTPD.NumberingService.Simulator
{
    /// <summary>
    /// Development-only OverviewDB simulator. Consumes real NMOB batches and publishes real callback batches.
    /// </summary>
    /// <param name="options">Bound simulator options. Required confirm and body limits must already be validated.</param>
    /// <param name="rabbitMq">Process RabbitMQ service.</param>
    /// <param name="store">Durable simulator store.</param>
    /// <param name="metrics">Simulator counters.</param>
    /// <param name="logger">Structured logger.</param>
    /// <remarks>
    /// NMOB decode failures nack without requeue. Processing exceptions nack with requeue.
    /// Snapshot decode failures nack without requeue. Recovery retires publisher channels, redeclares
    /// topology, and restarts consumers. Callback publication is skipped while
    /// <see cref="SimulatorOptions.FailAfterCommitBeforeCallback"/> is set.
    /// </remarks>
    internal sealed class OverviewDbSimulator(
        IOptions<SimulatorOptions> options,
        IRabbitMqService rabbitMq,
        SimulatorStore store,
        SimulatorMetrics metrics,
        ILogger<OverviewDbSimulator> logger) : IApplicationService, IAsyncDisposable
    {
        /// <summary>Validated simulator options snapshot.</summary>
        private readonly SimulatorOptions _options = options.Value;

        /// <summary>Process RabbitMQ service used for topology and consumers.</summary>
        private readonly IRabbitMqService _rabbitMq = rabbitMq;

        /// <summary>Durable membership store and callback outbox.</summary>
        private readonly SimulatorStore _store = store;

        /// <summary>Process-local simulator counters.</summary>
        private readonly SimulatorMetrics _metrics = metrics;

        /// <summary>Structured logger. Payloads are never written.</summary>
        private readonly ILogger<OverviewDbSimulator> _logger = logger;

        /// <summary>Serializes consumer recovery.</summary>
        private readonly SemaphoreSlim _recoverGate = new(1, 1);

        /// <summary>Serializes NMOB ack and nack on the consumer channel.</summary>
        private readonly SemaphoreSlim _nmobSettle = new(1, 1);

        /// <summary>Serializes snapshot ack and nack on the snapshot channel.</summary>
        private readonly SemaphoreSlim _snapshotSettle = new(1, 1);

        /// <summary>Confirm-publish pool for NMCB callbacks. Null until start.</summary>
        private ConfirmPublishPool? _publisher;

        /// <summary>Manual-ack consumer channel for NMOB input. Null when consumers are disposed.</summary>
        private IRabbitMqManualAckChannel? _nmobChannel;

        /// <summary>Manual-ack consumer channel for snapshot requests. Null when consumers are disposed.</summary>
        private IRabbitMqManualAckChannel? _snapshotChannel;

        /// <summary>NMOB consumer tag. Null when consumers are disposed.</summary>
        private string? _nmobTag;

        /// <summary>Snapshot consumer tag. Null when consumers are disposed.</summary>
        private string? _snapshotTag;

        /// <summary>Bounded NMOB work channel. Null until start.</summary>
        private Channel<NmobWork>? _nmobWork;

        /// <summary>Run-loop cancellation. Null until start.</summary>
        private CancellationTokenSource? _runCts;

        /// <summary>Callback dispatch loop. Null until start.</summary>
        private Task? _dispatchLoop;

        /// <summary>Consumer recovery loop. Null until start.</summary>
        private Task? _recoverLoop;

        /// <summary>NMOB worker tasks. Null until start.</summary>
        private Task[]? _nmobWorkers;

        /// <summary>Combined execution of dispatch, recovery, and NMOB workers.</summary>
        private Task? _execution;

        /// <summary>Connection generation of the current consumer channels.</summary>
        private long _consumerGeneration;

        /// <summary>1 when recovery has been requested and not yet claimed.</summary>
        private int _recoverRequested;

        /// <summary>1 after a successful start. A second start is a no-op.</summary>
        private int _started;

        /// <summary>Monotonic callback batch sequence published on NMCB frames.</summary>
        private ulong _callbackSequence;

        /// <inheritdoc />
        public string Name => "OverviewDbSimulator";

        /// <inheritdoc />
        public Task? Execution => _execution;

        /// <summary>
        /// Declares topology, starts store batching and the publisher, starts NMOB workers and consumers,
        /// then starts dispatch and recovery loops.
        /// </summary>
        /// <param name="cancellationToken">Cancels topology declaration and consumer start.</param>
        /// <returns>A task that completes when consumers and loops are running.</returns>
        /// <exception cref="InvalidOperationException">RabbitMQ is not ready.</exception>
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            if (!_rabbitMq.TryGetCurrent(out var handle) || !handle.IsCurrent)
            {
                throw new InvalidOperationException("RabbitMQ is not ready for the OverviewDB simulator.");
            }

            await DeclareTopologyAsync(handle, cancellationToken).ConfigureAwait(false);
            _store.AttachMetrics(_metrics);
            _store.StartBatching(_options.MaxBatchRecords, Math.Max(1, _options.BatchLingerMs));
            _publisher = new ConfirmPublishPool(
                _rabbitMq,
                _options.PublishConfirmTimeout!.Value,
                _options.PublicationTombstoneLimit!.Value,
                confirmWindow: 128,
                sessionCount: 4,
                TimeProvider.System,
                _logger);
            _publisher.Start();
            _runCts = new CancellationTokenSource();
            _nmobWork = Channel.CreateBounded<NmobWork>(new BoundedChannelOptions(Math.Max(1, Math.Max((int)_options.Prefetch, _options.MaxConcurrentProcessing)))
            {
                FullMode = BoundedChannelFullMode.Wait,
                SingleReader = false,
                SingleWriter = true,
            });
            _nmobWorkers = new Task[_options.MaxConcurrentProcessing];
            for (var i = 0; i < _nmobWorkers.Length; i++)
            {
                _nmobWorkers[i] = RunNmobWorkerAsync(_runCts.Token);
            }

            await StartConsumersAsync(handle, cancellationToken).ConfigureAwait(false);
            _rabbitMq.ConnectionReplaced += OnConnectionReplaced;
            _dispatchLoop = DispatchAsync(_runCts.Token);
            _recoverLoop = RunRecoverAsync(_runCts.Token);
            _execution = Task.WhenAll([_dispatchLoop, _recoverLoop, .. _nmobWorkers]);
            NumberingLogMessages.SimulatorStarted(_logger);
        }

        /// <summary>
        /// Cancels consumers, completes the NMOB work channel, waits for execution, disposes the publisher,
        /// and disposes consumer channels.
        /// </summary>
        /// <param name="cancellationToken">Bounds the wait for execution completion.</param>
        /// <returns>A task that completes when shutdown steps finish.</returns>
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            _rabbitMq.ConnectionReplaced -= OnConnectionReplaced;
            if (_runCts is not null)
            {
                await _runCts.CancelAsync().ConfigureAwait(false);
            }

            if (_nmobChannel is not null && _nmobTag is not null)
            {
                try
                {
                    await _nmobChannel.BasicCancelAsync(_nmobTag, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    NumberingLogMessages.RuntimeFailed(_logger, ex);
                }
            }

            _nmobWork?.Writer.TryComplete();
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

            if (_publisher is not null)
            {
                await _publisher.DisposeAsync().ConfigureAwait(false);
            }

            await DisposeConsumersAsync().ConfigureAwait(false);
        }

        /// <summary>Stops the simulator and disposes recovery and settle gates.</summary>
        /// <returns>A value task that completes after dispose.</returns>
        public async ValueTask DisposeAsync()
        {
            await StopAsync(CancellationToken.None).ConfigureAwait(false);
            _recoverGate.Dispose();
            _nmobSettle.Dispose();
            _snapshotSettle.Dispose();
            _runCts?.Dispose();
        }

        /// <summary>
        /// Declares the numbering exchange, dead-letter topology, input queue, OverviewDB input queue,
        /// callback queue, and snapshot queue.
        /// </summary>
        /// <param name="handle">Current RabbitMQ connection handle.</param>
        /// <param name="cancellationToken">Cancels topology channel operations.</param>
        /// <returns>A task that completes when declarations finish.</returns>
        private static async Task DeclareTopologyAsync(RabbitMqConnectionHandle handle, CancellationToken cancellationToken)
        {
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
        }

        /// <summary>Opens manual-ack channels and starts NMOB and snapshot consumers.</summary>
        /// <param name="handle">Current RabbitMQ connection handle.</param>
        /// <param name="cancellationToken">Cancels channel creation and consume start.</param>
        /// <returns>A task that completes when both consumers are running.</returns>
        private async Task StartConsumersAsync(RabbitMqConnectionHandle handle, CancellationToken cancellationToken)
        {
            _nmobChannel = await handle.Connection.CreateManualAckChannelAsync(handle.Generation, cancellationToken).ConfigureAwait(false);
            _snapshotChannel = await handle.Connection.CreateManualAckChannelAsync(handle.Generation, cancellationToken).ConfigureAwait(false);
            _nmobChannel.ChannelFaulted += OnChannelFaulted;
            _snapshotChannel.ChannelFaulted += OnChannelFaulted;
            _nmobTag = await _nmobChannel.BasicConsumeAsync(NumberingTopology.OverviewDbInputQueue, _options.Prefetch, OnNmobAsync, cancellationToken).ConfigureAwait(false);
            _snapshotTag = await _snapshotChannel.BasicConsumeAsync(NumberingTopology.SnapshotQueue, _options.Prefetch, OnSnapshotAsync, cancellationToken).ConfigureAwait(false);
            _consumerGeneration = handle.Generation;
        }

        /// <summary>Requests recovery when the broker connection is replaced.</summary>
        /// <param name="sender">Unused event sender.</param>
        /// <param name="args">Replacement details. Recovery is requested only for a replacement.</param>
        private void OnConnectionReplaced(object? sender, RabbitMqConnectionReplacedEventArgs args)
        {
            if (args.IsReplacement)
            {
                Interlocked.Exchange(ref _recoverRequested, 1);
            }
        }

        /// <summary>Requests recovery when a consumer channel faults.</summary>
        /// <param name="sender">Unused event sender.</param>
        /// <param name="args">Unused fault details.</param>
        private void OnChannelFaulted(object? sender, RabbitMqChannelFaultedEventArgs args)
        {
            _ = args;
            Interlocked.Exchange(ref _recoverRequested, 1);
        }

        /// <summary>
        /// Copies an NMOB delivery onto the bounded work channel. Settlement happens later on a worker.
        /// </summary>
        /// <param name="delivery">Manual-ack NMOB delivery.</param>
        /// <returns>A task that completes when the work item is enqueued.</returns>
        private async Task OnNmobAsync(RabbitMqManualAckDelivery delivery)
        {
            var channel = _nmobChannel;
            if (channel is null || _nmobWork is null)
            {
                return;
            }

            _metrics.RecordConsumed(delivery.Redelivered);
            _metrics.AddInFlight(1);
            await _nmobWork.Writer.WriteAsync(new NmobWork(channel, delivery.DeliveryTag, delivery.Body.ToArray())).ConfigureAwait(false);
        }

        /// <summary>Drains the NMOB work channel until cancellation or writer completion.</summary>
        /// <param name="cancellationToken">Cancels the read loop.</param>
        /// <returns>A task that completes when the worker exits.</returns>
        private async Task RunNmobWorkerAsync(CancellationToken cancellationToken)
        {
            try
            {
                await foreach (var work in _nmobWork!.Reader.ReadAllAsync(cancellationToken).ConfigureAwait(false))
                {
                    await ProcessNmobAsync(work).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        /// <summary>
        /// Decodes one NMOB batch, optionally injects failure or delay, commits every record, then acks.
        /// Decode failure nacks without requeue. Processing exceptions nack with requeue.
        /// </summary>
        /// <param name="work">Copied NMOB delivery.</param>
        /// <returns>A task that completes after settlement and in-flight decrement.</returns>
        private async Task ProcessNmobAsync(NmobWork work)
        {
            try
            {
                if (!NmobCodec.TryDecode(work.Body, _options.MaxNmobBodyBytes!.Value, out var batch, out var error) || batch is null)
                {
                    NumberingLogMessages.SimulatorRejected(_logger, error);
                    _metrics.RecordFailure();
                    await SettleNmobAsync(work, ack: false, requeue: false).ConfigureAwait(false);
                    return;
                }

                if (_options.FailBeforeCommit)
                {
                    _metrics.RecordFailure();
                    await SettleNmobAsync(work, ack: false, requeue: true).ConfigureAwait(false);
                    return;
                }

                if (_options.CommitDelayMs > 0)
                {
                    await Task.Delay(_options.CommitDelayMs).ConfigureAwait(false);
                }

                _metrics.RecordConsumedRecords(batch.Records.Count);
                var commits = new Task[batch.Records.Count];
                for (var i = 0; i < batch.Records.Count; i++)
                {
                    commits[i] = CommitOneAsync(batch.Records[i]);
                }

                await Task.WhenAll(commits).ConfigureAwait(false);

                await SettleNmobAsync(work, ack: true, requeue: false).ConfigureAwait(false);
                if (_options.FailAfterCommitBeforeCallback)
                {
                    _metrics.RecordFailure();
                }
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                _metrics.RecordFailure();
                NumberingLogMessages.RuntimeFailed(_logger, ex);
                await SettleNmobAsync(work, ack: false, requeue: true).ConfigureAwait(false);
            }
            finally
            {
                _metrics.AddInFlight(-1);
            }
        }

        /// <summary>Commits one numbered membership and records the commit counter.</summary>
        /// <param name="record">Decoded NMOB record.</param>
        /// <returns>A task that completes when the store commit is durable.</returns>
        private async Task CommitOneAsync(NmobRecord record)
        {
            await _store.CommitAsync(record).ConfigureAwait(false);
            _metrics.RecordCommit();
        }

        /// <summary>Acks or nacks one NMOB delivery under the settle gate.</summary>
        /// <param name="work">Delivery identity captured at consume time.</param>
        /// <param name="ack"><see langword="true"/> to ack; otherwise nack.</param>
        /// <param name="requeue">Nack requeue flag. Ignored when acking.</param>
        /// <returns>A task that completes after the channel settle call.</returns>
        private async Task SettleNmobAsync(NmobWork work, bool ack, bool requeue)
        {
            await _nmobSettle.WaitAsync(CancellationToken.None).ConfigureAwait(false);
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
                _nmobSettle.Release();
            }
        }

        /// <summary>
        /// Decodes a snapshot request, enqueues the matching store callback, then acks.
        /// Decode failure nacks without requeue.
        /// </summary>
        /// <param name="delivery">Manual-ack snapshot delivery.</param>
        /// <returns>A task that completes after settlement.</returns>
        private async Task OnSnapshotAsync(RabbitMqManualAckDelivery delivery)
        {
            if (!NmsrCodec.TryDecode(delivery.Body, 4096, out var request, out _) || request is null)
            {
                await SettleSnapshotAsync(delivery.DeliveryTag, ack: false).ConfigureAwait(false);
                return;
            }

            if (request.Kind == NmsrRequestKind.GroupSnapshot)
            {
                _store.EnqueueSnapshot(request.GroupHash, request.GroupOctets);
            }
            else
            {
                _store.EnqueueCurrentState(request.GroupHash, request.GroupOctets, request.ArticleNumber);
            }

            await SettleSnapshotAsync(delivery.DeliveryTag, ack: true).ConfigureAwait(false);
        }

        /// <summary>Acks or nacks one snapshot delivery under the snapshot settle gate.</summary>
        /// <param name="deliveryTag">Broker delivery tag.</param>
        /// <param name="ack"><see langword="true"/> to ack; otherwise nack without requeue.</param>
        /// <returns>A task that completes after the channel settle call.</returns>
        private async Task SettleSnapshotAsync(ulong deliveryTag, bool ack)
        {
            await _snapshotSettle.WaitAsync().ConfigureAwait(false);
            try
            {
                if (ack)
                {
                    await _snapshotChannel!.BasicAckAsync(deliveryTag, CancellationToken.None).ConfigureAwait(false);
                }
                else
                {
                    await _snapshotChannel!.BasicNackAsync(deliveryTag, requeue: false, CancellationToken.None).ConfigureAwait(false);
                }
            }
            finally
            {
                _snapshotSettle.Release();
            }
        }

        /// <summary>
        /// Publishes pending callback payloads in batches of at most <see cref="SimulatorOptions.MaxBatchRecords"/>
        /// and marks outbox rows dispatched only after a successful confirm. At most 64 publishes are in flight.
        /// </summary>
        /// <param name="cancellationToken">Cancels linger, delay, and wait operations.</param>
        /// <returns>A task that completes when the loop exits.</returns>
        private async Task DispatchAsync(CancellationToken cancellationToken)
        {
            const int maxInFlightPublishes = 64;
            var inflight = new Dictionary<long, PublicationAttemptHandle>();
            var inflightPublishes = new HashSet<PublicationAttemptHandle>();
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    if (_options.FailAfterCommitBeforeCallback)
                    {
                        await Task.Delay(100, cancellationToken).ConfigureAwait(false);
                        continue;
                    }

                    if (inflightPublishes.Count < maxInFlightPublishes)
                    {
                        var pending = _store.LoadPending(_options.MaxBatchRecords + inflight.Count);
                        var frames = new List<NmcbFrame>(_options.MaxBatchRecords);
                        var ids = new List<long>(_options.MaxBatchRecords);
                        foreach (var (id, payload) in pending)
                        {
                            if (inflight.ContainsKey(id))
                            {
                                continue;
                            }

                            if (!NmcbCodec.TryDecode(payload, _options.MaxNmcbBodyBytes!.Value, out var decoded, out _) || decoded is null)
                            {
                                continue;
                            }

                            frames.AddRange(decoded.Records);
                            ids.Add(id);
                            if (ids.Count >= _options.MaxBatchRecords)
                            {
                                break;
                            }
                        }

                        if (frames.Count > 0)
                        {
                            if (_options.CallbackDelayMs > 0)
                            {
                                await Task.Delay(_options.CallbackDelayMs, cancellationToken).ConfigureAwait(false);
                            }

                            var sequence = Interlocked.Increment(ref _callbackSequence);
                            var body = NmcbCodec.Encode(sequence, frames);
                            var handle = await _publisher!.PublishAsync(
                                    NumberingTopology.Exchange,
                                    NumberingTopology.CallbackQueue,
                                    sequence.ToString(System.Globalization.CultureInfo.InvariantCulture),
                                    "overviewdb-simulator",
                                    body,
                                    ids,
                                    cancellationToken)
                                .ConfigureAwait(false);
                            _metrics.RecordCallbackPublished();
                            inflightPublishes.Add(handle);
                            foreach (var id in ids)
                            {
                                inflight.Add(id, handle);
                            }
                        }
                    }

                    if (inflightPublishes.Count == 0)
                    {
                        await _store.WaitForPendingAsync(cancellationToken).ConfigureAwait(false);
                        continue;
                    }

                    var completed = inflightPublishes.Select(static handle => handle.Completion).ToArray();
                    await Task.WhenAny(completed).WaitAsync(cancellationToken).ConfigureAwait(false);
                    var dispatched = new List<long>();
                    var finished = new List<long>();
                    foreach (var pair in inflight)
                    {
                        if (!pair.Value.Completion.IsCompleted)
                        {
                            continue;
                        }

                        finished.Add(pair.Key);
                        var outcome = await pair.Value.Completion.ConfigureAwait(false);
                        if (outcome.Status == PublicationAttemptStatus.Succeeded)
                        {
                            dispatched.Add(pair.Key);
                            _metrics.RecordDispatchSuccess();
                        }
                    }

                    foreach (var id in finished)
                    {
                        inflight.Remove(id);
                    }

                    inflightPublishes.RemoveWhere(static handle => handle.Completion.IsCompleted);
                    _store.MarkDispatched(dispatched);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }
        }

        /// <summary>
        /// Polls for a recovery request, connection-generation change, or closed consumer channel, then recovers.
        /// </summary>
        /// <param name="cancellationToken">Cancels the poll loop.</param>
        /// <returns>A task that completes when the loop exits.</returns>
        private async Task RunRecoverAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(250), cancellationToken).ConfigureAwait(false);
                    var generationChanged = _rabbitMq.TryGetCurrent(out var handle)
                        && handle.IsCurrent
                        && handle.Generation != _consumerGeneration;
                    var channelClosed = _nmobChannel is null || !_nmobChannel.IsOpen || _snapshotChannel is null || !_snapshotChannel.IsOpen;
                    if (Interlocked.Exchange(ref _recoverRequested, 0) == 0 && !generationChanged && !channelClosed)
                    {
                        continue;
                    }

                    if (!_rabbitMq.IsReady)
                    {
                        Interlocked.Exchange(ref _recoverRequested, 1);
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
        /// Retires publisher channels, disposes consumers, redeclares topology, and restarts consumers.
        /// Non-fatal failures re-request recovery.
        /// </summary>
        /// <param name="cancellationToken">Cancels recovery I/O.</param>
        /// <returns>A task that completes when recovery finishes or is deferred.</returns>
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

                NumberingLogMessages.SimulatorRecovering(_logger, handle.Generation);
                if (_publisher is not null)
                {
                    await _publisher.RetireOpenChannelsAsync(cancellationToken).ConfigureAwait(false);
                }

                await DisposeConsumersAsync().ConfigureAwait(false);
                await DeclareTopologyAsync(handle, cancellationToken).ConfigureAwait(false);
                await StartConsumersAsync(handle, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                NumberingLogMessages.RuntimeFailed(_logger, ex);
                Interlocked.Exchange(ref _recoverRequested, 1);
            }
            finally
            {
                _recoverGate.Release();
            }
        }

        /// <summary>Unsubscribes fault handlers and disposes both consumer channels.</summary>
        /// <returns>A task that completes after both channels are disposed.</returns>
        private async Task DisposeConsumersAsync()
        {
            if (_nmobChannel is not null)
            {
                _nmobChannel.ChannelFaulted -= OnChannelFaulted;
                await _nmobChannel.DisposeAsync().ConfigureAwait(false);
                _nmobChannel = null;
            }

            if (_snapshotChannel is not null)
            {
                _snapshotChannel.ChannelFaulted -= OnChannelFaulted;
                await _snapshotChannel.DisposeAsync().ConfigureAwait(false);
                _snapshotChannel = null;
            }

            _nmobTag = null;
            _snapshotTag = null;
        }

        /// <summary>Copied NMOB delivery waiting for simulated commit.</summary>
        /// <param name="Channel">Consumer channel that owns the delivery tag.</param>
        /// <param name="DeliveryTag">Broker delivery tag to settle.</param>
        /// <param name="Body">Copied AMQP body.</param>
        private readonly record struct NmobWork(IRabbitMqManualAckChannel Channel, ulong DeliveryTag, byte[] Body);
    }
}

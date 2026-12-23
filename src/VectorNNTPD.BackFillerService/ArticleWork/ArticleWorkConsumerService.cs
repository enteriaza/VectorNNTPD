using System.Threading.Channels;
using RabbitMQ.Client.Exceptions;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Logging;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.RabbitMq;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.Core;


namespace VectorNNTPD.BackFillerService.ArticleWork
{
    /// <summary>
    /// Hosts one consume session per desired NNTP slot when that backbone has usable NNTP capacity.
    /// Does not own the RabbitMQ connection. Declares per-backbone ArticleWork topology only for
    /// backbones that currently have usable capacity, immediately before consumers start.
    /// </summary>
    /// <remarks>
    /// Membership is reconciled on start, on a supervised interval, via a versioned coalescing worker after
    /// usable-capacity snapshots and channel faults, and after a RabbitMQ connection replacement.
    /// Capacity and fault notifications advance one request version and wake a single worker; they do not mint
    /// unbounded fire-and-forget reconcile tasks (M3). Membership passes share <see cref="_replaceGate"/> except
    /// <see cref="RetireCapacityAsync"/>. Tracked sessions are guarded by <see cref="_gate"/>.
    /// An unexpected reconcile-loop fault, or a pass that cannot declare topology for a desired consumer, is logged
    /// and the same loop waits with bounded backoff before trying again. A pass that starts every desired consumer,
    /// including a pass with nothing to start, resets that delay. Shutdown cancellation ends the loop and the
    /// coalescing worker and does not schedule another one.
    /// This type does not delete topology when capacity later drops to zero.
    /// </remarks>
    internal sealed class ArticleWorkConsumerService : IHostedService, IAsyncDisposable, IArticleWorkConsumerReconciliation
    {
        /// <summary>Delay waited by the background reconcile loop between successful membership passes.</summary>
        private static readonly TimeSpan ReconcileInterval = TimeSpan.FromSeconds(15);

        /// <summary>Upper bound for the reconcile-loop backoff after repeated unexpected faults or topology-not-ready passes.</summary>
        private static readonly TimeSpan ReconcileBackoffCap = TimeSpan.FromMinutes(2);

        /// <summary>
        /// Age of the last active-pipeline progress mark before a healthy-looking session is retired and rebuilt.
        /// </summary>
        /// <remarks>
        /// Exceeds default NNTP connect, command, and ARTICLE receive budgets so a legitimate long retrieval is not
        /// treated as a stall. Idle sessions (no active work) are never retired by this threshold.
        /// </remarks>
        internal static readonly TimeSpan ProcessingStallThreshold =
            NntpSessionOptions.Default.ConnectTimeout
            + NntpSessionOptions.Default.CommandTimeout
            + NntpSessionOptions.Default.ReceiveTimeout
            + TimeSpan.FromMinutes(1);

        /// <summary>Process RabbitMQ connection owner. This service opens channels on it and does not open another connection.</summary>
        private readonly IRabbitMqService _connections;

        /// <summary>Validated runtime snapshot. Supplies prefetch, payload limit, and the disposal grace period.</summary>
        private readonly BackFillerRuntimeOptions _runtime;

        /// <summary>Admitted-work handler shared by pipelines created during reconciling.</summary>
        private readonly IArticleWorkHandler _handler;

        /// <summary>Response publisher shared by those pipelines. This service does not publish itself.</summary>
        private readonly IArticleWorkResponsePublisher _publisher;

        /// <summary>
        /// Retention authority passed into each reconcile pipeline so confirmed Success replies activate
        /// the client availability window (M5). Null in unit tests that omit it.
        /// </summary>
        private readonly IArticleRetentionAuthority? _retention;

        /// <summary>Consumer logger. This type does not write payloads or credentials.</summary>
        private readonly ILogger<ArticleWorkConsumerService> _logger;

        /// <summary>Management-plane quorum membership probe. Separate from AMQP declaration.</summary>
        private readonly IArticleWorkQuorumHealthProbe _quorumHealth;

        /// <summary>Provider catalogue read when building desired consume slots. An omitted catalogue is empty.</summary>
        private readonly IBackFillerProviderCatalog _catalog;

        /// <summary>Usable NNTP capacity gate. An omitted provider starts empty and raises no snapshots.</summary>
        private readonly IBackboneUsableCapacityProvider _capacity;

        /// <summary>Clock for the reconcile delay. Production uses <see cref="TimeProvider.System"/>.</summary>
        private readonly TimeProvider _time;

        /// <summary>
        /// Loop body. Null runs <see cref="ReconcileAsync"/>. Tests supply a faulting body without replacing the loop task.
        /// </summary>
        private readonly Func<CancellationToken, Task>? _reconcileLoopBody;

        /// <summary>Current reconcile delay in ticks. Doubled after an unexpected fault and reset after success.</summary>
        private long _reconcileDelayTicks = ReconcileInterval.Ticks;

        /// <summary>Unexpected reconcile-loop faults observed by this process. Shutdown cancellation is not counted.</summary>
        private int _unexpectedReconcileFaults;

        /// <summary>How many times the loop has armed its delay. Used by tests to observe backoff without a second loop.</summary>
        private int _reconcileWaitsStarted;

        /// <summary>
        /// Consecutive reconcile passes that returned <see cref="ReconcilePass.InfrastructureUnavailable"/>.
        /// Reset when a pass succeeds. Used for sustained topology/quorum unavailability observability.
        /// </summary>
        private int _consecutiveInfrastructureUnavailable;

        /// <summary>
        /// Guards the session dictionary, <see cref="_stopping"/>, and publication of <see cref="_replaceTask"/>.
        /// Non-recursive. No caller enters it again on the same call stack.
        /// </summary>
        private readonly Lock _gate = new();

        /// <summary>Tracked sessions keyed by <see cref="ArticleWorkConsumerSession.SessionKey"/> using ordinal comparison.</summary>
        private readonly Dictionary<string, ArticleWorkConsumerSession> _sessions = new(StringComparer.Ordinal);

        /// <summary>Consumer channels currently starting, by backbone. Guarded by <see cref="_gate"/>.</summary>
        private readonly Dictionary<string, int> _startingConsumers = new(StringComparer.OrdinalIgnoreCase);

        /// <summary>Failed consumer-channel starts, by backbone. Guarded by <see cref="_gate"/>.</summary>
        private readonly Dictionary<string, int> _failedConsumers = new(StringComparer.OrdinalIgnoreCase);

        /// <summary>
        /// Last logged quorum-health kind per backbone. Suppresses repeated Warning/Information on unchanged membership.
        /// </summary>
        private readonly Dictionary<string, ArticleWorkQuorumHealthKind> _lastQuorumHealthKind =
            new(StringComparer.OrdinalIgnoreCase);

        /// <summary>Serializes start, reconcile, connection replacement, and shutdown session replacement.</summary>
        private readonly SemaphoreSlim _replaceGate = new(1, 1);

        /// <summary>Cancelled to stop the background reconcile loop and coalescing worker. Disposed by shutdown.</summary>
        private readonly CancellationTokenSource _reconcileCts = new();

        /// <summary>
        /// Wakes the coalescing worker. Capacity is one; a later write is dropped while a wake is already queued.
        /// Dropping does not throw, so repeated capacity notifications coalesce without <see cref="SemaphoreFullException"/>.
        /// </summary>
        private readonly Channel<byte> _coalesceSignal = Channel.CreateBounded<byte>(new BoundedChannelOptions(1)
        {
            FullMode = BoundedChannelFullMode.DropWrite,
            SingleReader = true,
            SingleWriter = false,
            AllowSynchronousContinuations = false,
        });

        /// <summary>Monotonically increasing reconcile request version. Advanced by capacity and fault notifications.</summary>
        private long _reconcileRequestVersion;

        /// <summary>Highest request version fully processed by the coalescing worker.</summary>
        private long _reconcileObservedVersion;

        /// <summary>Completed whenever <see cref="_reconcileObservedVersion"/> advances; waiters swap in a fresh source.</summary>
        private TaskCompletionSource _reconcileVersionAdvanced =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        /// <summary>Coalescing worker pass count (test observability).</summary>
        private int _coalescingPassCount;

        /// <summary>Current in-flight coalescing passes (0 or 1 under correct operation).</summary>
        private int _coalescingConcurrent;

        /// <summary>Peak concurrent coalescing passes observed.</summary>
        private int _coalescingMaxConcurrent;

        /// <summary>Latest connection-replacement rebuild. A later replacement can overwrite it before the previous task is observed.</summary>
        private Task _replaceTask = Task.CompletedTask;

        /// <summary>Background reconcile loop. Null until start assigns it. Shutdown awaits it.</summary>
        private Task? _reconcileLoop;

        /// <summary>Versioned coalescing reconcile worker. Null until start assigns it. Shutdown awaits it.</summary>
        private Task? _coalescingWorker;

        /// <summary>One after <see cref="StartAsync"/> has entered startup. Cleared when that attempt fails.</summary>
        private int _started;

        /// <summary>Serializes publication of <see cref="_startTask"/>.</summary>
        private readonly Lock _startGate = new();

        /// <summary>In-flight or completed consumer-service start shared by early and hosted startup.</summary>
        private Task? _startTask;

        /// <summary>One after <see cref="ShutdownAsync"/> has entered shutdown.</summary>
        private int _disposed;

        /// <summary>Set under <see cref="_gate"/> once shutdown has begun. Blocks new replacement work and session publication.</summary>
        private bool _stopping;

        /// <summary>
        /// Cancellation source shared by replacement-triggered retirement calls.
        /// It remains not-cancelled during normal operation and is cancelled when shutdown budget is cancelled.
        /// Disposed only after every stop-token registration has been disposed.
        /// </summary>
        private readonly CancellationTokenSource _replacementRetirementCts = new();

        /// <summary>Stop-token registrations that cancel <see cref="_replacementRetirementCts"/>. Guarded by <see cref="_shutdownRegistrationGate"/>.</summary>
        private readonly List<CancellationTokenRegistration> _shutdownRegistrations = [];

        /// <summary>Serializes linking and releasing shutdown cancellation registrations.</summary>
        private readonly Lock _shutdownRegistrationGate = new();

        /// <summary>One after shutdown registrations are closed. Later callers do not register.</summary>
        private int _shutdownRegistrationsClosed;

        /// <summary>Shared shutdown completion. The first caller publishes it; later callers await it.</summary>
        private Task? _shutdownTask;

        /// <summary>
        /// Initializes a new consumer service.
        /// </summary>
        /// <param name="connections">Sole connection owner.</param>
        /// <param name="runtime">Validated runtime snapshot.</param>
        /// <param name="handler">Admitted-work handler.</param>
        /// <param name="publisher">Response-publish seam.</param>
        /// <param name="logger">Consumer logger.</param>
        /// <param name="catalog">Current provider snapshot. Empty when omitted.</param>
        /// <param name="capacity">Published usable NNTP capacity. Empty when omitted.</param>
        /// <param name="time">Clock for the reconcile delay. <see cref="TimeProvider.System"/> when omitted.</param>
        /// <param name="reconcileLoopBody">
        /// Optional loop body. Null reconciles membership. A thrown exception is supervised inside the same loop task.
        /// </param>
        /// <param name="quorumHealth">
        /// Quorum membership probe. When omitted, tests use <see cref="AlwaysHealthyArticleWorkQuorumHealthProbe"/>.
        /// Production DI registers <see cref="ArticleWorkQuorumManagementHealthProbe"/>.
        /// </param>
        /// <param name="retention">
        /// Retention authority for M5 availability activation on confirmed Success replies.
        /// Production DI passes the process singleton; tests may omit it.
        /// </param>
        /// <exception cref="ArgumentNullException">
        /// Thrown when <paramref name="connections"/>, <paramref name="runtime"/>, <paramref name="handler"/>,
        /// <paramref name="publisher"/>, or <paramref name="logger"/> is null.
        /// </exception>
        /// <remarks>Does not subscribe, declare topology, or start sessions. Omitted collaborators are empty stand-ins, not the host singletons.</remarks>
        internal ArticleWorkConsumerService(
            IRabbitMqService connections,
            BackFillerRuntimeOptions runtime,
            IArticleWorkHandler handler,
            IArticleWorkResponsePublisher publisher,
            ILogger<ArticleWorkConsumerService> logger,
            IBackFillerProviderCatalog? catalog = null,
            IBackboneUsableCapacityProvider? capacity = null,
            TimeProvider? time = null,
            Func<CancellationToken, Task>? reconcileLoopBody = null,
            IArticleWorkQuorumHealthProbe? quorumHealth = null,
            IArticleRetentionAuthority? retention = null)
        {
            ArgumentNullException.ThrowIfNull(connections);
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(handler);
            ArgumentNullException.ThrowIfNull(publisher);
            ArgumentNullException.ThrowIfNull(logger);
            _connections = connections;
            _runtime = runtime;
            _handler = handler;
            _publisher = publisher;
            _logger = logger;
            _catalog = catalog ?? new StaticBackFillerProviderCatalog();
            _capacity = capacity ?? new BackboneUsableCapacityState();
            _time = time ?? TimeProvider.System;
            _reconcileLoopBody = reconcileLoopBody;
            _quorumHealth = quorumHealth ?? AlwaysHealthyArticleWorkQuorumHealthProbe.Instance;
            _retention = retention;
        }

        /// <summary>
        /// Gets whether startup has been claimed, shutdown has not begun, and disposal has not been claimed.
        /// </summary>
        /// <remarks>
        /// True while <see cref="StartAsync"/> is in progress, because the start flag is set before sessions exist and is cleared only if that attempt fails.
        /// The read takes <see cref="_gate"/>.
        /// </remarks>
        public bool IsRunning
        {
            get
            {
                lock (_gate)
                {
                    return Volatile.Read(ref _started) == 1 && !_stopping && Volatile.Read(ref _disposed) == 0;
                }
            }
        }

        /// <summary>Background reconcile loop started by <see cref="StartAsync"/>. The same task continues after a fault.</summary>
        internal Task? ReconcileLoop => _reconcileLoop;

        /// <summary>Versioned coalescing reconcile worker started by <see cref="StartAsync"/>.</summary>
        internal Task? CoalescingReconcileWorker => Volatile.Read(ref _coalescingWorker);

        /// <summary>Latest requested coalescing reconcile version.</summary>
        internal long ReconcileRequestVersion => Volatile.Read(ref _reconcileRequestVersion);

        /// <summary>Highest coalescing request version the worker has finished processing.</summary>
        internal long ReconcileObservedVersion => Volatile.Read(ref _reconcileObservedVersion);

        /// <summary>Number of coalescing worker passes completed or in flight that have entered the pass body.</summary>
        internal int CoalescingReconcilePassCount => Volatile.Read(ref _coalescingPassCount);

        /// <summary>Peak concurrent coalescing reconcile passes (must remain 1).</summary>
        internal int CoalescingReconcileMaxConcurrent => Volatile.Read(ref _coalescingMaxConcurrent);

        /// <summary>
        /// Optional test seam: set before a coalescing pass enters. Signalled when the worker begins a pass.
        /// </summary>
        internal TaskCompletionSource? CoalescingPassEntered { get; set; }

        /// <summary>
        /// Optional test seam: when set, the coalescing worker awaits this before calling <see cref="ReconcileCoreAsync"/>.
        /// </summary>
        internal TaskCompletionSource? CoalescingPassHold { get; set; }

        /// <summary>
        /// Optional test seam: signalled after stop-token registrations are disposed and before owned cancellation sources are disposed.
        /// </summary>
        internal TaskCompletionSource? ShutdownRegistrationDisposedEntered { get; set; }

        /// <summary>
        /// Optional test seam: when set, shutdown awaits this after registrations are disposed and before owned cancellation sources are disposed.
        /// </summary>
        internal TaskCompletionSource? ShutdownRegistrationDisposedHold { get; set; }

        /// <summary>Unexpected faults handled inside <see cref="RunReconcileLoopAsync"/>. Shutdown cancellation is excluded.</summary>
        internal int UnexpectedReconcileFaults => Volatile.Read(ref _unexpectedReconcileFaults);

        /// <summary>How many reconcile delays the loop has armed, including the delay that follows a fault.</summary>
        internal int ReconcileWaitsStarted => Volatile.Read(ref _reconcileWaitsStarted);

        /// <summary>
        /// Consecutive infrastructure-unavailable reconcile passes. Zero after a successful membership pass.
        /// </summary>
        internal int ConsecutiveInfrastructureUnavailable =>
            Volatile.Read(ref _consecutiveInfrastructureUnavailable);

        /// <summary>Delay the loop will use for the wait it has armed or will arm next.</summary>
        internal TimeSpan CurrentReconcileDelay => TimeSpan.FromTicks(Volatile.Read(ref _reconcileDelayTicks));

        /// <summary>Gets a copy of the tracked sessions, taken under the session lock.</summary>
        /// <remarks>Intended for tests. The copy does not observe the latest dictionary changes.</remarks>
        internal IReadOnlyList<ArticleWorkConsumerSession> Sessions
        {
            get
            {
                lock (_gate)
                {
                    return [.. _sessions.Values];
                }
            }
        }

        /// <summary>
        /// Subscribes to connection replacement and capacity snapshots, reconciles sessions at once, and starts the reconciling loop.
        /// </summary>
        /// <param name="cancellationToken">
        /// Cancels the replacement-gate wait, the first reconciling, and topology declaration during that reconciling.
        /// A second call returns without waiting for an in-progress start.
        /// </param>
        /// <returns>
        /// A task that completes when the first reconciling has finished and the loop task has been stored,
        /// or immediately when start has already been entered.
        /// </returns>
        /// <remarks>
        /// On failure the subscriptions are removed, sessions started during the attempt are stopped, the start flag is cleared, and the exception propagates.
        /// The loop is not started when reconcile throws. A broker that is not ready does not throw, so the loop still starts and applies backoff on its next pass.
        /// A later call can retry.
        /// </remarks>
        public Task StartAsync(CancellationToken cancellationToken)
        {
            lock (_startGate)
            {
                if (_startTask is { IsCompleted: false })
                {
                    return _startTask.WaitAsync(cancellationToken);
                }

                if (_startTask is { IsCompletedSuccessfully: true } && Volatile.Read(ref _started) == 1)
                {
                    return _startTask;
                }

                _startTask = StartCoreAsync(cancellationToken);
                return _startTask;
            }
        }

        /// <summary>Starts consumer membership. Concurrent callers share one attempt through <see cref="StartAsync"/>.</summary>
        private async Task StartCoreAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            await _replaceGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                // Start the coalescing worker before capacity subscription so an early snapshot cannot be lost.
                // Do not run the first membership pass while holding _replaceGate: the worker also needs that gate.
                var coalescingWorker = RunCoalescingReconcileWorkerAsync(_reconcileCts.Token);
                Volatile.Write(ref _coalescingWorker, coalescingWorker);
                ArticleWorkLogMessages.ConsumerCoalescingReconcileWorkerStarted(_logger);
                _connections.ConnectionReplaced += OnConnectionReplaced;
                _capacity.SnapshotPublished += OnCapacitySnapshotPublished;
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                await FailStartAsync().ConfigureAwait(false);
                throw;
            }
            finally
            {
                _replaceGate.Release();
            }

            try
            {
                // Initial pass uses the caller's cancellation token (not only _reconcileCts) so StartAsync
                // cancellation still stops topology declaration. Later capacity/fault churn uses the worker.
                await ReconcileCoreAsync(cancellationToken).ConfigureAwait(false);
                _reconcileLoop = RunReconcileLoopAsync(_reconcileCts.Token);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                await FailStartAsync().ConfigureAwait(false);
                throw;
            }
        }

        /// <summary>Unsubscribes, stops the coalescing worker, stops sessions, and clears the start flag after a failed start.</summary>
        /// <remarks>
        /// Does not cancel <see cref="_reconcileCts"/> so a later <see cref="StartAsync"/> retry can reuse it.
        /// Clearing <see cref="_started"/> makes the coalescing worker exit after its current wait/pass.
        /// </remarks>
        private async Task FailStartAsync()
        {
            _connections.ConnectionReplaced -= OnConnectionReplaced;
            _capacity.SnapshotPublished -= OnCapacitySnapshotPublished;
            Interlocked.Exchange(ref _started, 0);
            SignalCoalescingWorker();

            var worker = Volatile.Read(ref _coalescingWorker);
            if (worker is not null)
            {
                try
                {
                    await worker.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Cancellation is the expected outcome of this wait.
                }

                Volatile.Write(ref _coalescingWorker, null);
            }

            var loop = _reconcileLoop;
            if (loop is not null)
            {
                try
                {
                    await loop.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Cancellation is the expected outcome of this wait.
                }
            }

            PublishCoalescingObservedVersion(Volatile.Read(ref _reconcileRequestVersion));
            await StopSessionsAsync(CancellationToken.None).ConfigureAwait(false);
        }

        /// <summary>Shuts the consumer host down and retires tracked sessions with <paramref name="cancellationToken"/>.</summary>
        /// <param name="cancellationToken">
        /// Linked into session retirement and into <see cref="_replacementRetirementCts"/>.
        /// This token does not cancel the replacement-gate wait or the reconcile-loop wait.
        /// </param>
        /// <returns>A task that completes when shutdown finishes. Concurrent callers await the same shutdown.</returns>
        public Task StopAsync(CancellationToken cancellationToken) =>
            ShutdownAsync(cancellationToken);

        /// <summary>
        /// Shuts the consumer host down, bounding session retirement by <see cref="BackFillerShutdownRuntimeOptions.GracePeriod"/>.
        /// </summary>
        /// <returns>A task that completes when shutdown finishes. Concurrent callers await the same shutdown.</returns>
        /// <remarks>
        /// The grace token is created here and passed to <see cref="ShutdownAsync"/>. It is not the host stop token.
        /// A caller that arrives after shutdown has started awaits that shutdown and does not register a token after registrations are closed.
        /// </remarks>
        public async ValueTask DisposeAsync()
        {
            using var grace = new CancellationTokenSource(_runtime.Shutdown.GracePeriod);
            await ShutdownAsync(grace.Token).ConfigureAwait(false);
        }

        /// <summary>Creates, keeps, or retires consume sessions to match desired membership.</summary>
        /// <param name="cancellationToken">Cancels the replacement-gate wait and the membership pass.</param>
        /// <returns>
        /// A task that completes when the pass finishes. Returns a completed task when <see cref="IsRunning"/> is false
        /// before the gate is taken or after it is acquired. Infrastructure failure is not thrown; the periodic loop
        /// reads it from <see cref="ReconcileCoreAsync"/>.
        /// </returns>
        /// <remarks>
        /// When the coalescing worker is running, advances the request version and waits until that version is observed.
        /// Otherwise runs <see cref="ReconcileCoreAsync"/> directly (pre-start / test paths).
        /// Serialized membership work still uses <see cref="_replaceGate"/> inside <see cref="ReconcileCoreAsync"/>.
        /// Callers other than the periodic loop do not change its backoff.
        /// </remarks>
        public Task ReconcileAsync(CancellationToken cancellationToken)
        {
            if (Volatile.Read(ref _coalescingWorker) is null)
            {
                return ReconcileCoreAsync(cancellationToken);
            }

            var version = RequestCoalescingReconcile();
            return WaitForCoalescingReconcileVersionAsync(version, cancellationToken);
        }

        /// <summary>
        /// Runs one membership pass and reports whether every desired consumer was started.
        /// </summary>
        /// <param name="cancellationToken">Cancels the replacement-gate wait and the membership pass.</param>
        /// <returns>
        /// <see cref="ReconcilePass.Succeeded"/> when there was nothing to start or every desired slot is running.
        /// <see cref="ReconcilePass.InfrastructureUnavailable"/> when a desired backbone could not be declared because
        /// RabbitMQ was not ready or topology declaration failed. That result is not an unexpected exception.
        /// </returns>
        private async Task<ReconcilePass> ReconcileCoreAsync(CancellationToken cancellationToken)
        {
            if (!IsRunning)
            {
                return ReconcilePass.Succeeded;
            }

            await _replaceGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                if (!IsRunning)
                {
                    return ReconcilePass.Succeeded;
                }

                return await ReconcileSessionsAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                _replaceGate.Release();
            }
        }

        /// <summary>
        /// Retires tracked sessions for <paramref name="backbone"/> whose connection number is greater than <paramref name="retainConnectionCount"/>.
        /// </summary>
        /// <param name="backbone">Provider backbone to match, ordinal ignore-case.</param>
        /// <param name="retainConnectionCount">Highest connection number to keep. Zero retires every positive slot for that backbone.</param>
        /// <param name="cancellationToken">Passed to each selected session's retirement. Disposal of the session then uses no extra budget.</param>
        /// <returns>A task that completes when each selected session has been retired and disposed of.</returns>
        /// <exception cref="ArgumentException">Thrown when <paramref name="backbone"/> is null or whitespace.</exception>
        /// <exception cref="ArgumentOutOfRangeException">Thrown when <paramref name="retainConnectionCount"/> is negative.</exception>
        /// <remarks>
        /// Sessions at or below the retained number stay tracked. Removal happens under <see cref="_gate"/>; retirement happens outside it.
        /// This method does not take <see cref="_replaceGate"/> and does not require <see cref="IsRunning"/>.
        /// </remarks>
        public async Task RetireCapacityAsync(
            string backbone,
            int retainConnectionCount,
            CancellationToken cancellationToken)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(backbone);
            ArgumentOutOfRangeException.ThrowIfNegative(retainConnectionCount);

            List<ArticleWorkConsumerSession> retire = [];
            lock (_gate)
            {
                foreach (var pair in _sessions.ToArray())
                {
                    if (!string.Equals(pair.Value.Backbone, backbone, StringComparison.OrdinalIgnoreCase)
                        || pair.Value.ConnectionNumber <= retainConnectionCount)
                    {
                        continue;
                    }

                    _sessions.Remove(pair.Key);
                    retire.Add(pair.Value);
                }
            }

            await RetireAndDisposeSessionsConcurrentlyAsync(
                    retire,
                    static (session, token) => session.BeginRetire(token),
                    cancellationToken)
                .ConfigureAwait(false);
        }

        /// <summary>
        /// Unsubscribes, stops the reconciling loop, waits for the tracked replacement, and retires every tracked session.
        /// </summary>
        /// <param name="cancellationToken">
        /// Linked into session retirement. The loop wait and the replacement-gate wait do not use this token.
        /// </param>
        /// <returns>A task that completes when sessions are stopped and shutdown handles are disposed. Concurrent callers share that task.</returns>
        /// <remarks>
        /// Sets <see cref="_stopping"/> before waiting. <see cref="OperationCanceledException"/> from the reconciling loop is swallowed.
        /// Unexpected loop faults are contained by the loop and do not fault this wait. A faulted replacement task is logged with its message, and shutdown continues.
        /// Stop-token registrations are disposed before <see cref="_replacementRetirementCts"/> so a callback cannot cancel a disposed source.
        /// </remarks>
        private Task ShutdownAsync(CancellationToken cancellationToken)
        {
            var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            if (Interlocked.CompareExchange(ref _shutdownTask, gate.Task, null) is { } existing)
            {
                LinkShutdownCancellation(cancellationToken);
                return existing;
            }

            return RunOwnerShutdownAsync(gate, cancellationToken);
        }

        /// <summary>Runs the single shutdown and completes <paramref name="gate"/> for concurrent callers.</summary>
        private async Task RunOwnerShutdownAsync(TaskCompletionSource gate, CancellationToken cancellationToken)
        {
            try
            {
                LinkShutdownCancellation(cancellationToken);
                await ShutdownCoreAsync(cancellationToken).ConfigureAwait(false);
                gate.TrySetResult();
            }
            // codeql[cs/catch-of-all-exceptions] Concurrent callers wait on gate; a fault must complete that wait and still propagate.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                gate.TrySetException(ex);
                throw;
            }
        }

        /// <summary>Links <paramref name="cancellationToken"/> so its cancellation cancels replacement and session retirement.</summary>
        /// <remarks>A token that cannot be cancelled is ignored. After registrations are closed, the call does not register.</remarks>
        private void LinkShutdownCancellation(CancellationToken cancellationToken)
        {
            if (!cancellationToken.CanBeCanceled)
            {
                return;
            }

            lock (_shutdownRegistrationGate)
            {
                if (_shutdownRegistrationsClosed != 0)
                {
                    return;
                }

                _shutdownRegistrations.Add(cancellationToken.Register(
                    static state => ((ArticleWorkConsumerService)state!).CancelReplacementRetirement(),
                    this));
            }
        }

        /// <summary>Cancels replacement retirement. Invoked only while the caller's registration is still alive.</summary>
        private void CancelReplacementRetirement() => _replacementRetirementCts.Cancel();

        /// <summary>
        /// Disposes stop-token registrations and waits for an in-flight callback before owned sources are disposed.
        /// </summary>
        private void ReleaseShutdownRegistrations()
        {
            CancellationTokenRegistration[] registrations;
            lock (_shutdownRegistrationGate)
            {
                _shutdownRegistrationsClosed = 1;
                registrations = [.. _shutdownRegistrations];
                _shutdownRegistrations.Clear();
            }

            foreach (var registration in registrations)
            {
                registration.Dispose();
            }
        }

        /// <summary>Shutdown body owned by the first caller.</summary>
        private async Task ShutdownCoreAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            lock (_gate)
            {
                _stopping = true;
            }

            _connections.ConnectionReplaced -= OnConnectionReplaced;
            _capacity.SnapshotPublished -= OnCapacitySnapshotPublished;
            await _reconcileCts.CancelAsync().ConfigureAwait(false);
            // Unblock a worker parked on the coalesce signal so cancellation can complete.
            SignalCoalescingWorker();

            var loop = _reconcileLoop;
            if (loop is not null)
            {
                try
                {
                    await loop.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    ShutdownObservations.Canceled(_logger, "article-work reconcile loop");
                }
            }

            var coalescingWorker = Volatile.Read(ref _coalescingWorker);
            if (coalescingWorker is not null)
            {
                try
                {
                    await coalescingWorker.ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    ShutdownObservations.Canceled(_logger, "article-work coalescing reconcile worker");
                }

                ArticleWorkLogMessages.ConsumerCoalescingReconcileWorkerStopped(_logger);
                Volatile.Write(ref _coalescingWorker, null);
            }

            // Wake ReconcileAsync waiters that requested a version the cancelled worker will never observe.
            PublishCoalescingObservedVersion(Volatile.Read(ref _reconcileRequestVersion));

            Task replace;
            lock (_gate)
            {
                replace = _replaceTask;
            }

            try
            {
                await replace.ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] A background reconcile or replacement failure must be logged without faulting an unobserved task.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ArticleWorkLogMessages.ConsumerReplaceFailed(_logger, ex.Message);
            }

            var gateAcquired = false;
            try
            {
                await _replaceGate.WaitAsync(CancellationToken.None).ConfigureAwait(false);
                gateAcquired = true;
                using var sessionShutdown = CancellationTokenSource.CreateLinkedTokenSource(
                    cancellationToken,
                    _replacementRetirementCts.Token);
                await StopSessionsAsync(sessionShutdown.Token).ConfigureAwait(false);
            }
            finally
            {
                if (gateAcquired)
                {
                    _replaceGate.Release();
                }

                ReleaseShutdownRegistrations();
                ShutdownRegistrationDisposedEntered?.TrySetResult();
                if (ShutdownRegistrationDisposedHold is { } hold)
                {
                    await hold.Task.ConfigureAwait(false);
                }

                DisposeShutdownHandles();
            }
        }

        /// <summary>Releases the replacement gate and the reconcile cancellation sources after registrations are gone.</summary>
        private void DisposeShutdownHandles()
        {
            _replaceGate.Dispose();
            _coalesceSignal.Writer.TryComplete();
            _reconcileCts.Dispose();
            _replacementRetirementCts.Dispose();
        }

        /// <summary>
        /// Waits, then reconciles, until <paramref name="cancellationToken"/> is cancelled.
        /// An unexpected exception is logged and the same task waits again with bounded backoff.
        /// </summary>
        /// <param name="cancellationToken">Loop cancellation, owned by <see cref="_reconcileCts"/>.</param>
        /// <returns>A task that completes when shutdown cancels the delay or a reconciling. Other exceptions do not end the loop.</returns>
        private async Task RunReconcileLoopAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    Interlocked.Increment(ref _reconcileWaitsStarted);
                    await Task.Delay(CurrentReconcileDelay, _time, cancellationToken).ConfigureAwait(false);
                    try
                    {
                        if (_reconcileLoopBody is null)
                        {
                            var pass = await ReconcileCoreAsync(cancellationToken).ConfigureAwait(false);
                            if (pass == ReconcilePass.Succeeded)
                            {
                                Volatile.Write(ref _reconcileDelayTicks, ReconcileInterval.Ticks);
                            }
                            else
                            {
                                ArticleWorkLogMessages.ConsumerReconcileFailed(
                                    _logger,
                                    "provider topology is not ready");
                                IncreaseReconcileDelay();
                            }
                        }
                        else
                        {
                            await _reconcileLoopBody(cancellationToken).ConfigureAwait(false);
                            Volatile.Write(ref _reconcileDelayTicks, ReconcileInterval.Ticks);
                        }
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        throw;
                    }
                    // codeql[cs/catch-of-all-exceptions] A reconcile fault must stay inside this loop so membership recovery continues.
                    catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                    {
                        Interlocked.Increment(ref _unexpectedReconcileFaults);
                        ArticleWorkLogMessages.ConsumerReconcileFailed(_logger, ex.Message);
                        IncreaseReconcileDelay();
                    }
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                ShutdownObservations.Canceled(_logger, "article-work periodic reconcile");
            }
        }

        /// <summary>Doubles the reconcile delay up to <see cref="ReconcileBackoffCap"/>.</summary>
        private void IncreaseReconcileDelay()
        {
            var current = Volatile.Read(ref _reconcileDelayTicks);
            var doubled = current > (ReconcileBackoffCap.Ticks / 2)
                ? ReconcileBackoffCap.Ticks
                : current * 2;
            if (doubled > ReconcileBackoffCap.Ticks)
            {
                doubled = ReconcileBackoffCap.Ticks;
            }

            Volatile.Write(ref _reconcileDelayTicks, doubled);
        }

        /// <summary>Requests a coalesced membership pass when a usable-capacity snapshot is published.</summary>
        /// <param name="sender">Event sender. Not used.</param>
        /// <param name="eventArgs">Empty snapshot notice. Not used.</param>
        /// <remarks>
        /// Advances the coalescing request version only. Does not mint a fire-and-forget reconcile task (M3).
        /// The worker reads the latest published capacity state when it runs.
        /// </remarks>
        private void OnCapacitySnapshotPublished(object? sender, EventArgs eventArgs) =>
            RequestCoalescingReconcile();

        /// <summary>
        /// Requests a coalesced membership pass after a running session reports an unexpected channel fault.
        /// Does not open a new AMQP connection.
        /// </summary>
        private void OnSessionChannelFaulted() =>
            RequestCoalescingReconcile();

        /// <summary>
        /// Returns whether a tracked session still owns an open broker consumer.
        /// </summary>
        /// <param name="session">Tracked session candidate.</param>
        /// <returns>
        /// <see langword="true"/> when the session is <see cref="ArticleWorkConsumerState.Running"/>
        /// and its consume channel reports itself open.
        /// </returns>
        /// <remarks>
        /// Session lifecycle and channel openness are distinct: a faulted session must reach
        /// <see cref="ArticleWorkConsumerState.Retiring"/> (or later) before reconcile notification so that
        /// this check rejects it even when the channel still reports open (M2). A closed channel alone also
        /// makes a still-<see cref="ArticleWorkConsumerState.Running"/> session unhealthy.
        /// </remarks>
        private static bool IsHealthyRunningSession(ArticleWorkConsumerSession session) =>
            session.State == ArticleWorkConsumerState.Running
            && session.Channel is { IsOpen: true };

        /// <summary>
        /// Records a topology/quorum unavailability pass and logs desired capacity versus healthy consumers.
        /// Does not change fail-closed membership policy.
        /// </summary>
        /// <param name="desiredSlotCount">Slots desired at the start of this reconcile pass.</param>
        private void ObserveInfrastructureUnavailable(int desiredSlotCount)
        {
            var streak = Interlocked.Increment(ref _consecutiveInfrastructureUnavailable);
            int healthy;
            lock (_gate)
            {
                healthy = _sessions.Values.Count(IsHealthyRunningSession);
            }

            ArticleWorkLogMessages.ConsumerInfrastructureUnavailable(
                _logger,
                desiredSlotCount,
                healthy,
                streak);
        }

        /// <summary>
        /// Clears a prior infrastructure-unavailable streak after a successful membership pass.
        /// </summary>
        /// <param name="desiredSlotCount">Slots desired at the start of the recovering pass.</param>
        private void ObserveInfrastructureRecovered(int desiredSlotCount)
        {
            var prior = Interlocked.Exchange(ref _consecutiveInfrastructureUnavailable, 0);
            if (prior <= 0)
            {
                return;
            }

            ArticleWorkLogMessages.ConsumerInfrastructureRecovered(_logger, desiredSlotCount, prior);
        }

        /// <summary>
        /// Advances the coalescing reconcile request version and wakes the single worker when requests are accepted.
        /// </summary>
        /// <returns>The published request version, or the current version when requests are not accepted.</returns>
        private long RequestCoalescingReconcile()
        {
            if (!AcceptsCoalescingReconcileRequests())
            {
                return Volatile.Read(ref _reconcileRequestVersion);
            }

            var version = Interlocked.Increment(ref _reconcileRequestVersion);
            SignalCoalescingWorker();
            return version;
        }

        /// <summary>
        /// Queues one coalescing wake. A wake that is already queued is left in place.
        /// The request version, not the number of wakes, records how many notifications arrived.
        /// </summary>
        private void SignalCoalescingWorker() => _coalesceSignal.Writer.TryWrite(0);

        /// <summary>Whether capacity/fault notifications may advance the coalescing request version.</summary>
        private bool AcceptsCoalescingReconcileRequests()
        {
            lock (_gate)
            {
                return Volatile.Read(ref _started) == 1
                    && !_stopping
                    && Volatile.Read(ref _disposed) == 0
                    && Volatile.Read(ref _coalescingWorker) is not null;
            }
        }

        /// <summary>
        /// Single versioned coalescing worker for capacity and channel-fault membership requests.
        /// </summary>
        /// <param name="cancellationToken">Shutdown cancellation from <see cref="_reconcileCts"/>.</param>
        private async Task RunCoalescingReconcileWorkerAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested && Volatile.Read(ref _started) == 1)
                {
                    while (Volatile.Read(ref _started) == 1 && !cancellationToken.IsCancellationRequested)
                    {
                        var target = Volatile.Read(ref _reconcileRequestVersion);
                        if (target <= Volatile.Read(ref _reconcileObservedVersion))
                        {
                            break;
                        }

                        await RunCoalescingReconcilePassAsync(target, cancellationToken).ConfigureAwait(false);
                    }

                    if (cancellationToken.IsCancellationRequested || Volatile.Read(ref _started) != 1)
                    {
                        break;
                    }

                    try
                    {
                        if (!await _coalesceSignal.Reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
                        {
                            break;
                        }

                        _coalesceSignal.Reader.TryRead(out _);
                    }
                    catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                    {
                        break;
                    }
                }
            }
            // codeql[cs/catch-of-all-exceptions] The coalescing worker must log unexpected faults without faulting an unobserved task.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex) && ex is not OperationCanceledException)
            {
                ArticleWorkLogMessages.ConsumerCoalescingReconcileWorkerFaulted(_logger, ex.Message);
                throw;
            }
        }

        /// <summary>Runs one coalesced membership pass targeting at least <paramref name="targetVersion"/>.</summary>
        private async Task RunCoalescingReconcilePassAsync(long targetVersion, CancellationToken cancellationToken)
        {
            var concurrent = Interlocked.Increment(ref _coalescingConcurrent);
            UpdateMaxConcurrent(concurrent);
            Interlocked.Increment(ref _coalescingPassCount);
            CoalescingPassEntered?.TrySetResult();
            try
            {
                var hold = CoalescingPassHold;
                if (hold is not null)
                {
                    await hold.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                }

                ArticleWorkLogMessages.ConsumerCoalescingReconcilePassStarted(_logger, targetVersion);
                try
                {
                    await ReconcileCoreAsync(cancellationToken).ConfigureAwait(false);
                }
                // codeql[cs/catch-of-all-exceptions] A coalesced pass failure is logged; a later version can still schedule work.
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex) && ex is not OperationCanceledException)
                {
                    ArticleWorkLogMessages.ConsumerReplaceFailed(_logger, ex.Message);
                }

                PublishCoalescingObservedVersion(targetVersion);
                ArticleWorkLogMessages.ConsumerCoalescingReconcilePassCompleted(
                    _logger,
                    targetVersion,
                    Volatile.Read(ref _reconcileRequestVersion));
            }
            finally
            {
                Interlocked.Decrement(ref _coalescingConcurrent);
            }
        }

        /// <summary>Publishes <paramref name="version"/> as observed when it advances the watermark, then wakes waiters.</summary>
        private void PublishCoalescingObservedVersion(long version)
        {
            while (true)
            {
                var observed = Volatile.Read(ref _reconcileObservedVersion);
                if (observed >= version)
                {
                    break;
                }

                if (Interlocked.CompareExchange(ref _reconcileObservedVersion, version, observed) == observed)
                {
                    break;
                }
            }

            var previous = Interlocked.Exchange(
                ref _reconcileVersionAdvanced,
                new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously));
            previous.TrySetResult();
        }

        /// <summary>Waits until the coalescing worker has observed at least <paramref name="version"/>.</summary>
        private async Task WaitForCoalescingReconcileVersionAsync(long version, CancellationToken cancellationToken)
        {
            while (Volatile.Read(ref _reconcileObservedVersion) < version)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (Volatile.Read(ref _started) != 1 || Volatile.Read(ref _disposed) == 1)
                {
                    return;
                }

                var wait = Volatile.Read(ref _reconcileVersionAdvanced).Task;
                if (Volatile.Read(ref _reconcileObservedVersion) >= version)
                {
                    return;
                }

                await wait.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
        }

        private void UpdateMaxConcurrent(int concurrent)
        {
            while (true)
            {
                var max = Volatile.Read(ref _coalescingMaxConcurrent);
                if (concurrent <= max)
                {
                    return;
                }

                if (Interlocked.CompareExchange(ref _coalescingMaxConcurrent, concurrent, max) == max)
                {
                    return;
                }
            }
        }

        /// <summary>
        /// Retires sessions that are no longer desired, declares topology for backbones that still need consumers, and starts the missing slots.
        /// </summary>
        /// <param name="cancellationToken">
        /// Cancels retirement of stale sessions, topology declaration, and each new session start.
        /// </param>
        /// <returns>
        /// <see cref="ReconcilePass.Succeeded"/> when no slot was desired or every desired slot was started.
        /// <see cref="ReconcilePass.InfrastructureUnavailable"/> when at least one desired backbone had no ready topology.
        /// Sessions whose topology did declare are still started.
        /// </returns>
        /// <remarks>
        /// A tracked running session whose key is still desired and whose consume channel is open is kept.
        /// Any other tracked session is removed and retired, including a Running session whose channel is closed.
        /// A desired key with no healthy tracked session is started. Prefetch is the configured positive count, otherwise 1.
        /// Sessions started in one pass share a new pipeline. A start failure disposes sessions started in that pass and propagates; they are not tracked.
        /// If shutdown is set before publication, those new sessions are disposed of instead of tracked.
        /// No desired slots is success. A desired slot whose topology is not ready is not success and does not log completion.
        /// </remarks>
        private async Task<ReconcilePass> ReconcileSessionsAsync(CancellationToken cancellationToken)
        {
            var pipeline = new ArticleWorkDeliveryPipeline(
                _handler,
                _publisher,
                _runtime.RabbitMq.WorkRequestMaxPayloadBytes,
                _runtime.RabbitMq.DeliveryLimit,
                treatMissingRedeliveryCountAsExhausted: _runtime.RabbitMq.QueueTopology.RequiresQuorumHealth,
                logger: _logger,
                retention: _retention);
            var prefetch = _runtime.RabbitMq.ConsumerPrefetchCount is { } configured and > 0
                ? configured
                : (ushort)1;

            var desired = BuildDesiredSessions();
            var desiredSlotCount = desired.Count;
            var started = new List<ArticleWorkConsumerSession>();
            List<ArticleWorkConsumerSession> stale = [];
            HashSet<ArticleWorkConsumerSession> stalled = [];
            lock (_gate)
            {
                foreach (var pair in _sessions.ToArray())
                {
                    if (desired.ContainsKey(pair.Key) && IsHealthyRunningSession(pair.Value))
                    {
                        if (pair.Value.IsActiveProcessingStalled(ProcessingStallThreshold))
                        {
                            ArticleWorkLogMessages.ConsumerProcessingStalled(
                                _logger,
                                pair.Value.Backbone,
                                pair.Value.Generation,
                                pair.Value.ActiveCount,
                                ProcessingStallThreshold);
                            _sessions.Remove(pair.Key);
                            stale.Add(pair.Value);
                            stalled.Add(pair.Value);
                            continue;
                        }

                        desired.Remove(pair.Key);
                        continue;
                    }

                    _sessions.Remove(pair.Key);
                    stale.Add(pair.Value);
                }
            }

            var replacedBackbones = new HashSet<string>(
                stale.Select(static session => session.Backbone),
                StringComparer.OrdinalIgnoreCase);

            await RetireAndDisposeSessionsConcurrentlyAsync(
                    stale,
                    (session, token) => stalled.Contains(session)
                        ? session.BeginRetireForRecovery(token)
                        : session.BeginRetire(token),
                    cancellationToken)
                .ConfigureAwait(false);

            var infrastructureUnavailable = false;
            if (desired.Count > 0)
            {
                var requestedBackbones = desired.Values
                    .Select(static item => item.Backbone)
                    .ToHashSet(StringComparer.OrdinalIgnoreCase);
                var readyBackbones = await EnsureProviderTopologyAsync(
                        requestedBackbones,
                        cancellationToken)
                    .ConfigureAwait(false);
                infrastructureUnavailable = requestedBackbones.Any(backbone => !readyBackbones.Contains(backbone));
                if (readyBackbones.Count == 0)
                {
                    ObserveInfrastructureUnavailable(desiredSlotCount);
                    return ReconcilePass.InfrastructureUnavailable;
                }

                foreach (var pair in desired.ToArray().Where(pair => !readyBackbones.Contains(pair.Value.Backbone)))
                {
                    desired.Remove(pair.Key);
                }
            }

            var consumerFailures = 0;
            var bound = Math.Max(1, _runtime.Nntp.MaxConcurrentSessionEstablishments);
            using var consumerGate = new SemaphoreSlim(bound, bound);
            var identities = InterleaveDesiredConsumers(desired.Values);
            var starts = new Task[identities.Length];
            for (var i = 0; i < identities.Length; i++)
            {
                starts[i] = StartDesiredConsumerAsync(identities[i]);
            }

            await Task.WhenAll(starts).ConfigureAwait(false);

            lock (_gate)
            {
                if (_stopping)
                {
                    stale = [.. started];
                    foreach (var session in stale)
                    {
                        if (_sessions.TryGetValue(session.SessionKey, out var tracked) && ReferenceEquals(tracked, session))
                        {
                            _sessions.Remove(session.SessionKey);
                        }
                    }
                }
                else
                {
                    stale = [];
                }
            }

            foreach (var session in stale)
            {
                await session.DisposeAsync().ConfigureAwait(false);
            }

            if (consumerFailures > 0)
            {
                infrastructureUnavailable = true;
            }

            async Task StartDesiredConsumerAsync(DesiredConsumer identity)
            {
                await consumerGate.WaitAsync(cancellationToken).ConfigureAwait(false);
                ArticleWorkConsumerSession? session = null;
                try
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    session = new ArticleWorkConsumerSession(
                        identity.Backbone,
                        prefetch,
                        pipeline,
                        _connections,
                        _logger,
                        _runtime.Shutdown,
                        identity.ConnectionNumber,
                        identity.ConnectionLimit,
                        _time)
                    {
                        UnexpectedChannelFault = OnSessionChannelFaulted,
                    };
                    AdjustConsumerCount(_startingConsumers, identity.Backbone, 1);
                    BackFillerStartupProgress.BeginRabbitMqInitialization();
                    try
                    {
                        await session.StartAsync(cancellationToken).ConfigureAwait(false);
                    }
                    finally
                    {
                        BackFillerStartupProgress.EndRabbitMqInitialization();
                        AdjustConsumerCount(_startingConsumers, identity.Backbone, -1);
                    }

                    var publish = false;
                    lock (_gate)
                    {
                        if (!_stopping)
                        {
                            _sessions[session.SessionKey] = session;
                            started.Add(session);
                            publish = true;
                        }
                    }

                    if (!publish)
                    {
                        await session.DisposeAsync().ConfigureAwait(false);
                        return;
                    }

                    BackFillerStartupProgress.NoteConsumerReady();
                    if (replacedBackbones.Contains(session.Backbone))
                    {
                        BackFillerPrometheusMetrics.Current.RecordRabbitMqChannelRecovery(session.Backbone);
                    }
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    if (session is not null)
                    {
                        lock (_gate)
                        {
                            if (_sessions.TryGetValue(session.SessionKey, out var tracked) && ReferenceEquals(tracked, session))
                            {
                                _sessions.Remove(session.SessionKey);
                                started.Remove(session);
                            }
                        }

                        await session.DisposeAsync().ConfigureAwait(false);
                    }

                    throw;
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    Interlocked.Increment(ref consumerFailures);
                    AdjustConsumerCount(_failedConsumers, identity.Backbone, 1);
                    if (session is not null)
                    {
                        lock (_gate)
                        {
                            if (_sessions.TryGetValue(session.SessionKey, out var tracked) && ReferenceEquals(tracked, session))
                            {
                                _sessions.Remove(session.SessionKey);
                                started.Remove(session);
                            }
                        }

                        await session.DisposeAsync().ConfigureAwait(false);
                    }

                    ArticleWorkLogMessages.ConsumerReplaceFailed(_logger, ex.Message);
                }
                finally
                {
                    consumerGate.Release();
                }
            }

            if (infrastructureUnavailable)
            {
                ObserveInfrastructureUnavailable(desiredSlotCount);
                return ReconcilePass.InfrastructureUnavailable;
            }

            ObserveInfrastructureRecovered(desiredSlotCount);
            var consumerAccounting = CaptureConsumerAccounting();
            ArticleWorkLogMessages.ConsumerReconcileCompleted(
                _logger,
                consumerAccounting.Desired,
                consumerAccounting.Starting,
                consumerAccounting.Running,
                consumerAccounting.Failed);
            PublishConsumerAccounting();
            return ReconcilePass.Succeeded;
        }

        private void AdjustConsumerCount(Dictionary<string, int> counts, string backbone, int delta)
        {
            lock (_gate)
            {
                counts.TryGetValue(backbone, out var current);
                counts[backbone] = Math.Max(0, current + delta);
            }
        }

        /// <summary>Reads aggregate Article Work consumer-channel accounting.</summary>
        internal ArticleWorkConsumerAccounting CaptureConsumerAccounting()
        {
            var desired = 0;
            var starting = 0;
            var running = 0;
            var failed = 0;
            foreach (var provider in _catalog.Providers)
            {
                var accounting = CaptureConsumerAccounting(provider.Backbone);
                desired += accounting.Desired;
                starting += accounting.Starting;
                running += accounting.Running;
                failed += accounting.Failed;
            }

            return new ArticleWorkConsumerAccounting(desired, starting, running, failed);
        }

        /// <summary>Reads Article Work consumer-channel accounting for <paramref name="backbone"/>.</summary>
        internal ArticleWorkConsumerAccounting CaptureConsumerAccounting(string backbone)
        {
            var desired = 0;
            foreach (var provider in _catalog.Providers)
            {
                if (provider.MaxSessions > 0
                    && string.Equals(provider.Backbone, backbone, StringComparison.OrdinalIgnoreCase)
                    && _capacity.HasUsableCapacityForBackbone(provider.Backbone))
                {
                    desired = provider.MaxSessions;
                    break;
                }
            }

            lock (_gate)
            {
                var running = 0;
                foreach (var session in _sessions.Values)
                {
                    if (string.Equals(session.Backbone, backbone, StringComparison.OrdinalIgnoreCase)
                        && session.State == ArticleWorkConsumerState.Running)
                    {
                        running++;
                    }
                }

                _startingConsumers.TryGetValue(backbone, out var starting);
                _failedConsumers.TryGetValue(backbone, out var failed);
                return new ArticleWorkConsumerAccounting(desired, starting, running, failed);
            }
        }

        private void PublishConsumerAccounting()
        {
            foreach (var provider in _catalog.Providers)
            {
                var accounting = CaptureConsumerAccounting(provider.Backbone);
                ArticleWorkLogMessages.ConsumerAccounting(
                    _logger,
                    provider.Backbone,
                    accounting.Desired,
                    accounting.Starting,
                    accounting.Running,
                    accounting.Failed);
                BackFillerPrometheusMetrics.Current.SetConsumerAccounting(
                    provider.Backbone,
                    accounting.Desired,
                    accounting.Starting,
                    accounting.Running,
                    accounting.Failed);
            }
        }

        /// <summary>
        /// Orders desired consumer channels so successive starts rotate across backbones.
        /// </summary>
        private static DesiredConsumer[] InterleaveDesiredConsumers(IEnumerable<DesiredConsumer> desired)
        {
            var groups = desired
                .GroupBy(static item => item.Backbone, StringComparer.OrdinalIgnoreCase)
                .OrderBy(static group => group.Key, StringComparer.OrdinalIgnoreCase)
                .Select(static group => new Queue<DesiredConsumer>(group.OrderBy(static item => item.ConnectionNumber)))
                .ToList();
            var interleaved = new List<DesiredConsumer>();
            while (groups.Count > 0)
            {
                for (var i = groups.Count - 1; i >= 0; i--)
                {
                    if (groups[i].Count == 0)
                    {
                        groups.RemoveAt(i);
                    }
                }

                foreach (var group in groups)
                {
                    if (group.Count > 0)
                    {
                        interleaved.Add(group.Dequeue());
                    }
                }
            }

            return [.. interleaved];
        }

        /// <summary>Result of one membership pass for the periodic reconcile loop.</summary>
        private enum ReconcilePass
        {
            /// <summary>Every desired consumer is running, or no consumer was desired.</summary>
            Succeeded,

            /// <summary>At least one desired backbone could not be declared. The periodic loop keeps its backoff.</summary>
            InfrastructureUnavailable,
        }

        /// <summary>
        /// Declares durable Hosts-derived classic or quorum fanout topology for each backbone that is about to receive
        /// consumers. Topology is never deleted when capacity later drops to zero.
        /// </summary>
        /// <param name="backbones">Backbones that still need consumers. Blank names are ignored. Comparison is ordinal ignore-case.</param>
        /// <param name="cancellationToken">Cancels channel creation and each declaration. Cancellation propagates.</param>
        /// <returns>
        /// Backbones whose declaration succeeded and, when quorum topology is selected, whose Management-plane
        /// membership verification also succeeded. Classic single-host topology becomes ready after successful declaration.
        /// Empty when there is nothing to declare, the connection is not ready, every declaration failed,
        /// or (for quorum) membership could not be verified as healthy.
        /// </returns>
        /// <remarks>
        /// Declarations reuse one manual-ack channel while it remains open. A failed declaration disposes that channel
        /// before the next backbone is attempted, because RabbitMQ closes the channel on broker-side declare failures
        /// such as <c>PRECONDITION_FAILED</c>. A later backbone therefore never reuses an unusable channel.
        /// For quorum topology, successful declaration alone does not mark a backbone ready; Management-plane membership
        /// must also be healthy. Classic topology does not call the quorum Management probe.
        /// The connection generation is rechecked before each channel open. <see cref="OperationCanceledException"/> is not logged.
        /// </remarks>
        private async Task<HashSet<string>> EnsureProviderTopologyAsync(
            IEnumerable<string> backbones,
            CancellationToken cancellationToken)
        {
            var ready = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            var unique = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var backbone in backbones.Where(candidate => !string.IsNullOrWhiteSpace(candidate)))
            {
                unique.Add(backbone);
            }

            if (unique.Count == 0)
            {
                return ready;
            }

            if (!_connections.TryGetCurrent(out _))
            {
                var topology = _runtime.RabbitMq.QueueTopology;
                foreach (var backbone in unique)
                {
                    ArticleWorkLogMessages.ProviderTopologyDeclareFailed(
                        _logger,
                        backbone,
                        BackFillerRabbitMqTopology.ComposeProviderEntity(backbone),
                        topology.Kind.ToString(),
                        topology.ConfiguredHostCount,
                        "RabbitMQ connection is not ready for topology declaration.");
                }

                return ready;
            }

            IRabbitMqManualAckChannel? channel = null;
            try
            {
                foreach (var backbone in unique.OrderBy(static name => name, StringComparer.OrdinalIgnoreCase))
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    var queue = BackFillerRabbitMqTopology.ComposeProviderEntity(backbone);
                    try
                    {
                        channel = await EnsureOpenTopologyChannelAsync(channel, cancellationToken)
                            .ConfigureAwait(false);
                        if (channel is null)
                        {
                            var notReadyTopology = _runtime.RabbitMq.QueueTopology;
                            ArticleWorkLogMessages.ProviderTopologyDeclareFailed(
                                _logger,
                                backbone,
                                queue,
                                notReadyTopology.Kind.ToString(),
                                notReadyTopology.ConfiguredHostCount,
                                "RabbitMQ connection is not ready for topology declaration.");
                            continue;
                        }

                        await BackFillerArticleWorkTopology
                            .DeclareProviderEndpointAsync(channel, backbone, _runtime, cancellationToken)
                            .ConfigureAwait(false);
                        var topology = _runtime.RabbitMq.QueueTopology;
                        ArticleWorkLogMessages.ProviderTopologyDeclared(
                            _logger,
                            backbone,
                            queue,
                            topology.Kind.ToString(),
                            topology.ConfiguredHostCount);
                        if (!topology.RequiresQuorumHealth)
                        {
                            ArticleWorkLogMessages.ClassicTopologyNotForProduction(
                                _logger,
                                backbone,
                                queue,
                                topology.ConfiguredHostCount);
                            ready.Add(backbone);
                            continue;
                        }

                        var health = await _quorumHealth
                            .InspectAsync(queue, topology.QuorumInitialGroupSize!.Value, cancellationToken)
                            .ConfigureAwait(false);
                        LogQuorumHealthTransition(backbone, queue, health);
                        if (health.Kind == ArticleWorkQuorumHealthKind.Healthy)
                        {
                            ready.Add(backbone);
                        }
                    }
                    catch (Exception ex) when (ex is not OperationCanceledException)
                    {
                        var topology = _runtime.RabbitMq.QueueTopology;
                        ArticleWorkLogMessages.ProviderTopologyDeclareFailed(
                            _logger,
                            backbone,
                            queue,
                            topology.Kind.ToString(),
                            topology.ConfiguredHostCount,
                            FormatTopologyDeclareFailure(ex));
                        channel = await DisposeTopologyChannelAsync(channel).ConfigureAwait(false);
                    }
                }
            }
            finally
            {
                _ = await DisposeTopologyChannelAsync(channel).ConfigureAwait(false);
            }

            return ready;
        }

        /// <summary>
        /// Returns <paramref name="channel"/> when it is still open; otherwise disposes it and opens a new channel on the current generation.
        /// </summary>
        /// <param name="channel">Previous topology channel, or <see langword="null"/>.</param>
        /// <param name="cancellationToken">Cancels channel creation.</param>
        /// <returns>
        /// An open manual-ack channel, or <see langword="null"/> when no current connection is available.
        /// </returns>
        private async Task<IRabbitMqManualAckChannel?> EnsureOpenTopologyChannelAsync(
            IRabbitMqManualAckChannel? channel,
            CancellationToken cancellationToken)
        {
            if (channel is { IsOpen: true })
            {
                return channel;
            }

            _ = await DisposeTopologyChannelAsync(channel).ConfigureAwait(false);
            if (!_connections.TryGetCurrent(out var handle) || !handle.IsCurrent)
            {
                return null;
            }

            return await handle.Connection
                .CreateManualAckChannelAsync(handle.Generation, cancellationToken)
                .ConfigureAwait(false);
        }

        /// <summary>Disposes <paramref name="channel"/> when non-null and returns <see langword="null"/>.</summary>
        /// <param name="channel">Topology channel to release.</param>
        /// <returns><see langword="null"/> so the caller can clear its local handle.</returns>
        private static async Task<IRabbitMqManualAckChannel?> DisposeTopologyChannelAsync(
            IRabbitMqManualAckChannel? channel)
        {
            if (channel is not null)
            {
                await channel.DisposeAsync().ConfigureAwait(false);
            }

            return null;
        }

        /// <summary>
        /// Logs quorum membership only when the classification changes for <paramref name="backbone"/>.
        /// </summary>
        /// <param name="backbone">Provider backbone label.</param>
        /// <param name="queue">Provider queue name.</param>
        /// <param name="health">Latest membership observation.</param>
        private void LogQuorumHealthTransition(
            string backbone,
            string queue,
            ArticleWorkQuorumHealthResult health)
        {
            lock (_gate)
            {
                if (_lastQuorumHealthKind.TryGetValue(backbone, out var previous) && previous == health.Kind)
                {
                    return;
                }

                _lastQuorumHealthKind[backbone] = health.Kind;
            }

            if (health.Kind == ArticleWorkQuorumHealthKind.Healthy)
            {
                ArticleWorkLogMessages.QuorumMembershipHealthy(
                    _logger,
                    backbone,
                    queue,
                    health.RequiredMembers,
                    health.ObservedMembers ?? -1,
                    health.OnlineMembers ?? -1);
                return;
            }

            ArticleWorkLogMessages.QuorumMembershipNotReady(
                _logger,
                backbone,
                queue,
                health.Kind,
                health.RequiredMembers,
                health.ObservedMembers ?? -1,
                health.OnlineMembers ?? -1,
                health.Reason);
        }

        /// <summary>
        /// Formats a topology declaration failure, preferring structured AMQP shutdown details when present.
        /// </summary>
        /// <param name="exception">Failure from channel creation or declare/bind.</param>
        /// <returns>Stable log text that includes reply code and text for broker channel closes.</returns>
        private static string FormatTopologyDeclareFailure(Exception exception)
        {
            if (exception is OperationInterruptedException interrupted
                && interrupted.ShutdownReason is { } interruptedShutdown)
            {
                return FormatAmqpShutdownFailure(interruptedShutdown, interrupted.Message);
            }

            if (exception is AlreadyClosedException alreadyClosed
                && alreadyClosed.ShutdownReason is { } closedShutdown)
            {
                return FormatAmqpShutdownFailure(closedShutdown, alreadyClosed.Message);
            }

            return exception.Message;
        }

        /// <summary>Formats broker channel-close metadata without credentials or payload bytes.</summary>
        /// <param name="shutdown">Client shutdown details from the failed RPC.</param>
        /// <param name="fallbackMessage">Exception message appended for context.</param>
        /// <returns>Log text including reply code, reply text, and initiator.</returns>
        private static string FormatAmqpShutdownFailure(
            RabbitMQ.Client.Events.ShutdownEventArgs shutdown,
            string fallbackMessage)
        {
            var replyText = string.IsNullOrWhiteSpace(shutdown.ReplyText)
                ? "(none)"
                : shutdown.ReplyText;
            return $"AMQP channel closed replyCode={shutdown.ReplyCode} text={replyText} initiator={shutdown.Initiator}: {fallbackMessage}";
        }

        /// <summary>
        /// Builds one desired slot for each connection number from 1 through <see cref="BackFillerProviderDefinition.MaxSessions"/>
        /// when that provider has a positive limit and usable NNTP capacity.
        /// </summary>
        /// <returns>
        /// Desired slots keyed by <see cref="ArticleWorkConsumerSession.ComposeSessionKey"/>. Providers with no usable capacity are omitted.
        /// </returns>
        private Dictionary<string, DesiredConsumer> BuildDesiredSessions()
        {
            var desired = new Dictionary<string, DesiredConsumer>(StringComparer.Ordinal);
            foreach (var provider in _catalog.Providers)
            {
                if (provider.MaxSessions <= 0)
                {
                    continue;
                }

                if (!_capacity.HasUsableCapacityForBackbone(provider.Backbone))
                {
                    continue;
                }

                for (var connectionNumber = 1; connectionNumber <= provider.MaxSessions; connectionNumber++)
                {
                    var key = ArticleWorkConsumerSession.ComposeSessionKey(provider.Backbone, connectionNumber);
                    desired[key] = new DesiredConsumer(provider.Backbone, connectionNumber, provider.MaxSessions);
                }
            }

            return desired;
        }

        /// <summary>Removes every tracked session and retires then disposes each one.</summary>
        /// <param name="cancellationToken">Passed to retirement. <see cref="CancellationToken.None"/> when retirement must not be cancelled.</param>
        /// <returns>A task that completes when every removed session has been retired and disposed of.</returns>
        private async Task StopSessionsAsync(CancellationToken cancellationToken)
        {
            List<ArticleWorkConsumerSession> sessions;
            lock (_gate)
            {
                sessions = [.. _sessions.Values];
                _sessions.Clear();
            }

            await RetireTrackedSessionsAsync(sessions, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>Retires and disposes sessions that have already been removed from <see cref="_sessions"/>.</summary>
        /// <param name="sessions">Sessions to retire. The caller has removed them from the tracked set.</param>
        /// <param name="cancellationToken">Passed to retirement. Disposal uses no extra budget.</param>
        /// <returns>A task that completes when every session has been retired and disposed of.</returns>
        /// <remarks>
        /// Does not take <see cref="_gate"/>. Independent sessions retire concurrently; one failure is logged and does not
        /// prevent the others. Session count is bounded by configured provider connection limits.
        /// </remarks>
        private Task RetireTrackedSessionsAsync(
            List<ArticleWorkConsumerSession> sessions,
            CancellationToken cancellationToken) =>
            RetireAndDisposeSessionsConcurrentlyAsync(
                sessions,
                static (session, token) => session.BeginRetire(token),
                cancellationToken);

        /// <summary>
        /// Publishes retirement for every session, releases every retire-core start gate, then awaits completion and disposal.
        /// </summary>
        /// <param name="sessions">Sessions already removed from <see cref="_sessions"/>.</param>
        /// <param name="beginRetire">
        /// Publishes <see cref="ArticleWorkConsumerState.Retiring"/> (ordinary or recovery) without releasing
        /// <see cref="ArticleWorkConsumerSession"/>'s retire-core start gate; returns that gate's release action.
        /// </param>
        /// <param name="cancellationToken">Propagated into each retirement budget for escalation/shutdown.</param>
        /// <returns>A task that completes when every retire/dispose attempt has finished.</returns>
        /// <remarks>
        /// Phase 1 publishes <see cref="ArticleWorkConsumerState.Retiring"/> for the whole batch while holding every
        /// retire-core start gate closed. Phase 2 releases those gates, then completion is awaited. That ordering
        /// prevents an idle sibling from reaching <see cref="ArticleWorkConsumerState.Stopped"/> (synchronously or via
        /// a scheduled continuation) before a blocked peer has left <see cref="ArticleWorkConsumerState.Running"/>.
        /// Awaiting begin-and-release inside each per-session task first would allow that race.
        /// Non-fatal per-session failures are logged (<see cref="ArticleWorkLogMessages.ConsumerSessionRetireFailed"/>)
        /// and do not cancel siblings. Host cancellation still escalates each session's retirement budget.
        /// </remarks>
        private async Task RetireAndDisposeSessionsConcurrentlyAsync(
            List<ArticleWorkConsumerSession> sessions,
            Func<ArticleWorkConsumerSession, CancellationToken, (Task RetireTask, Action ReleaseCoreStart)> beginRetire,
            CancellationToken cancellationToken)
        {
            if (sessions.Count == 0)
            {
                return;
            }

            var retireTasks = new Task[sessions.Count];
            var releaseCoreStarts = new Action[sessions.Count];
            for (var i = 0; i < sessions.Count; i++)
            {
                var session = sessions[i];
                // Phase 1: publish Retiring (or join an in-flight retirement) without releasing RetireCore.
                (retireTasks[i], releaseCoreStarts[i]) = beginRetire(session, cancellationToken);
                var state = session.State;
                if (state is not (ArticleWorkConsumerState.Retiring or ArticleWorkConsumerState.Stopped))
                {
                    // beginRetire must publish terminal membership state synchronously before returning.
                    throw new InvalidOperationException(
                        $"Article Work session '{session.Backbone}' remained {state} after retirement was started.");
                }
            }

            // Phase 2: open every RetireCore start gate only after the whole batch has left Running.
            for (var i = 0; i < releaseCoreStarts.Length; i++)
            {
                releaseCoreStarts[i]();
            }

            var tasks = new Task[sessions.Count];
            for (var i = 0; i < sessions.Count; i++)
            {
                tasks[i] = ObserveRetireAndDisposeAsync(sessions[i], retireTasks[i]);
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
        }

        /// <summary>
        /// Awaits an already-started retirement, then disposes the session, logging non-fatal failures so siblings keep running.
        /// </summary>
        private async Task ObserveRetireAndDisposeAsync(ArticleWorkConsumerSession session, Task retireTask)
        {
            try
            {
                await retireTask.ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] One session must not block concurrent teardown of the others.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex) && ex is not OperationCanceledException)
            {
                ArticleWorkLogMessages.ConsumerSessionRetireFailed(
                    _logger,
                    session.Backbone,
                    session.Generation,
                    ex.Message);
            }

            try
            {
                await session.DisposeAsync().ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] Disposal failures are observed per session during concurrent teardown.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex) && ex is not OperationCanceledException)
            {
                ArticleWorkLogMessages.ConsumerSessionRetireFailed(
                    _logger,
                    session.Backbone,
                    session.Generation,
                    ex.Message);
            }
        }

        /// <summary>Schedules a session rebuild when the event is a connection replacement and shutdown has not started.</summary>
        /// <param name="sender">Event sender. Not used.</param>
        /// <param name="eventArgs">Replacement notice. Non-replacement events are ignored.</param>
        /// <remarks>
        /// Under <see cref="_gate"/>, a non-stopping host publishes <see cref="_replaceTask"/> and joins <see cref="_replaceGate"/>.
        /// When that wait is already satisfied, tracked sessions are removed in the same critical section.
        /// The rebuild body runs only after this method releases <see cref="_gate"/>, so the non-recursive lock is not re-entered.
        /// A later replacement overwrites <see cref="_replaceTask"/>; an earlier rebuild that is still running is no longer tracked.
        /// A completed unsuccessful replacement-gate wait is published as that task and is not observed on this stack.
        /// </remarks>
        private void OnConnectionReplaced(object? sender, RabbitMqConnectionReplacedEventArgs eventArgs)
        {
            if (!eventArgs.IsReplacement)
            {
                return;
            }

            // Process-wide connection recovery: not attributable to a single backbone.
            BackFillerPrometheusMetrics.Current.RecordRabbitMqConnectionRecovery();

            TaskCompletionSource? started = null;
            lock (_gate)
            {
                if (_stopping)
                {
                    return;
                }

                var replaceGateWait = _replaceGate.WaitAsync();
                if (replaceGateWait.IsCompletedSuccessfully)
                {
                    if (Volatile.Read(ref _started) == 0)
                    {
                        _replaceGate.Release();
                        _replaceTask = Task.CompletedTask;
                        return;
                    }

                    List<ArticleWorkConsumerSession> removed = [.. _sessions.Values];
                    _sessions.Clear();
                    started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _replaceTask = FinishAcquiredReplacementAsync(removed, started.Task);
                }
                else if (!replaceGateWait.IsCompleted)
                {
                    started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    _replaceTask = FinishQueuedReplacementAsync(replaceGateWait, started.Task);
                }
                else
                {
                    _replaceTask = replaceGateWait;
                }
            }

            started?.TrySetResult();
        }

        /// <summary>
        /// Retires sessions already removed under <see cref="_gate"/> and reconciles unless shutdown has started.
        /// The caller owns <see cref="_replaceGate"/>.
        /// </summary>
        /// <param name="removed">Sessions removed before this task was published.</param>
        /// <param name="started">Completed after <see cref="OnConnectionReplaced"/> releases <see cref="_gate"/>.</param>
        /// <returns>A task that completes when the rebuild attempt finishes. Failures are logged and not rethrown.</returns>
        /// <remarks>
        /// An infrastructure-unavailable membership result is not a thrown failure and does not change the periodic loop's delay.
        /// That loop retries the missing sessions.
        /// </remarks>
        private async Task FinishAcquiredReplacementAsync(
            List<ArticleWorkConsumerSession> removed,
            Task started)
        {
            await started.ConfigureAwait(false);
            try
            {
                await RetireTrackedSessionsAsync(removed, _replacementRetirementCts.Token).ConfigureAwait(false);
                if (ReplacementStopped())
                {
                    return;
                }

                await ReconcileSessionsAsync(CancellationToken.None).ConfigureAwait(false);
                AttributeHealthyChannelRecoveriesAfterConnectionReplacement();
            }
            // codeql[cs/catch-of-all-exceptions] A background reconcile or replacement failure must be logged without faulting an unobserved task.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ArticleWorkLogMessages.ConsumerReplaceFailed(_logger, ex.Message);
            }
            finally
            {
                _replaceGate.Release();
            }
        }

        /// <summary>
        /// Waits for an already queued <see cref="_replaceGate"/> acquisition, then runs a full rebuild.
        /// </summary>
        /// <param name="replaceGateWait">Wait started under <see cref="_gate"/> while the gate was busy.</param>
        /// <param name="started">Completed after <see cref="OnConnectionReplaced"/> releases <see cref="_gate"/>.</param>
        /// <returns>A task that completes when the rebuild attempt finishes. Failures are logged and not rethrown.</returns>
        /// <remarks>
        /// <paramref name="replaceGateWait"/> is awaited before the rebuild body. A fault from that wait is not logged here
        /// and does not release <see cref="_replaceGate"/>, because this method does not own the gate until the wait succeeds.
        /// </remarks>
        private async Task FinishQueuedReplacementAsync(Task replaceGateWait, Task started)
        {
            await started.ConfigureAwait(false);
            await replaceGateWait.ConfigureAwait(false);
            try
            {
                await RunReplacementBodyAsync().ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] A background reconcile or replacement failure must be logged without faulting an unobserved task.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ArticleWorkLogMessages.ConsumerReplaceFailed(_logger, ex.Message);
            }
            finally
            {
                _replaceGate.Release();
            }
        }

        /// <summary>Stops every tracked session and reconciles again unless shutdown has started or start did not succeed.</summary>
        /// <returns>
        /// A task that completes when the rebuild attempt finishes. Failures are logged with the exception message and not rethrown.
        /// The reconcile uses <see cref="CancellationToken.None"/>.
        /// </returns>
        private async Task RunReplacementBodyAsync()
        {
            if (ReplacementStopped() || Volatile.Read(ref _started) == 0)
            {
                return;
            }

            await StopSessionsAsync(_replacementRetirementCts.Token).ConfigureAwait(false);
            if (ReplacementStopped())
            {
                return;
            }

            await ReconcileSessionsAsync(CancellationToken.None).ConfigureAwait(false);
            if (ReplacementStopped())
            {
                return;
            }

            AttributeHealthyChannelRecoveriesAfterConnectionReplacement();
        }

        /// <summary>
        /// Records <c>backfiller_rabbitmq_channel_recoveries_total</c> for healthy sessions after a
        /// connection-replacement rebuild. Channel-fault reconcile attributes via <c>replacedBackbones</c>
        /// inside <see cref="ReconcileSessionsAsync"/>; the acquired replacement path clears sessions before
        /// reconcile and would otherwise leave this counter unchanged.
        /// </summary>
        private void AttributeHealthyChannelRecoveriesAfterConnectionReplacement()
        {
            HashSet<string> recovered;
            lock (_gate)
            {
                recovered = _sessions.Values
                    .Where(IsHealthyRunningSession)
                    .Select(static session => session.Backbone)
                    .ToHashSet(StringComparer.OrdinalIgnoreCase);
            }

            foreach (var backbone in recovered)
            {
                BackFillerPrometheusMetrics.Current.RecordRabbitMqChannelRecovery(backbone);
            }
        }

        /// <summary>Reads <see cref="_stopping"/> under <see cref="_gate"/>.</summary>
        /// <returns><see langword="true"/> when shutdown has already set the flag.</returns>
        private bool ReplacementStopped()
        {
            lock (_gate)
            {
                return _stopping;
            }
        }

        /// <summary>One desired consume slot derived from the provider catalogue and usable capacity.</summary>
        /// <param name="Backbone">Provider backbone label, not case-folded.</param>
        /// <param name="ConnectionNumber">One-based slot in the range 1 through <paramref name="ConnectionLimit"/>.</param>
        /// <param name="ConnectionLimit">Provider <see cref="BackFillerProviderDefinition.MaxSessions"/> for this backbone.</param>
        private readonly record struct DesiredConsumer(string Backbone, int ConnectionNumber, int ConnectionLimit);
    }
}

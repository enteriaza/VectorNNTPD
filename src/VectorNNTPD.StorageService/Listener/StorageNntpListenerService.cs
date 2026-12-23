using System.Collections.Concurrent;
using System.Diagnostics;
using System.Net;
using System.Net.Sockets;
using System.Security.Authentication;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Networking.Certificates;
using VectorNNTPD.Common.Networking.Proxy;
using VectorNNTPD.Common.Networking.Transport;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.Common.Networking.Listeners;

namespace VectorNNTPD.StorageService.Listener
{
    /// <summary>
    /// Process-wide NNTP TLS listener: binds configured endpoints, authenticates TLS, and serves
    /// Storage sessions (<c>ARTICLE</c>/<c>TAKETHIS</c>/<c>QUIT</c>). Does not own article storage.
    /// </summary>
    public sealed class StorageNntpListenerService : IApplicationService, IAsyncDisposable
    {
        /// <summary>Host runtime options source; read on <see cref="StartAsync"/> when <see cref="_runtime"/> is null.</summary>
        private readonly StorageServerRuntimeOptionsSource? _runtimeSource;

        /// <summary>Published runtime options used for bind, TLS, and session construction.</summary>
        private StorageServerRuntimeOptions? _runtime;

        /// <summary>ACME TLS certificate provider required before accept begins.</summary>
        private readonly ITlsCertificateContextProvider _certificates;

        /// <summary>ACME readiness gate; listener start fails when not ready (TLS-only host).</summary>
        private readonly IAcmeCertificateReadiness _readiness;

        /// <summary>Optional hot store; when null, sessions use <see cref="UnavailableHotArticleStore"/>.</summary>
        private readonly IHotArticleStore? _hotStore;

        /// <summary>Listener lifecycle and connection diagnostic logger.</summary>
        private readonly ILogger<StorageNntpListenerService> _logger;

        /// <summary>
        /// Publishes DNS after at least one socket is bound. Null skips publication.
        /// A failure disposes the bound sockets and fails startup before the listener accepts connections.
        /// </summary>
        private readonly Func<CancellationToken, Task>? _publishAfterBind;

        /// <summary>Protects <see cref="_listeners"/> and <see cref="_state"/>.</summary>
        private readonly object _gate = new();

        /// <summary>Bound accept listeners for each planned TLS endpoint.</summary>
        private readonly List<SocketAcceptListener> _listeners = [];

        /// <summary>In-flight connection processing tasks and force-close handles.</summary>
        private readonly ConcurrentDictionary<Task, TrackedConnection> _connections = new();

        /// <summary>Cancels accept/session work when the listener retires.</summary>
        private readonly CancellationTokenSource _runCts = new();

        /// <summary>Aggregate accept-loop task set when the listener reaches <see cref="StorageNntpListenerState.Running"/>.</summary>
        private Task? _acceptTask;

        /// <summary>Shared stop task so concurrent/repeated <see cref="StopAsync"/> awaits one shutdown.</summary>
        private Task? _stopTask;

        /// <summary>Local listener lifecycle state.</summary>
        private StorageNntpListenerState _state = StorageNntpListenerState.Created;

        /// <summary>1 after <see cref="StartAsync"/> has begun (idempotent start).</summary>
        private int _started;

        /// <summary>1 after shutdown has begun (invalidates admit and new session work).</summary>
        private int _stopping;

        /// <summary>1 after shutdown resources have been released.</summary>
        private int _disposed;

        /// <summary>Currently admitted connections against <c>Listener:MaxActiveConnections</c>.</summary>
        private int _activeConnections;

        /// <summary>1 after drain budget expired and force-close was issued (tests).</summary>
        private int _forceCloseIssued;

        /// <summary>
        /// Test seam: replaces <see cref="StorageServerRuntimeOptions.GracefulShutdownTimeout"/> for drain budget.
        /// </summary>
        internal TimeSpan? TestGracefulDrainBudgetOverride { get; set; }

        /// <summary>
        /// Test seam: replaces the derived protocol-notification sub-budget reserved from the drain budget.
        /// When null, <see cref="ResolveNotificationReserve"/> derives a slice from the total drain budget.
        /// </summary>
        internal TimeSpan? TestNotificationBudgetOverride { get; set; }

        /// <summary>Test observation: force-close was issued after drain budget expiry.</summary>
        internal bool TestForceCloseIssued => Volatile.Read(ref _forceCloseIssued) == 1;

        /// <summary>Test observation: number of sessions that flushed a shutdown <c>400</c>.</summary>
        internal int TestShutdownNotificationsWritten => Volatile.Read(ref _shutdownNotificationsWritten);

        /// <summary>Test observation: last session shutdown-notify skip reason (if any).</summary>
        internal string? TestLastShutdownNotifySkipReason { get; private set; }

        /// <summary>
        /// Test seam: invoked once per new session after construction (before <see cref="StorageNntpFeedSession.RunAsync"/>).
        /// </summary>
        internal Action<StorageNntpFeedSession>? TestConfigureSession { get; set; }

        /// <summary>Count of successful shutdown <c>400</c> writes (tests).</summary>
        private int _shutdownNotificationsWritten;

        /// <summary>Sessions that have reached <see cref="TrackedConnection.AttachSession"/> (tests).</summary>
        private int _sessionsAttached;

        /// <summary>
        /// Connections present when <see cref="SignalServiceShutdown"/> ran; drain notifies this snapshot
        /// so a session that exits between signal and drain cannot be skipped.
        /// </summary>
        private KeyValuePair<Task, TrackedConnection>[]? _shutdownDrainSnapshot;

        /// <summary>Increments <see cref="TestShutdownNotificationsWritten"/> (session callback / tests).</summary>
        internal void NoteShutdownNotifyWritten() => Interlocked.Increment(ref _shutdownNotificationsWritten);

        /// <summary>Test observation: sessions that have been attached for shutdown notification.</summary>
        internal int TestSessionsAttached => Volatile.Read(ref _sessionsAttached);

        /// <summary>Send buffer of the most recently accepted socket, in bytes. Zero before the first accept.</summary>
        internal static int LastAcceptedSendBuffer { get; private set; }

        /// <summary>Receive buffer of the most recently accepted socket, in bytes. Zero before the first accept.</summary>
        internal static int LastAcceptedReceiveBuffer { get; private set; }

        /// <summary>Initializes the Listener service for isolated tests with a pre-ready certificate gate.</summary>
        /// <param name="runtime">Published runtime options.</param>
        /// <param name="certificates">TLS certificate provider.</param>
        /// <param name="logger">Listener logger.</param>
        /// <param name="hotStore">Optional hot store; when null, sessions use <see cref="UnavailableHotArticleStore"/>.</param>
        public StorageNntpListenerService(
            StorageServerRuntimeOptions runtime,
            ITlsCertificateContextProvider certificates,
            ILogger<StorageNntpListenerService> logger,
            IHotArticleStore? hotStore = null)
            : this(runtime, certificates, CreateReadyGate(), logger, publishAfterBind: null, hotStore)
        {
        }

        /// <summary>Initializes the Listener service.</summary>
        /// <param name="runtime">Published runtime options.</param>
        /// <param name="certificates">TLS certificate provider.</param>
        /// <param name="readiness">ACME readiness gate.</param>
        /// <param name="logger">Listener logger.</param>
        /// <param name="publishAfterBind">Optional DNS publish callback after bind; null skips publication.</param>
        /// <param name="hotStore">Optional hot store; when null, sessions use <see cref="UnavailableHotArticleStore"/>.</param>
        public StorageNntpListenerService(
            StorageServerRuntimeOptions runtime,
            ITlsCertificateContextProvider certificates,
            IAcmeCertificateReadiness readiness,
            ILogger<StorageNntpListenerService> logger,
            Func<CancellationToken, Task>? publishAfterBind = null,
            IHotArticleStore? hotStore = null)
        {
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(certificates);
            ArgumentNullException.ThrowIfNull(readiness);
            ArgumentNullException.ThrowIfNull(logger);
            _runtime = runtime;
            _certificates = certificates;
            _readiness = readiness;
            _logger = logger;
            _publishAfterBind = publishAfterBind;
            _hotStore = hotStore;
        }

        /// <summary>
        /// Initializes the listener for the host. Runtime options are read when <see cref="StartAsync"/> runs,
        /// after <c>nntpsharedconfig</c> has been published.
        /// </summary>
        /// <param name="runtimeSource">Source that publishes runtime options after shared config load.</param>
        /// <param name="certificates">TLS certificate provider.</param>
        /// <param name="readiness">ACME readiness gate.</param>
        /// <param name="logger">Listener logger.</param>
        /// <param name="publishAfterBind">Optional DNS publish callback after bind; null skips publication.</param>
        /// <param name="hotStore">Optional hot store; when null, sessions use <see cref="UnavailableHotArticleStore"/>.</param>
        public StorageNntpListenerService(
            StorageServerRuntimeOptionsSource runtimeSource,
            ITlsCertificateContextProvider certificates,
            IAcmeCertificateReadiness readiness,
            ILogger<StorageNntpListenerService> logger,
            Func<CancellationToken, Task>? publishAfterBind = null,
            IHotArticleStore? hotStore = null)
        {
            ArgumentNullException.ThrowIfNull(runtimeSource);
            ArgumentNullException.ThrowIfNull(certificates);
            ArgumentNullException.ThrowIfNull(readiness);
            ArgumentNullException.ThrowIfNull(logger);
            _runtimeSource = runtimeSource;
            _certificates = certificates;
            _readiness = readiness;
            _logger = logger;
            _publishAfterBind = publishAfterBind;
            _hotStore = hotStore;
        }

        /// <summary>Gets published runtime options; throws when start has not published them yet.</summary>
        /// <exception cref="InvalidOperationException">Runtime options are not available.</exception>
        private StorageServerRuntimeOptions Runtime =>
            _runtime ?? throw new InvalidOperationException("StorageServer runtime options have not been published.");

        /// <summary>Creates a pre-ready ACME gate for isolated listener tests.</summary>
        private static IAcmeCertificateReadiness CreateReadyGate()
        {
            var readiness = new AcmeCertificateReadiness();
            readiness.MarkReady();
            return readiness;
        }

        /// <inheritdoc />
        public string Name => "StorageNntpListener";

        /// <inheritdoc />
        public Task? Execution => _acceptTask;

        /// <summary>Gets the local lifecycle state.</summary>
        public StorageNntpListenerState State
        {
            get
            {
                lock (_gate)
                {
                    return _state;
                }
            }
        }

        /// <summary>Gets currently admitted connections.</summary>
        public int ActiveConnections => Volatile.Read(ref _activeConnections);

        /// <summary>
        /// True while sockets are bound and the accept loops are running. Used to gate
        /// <c>cache.requests</c> positive replies so Storage does not advertise a port that is
        /// not yet listening.
        /// </summary>
        internal bool IsAcceptingConnections => State == StorageNntpListenerState.Running;

        /// <summary>Gets bound listen endpoints (tests).</summary>
        internal IReadOnlyList<EndPoint?> LocalEndPoints
        {
            get
            {
                lock (_gate)
                {
                    return [.. _listeners.Select(static listener => (EndPoint?)listener.LocalEndPoint)];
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

            lock (_gate)
            {
                _state = StorageNntpListenerState.Starting;
            }

            try
            {
                _runtime ??= _runtimeSource?.Current
                    ?? throw new InvalidOperationException("StorageServer runtime options have not been published.");

                if (!_readiness.IsReady)
                {
                    throw new InvalidOperationException(
                        "Storage NNTP Listener cannot start because the ACME certificate is not ready. StorageServer is TLS-only and the listener must wait for a usable certificate.");
                }

                if (!_certificates.IsAvailable)
                {
                    throw new InvalidOperationException(
                        $"Storage NNTP Listener cannot start because no TLS certificate is available from ACME state '{Runtime.CertificateDirectory}'.");
                }

                var bindings = ListenEndpointPlanner.Plan(Runtime.BindAddressTokens, Runtime.BindPortTls);
                if (bindings.Count == 0)
                {
                    throw new InvalidOperationException("Storage NNTP Listener has no bind endpoints.");
                }

                StorageNntpListenerLogMessages.Starting(_logger, Runtime.BindPortTls, bindings.Count);
                BindEndpoints(bindings);
                if (_listeners.Count == 0)
                {
                    throw new InvalidOperationException("Storage NNTP Listener failed to bind any endpoint.");
                }

                if (_publishAfterBind is not null)
                {
                    await _publishAfterBind(cancellationToken).ConfigureAwait(false);
                }

                lock (_gate)
                {
                    _state = StorageNntpListenerState.Running;
                }

                StorageNntpListenerLogMessages.Running(_logger, _listeners.Count, Runtime.BindPortTls);
                _acceptTask = Task.WhenAll(
                    _listeners.Select(static listener => listener.AcceptLoopTask ?? Task.CompletedTask));
            }
            catch (Exception ex)
            {
                StorageNntpListenerLogMessages.StartFailed(_logger, ex.Message);
                await DisposeBoundResourcesAsync().ConfigureAwait(false);
                lock (_gate)
                {
                    _state = StorageNntpListenerState.Stopped;
                }

                Interlocked.Exchange(ref _started, 0);
                throw;
            }
        }

        /// <inheritdoc />
        /// <remarks>
        /// Host cancellation must not skip invalidation or force-close. The graceful drain budget is
        /// <see cref="StorageServerRuntimeOptions.GracefulShutdownTimeout"/> (independent of an
        /// already-cancelled host token). Concurrent and repeated calls share one stop task.
        /// </remarks>
        public Task StopAsync(CancellationToken cancellationToken)
        {
            _ = cancellationToken;
            lock (_gate)
            {
                if (_stopTask is not null)
                {
                    return _stopTask;
                }

                _stopTask = StopCoreAsync();
                return _stopTask;
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            await StopAsync(CancellationToken.None).ConfigureAwait(false);
        }

        /// <summary>
        /// Marks stopping, signals sessions for NNTP <c>400</c> notification, closes listen sockets,
        /// drains with a bounded budget, force-closes stragglers, then awaits session cleanup before returning.
        /// </summary>
        /// <remarks>
        /// <see cref="_runCts"/> is cancelled after the drain/force-close path so active sessions can finish
        /// ordered TAKETHIS statuses and emit a shutdown <c>400</c> within the graceful budget. Accept stops
        /// via listen-socket dispose. Force-close still disposes transports when notification cannot complete.
        /// </remarks>
        private async Task StopCoreAsync()
        {
            Interlocked.Exchange(ref _stopping, 1);
            lock (_gate)
            {
                _state = StorageNntpListenerState.Retiring;
            }

            StorageNntpListenerLogMessages.Retiring(_logger);

            // Wake idle sessions and stop admitting new work before tearing down listen sockets.
            SignalServiceShutdown();

            await CloseListenSocketsAsync().ConfigureAwait(false);

            var accept = _acceptTask;
            if (accept is not null)
            {
                try
                {
                    await accept.ConfigureAwait(false);
                }
                catch (OperationCanceledException ex)
                {
                    ExpectedException.Ignore(ex);
                }
            }

            await DrainConnectionsAsync().ConfigureAwait(false);

            try
            {
                await _runCts.CancelAsync().ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] Shutdown must continue even when cancel races with disposal.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Shutdown must continue even when cancel races with disposal.
            }

            await DisposeBoundResourcesAsync().ConfigureAwait(false);

            if (Interlocked.Exchange(ref _disposed, 1) == 0)
            {
                try
                {
                    _runCts.Dispose();
                }
                catch (ObjectDisposedException)
                {
                    // The resource is already disposed; teardown continues.
                }
            }

            lock (_gate)
            {
                _state = StorageNntpListenerState.Stopped;
            }

            StorageNntpListenerLogMessages.Stopped(_logger);
        }

        /// <summary>
        /// Binds each planned endpoint; skips unsupported implicit wildcard families without failing start.
        /// </summary>
        /// <param name="bindings">Endpoints from <see cref="ListenEndpointPlanner"/>.</param>
        private void BindEndpoints(IReadOnlyList<ListenBinding> bindings)
        {
            foreach (var binding in bindings)
            {
                SocketAcceptListener? listener = null;
                try
                {
                    listener = new SocketAcceptListener(
                        binding,
                        OnAcceptedAsync,
                        _logger,
                        reuseAddress: false);
                    listener.Start();
                    lock (_gate)
                    {
                        _listeners.Add(listener);
                    }

                    listener = null;
                    StorageNntpListenerLogMessages.EndpointBound(
                        _logger,
                        binding.EndPoint.ToString() ?? string.Empty,
                        binding.Address.AddressFamily.ToString());
                }
                catch (SocketException ex) when (
                    IsImplicitWildcard(binding.EndPoint)
                    && ex.SocketErrorCode is SocketError.AddressFamilyNotSupported or SocketError.ProtocolNotSupported or SocketError.AddressNotAvailable)
                {
                    StorageNntpListenerLogMessages.WildcardFamilySkipped(
                        _logger,
                        binding.Address.AddressFamily.ToString(),
                        ex.SocketErrorCode.ToString());
                    if (listener is not null)
                    {
                        _ = listener.DisposeAsync().AsTask();
                    }
                }
                catch
                {
                    if (listener is not null)
                    {
                        _ = listener.DisposeAsync().AsTask();
                    }

                    throw;
                }
            }
        }

        /// <summary>
        /// Returns whether <paramref name="endpoint"/> is an implicit wildcard bind that may be skipped
        /// when the address family is unsupported.
        /// </summary>
        /// <param name="endpoint">Candidate listen endpoint.</param>
        private bool IsImplicitWildcard(IPEndPoint endpoint)
        {
            if (Runtime.BindAddressTokens.Count == 0)
            {
                return true;
            }

            return Runtime.BindAddressTokens.Any(StorageServerOptions.IsBindAddressWildcard)
                   && (endpoint.Address.Equals(IPAddress.Any) || endpoint.Address.Equals(IPAddress.IPv6Any));
        }

        /// <summary>
        /// Admits a newly accepted socket under capacity limits and starts <see cref="ProcessAsync"/>.
        /// </summary>
        /// <param name="accepted">Accepted TCP socket (not yet TLS-authenticated).</param>
        /// <param name="cancellationToken">Listener run token.</param>
        private ValueTask OnAcceptedAsync(Socket accepted, CancellationToken cancellationToken)
        {
            var remote = accepted.RemoteEndPoint?.ToString() ?? "<unknown>";
            if (!TryAdmit())
            {
                StorageNntpListenerLogMessages.CapacityRejected(_logger, remote, Runtime.Listener.MaxActiveConnections);
                try
                {
                    StoragePrometheusMetrics.Current.RecordConnectionFailure(
                        StoragePrometheusOutcomes.ConnectionFailure.Capacity);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    ExpectedException.Ignore(ex);
                }

                accepted.Dispose();
                return ValueTask.CompletedTask;
            }

            StorageNntpListenerLogMessages.Accepted(_logger, remote, ActiveConnections);
            var tracked = new TrackedConnection(remote);
            tracked.AttachAcceptedSocket(accepted);
            var connection = ProcessAsync(accepted, remote, tracked, cancellationToken);
            _connections[connection] = tracked;
            _ = connection.ContinueWith(
                static (task, state) => ((StorageNntpListenerService)state!)._connections.TryRemove(task, out _),
                this,
                TaskScheduler.Default);
            return ValueTask.CompletedTask;
        }

        /// <summary>
        /// Performs TLS handshake, runs one <see cref="StorageNntpFeedSession"/>, and releases admission.
        /// </summary>
        /// <param name="accepted">Accepted socket; disposed here when handshake does not take ownership.</param>
        /// <param name="remote">Remote endpoint string for diagnostics.</param>
        /// <param name="tracked">Force-close registration for this connection.</param>
        /// <param name="cancellationToken">Listener run token.</param>
        private async Task ProcessAsync(
            Socket accepted,
            string remote,
            TrackedConnection tracked,
            CancellationToken cancellationToken)
        {
            // Captured once so the active-connection gauge is decremented on the instance that was incremented.
            // Metrics must never change accept/handshake/session control flow. Connection-accepted metrics are
            // recorded only after AttachSession so they cannot widen the race between TryAdmit and session tracking.
            var metrics = StoragePrometheusMetrics.Current;
            var countedActive = false;
            var handshakeCompleted = false;
            var socketOwnedByConnection = false;
            try
            {
                LastAcceptedSendBuffer = accepted.SendBufferSize;
                LastAcceptedReceiveBuffer = accepted.ReceiveBufferSize;
                if (accepted.RemoteEndPoint is not IPEndPoint tcpPeer)
                {
                    return;
                }

                var identity = ConnectionClientIdentity.Direct(tcpPeer);
                using var handshakeCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
                handshakeCts.CancelAfter(Runtime.Listener.TlsHandshakeTimeout);
                NntpConnection connection;
                var handshakeStart = Stopwatch.GetTimestamp();
                var sessionStart = handshakeStart;
                var countedHandshakeInFlight = false;
                try
                {
                    TryAdjustTlsHandshakesInFlight(metrics, 1, ref countedHandshakeInFlight);
                    connection = await NntpConnection.StartTlsAsync(
                            accepted,
                            _certificates,
                            identity,
                            _logger,
                            handshakeCts.Token)
                        .ConfigureAwait(false);
                    socketOwnedByConnection = true;
                    tracked.AttachConnection(connection);
                }
                catch (OperationCanceledException) when (handshakeCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
                {
                    TryAdjustTlsHandshakesInFlight(metrics, -1, ref countedHandshakeInFlight);
                    TryRecordTlsHandshake(metrics, StoragePrometheusOutcomes.TlsHandshake.Timeout, handshakeStart);
                    TryRecordConnectionFailure(metrics, StoragePrometheusOutcomes.ConnectionFailure.Handshake);
                    throw new TimeoutException("tls-handshake");
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    // Protocol, certificate, or I/O failure; the outer handlers log and classify it.
                    TryAdjustTlsHandshakesInFlight(metrics, -1, ref countedHandshakeInFlight);
                    TryRecordTlsHandshake(metrics, StoragePrometheusOutcomes.TlsHandshake.Failure, handshakeStart);
                    TryRecordConnectionFailure(metrics, StoragePrometheusOutcomes.ConnectionFailure.Handshake);
                    throw;
                }

                TryAdjustTlsHandshakesInFlight(metrics, -1, ref countedHandshakeInFlight);
                handshakeCompleted = true;
                await using (connection)
                {
                    await using var transport = new NntpConnectionStorageListenerTransport(
                        connection,
                        ownsConnection: false);
                    await using var session = new StorageNntpFeedSession(
                        transport,
                        Runtime.Listener,
                        _hotStore ?? UnavailableHotArticleStore.Instance,
                        _logger,
                        Runtime.Fqdn);
                    // Track and arm notify before any metrics work so drain can always observe the session.
                    tracked.AttachSession(session);
                    tracked.NoteAttached(this);
                    session.ShutdownNotifyWrittenCallback = NoteShutdownNotifyWritten;
                    TryRecordTlsHandshake(metrics, StoragePrometheusOutcomes.TlsHandshake.Success, handshakeStart);
                    TryRecordConnectionAccepted(metrics, ref countedActive);
                    TestConfigureSession?.Invoke(session);
                    if (Volatile.Read(ref _stopping) == 1)
                    {
                        session.RequestServiceShutdown();
                    }

                    var endReason = await session.RunAsync(cancellationToken).ConfigureAwait(false);
                    TestLastShutdownNotifySkipReason = session.LastShutdownNotifySkipReason;
                    if (session.ShutdownNotifyWritten
                        && Volatile.Read(ref _shutdownNotificationsWritten) == 0)
                    {
                        NoteShutdownNotifyWritten();
                    }

                    TryObserveSessionSeconds(metrics, sessionStart);
                    if (endReason == StorageNntpFeedSessionEndReason.PeerDisconnected
                        && !session.ShutdownNotifyWritten)
                    {
                        // Shared transport surfaces peer close as EOF on the next command read;
                        // that path completes RunAsync without throwing IOException.
                        StorageNntpListenerLogMessages.ConnectionPeerDisconnected(_logger, remote);
                    }

                    // Shutdown 400 was flushed to the pipe. Start graceful connection completion so
                    // await-using DisposeAsync joins the send-pump drain instead of aborting early.
                    if (session.ShutdownNotifyWritten && !tracked.ForceClosed)
                    {
                        try
                        {
                            await connection.CompleteAsync().ConfigureAwait(false);
                        }
                        catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                        {
                            ExpectedException.Ignore(ex);
                        }
                    }
                }
            }
            catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
            {
                ExpectedException.Ignore(ex);
            }
            catch (AuthenticationException)
            {
                StorageNntpListenerLogMessages.HandshakeFailed(_logger, remote);
            }
            catch (TimeoutException ex)
            {
                StorageNntpListenerLogMessages.ConnectionTimedOut(
                    _logger,
                    handshakeCompleted ? "io-progress" : ex.Message,
                    remote);
            }
            catch (IOException)
            {
                // Routine peer reset / transport tear-down after accept; not an operational failure.
                StorageNntpListenerLogMessages.ConnectionPeerDisconnected(_logger, remote);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                StorageNntpListenerLogMessages.ConnectionFailed(_logger, remote, ex.GetType().Name);
            }
            finally
            {
                tracked.Clear();
                if (!socketOwnedByConnection)
                {
                    try
                    {
                        VectorNNTPD.Common.Core.DisposalHelpers.Release(accepted);
                    }
                    catch (ObjectDisposedException ex)
                    {
                        // Handshake failure or concurrent teardown may already have disposed the socket.
                        ExpectedException.Ignore(ex);
                    }
                }

                ReleaseAdmit();
                if (countedActive)
                {
                    try
                    {
                        metrics.RecordConnectionClosed();
                        metrics.AdjustConnectionsActive(-1);
                    }
                    catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                    {
                        ExpectedException.Ignore(ex);
                    }
                }
            }
        }

        /// <summary>High-water mark of concurrent admitted connections (process lifetime).</summary>
        private int _connectionsPeak;

        /// <summary>Records accept after the session is tracked; never throws into the accept path.</summary>
        private void TryRecordConnectionAccepted(IStoragePrometheusMetrics metrics, ref bool countedActive)
        {
            try
            {
                metrics.RecordConnectionAccepted();
                metrics.AdjustConnectionsActive(1);
                countedActive = true;
                var active = ActiveConnections;
                while (true)
                {
                    var peak = Volatile.Read(ref _connectionsPeak);
                    if (active <= peak)
                    {
                        break;
                    }

                    if (Interlocked.CompareExchange(ref _connectionsPeak, active, peak) == peak)
                    {
                        metrics.SetConnectionsPeak(active);
                        break;
                    }
                }
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <summary>Records a TLS handshake outcome without allowing metrics faults to escape.</summary>
        private static void TryRecordTlsHandshake(
            IStoragePrometheusMetrics metrics,
            string result,
            long handshakeStartTimestamp)
        {
            try
            {
                metrics.RecordTlsHandshake(result);
                metrics.ObserveTlsHandshakeSeconds(Stopwatch.GetElapsedTime(handshakeStartTimestamp).TotalSeconds);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        private static void TryAdjustTlsHandshakesInFlight(
            IStoragePrometheusMetrics metrics,
            int delta,
            ref bool counted)
        {
            if (delta > 0)
            {
                try
                {
                    metrics.AdjustTlsHandshakesInFlight(1);
                    counted = true;
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    ExpectedException.Ignore(ex);
                }

                return;
            }

            if (!counted)
            {
                return;
            }

            try
            {
                metrics.AdjustTlsHandshakesInFlight(-1);
                counted = false;
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        private static void TryRecordConnectionFailure(IStoragePrometheusMetrics metrics, string reason)
        {
            try
            {
                metrics.RecordConnectionFailure(reason);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        private static void TryObserveSessionSeconds(IStoragePrometheusMetrics metrics, long sessionStartTimestamp)
        {
            try
            {
                metrics.ObserveSessionSeconds(Stopwatch.GetElapsedTime(sessionStartTimestamp).TotalSeconds);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <summary>
        /// Atomically increments <see cref="_activeConnections"/> when under
        /// <c>Listener:MaxActiveConnections</c> and the listener is still live.
        /// </summary>
        /// <returns><see langword="true"/> when the connection was admitted.</returns>
        private bool TryAdmit()
        {
            if (Volatile.Read(ref _stopping) == 1)
            {
                return false;
            }

            while (true)
            {
                if (Volatile.Read(ref _stopping) == 1)
                {
                    return false;
                }

                var current = Volatile.Read(ref _activeConnections);
                if (current >= Runtime.Listener.MaxActiveConnections)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _activeConnections, current + 1, current) == current)
                {
                    if (Volatile.Read(ref _stopping) == 1)
                    {
                        Interlocked.Decrement(ref _activeConnections);
                        return false;
                    }

                    return true;
                }
            }
        }

        /// <summary>Decrements the admitted-connection counter after a connection finishes.</summary>
        private void ReleaseAdmit() => Interlocked.Decrement(ref _activeConnections);

        /// <summary>Disposes all bound accept listeners and clears <see cref="_listeners"/>.</summary>
        private async Task CloseListenSocketsAsync()
        {
            SocketAcceptListener[] listeners;
            lock (_gate)
            {
                listeners = [.. _listeners];
                _listeners.Clear();
            }

            foreach (var listener in listeners)
            {
                try
                {
                    await listener.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is ObjectDisposedException or SocketException)
                {
                    ExpectedException.Ignore(ex);
                }
            }
        }

        /// <summary>
        /// Signals every tracked session that service shutdown has begun so idle sessions can emit
        /// <c>400</c> and exit during the graceful drain window.
        /// </summary>
        private void SignalServiceShutdown()
        {
            // Capture before signaling so DrainConnectionsAsync notifies the same set even if a
            // session completes and removes itself from _connections before drain starts.
            var snapshot = _connections.ToArray();
            Volatile.Write(ref _shutdownDrainSnapshot, snapshot);
            foreach (var pair in snapshot)
            {
                pair.Value.RequestServiceShutdown();
            }
        }

        /// <summary>
        /// Best-effort <c>400</c> notification under the drain budget, then awaits session exit.
        /// Stragglers are force-closed; session cleanup is awaited so the datastore cannot stop underneath them.
        /// </summary>
        /// <remarks>
        /// Notification runs first (in parallel) so idle sessions receive <c>400</c> and exit without
        /// waiting for force-close. TAKETHIS drain/abandon shares the same budget token. Any remaining
        /// session after the budget is force-closed without a second notification attempt.
        /// </remarks>
        private async Task DrainConnectionsAsync()
        {
            var snapshot = Volatile.Read(ref _shutdownDrainSnapshot) ?? _connections.ToArray();
            if (snapshot.Length == 0)
            {
                return;
            }

            var tasks = snapshot.Select(static pair => pair.Key).ToArray();
            var totalBudget = ResolveDrainBudget();
            var notifyReserve = ResolveNotificationReserve(totalBudget);

            // Zero total budget: M1 immediate force-close (no protocol notification window).
            if (totalBudget <= TimeSpan.Zero)
            {
                StorageNntpListenerLogMessages.DrainBudgetExpired(_logger, snapshot.Length, 0);
                Interlocked.Exchange(ref _forceCloseIssued, 1);
                await ForceCloseRemainingAsync(snapshot).ConfigureAwait(false);
                await AwaitSessionCleanupAsync(tasks).ConfigureAwait(false);
                return;
            }

            // Protocol notification consumes the reserved slice derived from the overall budget.
            using (var notifyCts = new CancellationTokenSource())
            {
                var notifyBudget = notifyReserve > TimeSpan.Zero ? notifyReserve : totalBudget;
                notifyCts.CancelAfter(notifyBudget);
                await NotifyAllSessionsAsync(snapshot, notifyCts.Token).ConfigureAwait(false);
            }

            var gracefulBudget = totalBudget - (notifyReserve > TimeSpan.Zero ? notifyReserve : TimeSpan.Zero);
            if (gracefulBudget < TimeSpan.Zero)
            {
                gracefulBudget = TimeSpan.Zero;
            }

            using var budgetCts = new CancellationTokenSource();
            if (gracefulBudget <= TimeSpan.Zero)
            {
                await budgetCts.CancelAsync().ConfigureAwait(false);
            }
            else
            {
                budgetCts.CancelAfter(gracefulBudget);
            }

            var drainedGracefully = false;
            try
            {
                await Task.WhenAll(tasks).WaitAsync(budgetCts.Token).ConfigureAwait(false);
                drainedGracefully = true;
            }
            catch (OperationCanceledException) when (budgetCts.IsCancellationRequested)
            {
                var remaining = _connections.ToArray();
                StorageNntpListenerLogMessages.DrainBudgetExpired(
                    _logger,
                    remaining.Length,
                    (long)totalBudget.TotalMilliseconds);
                Interlocked.Exchange(ref _forceCloseIssued, 1);
                await ForceCloseRemainingAsync(remaining).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex)
            {
                ExpectedException.Ignore(ex);
                drainedGracefully = true;
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                // ProcessAsync logs expected connection faults and completes successfully; a faulted
                // tracked task here is unexpected and must remain observable without aborting drain.
                LogUnexpectedDrainFailures(tasks, ex);
                drainedGracefully = true;
            }

            if (drainedGracefully)
            {
                return;
            }

            await AwaitSessionCleanupAsync(_connections.Keys.ToArray()).ConfigureAwait(false);
        }

        /// <summary>
        /// Awaits session task completion while the datastore is still running (ownership completion).
        /// </summary>
        private async Task AwaitSessionCleanupAsync(Task[] sessionTasks)
        {
            if (sessionTasks.Length == 0)
            {
                return;
            }

            try
            {
                await Task.WhenAll(sessionTasks).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex)
            {
                ExpectedException.Ignore(ex);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                LogUnexpectedDrainFailures(sessionTasks, ex);
            }
        }

        /// <summary>
        /// Attempts a bounded shutdown <c>400</c> on every tracked session in parallel.
        /// </summary>
        private async Task NotifyAllSessionsAsync(
            KeyValuePair<Task, TrackedConnection>[] sessions,
            CancellationToken budget)
        {
            if (sessions.Length == 0)
            {
                return;
            }

            var notifyTasks = new Task[sessions.Length];
            for (var i = 0; i < sessions.Length; i++)
            {
                notifyTasks[i] = NotifyOneSessionAsync(sessions[i].Value, budget);
            }

            try
            {
                await Task.WhenAll(notifyTasks).ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] Individual notify faults are observed per session.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Individual notify faults are observed per session.
            }
        }

        /// <summary>Notifies one session and records a successful <c>400</c> write for tests.</summary>
        private async Task NotifyOneSessionAsync(TrackedConnection tracked, CancellationToken budget)
        {
            try
            {
                var result = await tracked.TryNotifyServiceUnavailableAsync(budget).ConfigureAwait(false);
                // If the session's ExitAfter won the notify CAS, wait for that attempt to finish so
                // drain does not dispose before the winner's pipe flush completes.
                if (result == StorageShutdownNotifyResult.AlreadyAttempted)
                {
                    try
                    {
                        var waitToken = budget.IsCancellationRequested ? CancellationToken.None : budget;
                        await tracked.WaitForShutdownNotifyFinishedAsync(waitToken).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (budget.IsCancellationRequested)
                    {
                        // Cancellation is the expected outcome of this wait.
                    }
                }

                if (result == StorageShutdownNotifyResult.Written
                    || tracked.ShutdownNotifyWritten)
                {
                    StorageNntpListenerLogMessages.SessionShutdownNotified(_logger, tracked.Remote);
                }
            }
            // codeql[cs/catch-of-all-exceptions] Notification is best-effort per session.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Notification is best-effort per session.
            }
        }

        /// <summary>Resolves the graceful drain budget from runtime options or the test override.</summary>
        private TimeSpan ResolveDrainBudget()
        {
            if (TestGracefulDrainBudgetOverride is { } overrideBudget)
            {
                return overrideBudget < TimeSpan.Zero ? TimeSpan.Zero : overrideBudget;
            }

            var configured = Runtime.GracefulShutdownTimeout;
            return configured < TimeSpan.Zero ? TimeSpan.Zero : configured;
        }

        /// <summary>
        /// Derives the protocol-notification sub-budget from the remaining overall shutdown budget.
        /// Does not extend <see cref="StorageServerRuntimeOptions.GracefulShutdownTimeout"/>.
        /// </summary>
        /// <param name="totalBudget">Total drain budget for this stop.</param>
        /// <returns>Reserved notification slice; zero when the total budget is zero.</returns>
        private TimeSpan ResolveNotificationReserve(TimeSpan totalBudget)
        {
            if (TestNotificationBudgetOverride is { } overrideBudget)
            {
                if (overrideBudget < TimeSpan.Zero)
                {
                    return TimeSpan.Zero;
                }

                return overrideBudget > totalBudget ? totalBudget : overrideBudget;
            }

            if (totalBudget <= TimeSpan.Zero)
            {
                return TimeSpan.Zero;
            }

            // Cap at 2s or 25% of the total budget, whichever is smaller.
            var quarterMs = totalBudget.TotalMilliseconds / 4.0;
            var reserveMs = Math.Min(2000.0, quarterMs);
            return TimeSpan.FromMilliseconds(reserveMs);
        }

        /// <summary>
        /// Force-closes every still-tracked connection after notification was already attempted.
        /// </summary>
        /// <param name="remaining">Snapshot of tracked connections at budget expiry.</param>
        private async Task ForceCloseRemainingAsync(KeyValuePair<Task, TrackedConnection>[] remaining)
        {
            foreach (var pair in remaining)
            {
                try
                {
                    // Unblock ExitAfterShutdownNotifyAsync when notify never started or is stuck.
                    pair.Value.CompleteShutdownNotifyWithoutWrite();
                    StorageNntpListenerLogMessages.SessionForceClosed(_logger, pair.Value.Remote);
                    await pair.Value.ForceCloseAsync().ConfigureAwait(false);
                }
                // codeql[cs/catch-of-all-exceptions] Force-close must continue across all remaining sessions.
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Force-close must continue across all remaining sessions.
                }
            }
        }

        /// <summary>
        /// Test helper: registers a synthetic tracked connection (completed/faulted tasks for drain tests).
        /// </summary>
        internal bool TryAddTrackedConnectionForTests(Task task) =>
            _connections.TryAdd(task, new TrackedConnection("<test>"));

        /// <summary>
        /// Logs unexpected faulted connection tasks observed during drain (expected faults complete successfully).
        /// </summary>
        /// <param name="tasks">Tracked connection tasks.</param>
        /// <param name="awaitException">Exception observed from <see cref="Task.WhenAll(System.Collections.Generic.IEnumerable{System.Threading.Tasks.Task})"/>.</param>
        private void LogUnexpectedDrainFailures(Task[] tasks, Exception awaitException)
        {
            var logged = false;
            foreach (var task in tasks)
            {
                if (task.Exception is null)
                {
                    continue;
                }

                foreach (var inner in task.Exception.Flatten().InnerExceptions)
                {
                    if (inner is OperationCanceledException oce)
                    {
                        ExpectedException.Ignore(oce);
                        continue;
                    }

                    logged = true;
                    StorageNntpListenerLogMessages.ConnectionDrainFailed(_logger, inner);
                }
            }

            if (!logged)
            {
                StorageNntpListenerLogMessages.ConnectionDrainFailed(_logger, awaitException);
            }
        }

        /// <summary>Disposes listen sockets after accept has stopped (alias of <see cref="CloseListenSocketsAsync"/>).</summary>
        private Task DisposeBoundResourcesAsync() => CloseListenSocketsAsync();

        /// <summary>
        /// Tracks one admitted connection for graceful drain, shutdown notification, and force-close.
        /// Force-close disposes the TLS <see cref="NntpConnection"/> (or the accepted socket before
        /// handshake ownership transfers).
        /// </summary>
        internal sealed class TrackedConnection
        {
            /// <summary>Protects socket/connection/session swap and force-close.</summary>
            private readonly object _gate = new();

            /// <summary>Accepted TCP socket before TLS ownership transfer; null afterwards.</summary>
            private Socket? _acceptedSocket;

            /// <summary>Established TLS connection; null before handshake completes.</summary>
            private NntpConnection? _connection;

            /// <summary>Active feed session after TLS; null before session construction.</summary>
            private StorageNntpFeedSession? _session;

            /// <summary>1 after <see cref="ForceCloseAsync"/> has run.</summary>
            private int _forceClosed;

            /// <summary>Initializes tracking for <paramref name="remote"/>.</summary>
            /// <param name="remote">Remote endpoint diagnostic string.</param>
            public TrackedConnection(string remote)
            {
                Remote = remote;
            }

            /// <summary>Remote endpoint string for diagnostics.</summary>
            public string Remote { get; }

            /// <summary>Test observation: force-close has been issued for this connection.</summary>
            public bool ForceClosed => Volatile.Read(ref _forceClosed) == 1;

            /// <summary>Registers the accepted socket until TLS takes ownership.</summary>
            /// <param name="accepted">Accepted TCP socket.</param>
            public void AttachAcceptedSocket(Socket accepted)
            {
                lock (_gate)
                {
                    _acceptedSocket = accepted;
                }
            }

            /// <summary>Registers the TLS connection and clears the pre-handshake socket reference.</summary>
            /// <param name="connection">Established NNTP TLS connection.</param>
            public void AttachConnection(NntpConnection connection)
            {
                ArgumentNullException.ThrowIfNull(connection);
                lock (_gate)
                {
                    _acceptedSocket = null;
                    _connection = connection;
                }
            }

            /// <summary>Registers the feed session for shutdown signaling and <c>400</c> notification.</summary>
            /// <param name="session">Active <see cref="StorageNntpFeedSession"/>.</param>
            public void AttachSession(StorageNntpFeedSession session)
            {
                ArgumentNullException.ThrowIfNull(session);
                lock (_gate)
                {
                    _session = session;
                }
            }

            /// <summary>Forwards attach accounting for the owning listener (tests).</summary>
            /// <param name="listener">Listener that tracks attached session counts.</param>
            public void NoteAttached(StorageNntpListenerService listener) =>
                Interlocked.Increment(ref listener._sessionsAttached);

            /// <summary>Forwards service-shutdown to the attached session when present.</summary>
            public void RequestServiceShutdown()
            {
                StorageNntpFeedSession? session;
                lock (_gate)
                {
                    session = _session;
                }

                session?.RequestServiceShutdown();
            }

            /// <summary>
            /// Best-effort session <c>400</c> notification under <paramref name="budget"/>.
            /// </summary>
            /// <param name="budget">Remaining notification sub-budget.</param>
            /// <returns>Notify outcome; <see cref="StorageShutdownNotifyResult.Skipped"/> when no session.</returns>
            public Task<StorageShutdownNotifyResult> TryNotifyServiceUnavailableAsync(
                CancellationToken budget)
            {
                StorageNntpFeedSession? session;
                lock (_gate)
                {
                    session = _session;
                }

                if (session is null)
                {
                    return Task.FromResult(StorageShutdownNotifyResult.Skipped);
                }

                return session.TryNotifyServiceUnavailableAsync(budget);
            }

            /// <summary>True when the attached session flushed a shutdown <c>400</c>.</summary>
            public bool ShutdownNotifyWritten
            {
                get
                {
                    StorageNntpFeedSession? session;
                    lock (_gate)
                    {
                        session = _session;
                    }

                    return session?.ShutdownNotifyWritten == true;
                }
            }

            /// <summary>Waits for the session's single shutdown-notify attempt to finish.</summary>
            /// <param name="budget">Remaining notification budget.</param>
            public Task WaitForShutdownNotifyFinishedAsync(CancellationToken budget)
            {
                StorageNntpFeedSession? session;
                lock (_gate)
                {
                    session = _session;
                }

                if (session is null)
                {
                    return Task.CompletedTask;
                }

                return session.ShutdownNotifyFinished.WaitAsync(budget);
            }

            /// <summary>
            /// Completes a pending shutdown-notify wait without writing so force-close can unblock the session.
            /// </summary>
            public void CompleteShutdownNotifyWithoutWrite()
            {
                StorageNntpFeedSession? session;
                lock (_gate)
                {
                    session = _session;
                }

                session?.CompleteShutdownNotifyWithoutWrite();
            }

            /// <summary>Clears references when <see cref="ProcessAsync"/> finishes (idempotent with force-close).</summary>
            public void Clear()
            {
                lock (_gate)
                {
                    _acceptedSocket = null;
                    _connection = null;
                    _session = null;
                }
            }

            /// <summary>
            /// Closes the underlying socket/connection so blocked session I/O unblocks. Idempotent.
            /// Does not dispose the hot store; in-flight storage ops continue until they complete.
            /// TLS close-notify is attempted via <see cref="NntpConnection.DisposeAsync"/> and is not
            /// awaited beyond that dispose; a blocked dispose is the transport's concern and force-close
            /// has already abandoned protocol notification.
            /// </summary>
            public async Task ForceCloseAsync()
            {
                if (Interlocked.Exchange(ref _forceClosed, 1) == 1)
                {
                    return;
                }

                Socket? socket;
                NntpConnection? connection;
                lock (_gate)
                {
                    socket = _acceptedSocket;
                    connection = _connection;
                    _acceptedSocket = null;
                }

                if (connection is not null)
                {
                    try
                    {
                        // If a graceful CompleteAsync is already draining, drop the socket so a stuck
                        // SslStream.Write cannot hang force-close / StopAsync (and the process-wide TLS gate).
                        connection.CancelAndDropTransportBestEffort();
                        // Abortive complete cancels the send pump before awaiting drain so a stuck
                        // peer cannot hang force-close; graceful DisposeAsync alone would wait for TLS writes.
                        await connection.CompleteAsync(new IOException("storage-listener-force-close"))
                            .ConfigureAwait(false);
                        await connection.DisposeAsync().ConfigureAwait(false);
                    }
                    catch (ObjectDisposedException)
                    {
                        // The resource is already disposed; teardown continues.
                    }
                    // codeql[cs/catch-of-all-exceptions] Force-close must not fail the drain of other sessions.
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        // Force-close must not fail the drain of other sessions.
                    }

                    return;
                }

                if (socket is not null)
                {
                    try
                    {
                        socket.Dispose();
                    }
                    catch (ObjectDisposedException)
                    {
                        // The resource is already disposed; teardown continues.
                    }
                }
            }
        }
    }

    /// <summary>Local lifecycle states for the StorageServer NNTP listener.</summary>
    public enum StorageNntpListenerState
    {
        /// <summary>Created but not started.</summary>
        Created = 0,

        /// <summary>Start in progress.</summary>
        Starting = 1,

        /// <summary>Accepting connections.</summary>
        Running = 2,

        /// <summary>Shutdown in progress.</summary>
        Retiring = 3,

        /// <summary>Fully stopped.</summary>
        Stopped = 4,
    }
}

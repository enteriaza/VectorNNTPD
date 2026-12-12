using System.Collections.Concurrent;
using System.Net;
using System.Net.Sockets;
using System.Security.Authentication;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Networking.Certificates;
using VectorNNTPD.Common.Networking.Proxy;
using VectorNNTPD.Common.Networking.Transport;
using VectorNNTPD.StorageService.Configuration;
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

        /// <summary>In-flight connection processing tasks keyed for drain on shutdown.</summary>
        private readonly ConcurrentDictionary<Task, byte> _connections = new();

        /// <summary>Cancels accept/session work when the listener retires.</summary>
        private readonly CancellationTokenSource _runCts = new();

        /// <summary>Aggregate accept-loop task set when the listener reaches <see cref="StorageNntpListenerState.Running"/>.</summary>
        private Task? _acceptTask;

        /// <summary>Local listener lifecycle state.</summary>
        private StorageNntpListenerState _state = StorageNntpListenerState.Created;

        /// <summary>1 after <see cref="StartAsync"/> has begun (idempotent start).</summary>
        private int _started;

        /// <summary>1 after <see cref="DisposeAsync"/> has begun.</summary>
        private int _disposed;

        /// <summary>Currently admitted connections against <c>Listener:MaxActiveConnections</c>.</summary>
        private int _activeConnections;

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
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            await DisposeAsync().ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            lock (_gate)
            {
                _state = StorageNntpListenerState.Retiring;
            }

            StorageNntpListenerLogMessages.Retiring(_logger);
            await _runCts.CancelAsync().ConfigureAwait(false);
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

            // Drain in-flight sessions (including TAKETHIS body discard) before releasing listen resources.
            await DrainConnectionsAsync().ConfigureAwait(false);
            await DisposeBoundResourcesAsync().ConfigureAwait(false);
            _runCts.Dispose();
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
                accepted.Dispose();
                return ValueTask.CompletedTask;
            }

            StorageNntpListenerLogMessages.Accepted(_logger, remote, ActiveConnections);
            var connection = ProcessAsync(accepted, remote, cancellationToken);
            _connections[connection] = 0;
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
        /// <param name="cancellationToken">Listener run token.</param>
        private async Task ProcessAsync(Socket accepted, string remote, CancellationToken cancellationToken)
        {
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
                try
                {
                    connection = await NntpConnection.StartTlsAsync(
                            accepted,
                            _certificates,
                            identity,
                            _logger,
                            handshakeCts.Token)
                        .ConfigureAwait(false);
                    socketOwnedByConnection = true;
                }
                catch (OperationCanceledException) when (handshakeCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
                {
                    throw new TimeoutException("tls-handshake");
                }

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
                    var endReason = await session.RunAsync(cancellationToken).ConfigureAwait(false);
                    if (endReason == StorageNntpFeedSessionEndReason.PeerDisconnected)
                    {
                        // Shared transport surfaces peer close as EOF on the next command read;
                        // that path completes RunAsync without throwing IOException.
                        StorageNntpListenerLogMessages.ConnectionPeerDisconnected(_logger, remote);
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
                if (!socketOwnedByConnection)
                {
                    try
                    {
                        accepted.Dispose();
                    }
                    catch (ObjectDisposedException ex)
                    {
                        // Handshake failure or concurrent teardown may already have disposed the socket.
                        ExpectedException.Ignore(ex);
                    }
                }

                ReleaseAdmit();
            }
        }

        /// <summary>
        /// Atomically increments <see cref="_activeConnections"/> when under
        /// <c>Listener:MaxActiveConnections</c>.
        /// </summary>
        /// <returns><see langword="true"/> when the connection was admitted.</returns>
        private bool TryAdmit()
        {
            while (true)
            {
                var current = Volatile.Read(ref _activeConnections);
                if (current >= Runtime.Listener.MaxActiveConnections)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _activeConnections, current + 1, current) == current)
                {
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
        /// Awaits every tracked connection task so in-flight TAKETHIS bodies can finish before stop completes.
        /// </summary>
        private async Task DrainConnectionsAsync()
        {
            var tasks = _connections.Keys.ToArray();
            if (tasks.Length == 0)
            {
                return;
            }

            try
            {
                // Wait for every tracked connection so one fault cannot skip cleanup of the others.
                await Task.WhenAll(tasks).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex)
            {
                ExpectedException.Ignore(ex);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                // ProcessAsync logs expected connection faults and completes successfully; a faulted
                // tracked task here is unexpected and must remain observable without aborting drain.
                LogUnexpectedDrainFailures(tasks, ex);
            }
        }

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

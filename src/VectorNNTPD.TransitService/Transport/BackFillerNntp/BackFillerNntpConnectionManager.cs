using System.Collections.Concurrent;
using System.Net.Security;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.TransitService.Configuration;

namespace VectorNNTPD.TransitService.Transport.BackFillerNntp
{
    /// <summary>
    /// Owns every pooled BackFiller TLS NNTP cache connection in the process, keyed by <c>(fqdn, listenerPort)</c>.
    /// </summary>
    /// <remarks>
    /// <para>
    /// A retrieval is admitted per endpoint up to <see cref="BackFillerNntpOptions.MaxPendingPerEndpoint"/> (in flight
    /// plus waiting); beyond that it fails at once. An admitted retrieval takes the most recently idled healthy
    /// connection, or opens a new one when the endpoint is under
    /// <see cref="BackFillerNntpOptions.MaxConnectionsPerEndpoint"/> and the process is under
    /// <see cref="BackFillerNntpOptions.MaxConnectionsPerProcess"/>, or waits for a hand-off until the caller's
    /// cancellation token or shutdown (after Article Work Found the caller token is the absolute retrieval deadline).
    /// <see cref="BackFillerNntpOptions.ConnectTimeoutSeconds"/> bounds TCP connect and establishment-gate waits only.
    /// When only the process limit blocks an endpoint that has no connection of its own, one idle connection to another
    /// endpoint is retired to make room.
    /// </para>
    /// <para>
    /// Establishment is single-flight per endpoint: while one connection to an endpoint is being established, other
    /// retrievals for it wait, and when the establishment finishes one waiter is woken to start the next if demand
    /// remains. Process-wide, <see cref="BackFillerNntpOptions.MaxConcurrentEstablishments"/> bounds concurrent
    /// establishments. No lock is held across network I/O. A waiter is resolved exactly once: either a releaser hands
    /// it a connection or its own cancellation/deadline wins; a connection is never handed to a waiter that has
    /// already given up.
    /// </para>
    /// <para>
    /// Idle connections older than <see cref="BackFillerNntpOptions.IdleTimeoutSeconds"/> are never reused and are
    /// closed by a periodic sweep (<see cref="Execution"/>) and lazily on acquire.
    /// </para>
    /// <para>
    /// <see cref="StopAsync"/> rejects new retrievals, cancels in-flight transactions (their connections retire),
    /// releases waiters, waits for admitted retrievals to finish (bounded by the stop token), then closes every idle
    /// connection. It is registered as an <see cref="IApplicationService"/> before the NNTP listeners, so it stops
    /// after them.
    /// </para>
    /// </remarks>
    internal sealed class BackFillerNntpConnectionManager : IApplicationService, IAsyncDisposable, IDisposable
    {
        private readonly ILogger<BackFillerNntpConnectionManager> _logger;
        private readonly BackFillerNntpOptions _options;
        private readonly TimeProvider _time;
        private readonly ConcurrentDictionary<EndpointKey, EndpointPool> _endpoints = new();
        private readonly SemaphoreSlim _establishGate;
        private readonly CancellationTokenSource _shutdown = new();
        private readonly TaskCompletionSource _drained = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private Task? _sweep;
        private int _connections;
        private int _establishing;
        private int _admitted;
        private int _stopping;
        private int _disposed;
        private long _establishedTotal;
        private long _establishFailures;
        private long _retiredTotal;
        private long _reusedTotal;
        private long _saturatedTotal;

        /// <summary>Initializes the manager from the validated <c>Nntpd:BackFillerNntp</c> snapshot.</summary>
        /// <param name="logger">Lifecycle and rare-event logger.</param>
        /// <param name="options">Validated NNTPD options.</param>
        public BackFillerNntpConnectionManager(
            ILogger<BackFillerNntpConnectionManager> logger,
            IOptions<NntpdOptions> options)
            : this(logger, options.Value.BackFillerNntp ?? new BackFillerNntpOptions(), TimeProvider.System)
        {
        }

        /// <summary>Initializes the manager with explicit options and clock (tests).</summary>
        /// <param name="logger">Lifecycle and rare-event logger.</param>
        /// <param name="options">Pool limits and timeouts.</param>
        /// <param name="timeProvider">Clock for idle age and the sweep timer.</param>
        internal BackFillerNntpConnectionManager(
            ILogger<BackFillerNntpConnectionManager> logger,
            BackFillerNntpOptions options,
            TimeProvider timeProvider)
        {
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(timeProvider);
            _logger = logger;
            _options = options;
            _time = timeProvider;
            _establishGate = new SemaphoreSlim(options.MaxConcurrentEstablishments, options.MaxConcurrentEstablishments);
            IdleTimeout = TimeSpan.FromSeconds(options.IdleTimeoutSeconds);
            ConnectTimeout = TimeSpan.FromSeconds(options.ConnectTimeoutSeconds);
            TlsHandshakeTimeout = TimeSpan.FromSeconds(options.TlsHandshakeTimeoutSeconds);
            ArticleIoTimeout = TimeSpan.FromSeconds(options.ArticleIoTimeoutSeconds);
        }

        /// <inheritdoc />
        public string Name => "BackFiller NNTP cache client";

        /// <summary>Gets the idle sweep loop after <see cref="StartAsync"/>; null before start.</summary>
        public Task? Execution => _sweep;

        /// <summary>Gets the per-read/per-write no-progress budget for one <c>ARTICLE</c> transaction.</summary>
        internal TimeSpan ArticleIoTimeout { get; }

        /// <summary>Gets the age after which an idle connection is not reused.</summary>
        internal TimeSpan IdleTimeout { get; }

        /// <summary>Gets the TCP connect budget, which also bounds a wait for a pooled connection.</summary>
        internal TimeSpan ConnectTimeout { get; }

        /// <summary>Gets the TLS handshake budget (greeting read gets the same budget).</summary>
        internal TimeSpan TlsHandshakeTimeout { get; }

        /// <summary>Gets a token cancelled when <see cref="StopAsync"/> begins.</summary>
        internal CancellationToken ShutdownToken => _shutdown.Token;

        /// <summary>Test-only TLS server certificate validation override.</summary>
        internal RemoteCertificateValidationCallback? ServerCertificateValidationCallback { get; set; }

        /// <summary>Test-only TCP dial host; TLS still targets the Success <c>fqdn</c>.</summary>
        internal string? TestTcpConnectHost { get; set; }

        /// <summary>
        /// Test-only replacement for TCP+TLS. Returns an already-secured duplex stream; the greeting is still read.
        /// </summary>
        internal Func<string, int, CancellationToken, ValueTask<Stream>>? TestStreamFactory { get; set; }

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            _sweep ??= RunIdleSweepAsync(_shutdown.Token);
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _stopping, 1) != 0)
            {
                return;
            }

            await _shutdown.CancelAsync().ConfigureAwait(false);
            foreach (var pool in _endpoints.Values)
            {
                lock (pool.Gate)
                {
                    pool.ReleaseAllWaitersLocked();
                }
            }

            if (Volatile.Read(ref _admitted) == 0)
            {
                _drained.TrySetResult();
            }

            try
            {
                await _drained.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                BackFillerNntpLogMessages.StopDrainAbandoned(_logger, Volatile.Read(ref _admitted));
            }

            await RetireAllIdleAsync().ConfigureAwait(false);
            if (_sweep is { } sweep)
            {
                try
                {
                    await sweep.ConfigureAwait(false);
                }
                catch (OperationCanceledException ex)
                {
                    _ = ex; // observed; the sweep ends by cancellation
                }
            }

            BackFillerNntpLogMessages.Stopped(
                _logger,
                Interlocked.Read(ref _establishedTotal),
                Interlocked.Read(ref _reusedTotal),
                Interlocked.Read(ref _retiredTotal),
                Interlocked.Read(ref _establishFailures),
                Interlocked.Read(ref _saturatedTotal));
        }

        /// <summary>
        /// Admits one retrieval for the endpoint and returns an exclusive lease on a healthy connection.
        /// </summary>
        /// <param name="host">Canonical Success <c>fqdn</c>.</param>
        /// <param name="port">Canonical Success <c>listenerPort</c>.</param>
        /// <param name="cancellationToken">Caller cancellation.</param>
        /// <returns>A lease, or a failure detail when the retrieval is not admitted or no connection is available.</returns>
        /// <exception cref="OperationCanceledException"><paramref name="cancellationToken"/> was cancelled.</exception>
        /// <remarks>
        /// The caller must pass a returned lease to <see cref="ReleaseAsync"/> exactly once, after the transaction and
        /// before any customer write.
        /// </remarks>
        internal async ValueTask<(BackFillerNntpLease? Lease, string? Failure)> AcquireAsync(
            string host,
            int port,
            CancellationToken cancellationToken)
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) != 0, this);
            cancellationToken.ThrowIfCancellationRequested();
            if (Volatile.Read(ref _stopping) != 0)
            {
                return (null, "BackFiller NNTP client is shutting down.");
            }

            var key = new EndpointKey(host, port);
            EndpointPool pool;
            while (true)
            {
                pool = _endpoints.GetOrAdd(key, static k => new EndpointPool(k));
                lock (pool.Gate)
                {
                    if (pool.Removed)
                    {
                        continue;
                    }

                    if (pool.Pending >= _options.MaxPendingPerEndpoint)
                    {
                        Interlocked.Increment(ref _saturatedTotal);
                        BackFillerNntpLogMessages.EndpointSaturated(_logger, host, port, pool.Pending);
                        return (null, "BackFiller endpoint has too many pending retrievals.");
                    }

                    pool.Pending++;
                }

                break;
            }

            Interlocked.Increment(ref _admitted);
            var leased = false;
            try
            {
                var result = await AcquireAdmittedAsync(pool, cancellationToken).ConfigureAwait(false);
                leased = result.Lease is not null;
                return result;
            }
            finally
            {
                if (!leased)
                {
                    ExitAdmission(pool);
                }
            }
        }

        /// <summary>
        /// Returns a lease's connection to the pool (or hands it to a waiter), or retires it when it is no longer
        /// healthy or the manager is stopping. Ends the lease's admission.
        /// </summary>
        /// <param name="lease">Lease from <see cref="AcquireAsync"/>. Released at most once.</param>
        /// <returns>A task that completes after a retired connection has been disposed.</returns>
        internal async ValueTask ReleaseAsync(BackFillerNntpLease lease)
        {
            ArgumentNullException.ThrowIfNull(lease);
            if (!lease.TryMarkReleased())
            {
                return;
            }

            var pool = lease.Pool;
            var connection = lease.Connection;
            try
            {
                if (connection.IsRetired || Volatile.Read(ref _stopping) != 0)
                {
                    connection.Retire("Released while stopping.");
                    await RetireAsync(pool, connection).ConfigureAwait(false);
                    return;
                }

                lock (pool.Gate)
                {
                    if (!pool.TryHandOffLocked(connection))
                    {
                        connection.IdleSinceTimestamp = _time.GetTimestamp();
                        pool.Idle.Add(connection);
                    }
                }
            }
            finally
            {
                ExitAdmission(pool);
            }
        }

        /// <summary>
        /// Closes every idle connection to the endpoint. Used after a reused connection proved stale, which
        /// usually means the listener restarted and every idle connection to it is dead.
        /// </summary>
        /// <param name="host">Endpoint host.</param>
        /// <param name="port">Endpoint port.</param>
        /// <returns>A task that completes after the connections are disposed.</returns>
        internal async ValueTask RetireIdleAsync(string host, int port)
        {
            if (!_endpoints.TryGetValue(new EndpointKey(host, port), out var pool))
            {
                return;
            }

            BackFillerNntpConnection[] idle;
            lock (pool.Gate)
            {
                idle = [.. pool.Idle];
                pool.Idle.Clear();
            }

            foreach (var connection in idle)
            {
                connection.Retire("Endpoint idle connections are stale.");
                await RetireAsync(pool, connection).ConfigureAwait(false);
            }
        }

        /// <summary>Closes idle connections whose age reached <see cref="IdleTimeout"/> and forgets unused endpoints.</summary>
        /// <returns>A task that completes after expired connections are disposed.</returns>
        internal async ValueTask SweepIdleAsync()
        {
            var now = _time.GetTimestamp();
            List<(EndpointPool Pool, BackFillerNntpConnection Connection)>? expired = null;
            foreach (var (key, pool) in _endpoints)
            {
                lock (pool.Gate)
                {
                    while (pool.Idle.Count > 0 && IsExpired(pool.Idle[0], now))
                    {
                        (expired ??= []).Add((pool, pool.Idle[0]));
                        pool.Idle.RemoveAt(0);
                    }

                    if (pool.Count == 0 && pool.Pending == 0 && pool.Waiters.Count == 0 && pool.Idle.Count == 0)
                    {
                        pool.Removed = true;
                        _endpoints.TryRemove(new KeyValuePair<EndpointKey, EndpointPool>(key, pool));
                    }
                }
            }

            if (expired is null)
            {
                return;
            }

            foreach (var (pool, connection) in expired)
            {
                connection.Retire("Idle timeout.");
                await RetireAsync(pool, connection).ConfigureAwait(false);
            }
        }

        /// <summary>Returns a point-in-time view of process-wide counters.</summary>
        /// <returns>Counters read without a global lock; individual values are each consistent.</returns>
        internal BackFillerNntpPoolSnapshot GetSnapshot()
        {
            var idle = 0;
            foreach (var pool in _endpoints.Values)
            {
                lock (pool.Gate)
                {
                    idle += pool.Idle.Count;
                }
            }

            return new BackFillerNntpPoolSnapshot(
                Volatile.Read(ref _connections),
                Volatile.Read(ref _establishing),
                idle,
                Volatile.Read(ref _admitted),
                Interlocked.Read(ref _establishedTotal),
                Interlocked.Read(ref _reusedTotal),
                Interlocked.Read(ref _retiredTotal),
                Interlocked.Read(ref _establishFailures),
                Interlocked.Read(ref _saturatedTotal));
        }

        /// <summary>Returns per-endpoint counts (tests and diagnostics).</summary>
        /// <param name="host">Endpoint host.</param>
        /// <param name="port">Endpoint port.</param>
        /// <returns>Connections (including establishing), idle, admitted, and waiting counts; zero when unknown.</returns>
        internal (int Connections, int Idle, int Pending, int Waiters) GetEndpointCounts(string host, int port)
        {
            if (!_endpoints.TryGetValue(new EndpointKey(host, port), out var pool))
            {
                return default;
            }

            lock (pool.Gate)
            {
                return (pool.Count, pool.Idle.Count, pool.Pending, pool.Waiters.Count);
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            using (var bounded = new CancellationTokenSource(TlsHandshakeTimeout))
            {
                await StopAsync(bounded.Token).ConfigureAwait(false);
            }

            _shutdown.Dispose();
            _establishGate.Dispose();
        }

        /// <inheritdoc />
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            Volatile.Write(ref _stopping, 1);
            _shutdown.Cancel();
            foreach (var pool in _endpoints.Values)
            {
                BackFillerNntpConnection[] idle;
                lock (pool.Gate)
                {
                    pool.ReleaseAllWaitersLocked();
                    idle = [.. pool.Idle];
                    pool.Idle.Clear();
                }

                foreach (var connection in idle)
                {
                    connection.Dispose();
                }
            }

            _shutdown.Dispose();
            _establishGate.Dispose();
        }

        private async ValueTask<(BackFillerNntpLease? Lease, string? Failure)> AcquireAdmittedAsync(
            EndpointPool pool,
            CancellationToken cancellationToken)
        {
            CancellationTokenSource? waitDeadline = null;
            try
            {
                while (true)
                {
                    if (Volatile.Read(ref _stopping) != 0)
                    {
                        return (null, "BackFiller NNTP client is shutting down.");
                    }

                    BackFillerNntpConnection? idle = null;
                    List<BackFillerNntpConnection>? expired = null;
                    var reserved = false;
                    var processLimited = false;
                    Waiter? waiter = null;
                    var now = _time.GetTimestamp();
                    lock (pool.Gate)
                    {
                        while (pool.Idle.Count > 0)
                        {
                            var candidate = pool.Idle[^1];
                            pool.Idle.RemoveAt(pool.Idle.Count - 1);
                            if (candidate.IsRetired || IsExpired(candidate, now))
                            {
                                (expired ??= []).Add(candidate);
                                continue;
                            }

                            idle = candidate;
                            break;
                        }

                        if (idle is null)
                        {
                            if (pool.Count < _options.MaxConnectionsPerEndpoint
                                && !pool.Creating
                                && TryReserveProcessSlot())
                            {
                                pool.Count++;
                                pool.Creating = true;
                                reserved = true;
                            }
                            else if (pool.Count > 0)
                            {
                                waiter = pool.EnqueueWaiterLocked();
                            }
                            else
                            {
                                processLimited = true;
                            }
                        }
                    }

                    if (expired is not null)
                    {
                        foreach (var stale in expired)
                        {
                            stale.Retire("Idle timeout.");
                            await RetireAsync(pool, stale).ConfigureAwait(false);
                        }
                    }

                    if (idle is not null)
                    {
                        Interlocked.Increment(ref _reusedTotal);
                        return (new BackFillerNntpLease(pool, idle, reused: true), null);
                    }

                    if (reserved)
                    {
                        return await EstablishAsync(pool, cancellationToken).ConfigureAwait(false);
                    }

                    if (processLimited)
                    {
                        if (await TryEvictIdleElsewhereAsync(pool.Key).ConfigureAwait(false))
                        {
                            continue;
                        }

                        Interlocked.Increment(ref _saturatedTotal);
                        BackFillerNntpLogMessages.ProcessSaturated(_logger, pool.Key.Host, pool.Key.Port, Volatile.Read(ref _connections));
                        return (null, "BackFiller NNTP process connection limit reached.");
                    }

                    if (waitDeadline is null)
                    {
                        // Hand-off wait is bounded by the caller (absolute Found-collection deadline) and shutdown.
                        // ConnectTimeout must not abandon an admitted collection while that budget remains.
                        waitDeadline = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _shutdown.Token);
                    }

                    BackFillerNntpConnection? handed;
                    using (waitDeadline.Token.UnsafeRegister(static state => ((Waiter)state!).TrySetCanceled(), waiter))
                    {
                        try
                        {
                            handed = await waiter!.Task.ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                            lock (pool.Gate)
                            {
                                pool.RemoveWaiterLocked(waiter!);
                            }

                            cancellationToken.ThrowIfCancellationRequested();
                            if (Volatile.Read(ref _stopping) != 0)
                            {
                                return (null, "BackFiller NNTP client is shutting down.");
                            }

                            // Caller and shutdown tokens are the only cancel sources on waitDeadline.
                            return (null, "BackFiller NNTP client is shutting down.");
                        }
                    }

                    if (handed is not null)
                    {
                        Interlocked.Increment(ref _reusedTotal);
                        return (new BackFillerNntpLease(pool, handed, reused: true), null);
                    }

                    // Null hand-off: capacity changed (retirement or shutdown). Re-evaluate.
                }
            }
            finally
            {
                VectorNNTPD.Common.Core.DisposalHelpers.Release(waitDeadline);
            }
        }

        /// <summary>
        /// Opens a connection for a slot already reserved in <paramref name="pool"/> and the process count, then clears
        /// the endpoint's single-flight flag and wakes one waiter.
        /// </summary>
        private async ValueTask<(BackFillerNntpLease? Lease, string? Failure)> EstablishAsync(
            EndpointPool pool,
            CancellationToken cancellationToken)
        {
            try
            {
                return await EstablishReservedAsync(pool, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                lock (pool.Gate)
                {
                    pool.Creating = false;
                    pool.SignalOneWaiterLocked();
                }
            }
        }

        private async ValueTask<(BackFillerNntpLease? Lease, string? Failure)> EstablishReservedAsync(
            EndpointPool pool,
            CancellationToken cancellationToken)
        {
            BackFillerNntpConnection? connection = null;
            string? failure = null;
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _shutdown.Token);
            var entered = false;
            try
            {
                using (var gateWait = CancellationTokenSource.CreateLinkedTokenSource(linked.Token))
                {
                    gateWait.CancelAfter(ConnectTimeout);
                    try
                    {
                        await _establishGate.WaitAsync(gateWait.Token).ConfigureAwait(false);
                        entered = true;
                    }
                    catch (OperationCanceledException) when (!linked.IsCancellationRequested)
                    {
                        failure = "Timed out waiting for a BackFiller NNTP establishment slot.";
                    }
                }

                if (entered)
                {
                    Interlocked.Increment(ref _establishing);
                    try
                    {
                        connection = await OpenConnectionAsync(pool.Key, linked.Token).ConfigureAwait(false);
                    }
                    finally
                    {
                        Interlocked.Decrement(ref _establishing);
                    }
                }
            }
            catch (BackFillerNntpConnectionException ex)
            {
                failure = ex.Message;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                FreeSlot(pool);
                throw;
            }
            catch (OperationCanceledException) when (_shutdown.IsCancellationRequested)
            {
                failure = "BackFiller NNTP client is shutting down.";
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                failure = "Connection establishment failed: " + ex.GetType().Name;
            }
            finally
            {
                if (entered)
                {
                    _establishGate.Release();
                }
            }

            if (connection is null)
            {
                Interlocked.Increment(ref _establishFailures);
                BackFillerNntpLogMessages.EstablishFailed(_logger, pool.Key.Host, pool.Key.Port, failure ?? "unknown");
                FreeSlot(pool);
                return (null, failure ?? "Connection establishment failed.");
            }

            if (Volatile.Read(ref _stopping) != 0)
            {
                connection.Retire("Established while stopping.");
                await RetireAsync(pool, connection).ConfigureAwait(false);
                return (null, "BackFiller NNTP client is shutting down.");
            }

            Interlocked.Increment(ref _establishedTotal);
            BackFillerNntpLogMessages.Established(_logger, pool.Key.Host, pool.Key.Port, Volatile.Read(ref _connections));
            return (new BackFillerNntpLease(pool, connection, reused: false), null);
        }

        private async Task<BackFillerNntpConnection> OpenConnectionAsync(EndpointKey key, CancellationToken cancellationToken)
        {
            if (TestStreamFactory is { } factory)
            {
                Stream stream;
                try
                {
                    stream = await factory(key.Host, key.Port, cancellationToken).ConfigureAwait(false);
                }
                catch (IOException ex)
                {
                    throw new BackFillerNntpConnectionException("Test stream factory failed.", ex);
                }

                return await BackFillerNntpConnection.OpenAsync(
                    key.Host,
                    key.Port,
                    stream,
                    socketOwner: null,
                    TlsHandshakeTimeout,
                    cancellationToken).ConfigureAwait(false);
            }

            return await BackFillerNntpConnection.ConnectAsync(
                key.Host,
                key.Port,
                ConnectTimeout,
                TlsHandshakeTimeout,
                ServerCertificateValidationCallback,
                TestTcpConnectHost,
                cancellationToken).ConfigureAwait(false);
        }

        /// <summary>Removes a connection that is no longer pooled from the counts and disposes it.</summary>
        private async ValueTask RetireAsync(EndpointPool pool, BackFillerNntpConnection connection)
        {
            Interlocked.Increment(ref _retiredTotal);
            BackFillerNntpLogMessages.Retired(
                _logger,
                pool.Key.Host,
                pool.Key.Port,
                connection.RetireReason ?? "unspecified",
                connection.CompletedTransactions);
            FreeSlot(pool);
            try
            {
                await connection.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is IOException or ObjectDisposedException)
            {
                _ = ex; // observed; a broken transport may fault on close
            }
        }

        /// <summary>Releases one endpoint and process slot and wakes one waiter to re-evaluate capacity.</summary>
        private void FreeSlot(EndpointPool pool)
        {
            lock (pool.Gate)
            {
                pool.Count--;
                pool.SignalOneWaiterLocked();
            }

            Interlocked.Decrement(ref _connections);
        }

        private async ValueTask<bool> TryEvictIdleElsewhereAsync(EndpointKey requester)
        {
            foreach (var pool in _endpoints.Values)
            {
                if (pool.Key == requester)
                {
                    continue;
                }

                BackFillerNntpConnection? victim = null;
                lock (pool.Gate)
                {
                    if (pool.Idle.Count > 0)
                    {
                        victim = pool.Idle[0];
                        pool.Idle.RemoveAt(0);
                    }
                }

                if (victim is not null)
                {
                    victim.Retire("Evicted for another endpoint at the process connection limit.");
                    await RetireAsync(pool, victim).ConfigureAwait(false);
                    return true;
                }
            }

            return false;
        }

        private async ValueTask RetireAllIdleAsync()
        {
            foreach (var pool in _endpoints.Values)
            {
                BackFillerNntpConnection[] idle;
                lock (pool.Gate)
                {
                    idle = [.. pool.Idle];
                    pool.Idle.Clear();
                }

                foreach (var connection in idle)
                {
                    connection.Retire("Shutdown.");
                    await RetireAsync(pool, connection).ConfigureAwait(false);
                }
            }
        }

        private bool TryReserveProcessSlot()
        {
            while (true)
            {
                var current = Volatile.Read(ref _connections);
                if (current >= _options.MaxConnectionsPerProcess)
                {
                    return false;
                }

                if (Interlocked.CompareExchange(ref _connections, current + 1, current) == current)
                {
                    return true;
                }
            }
        }

        private void ExitAdmission(EndpointPool pool)
        {
            lock (pool.Gate)
            {
                pool.Pending--;
            }

            if (Interlocked.Decrement(ref _admitted) == 0 && Volatile.Read(ref _stopping) != 0)
            {
                _drained.TrySetResult();
            }
        }

        private bool IsExpired(BackFillerNntpConnection connection, long now) =>
            _time.GetElapsedTime(connection.IdleSinceTimestamp, now) >= IdleTimeout;

        private async Task RunIdleSweepAsync(CancellationToken cancellationToken)
        {
            await Task.Yield();
            var period = TimeSpan.FromTicks(Math.Clamp(IdleTimeout.Ticks / 4, TimeSpan.TicksPerSecond, 5 * TimeSpan.TicksPerSecond));
            using var timer = new PeriodicTimer(period, _time);
            try
            {
                while (await timer.WaitForNextTickAsync(cancellationToken).ConfigureAwait(false))
                {
                    await SweepIdleAsync().ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Normal stop.
            }
        }

        /// <summary>Pool identity: canonical host and port. TLS is implied; there is no plaintext mode.</summary>
        internal readonly record struct EndpointKey(string Host, int Port);

        /// <summary>
        /// Per-endpoint state. Every field is read and written only under <see cref="Gate"/>.
        /// </summary>
        internal sealed class EndpointPool(EndpointKey key)
        {
            /// <summary>Gets the endpoint identity.</summary>
            public EndpointKey Key { get; } = key;

            /// <summary>Gets the lock guarding this pool.</summary>
            public object Gate { get; } = new();

            /// <summary>Gets idle healthy connections, oldest first. Reuse takes the most recent (end).</summary>
            public List<BackFillerNntpConnection> Idle { get; } = [];

            /// <summary>Gets waiters in arrival order.</summary>
            public LinkedList<Waiter> Waiters { get; } = new();

            /// <summary>Gets or sets connections that exist or are being established (idle, leased, establishing).</summary>
            public int Count { get; set; }

            /// <summary>Gets or sets admitted retrievals (leased plus waiting plus establishing).</summary>
            public int Pending { get; set; }

            /// <summary>Gets or sets whether the sweep removed this pool from the dictionary. A removed pool is not reused.</summary>
            public bool Removed { get; set; }

            /// <summary>Gets or sets whether one establishment for this endpoint is in progress (single-flight).</summary>
            public bool Creating { get; set; }

            public Waiter EnqueueWaiterLocked()
            {
                var waiter = new Waiter();
                waiter.Node = Waiters.AddLast(waiter);
                return waiter;
            }

            public void RemoveWaiterLocked(Waiter waiter)
            {
                if (waiter.Node is { List: not null } node)
                {
                    Waiters.Remove(node);
                }
            }

            /// <summary>Hands <paramref name="connection"/> to the first waiter that has not given up.</summary>
            public bool TryHandOffLocked(BackFillerNntpConnection connection)
            {
                while (Waiters.First is { } node)
                {
                    Waiters.RemoveFirst();
                    if (node.Value.TrySetResult(connection))
                    {
                        return true;
                    }
                }

                return false;
            }

            /// <summary>Wakes the first live waiter with a null hand-off so it re-evaluates capacity.</summary>
            public void SignalOneWaiterLocked()
            {
                while (Waiters.First is { } node)
                {
                    Waiters.RemoveFirst();
                    if (node.Value.TrySetResult(null))
                    {
                        return;
                    }
                }
            }

            public void ReleaseAllWaitersLocked()
            {
                while (Waiters.First is { } node)
                {
                    Waiters.RemoveFirst();
                    node.Value.TrySetResult(null);
                }
            }
        }

        /// <summary>
        /// One waiting retrieval. Completed exactly once: a connection hand-off, a null capacity signal, or cancellation.
        /// Continuations run asynchronously so a releaser holding the pool lock never runs waiter code inline.
        /// </summary>
        internal sealed class Waiter() : TaskCompletionSource<BackFillerNntpConnection?>(TaskCreationOptions.RunContinuationsAsynchronously)
        {
            /// <summary>Gets or sets the node in <see cref="EndpointPool.Waiters"/> while queued.</summary>
            public LinkedListNode<Waiter>? Node { get; set; }
        }
    }

    /// <summary>
    /// Exclusive use of one pooled connection for one <c>ARTICLE</c> transaction. Does not own the connection.
    /// </summary>
    internal sealed class BackFillerNntpLease
    {
        private int _released;

        internal BackFillerNntpLease(
            BackFillerNntpConnectionManager.EndpointPool pool,
            BackFillerNntpConnection connection,
            bool reused)
        {
            Pool = pool;
            Connection = connection;
            Reused = reused;
        }

        /// <summary>Gets the owning endpoint pool.</summary>
        internal BackFillerNntpConnectionManager.EndpointPool Pool { get; }

        /// <summary>Gets the leased connection.</summary>
        internal BackFillerNntpConnection Connection { get; }

        /// <summary>Gets whether the connection was idle in the pool (not newly established) when leased.</summary>
        internal bool Reused { get; }

        internal bool TryMarkReleased() => Interlocked.Exchange(ref _released, 1) == 0;
    }

    /// <summary>Process-wide BackFiller NNTP pool counters.</summary>
    /// <param name="Connections">Open plus establishing connections.</param>
    /// <param name="Establishing">Connections currently in TCP/TLS/greeting.</param>
    /// <param name="Idle">Healthy idle connections.</param>
    /// <param name="Admitted">Retrievals currently admitted (leased, waiting, or establishing).</param>
    /// <param name="EstablishedTotal">Connections successfully established.</param>
    /// <param name="ReusedTotal">Leases served by an existing connection.</param>
    /// <param name="RetiredTotal">Connections closed for any reason.</param>
    /// <param name="EstablishFailuresTotal">Failed establishment attempts.</param>
    /// <param name="SaturatedTotal">Retrievals rejected or timed out for capacity.</param>
    internal readonly record struct BackFillerNntpPoolSnapshot(
        int Connections,
        int Establishing,
        int Idle,
        int Admitted,
        long EstablishedTotal,
        long ReusedTotal,
        long RetiredTotal,
        long EstablishFailuresTotal,
        long SaturatedTotal);
}

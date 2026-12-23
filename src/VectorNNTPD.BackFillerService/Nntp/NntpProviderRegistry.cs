using System.Collections.Concurrent;
using System.Runtime.ExceptionServices;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.Common.Core;

namespace VectorNNTPD.BackFillerService.Nntp
{
    /// <summary>
    /// Owns one <see cref="NntpSessionPool"/> per configured provider with MaxSessions &gt; 0.
    /// Eagerly establishes MaxSessions NNTP slots and publishes usable capacity.
    /// </summary>
    /// <remarks>
    /// Pools are keyed by backbone with ordinal ignore-case comparison.
    /// <see cref="StartAsync"/> fills pools from the current catalog.
    /// <see cref="ApplySnapshotAsync"/> keeps a pool whose provider record is unchanged, rebinds a max-sessions shrink, and otherwise replaces the pool.
    /// </remarks>
    internal sealed class NntpProviderRegistry : IHostedService, IAsyncDisposable
    {
        /// <summary>Catalog consulted by <see cref="TryGetPool"/> and <see cref="PublishCapacity"/>.</summary>
        private readonly IBackFillerProviderCatalog _catalog;

        /// <summary>Transport passed to every pool this registry creates.</summary>
        private readonly INntpTransportFactory _transport;

        /// <summary>Session options passed to every pool this registry creates.</summary>
        private readonly NntpSessionOptions _options;

        /// <summary>
        /// Absolute budget for one <see cref="StopAsync"/> or <see cref="DisposeAsync"/>.
        /// Captured once as an <see cref="NntpShutdownDeadline"/> and shared by every pool in that call.
        /// </summary>
        private readonly TimeSpan _shutdownGrace;

        /// <summary>
        /// Application-wide establishment concurrency gate shared by every pool this registry creates.
        /// </summary>
        private readonly ProviderSessionEstablishmentGate _establishment;

        /// <summary>Logger for capacity publication and consumer-reconcile failures.</summary>
        private readonly ILogger<NntpProviderRegistry> _logger;

        /// <summary>Snapshot replaced by <see cref="PublishCapacity"/> and cleared on dispose.</summary>
        private readonly BackboneUsableCapacityState _capacity;

        /// <summary>Test-supplied reconciler. When null, <see cref="Consumers"/> resolves one from <see cref="_services"/>.</summary>
        private readonly IArticleWorkConsumerReconciliation? _consumers;

        /// <summary>Host provider used to resolve consumers after construction. Null when tests pass <see cref="_consumers"/> directly.</summary>
        private readonly IServiceProvider? _services;

        /// <summary>Serializes early Article Work startup ownership.</summary>
        private readonly Lock _earlyArticleWorkGate = new();

        /// <summary>Background early Article Work startup. Null when this registry did not start it.</summary>
        private Task? _earlyArticleWork;

        /// <summary>Cancels early Article Work startup when the registry shuts down.</summary>
        private CancellationTokenSource? _earlyArticleWorkCts;

        /// <summary>Publisher started early by this registry.</summary>
        private ArticleWorkResponsePublisher? _earlyPublisher;

        /// <summary>Consumers started early by this registry.</summary>
        private ArticleWorkConsumerService? _earlyConsumers;

        /// <summary>Live pools keyed by backbone, ordinal ignore-case.</summary>
        private readonly ConcurrentDictionary<string, NntpSessionPool> _pools = new(StringComparer.OrdinalIgnoreCase);

        /// <summary>
        /// Pools removed from <see cref="_pools"/> that this registry must still drain and dispose.
        /// Identity comparison; guarded by <see cref="_gate"/>.
        /// </summary>
        /// <remarks>
        /// Detachment from the active map does not end ownership. Entries leave only after the shared disposal task
        /// completes (success or fault). A cleanup wait timeout does not remove ownership.
        /// </remarks>
        private readonly HashSet<NntpSessionPool> _retiringOwned = new(PoolReferenceComparer.Instance);

        /// <summary>
        /// Shared disposal tasks for <see cref="_retiringOwned"/> pools. Guarded by <see cref="_gate"/>.
        /// </summary>
        /// <remarks>
        /// Reload cleanup and registry shutdown share disposal via the EnsureRetiringDisposal helpers so each pool is
        /// disposed exactly once even when those paths race.
        /// </remarks>
        private readonly Dictionary<NntpSessionPool, Task> _retiringDisposalTasks = new(PoolReferenceComparer.Instance);

        /// <summary>Serializes pool-map edits, catalog publication, retiring ownership, and the provider list read for capacity.</summary>
        private readonly object _gate = new();

        /// <summary>Zero while the registry accepts work. Set to 1 by the first <see cref="DisposeCoreAsync"/>.</summary>
        private int _disposed;

        /// <summary>One after host startup enables background NNTP session establishment.</summary>
        private int _progressiveStartup;

        /// <summary>
        /// Initializes the registry with <see cref="NntpSessionOptions.Default"/> and <see cref="BackFillerShutdownRuntimeOptions.GracePeriod"/>.
        /// </summary>
        /// <param name="catalog">Current provider snapshot.</param>
        /// <param name="transport">NNTP transport factory.</param>
        /// <param name="runtime">Validated runtime snapshot.</param>
        /// <param name="establishment">Application-wide provider-session establishment gate.</param>
        /// <param name="logger">Registry logger.</param>
        /// <param name="capacity">Usable-capacity publisher.</param>
        /// <param name="services">
        /// Host service provider used to resolve consumers after construction.
        /// Avoids a constructor cycle with <see cref="IArticleWorkConsumerReconciliation"/>.
        /// </param>
        internal NntpProviderRegistry(
            IBackFillerProviderCatalog catalog,
            INntpTransportFactory transport,
            BackFillerRuntimeOptions runtime,
            ProviderSessionEstablishmentGate establishment,
            ILogger<NntpProviderRegistry> logger,
            BackboneUsableCapacityState capacity,
            IServiceProvider? services = null)
            : this(
                catalog,
                transport,
                NntpSessionOptions.Default with
                {
                    EstablishmentTimeout = runtime.Nntp.EstablishmentTimeout,
                    TcpSendBufferBytes = runtime.Nntp.SendBufferBytes,
                    TcpReceiveBufferBytes = runtime.Nntp.ReceiveBufferBytes,
                    TcpKeepAlive = runtime.TcpKeepAlive,
                },
                runtime.Shutdown.GracePeriod,
                establishment,
                logger,
                capacity,
                consumers: null,
                services)
        {
        }

        /// <summary>Initializes the registry with explicit session options (tests).</summary>
        /// <param name="catalog">Current provider snapshot.</param>
        /// <param name="transport">NNTP transport factory.</param>
        /// <param name="options">Per-session NNTP options.</param>
        /// <param name="shutdownGrace">
        /// Absolute budget for one <see cref="StopAsync"/> or <see cref="DisposeAsync"/>.
        /// Captured once and shared by every pool's lease wait and QUIT. Replacement drain does not use it as a second deadline.
        /// </param>
        /// <param name="establishment">
        /// Establishment gate shared by every pool this registry creates. When null, this
        /// constructor allocates a private gate at
        /// <see cref="Configuration.BackFillerNntpOptions.DefaultMaxConcurrentSessionEstablishments"/>.
        /// </param>
        /// <remarks>
        /// The BackFiller host does not call this constructor. <c>AddBackFillerHosting</c> uses the
        /// runtime overload and injects the single <see cref="ProviderSessionEstablishmentGate"/>
        /// singleton, so every production pool shares that gate.
        /// The private gate exists so existing test calls can keep their positional
        /// <see cref="TimeSpan"/> argument. It bounds only the pools of this registry. A second
        /// registry constructed the same way has its own gate and can establish in parallel.
        /// That does not add a second gate to the host process, which constructs one registry.
        /// </remarks>
        /// <param name="logger">Registry logger.</param>
        /// <param name="capacity">Usable-capacity publisher. Created when omitted.</param>
        /// <param name="consumers">Optional consumer reconciler for tests.</param>
        /// <param name="services">Optional host service provider for deferred consumer resolve.</param>
        internal NntpProviderRegistry(
            IBackFillerProviderCatalog catalog,
            INntpTransportFactory transport,
            NntpSessionOptions options,
            TimeSpan shutdownGrace,
            ILogger<NntpProviderRegistry> logger,
            BackboneUsableCapacityState? capacity = null,
            IArticleWorkConsumerReconciliation? consumers = null,
            IServiceProvider? services = null,
            ProviderSessionEstablishmentGate? establishment = null)
            : this(
                catalog,
                transport,
                options,
                shutdownGrace,
                establishment
                ?? new ProviderSessionEstablishmentGate(
                    Configuration.BackFillerNntpOptions.DefaultMaxConcurrentSessionEstablishments),
                logger,
                capacity,
                consumers,
                services)
        {
        }

        /// <summary>Initializes the registry with an explicit shared establishment gate.</summary>
        /// <param name="catalog">Current provider snapshot.</param>
        /// <param name="transport">NNTP transport factory.</param>
        /// <param name="options">Per-session NNTP options.</param>
        /// <param name="shutdownGrace">
        /// Absolute budget for one <see cref="StopAsync"/> or <see cref="DisposeAsync"/>.
        /// Captured once and shared by every pool's lease wait and QUIT. Replacement drain does not use it as a second deadline.
        /// </param>
        /// <param name="establishment">Application-wide establishment gate shared by every pool.</param>
        /// <param name="logger">Registry logger.</param>
        /// <param name="capacity">Usable-capacity publisher. Created when omitted.</param>
        /// <param name="consumers">Optional consumer reconciler for tests.</param>
        /// <param name="services">Optional host service provider for deferred consumer resolve.</param>
        private NntpProviderRegistry(
            IBackFillerProviderCatalog catalog,
            INntpTransportFactory transport,
            NntpSessionOptions options,
            TimeSpan shutdownGrace,
            ProviderSessionEstablishmentGate establishment,
            ILogger<NntpProviderRegistry> logger,
            BackboneUsableCapacityState? capacity = null,
            IArticleWorkConsumerReconciliation? consumers = null,
            IServiceProvider? services = null)
        {
            ArgumentNullException.ThrowIfNull(catalog);
            ArgumentNullException.ThrowIfNull(transport);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(establishment);
            ArgumentNullException.ThrowIfNull(logger);
            _catalog = catalog;
            _transport = transport;
            _options = options;
            _shutdownGrace = shutdownGrace;
            _establishment = establishment;
            _logger = logger;
            _capacity = capacity ?? new BackboneUsableCapacityState();
            _consumers = consumers;
            _services = services;
        }

        /// <summary>
        /// Gets the reconciler passed at construction, or resolves one from <see cref="_services"/> when that argument was omitted.
        /// </summary>
        /// <remarks>The service lookup is not cached. The result is null when neither source has a reconciler.</remarks>
        private IArticleWorkConsumerReconciliation? Consumers =>
            _consumers ?? _services?.GetService<IArticleWorkConsumerReconciliation>();

        /// <summary>Gets the usable-capacity snapshot published by this registry.</summary>
        private BackboneUsableCapacityState Capacity => _capacity;

        /// <summary>Number of pools detached from <see cref="_pools"/> and not yet fully disposed (tests).</summary>
        internal int RetiringOwnedCount
        {
            get
            {
                lock (_gate)
                {
                    return _retiringOwned.Count;
                }
            }
        }

        /// <summary>
        /// Returns the live pool for <paramref name="backbone"/> when it matches the catalog provider, creating that pool on first use.
        /// </summary>
        /// <param name="backbone">Backbone key, compared ordinal-ignore-case.</param>
        /// <param name="pool">The matching pool when this method returns <see langword="true"/>; otherwise null.</param>
        /// <returns>
        /// <see langword="false"/> when the registry is disposed, the catalog has no such provider,
        /// <see cref="BackFillerProviderDefinition.MaxSessions"/> is not positive, or a pool is already stored whose bound snapshot is not equal to the catalog provider.
        /// </returns>
        /// <exception cref="ArgumentException"><paramref name="backbone"/> is null or whitespace.</exception>
        /// <remarks>
        /// A mismatched pool is left in <see cref="_pools"/>. <see cref="ApplySnapshotAsync"/> is the path that replaces it.
        /// </remarks>
        internal bool TryGetPool(string backbone, out NntpSessionPool pool)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(backbone);
            lock (_gate)
            {
                if (Volatile.Read(ref _disposed) == 1)
                {
                    pool = null!;
                    return false;
                }

                if (!_catalog.TryGetProvider(backbone, out var provider) || provider.MaxSessions <= 0)
                {
                    pool = null!;
                    return false;
                }

                if (_pools.TryGetValue(backbone, out pool!))
                {
                    if (pool.Provider == provider)
                    {
                        return true;
                    }

                    pool = null!;
                    return false;
                }

                pool = CreatePool(provider);
                _pools[provider.Backbone] = pool;
                return true;
            }
        }

        /// <summary>
        /// Publishes <paramref name="providers"/> and reconciles pools. Unchanged providers keep their pool.
        /// A MaxSessions-only shrink keeps the pool and retires consumers above the new limit first.
        /// A MaxSessions-only increase keeps the pool, restores acquire permits, and connects the added slots.
        /// Consumers for removed or replaced providers are retired before NNTP teardown.
        /// </summary>
        /// <param name="providers">
        /// Desired provider set. When <see cref="_catalog"/> is a <see cref="ProviderConfigurationCatalog"/>, it is published under <see cref="_gate"/> before the pool map changes.
        /// Other catalog implementations are not updated.
        /// </param>
        /// <param name="cancellationToken">
        /// Cancels consumer retirement, pool shrink, growth/warming connects, and reconcile.
        /// Cancellation does <strong>not</strong> cancel disposal of pools already detached into retiring ownership;
        /// that cleanup uses a bounded registry grace independent of this token.
        /// Cancellation after a replacement pool has been inserted leaves that pool in the map.
        /// </param>
        /// <remarks>
        /// A disposed registry returns without changing pools. After shrinks, in-place growth, and removals, new and replacement pools are connected, capacity is published, and a running consumer reconciler is asked to reconcile.
        /// Consumer retirement is skipped when <see cref="Consumers"/> is missing or not running.
        /// Pools removed from <see cref="_pools"/> are registered in <see cref="_retiringOwned"/> under the same lock so an exception or cancellation during the subsequent awaits cannot orphan them.
        /// Drain/dispose of those pools always runs in a <c>finally</c> on a bounded cleanup budget; a wait timeout retains ownership for shutdown or a later cleanup.
        /// Reload cleanup and <see cref="DisposeCoreAsync"/> share one disposal task per pool.
        /// </remarks>
        internal async Task ApplySnapshotAsync(
            IReadOnlyList<BackFillerProviderDefinition> providers,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(providers);
            var retiring = new List<NntpSessionPool>();
            var shrinking = new List<NntpSessionPool>();
            var growing = new List<NntpSessionPool>();
            var warming = new List<NntpSessionPool>();
            lock (_gate)
            {
                if (Volatile.Read(ref _disposed) == 1)
                {
                    return;
                }

                if (_catalog is ProviderConfigurationCatalog live)
                {
                    live.Publish(providers);
                }

                var desired = new Dictionary<string, BackFillerProviderDefinition>(StringComparer.OrdinalIgnoreCase);
                foreach (var provider in providers)
                {
                    desired[provider.Backbone] = provider;
                }

                foreach (var pair in _pools.ToArray())
                {
                    if (!desired.TryGetValue(pair.Key, out var next) || next.MaxSessions <= 0)
                    {
                        if (_pools.TryRemove(pair.Key, out var removed))
                        {
                            Unhook(removed);
                            RegisterRetiringOwnership_NoLock(removed);
                            retiring.Add(removed);
                        }

                        continue;
                    }

                    if (pair.Value.Provider == next)
                    {
                        continue;
                    }

                    if (next.IsMaxSessionsShrinkOf(pair.Value.Provider))
                    {
                        pair.Value.BindProvider(next);
                        shrinking.Add(pair.Value);
                        continue;
                    }

                    if (next.IsMaxSessionsGrowthOf(pair.Value.Provider))
                    {
                        pair.Value.BindProvider(next);
                        growing.Add(pair.Value);
                        continue;
                    }

                    if (_pools.TryRemove(pair.Key, out var replaced))
                    {
                        Unhook(replaced);
                        RegisterRetiringOwnership_NoLock(replaced);
                        retiring.Add(replaced);
                    }

                    if (next.MaxSessions > 0)
                    {
                        var created = CreatePool(next);
                        _pools[next.Backbone] = created;
                        warming.Add(created);
                    }
                }

                foreach (var provider in desired.Values)
                {
                    if (provider.MaxSessions <= 0 || _pools.ContainsKey(provider.Backbone))
                    {
                        continue;
                    }

                    var created = CreatePool(provider);
                    _pools[provider.Backbone] = created;
                    warming.Add(created);
                }
            }

            Exception? primaryFailure = null;
            try
            {
                if (Consumers is { IsRunning: true } retiringConsumers)
                {
                    foreach (var pool in shrinking)
                    {
                        await retiringConsumers.RetireCapacityAsync(pool.Backbone, pool.Provider.MaxSessions, cancellationToken)
                            .ConfigureAwait(false);
                    }

                    foreach (var pool in retiring)
                    {
                        await retiringConsumers.RetireCapacityAsync(pool.Backbone, 0, cancellationToken).ConfigureAwait(false);
                    }
                }

                foreach (var pool in shrinking)
                {
                    await pool.ShrinkToBoundAsync(cancellationToken).ConfigureAwait(false);
                }

                if (Volatile.Read(ref _progressiveStartup) == 1)
                {
                    foreach (var pool in growing)
                    {
                        pool.GrowToBound();
                        pool.AnnounceEstablishmentDemand();
                    }

                    foreach (var pool in warming)
                    {
                        pool.AnnounceEstablishmentDemand();
                    }
                }

                foreach (var pool in growing)
                {
                    pool.GrowToBound();
                    await FillPoolAsync(pool, cancellationToken).ConfigureAwait(false);
                }

                cancellationToken.ThrowIfCancellationRequested();

                foreach (var pool in warming)
                {
                    await FillPoolAsync(pool, cancellationToken).ConfigureAwait(false);
                }

                // EnsureDesiredSessionsAsync contains connect failures/cancels; surface reload cancellation here
                // before publishing capacity so a cancelled warming pass is not reported as success.
                cancellationToken.ThrowIfCancellationRequested();

                PublishCapacity();
                if (Consumers is { IsRunning: true } reconcile)
                {
                    await reconcile.ReconcileAsync(cancellationToken).ConfigureAwait(false);
                }
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                primaryFailure = ex;
            }
            finally
            {
                if (primaryFailure is not null)
                {
                    foreach (var pool in growing)
                    {
                        if (pool.StartupFill.IsCompleted)
                        {
                            pool.ForgetEstablishmentDemand();
                        }
                    }

                    foreach (var pool in warming)
                    {
                        if (pool.StartupFill.IsCompleted)
                        {
                            pool.ForgetEstablishmentDemand();
                        }
                    }
                }

                Exception? cleanupFailure = null;
                try
                {
                    await AwaitRetiringPoolCleanupAsync(retiring).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    cleanupFailure = ex;
                }

                if (primaryFailure is not null && cleanupFailure is not null)
                {
                    throw new AggregateException(primaryFailure, cleanupFailure);
                }

                if (primaryFailure is not null)
                {
                    ExceptionDispatchInfo.Capture(primaryFailure).Throw();
                }

                if (cleanupFailure is not null)
                {
                    ExceptionDispatchInfo.Capture(cleanupFailure).Throw();
                }
            }
        }

        /// <summary>
        /// Opens a pool for every catalog provider with a positive <see cref="BackFillerProviderDefinition.MaxSessions"/> and connects that pool's desired sessions.
        /// </summary>
        /// <param name="cancellationToken">
        /// Cancels session establishment. Pools already created stay registered. Capacity is published only when the loop finishes.
        /// </param>
        /// <remarks>
        /// Does not reconcile article-work consumers.
        /// A catalog provider whose stored pool snapshot does not match is skipped because <see cref="TryGetPool"/> returns false.
        /// </remarks>
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            EnableProgressiveStartup();
            try
            {
                NntpLogMessages.UpstreamSocketOptions(
                    _logger,
                    _options.TcpSendBufferBytes,
                    _options.TcpReceiveBufferBytes);
                foreach (var provider in _catalog.Providers)
                {
                    if (provider.MaxSessions <= 0 || !TryGetPool(provider.Backbone, out var pending))
                    {
                        continue;
                    }

                    pending.AnnounceEstablishmentDemand();
                }

                foreach (var provider in _catalog.Providers)
                {
                    if (provider.MaxSessions <= 0)
                    {
                        continue;
                    }

                    if (!TryGetPool(provider.Backbone, out var pool))
                    {
                        continue;
                    }

                    await FillPoolAsync(pool, cancellationToken).ConfigureAwait(false);
                }

                PublishCapacity();
            }
            finally
            {
                DisableProgressiveStartup();
                foreach (var provider in _catalog.Providers)
                {
                    if (TryGetPool(provider.Backbone, out var pool) && pool.StartupFill.IsCompleted)
                    {
                        pool.ForgetEstablishmentDemand();
                    }
                }
            }

            BeginEarlyArticleWorkStartup();
        }

        /// <summary>
        /// Starts the Article Work response publisher and consumers without waiting for ACME or the cache listener.
        /// </summary>
        /// <remarks>
        /// Hosted-service registration order is unchanged, so shutdown still stops consumers before this registry.
        /// This background start lets a ready NNTP session consume work while later hosted services are still starting.
        /// </remarks>
        private void BeginEarlyArticleWorkStartup()
        {
            if (_services is null || Volatile.Read(ref _disposed) == 1)
            {
                return;
            }

            lock (_earlyArticleWorkGate)
            {
                if (_earlyArticleWork is not null || Volatile.Read(ref _disposed) == 1)
                {
                    return;
                }

                _earlyArticleWorkCts = new CancellationTokenSource();
                _earlyArticleWork = RunEarlyArticleWorkStartupAsync(_earlyArticleWorkCts.Token);
            }
        }

        /// <summary>Starts publisher and consumers resolved from the host container.</summary>
        private async Task RunEarlyArticleWorkStartupAsync(CancellationToken cancellationToken)
        {
            try
            {
                var publisher = _services?.GetService<ArticleWorkResponsePublisher>();
                var consumers = _services?.GetService<ArticleWorkConsumerService>();
                if (publisher is null || consumers is null)
                {
                    return;
                }

                _earlyPublisher = publisher;
                _earlyConsumers = consumers;
                await publisher.StartAsync(cancellationToken).ConfigureAwait(false);
                await consumers.StartAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Registry shutdown cancelled early Article Work startup.
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                NntpLogMessages.EarlyArticleWorkStartupFailed(_logger, ex.Message);
            }
        }

        /// <summary>
        /// Cancels and awaits early Article Work startup, then stops the publisher and consumers it started.
        /// </summary>
        private async Task StopEarlyArticleWorkAsync(CancellationToken cancellationToken)
        {
            Task? early;
            CancellationTokenSource? cts;
            lock (_earlyArticleWorkGate)
            {
                early = _earlyArticleWork;
                cts = _earlyArticleWorkCts;
            }

            if (cts is not null)
            {
                await cts.CancelAsync().ConfigureAwait(false);
            }

            if (early is not null)
            {
                try
                {
                    await early.ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    NntpLogMessages.EarlyArticleWorkStartupFailed(_logger, ex.Message);
                }
            }

            var consumers = _earlyConsumers;
            if (consumers is not null)
            {
                await consumers.StopAsync(cancellationToken).ConfigureAwait(false);
            }

            var publisher = _earlyPublisher;
            if (publisher is not null)
            {
                await publisher.StopAsync(cancellationToken).ConfigureAwait(false);
            }

            cts?.Dispose();
        }

        /// <summary>
        /// Lets later fills establish sessions in the background so host startup does not wait for every NNTP session.
        /// </summary>
        internal void EnableProgressiveStartup()
        {
            Interlocked.Exchange(ref _progressiveStartup, 1);
            BackFillerStartupProgress.MarkStartupStarted();
        }

        /// <summary>
        /// Restores awaited fills so later configuration refreshes still observe their caller's cancellation.
        /// </summary>
        internal void DisableProgressiveStartup() => Interlocked.Exchange(ref _progressiveStartup, 0);

        /// <summary>
        /// Fills <paramref name="pool"/>. During progressive startup the fill is scheduled and this method returns
        /// without waiting for those attempts.
        /// </summary>
        private Task FillPoolAsync(NntpSessionPool pool, CancellationToken cancellationToken)
        {
            if (Volatile.Read(ref _progressiveStartup) == 1)
            {
                cancellationToken.ThrowIfCancellationRequested();
                pool.BeginDesiredSessions();
                return Task.CompletedTask;
            }

            return pool.EnsureDesiredSessionsAsync(cancellationToken);
        }

        /// <summary>Drains and disposes every pool under one shared grace budget.</summary>
        /// <param name="cancellationToken">Ends the drain wait and an in-flight QUIT. The grace timer is the deadline captured below, not a second clock.</param>
        /// <remarks>
        /// One <see cref="NntpShutdownDeadline"/> is captured here and passed to every pool.
        /// Pools are not given a fresh <see cref="BackFillerShutdownRuntimeOptions.GracePeriod"/> or a fresh per-session QUIT allowance.
        /// When the deadline expires, a session that has not started QUIT aborts its transport.
        /// Pools run with <see cref="NntpShutdownWork.Parallelism"/> so one slow pool does not keep the others from starting.
        /// </remarks>
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            using var deadline = NntpShutdownDeadline.FromBudget(_shutdownGrace);
            await DisposeCoreAsync(cancellationToken, deadline).ConfigureAwait(false);
        }

        /// <summary>Drains and disposes every pool, using only <see cref="_shutdownGrace"/> as the shutdown budget.</summary>
        /// <remarks>
        /// The host cancellation token is not observed; <see cref="StopAsync"/> is the path that links caller cancellation.
        /// The deadline is captured once and covers every pool's lease wait and QUIT.
        /// A second call returns immediately from <see cref="DisposeCoreAsync"/>.
        /// </remarks>
        public async ValueTask DisposeAsync()
        {
            using var deadline = NntpShutdownDeadline.FromBudget(_shutdownGrace);
            await DisposeCoreAsync(CancellationToken.None, deadline).ConfigureAwait(false);
        }

        /// <summary>Creates a pool for <paramref name="provider"/> and subscribes to its active-session changes.</summary>
        /// <param name="provider">Provider definition stored on the new pool.</param>
        /// <returns>The hooked pool. The caller inserts it into <see cref="_pools"/>.</returns>
        private NntpSessionPool CreatePool(BackFillerProviderDefinition provider)
        {
            var pool = new NntpSessionPool(provider, _options, _transport, _logger, _establishment, _shutdownGrace);
            pool.ActiveSessionCountChanged += OnPoolActiveSessionCountChanged;
            return pool;
        }

        /// <summary>Removes the active-session handler from <paramref name="pool"/> before the pool is drained.</summary>
        /// <param name="pool">Pool that is leaving the registry.</param>
        private void Unhook(NntpSessionPool pool)
        {
            pool.ActiveSessionCountChanged -= OnPoolActiveSessionCountChanged;
        }

        /// <summary>
        /// Publishes capacity after a pool's active-session count changes.
        /// </summary>
        /// <remarks>
        /// Returns immediately when the registry is disposed.
        /// Does not schedule Article Work reconcile directly: <see cref="BackboneUsableCapacityState.PublishSnapshot"/>
        /// raises <see cref="IBackboneUsableCapacityProvider.SnapshotPublished"/>, and the consumer coalescing worker
        /// handles membership (M3). Avoids a second fire-and-forget <see cref="IArticleWorkConsumerReconciliation.ReconcileAsync"/>.
        /// </remarks>
        private void OnPoolActiveSessionCountChanged()
        {
            if (Volatile.Read(ref _disposed) == 1)
            {
                return;
            }

            PublishCapacity();
        }

        /// <summary>
        /// Publishes one usable-session count per catalog provider and logs how many of those counts are positive.
        /// </summary>
        /// <remarks>
        /// Providers with <see cref="BackFillerProviderDefinition.MaxSessions"/> below 1, and providers with no pool, are published as zero.
        /// The count is <see cref="NntpSessionPool.ActiveSessionCount"/>, not the configured maximum.
        /// </remarks>
        private void PublishCapacity()
        {
            var snapshot = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            IReadOnlyList<BackFillerProviderDefinition> providers;
            lock (_gate)
            {
                providers = _catalog.Providers;
                foreach (var provider in providers)
                {
                    if (provider.MaxSessions <= 0)
                    {
                        snapshot[provider.Backbone] = 0;
                        continue;
                    }

                    snapshot[provider.Backbone] = _pools.TryGetValue(provider.Backbone, out var pool)
                        ? pool.ActiveSessionCount
                        : 0;
                }
            }

            _capacity.PublishSnapshot(snapshot);
            var global = CaptureAccounting(providers);
            BackFillerStartupProgress.SetConfigured(global.Desired);
            BackFillerStartupProgress.SetReady(global.Ready);
            NntpLogMessages.UsableCapacityPublished(
                _logger,
                snapshot.Count(static pair => pair.Value > 0),
                global.Desired,
                global.Connecting,
                global.Ready,
                global.Idle,
                global.Busy,
                global.Failed,
                global.Remaining);
            foreach (var provider in providers)
            {
                var accounting = CaptureAccounting(provider.Backbone);
                NntpLogMessages.SessionAccounting(
                    _logger,
                    provider.Backbone,
                    accounting.Desired,
                    accounting.Connecting,
                    accounting.Ready,
                    accounting.Idle,
                    accounting.Busy,
                    accounting.Failed,
                    accounting.Remaining);
                BackFillerPrometheusMetrics.Current.SetSessionAccounting(
                    provider.Backbone,
                    accounting.Connecting,
                    accounting.Failed);
            }
        }

        /// <summary>Reads global NNTP session accounting from the live pools.</summary>
        internal NntpSessionAccounting CaptureAccounting()
        {
            IReadOnlyList<BackFillerProviderDefinition> providers;
            lock (_gate)
            {
                providers = _catalog.Providers;
            }

            return CaptureAccounting(providers);
        }

        /// <summary>Reads NNTP session accounting for <paramref name="backbone"/> from its pool.</summary>
        internal NntpSessionAccounting CaptureAccounting(string backbone)
        {
            NntpSessionPool? pool = null;
            var desired = 0;
            lock (_gate)
            {
                foreach (var provider in _catalog.Providers)
                {
                    if (string.Equals(provider.Backbone, backbone, StringComparison.OrdinalIgnoreCase))
                    {
                        desired = Math.Max(0, provider.MaxSessions);
                        break;
                    }
                }

                _pools.TryGetValue(backbone, out pool);
            }

            if (pool is null)
            {
                return new NntpSessionAccounting(desired, 0, 0, 0, 0, 0, desired);
            }

            var accounting = pool.CaptureAccounting();
            return accounting with { Desired = desired, Remaining = Math.Max(0, desired - accounting.Ready) };
        }

        private NntpSessionAccounting CaptureAccounting(IReadOnlyList<BackFillerProviderDefinition> providers)
        {
            var desired = 0;
            var connecting = 0;
            var ready = 0;
            var idle = 0;
            var busy = 0;
            var failed = 0;
            foreach (var provider in providers)
            {
                var accounting = CaptureAccounting(provider.Backbone);
                desired += accounting.Desired;
                connecting += accounting.Connecting;
                ready += accounting.Ready;
                idle += accounting.Idle;
                busy += accounting.Busy;
                failed += accounting.Failed;
            }

            return new NntpSessionAccounting(
                desired,
                connecting,
                ready,
                idle,
                busy,
                failed,
                Math.Max(0, desired - ready));
        }

        /// <summary>
        /// Marks the registry disposed, drains every active and retiring pool under <paramref name="deadline"/>, and publishes an empty capacity snapshot.
        /// </summary>
        /// <param name="cancellationToken">
        /// Passed to each newly started <see cref="NntpSessionPool.DrainAndDisposeAsync(CancellationToken, NntpShutdownDeadline)"/>.
        /// A cancelled wait still retires that pool's remaining sessions. In-flight reload cleanup tasks are awaited as-is.
        /// </param>
        /// <param name="deadline">The instant captured by <see cref="StopAsync"/> or <see cref="DisposeAsync"/>. Not recreated per pool.</param>
        /// <remarks>
        /// The first caller clears <see cref="_pools"/> and folds those pools into <see cref="_retiringOwned"/>.
        /// A concurrent or later call awaits any still-running retiring disposal tasks instead of starting a second drain.
        /// Pools are unhooked before any drain so active-session notifications cannot re-enter the registry during teardown.
        /// Disposal is shared per pool with <see cref="ApplySnapshotAsync"/> cleanup. A pool fault does not skip the others;
        /// after every owned disposal has been attempted, faults are thrown and the empty capacity snapshot is still published.
        /// </remarks>
        private async Task DisposeCoreAsync(CancellationToken cancellationToken, NntpShutdownDeadline deadline)
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                Task[] pending;
                lock (_gate)
                {
                    pending = [.. _retiringDisposalTasks.Values];
                }

                if (pending.Length == 0)
                {
                    return;
                }

                try
                {
                    await Task.WhenAll(pending).ConfigureAwait(false);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    NntpLogMessages.RetiringPoolDisposeFailed(_logger, "(pending)", ex.Message);
                }

                return;
            }

            await StopEarlyArticleWorkAsync(cancellationToken).ConfigureAwait(false);

            List<Task> disposals;
            lock (_gate)
            {
                var active = _pools.Values.ToArray();
                _pools.Clear();
                foreach (var pool in active)
                {
                    Unhook(pool);
                    RegisterRetiringOwnership_NoLock(pool);
                }

                disposals = new List<Task>(_retiringOwned.Count);
                foreach (var pool in _retiringOwned)
                {
                    disposals.Add(EnsureRetiringDisposal_NoLock(pool, cancellationToken, deadline));
                }
            }

            try
            {
                if (disposals.Count > 0)
                {
                    await NntpShutdownWork.RunBoundedAsync(disposals, static task => task).ConfigureAwait(false);
                }
            }
            finally
            {
                _capacity.PublishSnapshot(new Dictionary<string, int>());
            }
        }

        /// <summary>
        /// Records that <paramref name="pool"/> left <see cref="_pools"/> and remains this registry's responsibility until disposed.
        /// </summary>
        /// <param name="pool">Pool already unhooked and removed from the active map.</param>
        /// <remarks>Must run under <see cref="_gate"/>.</remarks>
        private void RegisterRetiringOwnership_NoLock(NntpSessionPool pool)
        {
            if (_retiringOwned.Add(pool))
            {
                NntpLogMessages.PoolDetachedForRetirement(_logger, pool.Provider.Backbone);
            }
        }

        /// <summary>
        /// Starts or returns the shared disposal task for a retiring pool using a private grace budget.
        /// </summary>
        /// <param name="pool">Pool in <see cref="_retiringOwned"/>.</param>
        /// <returns>The single disposal task for <paramref name="pool"/>.</returns>
        /// <remarks>Must run under <see cref="_gate"/>.</remarks>
        private Task EnsureRetiringDisposal_NoLock(NntpSessionPool pool)
        {
            if (_retiringDisposalTasks.TryGetValue(pool, out var existing))
            {
                return existing;
            }

            var deadline = NntpShutdownDeadline.FromBudget(_shutdownGrace);
            var task = DisposeRetiringObservedAsync(pool, deadline.Cancellation, deadline, ownsDeadline: true);
            _retiringDisposalTasks[pool] = task;
            return task;
        }

        /// <summary>
        /// Starts or returns the shared disposal task for a retiring pool using a caller-owned shutdown deadline.
        /// </summary>
        /// <param name="pool">Pool in <see cref="_retiringOwned"/>.</param>
        /// <param name="cancellationToken">Caller cancellation linked into drain.</param>
        /// <param name="deadline">Shared shutdown deadline; not disposed by this registry path.</param>
        /// <returns>The single disposal task for <paramref name="pool"/>.</returns>
        /// <remarks>Must run under <see cref="_gate"/>. An in-flight reload cleanup task is returned unchanged.</remarks>
        private Task EnsureRetiringDisposal_NoLock(
            NntpSessionPool pool,
            CancellationToken cancellationToken,
            NntpShutdownDeadline deadline)
        {
            if (_retiringDisposalTasks.TryGetValue(pool, out var existing))
            {
                return existing;
            }

            var task = DisposeRetiringObservedAsync(pool, cancellationToken, deadline, ownsDeadline: false);
            _retiringDisposalTasks[pool] = task;
            return task;
        }

        /// <summary>
        /// Drains and disposes <paramref name="pool"/>, then drops retiring ownership when the attempt finishes.
        /// </summary>
        private async Task DisposeRetiringObservedAsync(
            NntpSessionPool pool,
            CancellationToken cancellationToken,
            NntpShutdownDeadline deadline,
            bool ownsDeadline)
        {
            try
            {
                NntpLogMessages.RetiringPoolCleanupStarted(_logger, pool.Provider.Backbone);
                try
                {
                    await pool.DrainAndDisposeAsync(cancellationToken, deadline).ConfigureAwait(false);
                    NntpLogMessages.RetiringPoolDisposed(_logger, pool.Provider.Backbone);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    NntpLogMessages.RetiringPoolDisposeFailed(_logger, pool.Provider.Backbone, ex.Message);
                    throw;
                }
            }
            finally
            {
                if (ownsDeadline)
                {
                    VectorNNTPD.Common.Core.DisposalHelpers.Release(deadline);
                }

                lock (_gate)
                {
                    _retiringDisposalTasks.Remove(pool);
                    _retiringOwned.Remove(pool);
                }
            }
        }

        /// <summary>
        /// Ensures disposal tasks for <paramref name="retiring"/> and awaits them under a bounded cleanup budget.
        /// </summary>
        /// <param name="retiring">Pools detached by the current <see cref="ApplySnapshotAsync"/> call.</param>
        /// <remarks>
        /// Uses <see cref="_shutdownGrace"/> as the wait budget. A timeout logs and leaves ownership in place so
        /// <see cref="DisposeCoreAsync"/> can finish the work. Disposal itself is not cancelled by the reload token.
        /// </remarks>
        private async Task AwaitRetiringPoolCleanupAsync(IReadOnlyList<NntpSessionPool> retiring)
        {
            if (retiring.Count == 0)
            {
                return;
            }

            Task[] tasks;
            lock (_gate)
            {
                tasks = new Task[retiring.Count];
                for (var i = 0; i < retiring.Count; i++)
                {
                    tasks[i] = EnsureRetiringDisposal_NoLock(retiring[i]);
                }
            }

            using var budget = NntpShutdownDeadline.FromBudget(_shutdownGrace);
            try
            {
                await Task.WhenAll(tasks).WaitAsync(budget.Cancellation).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (budget.IsCancellationRequested)
            {
                using var loopEnumerator20 = (retiring).GetEnumerator();
                while (loopEnumerator20.MoveNext())
                {
                    var pool = loopEnumerator20.Current;
                    if (!pool.IsDisposed)
                    {
                        NntpLogMessages.RetiringPoolCleanupTimedOut(_logger, pool.Provider.Backbone);
                    }
                }
            }
        }

        /// <summary>Reference equality for retiring-pool ownership tables.</summary>
        private sealed class PoolReferenceComparer : IEqualityComparer<NntpSessionPool>
        {
            /// <summary>Shared comparer instance.</summary>
            internal static readonly PoolReferenceComparer Instance = new();

            /// <inheritdoc />
            public bool Equals(NntpSessionPool? x, NntpSessionPool? y) => ReferenceEquals(x, y);

            /// <inheritdoc />
            public int GetHashCode(NntpSessionPool obj) => System.Runtime.CompilerServices.RuntimeHelpers.GetHashCode(obj);
        }
    }
}

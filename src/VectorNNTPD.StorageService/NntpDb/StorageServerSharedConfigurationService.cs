using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.NntpDb
{

    /// <summary>
    /// Loads <c>nntpsharedconfig</c> during startup and refreshes it on this service's own loop.
    /// </summary>
    /// <remarks>
    /// The initial load fails startup. A later refresh failure keeps the last known-good snapshot.
    /// This service does not create schema or run migrations. It reads <c>prometheusurl</c>, which the Storage
    /// Prometheus push exporter interprets; it does not read <c>maxartsize</c> or <c>sitename</c>. The listener's runtime snapshot is
    /// published once from the initial row. Refreshes update the live ACME and RabbitMQ options.
    /// </remarks>
    internal sealed class StorageServerSharedConfigurationService : INntpSharedConfigurationCatalogue, IApplicationService
    {
        /// <summary>Refresh interval after a successful initial load.</summary>
        public static readonly TimeSpan RefreshInterval = TimeSpan.FromSeconds(60);

        /// <summary>Started NntpDB service used to open read sessions.</summary>
        private readonly NntpDbService _nntpDb;

        /// <summary>Live StorageServer options; shared fields are replaced from each snapshot.</summary>
        private readonly IOptions<StorageServerOptions> _options;

        /// <summary>Live ACME/Cloudflare options; shared fields are replaced from each snapshot.</summary>
        private readonly IOptions<AcmeCloudflareOptions> _acme;

        /// <summary>Live RabbitMQ options; shared connectivity and credentials are replaced from each snapshot.</summary>
        private readonly IOptions<RabbitMqOptions> _rabbitMq;

        /// <summary>Connection owner notified when shared AMQP connectivity changes; optional in tests.</summary>
        private readonly IRabbitMqService? _rabbitMqService;

        /// <summary>Receives the immutable runtime snapshot from the initial load only.</summary>
        private readonly StorageServerRuntimeOptionsSource _runtime;

        /// <summary>Lifecycle logger for load/refresh outcomes.</summary>
        private readonly ILogger<StorageServerSharedConfigurationService> _logger;

        /// <summary>Clock used by the refresh delay.</summary>
        private readonly TimeProvider _timeProvider;

        /// <summary>Delay between refreshes after the initial load.</summary>
        private readonly TimeSpan _interval;

        /// <summary>Cancels the refresh loop on stop.</summary>
        private readonly CancellationTokenSource _runCts = new();

        /// <summary>Last published known-good shared-configuration snapshot.</summary>
        private PublishedSnapshot? _current;

        /// <summary>Background refresh-loop task started after a successful initial load.</summary>
        private Task? _execution;

        /// <summary>1 after <see cref="StartAsync"/> has begun (idempotent start).</summary>
        private int _started;

        /// <summary>Initializes a new instance of the <see cref="StorageServerSharedConfigurationService"/> class.</summary>
        /// <param name="nntpDb">Started database service.</param>
        /// <param name="options">Live StorageServer options. Shared fields are replaced from each snapshot.</param>
        /// <param name="acme">Live ACME and Cloudflare options. Shared fields are replaced from each snapshot.</param>
        /// <param name="rabbitMq">Live RabbitMQ options. Shared connectivity and credentials are replaced from each snapshot.</param>
        /// <param name="runtime">Receives the runtime snapshot from the initial load.</param>
        /// <param name="logger">Lifecycle logger.</param>
        /// <param name="rabbitMqService">Connection owner notified when shared AMQP connectivity changes.</param>
        public StorageServerSharedConfigurationService(
            NntpDbService nntpDb,
            IOptions<StorageServerOptions> options,
            IOptions<AcmeCloudflareOptions> acme,
            IOptions<RabbitMqOptions> rabbitMq,
            StorageServerRuntimeOptionsSource runtime,
            ILogger<StorageServerSharedConfigurationService> logger,
            IRabbitMqService rabbitMqService)
            : this(nntpDb, options, acme, rabbitMq, runtime, logger, TimeProvider.System, RefreshInterval, rabbitMqService)
        {
        }

        /// <summary>Initializes a new instance with an explicit clock and interval (tests).</summary>
        /// <param name="nntpDb">Started database service.</param>
        /// <param name="options">Live StorageServer options.</param>
        /// <param name="acme">Live ACME and Cloudflare options.</param>
        /// <param name="rabbitMq">Live RabbitMQ options.</param>
        /// <param name="runtime">Receives the runtime snapshot from the initial load.</param>
        /// <param name="logger">Lifecycle logger.</param>
        /// <param name="timeProvider">Clock used by the refresh delay.</param>
        /// <param name="interval">Delay between refreshes.</param>
        /// <param name="rabbitMqService">Connection owner notified when shared AMQP connectivity changes. Optional in tests.</param>
        internal StorageServerSharedConfigurationService(
            NntpDbService nntpDb,
            IOptions<StorageServerOptions> options,
            IOptions<AcmeCloudflareOptions> acme,
            IOptions<RabbitMqOptions> rabbitMq,
            StorageServerRuntimeOptionsSource runtime,
            ILogger<StorageServerSharedConfigurationService> logger,
            TimeProvider timeProvider,
            TimeSpan interval,
            IRabbitMqService? rabbitMqService = null)
        {
            ArgumentNullException.ThrowIfNull(nntpDb);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(acme);
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentNullException.ThrowIfNull(timeProvider);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(interval, TimeSpan.Zero);
            _nntpDb = nntpDb;
            _options = options;
            _acme = acme;
            _rabbitMq = rabbitMq;
            _rabbitMqService = rabbitMqService;
            _runtime = runtime;
            _logger = logger;
            _timeProvider = timeProvider;
            _interval = interval;
        }

        /// <inheritdoc />
        public string Name => "NntpSharedConfiguration";

        /// <inheritdoc />
        public Task? Execution => _execution;

        /// <inheritdoc />
        public NntpSharedConfiguration Current =>
            Volatile.Read(ref _current)?.Value
            ?? throw new InvalidOperationException("nntpsharedconfig has not been published.");

        /// <inheritdoc />
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            StorageServerSharedConfigurationLogMessages.InitialLoadStarted(_logger);
            try
            {
                var snapshot = await LoadAsync(cancellationToken).ConfigureAwait(false);
                Publish(snapshot, publishRuntime: true);
                StorageServerSharedConfigurationLogMessages.RefreshLoopStarted(_logger, _interval);
                _execution = RunAsync(_runCts.Token);
            }
            catch (Exception ex)
            {
                if (ex is not OperationCanceledException)
                {
                    StorageServerSharedConfigurationLogMessages.InitialLoadFailed(_logger, ex);
                }

                Interlocked.Exchange(ref _started, 0);
                throw;
            }
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            await _runCts.CancelAsync().ConfigureAwait(false);
            var execution = _execution;
            if (execution is null)
            {
                return;
            }

            try
            {
                // WaitAsync throws OCE when the caller cancels this wait, or when the execution task
                // itself completed canceled. RunAsync swallows its own loop cancellation and completes
                // successfully after CancelAsync above, so an OCE here is normally the caller's stop
                // budget. Propagate unexpected cancellation from a canceled execution task.
                await execution.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <summary>Periodic refresh loop; failures keep the last known-good snapshot.</summary>
        /// <param name="cancellationToken">Cancelled by <see cref="StopAsync"/>.</param>
        private async Task RunAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    await Task.Delay(_interval, _timeProvider, cancellationToken).ConfigureAwait(false);
                    if (cancellationToken.IsCancellationRequested)
                    {
                        break;
                    }

                    await TryRefreshAsync(cancellationToken).ConfigureAwait(false);
                }
            }
            catch (OperationCanceledException ex) when (cancellationToken.IsCancellationRequested)
            {
                ExpectedException.Ignore(ex);
            }

            StorageServerSharedConfigurationLogMessages.RefreshLoopStopped(_logger);
        }

        /// <summary>Loads and publishes a refresh snapshot; logs and retains prior state on non-fatal failure.</summary>
        /// <param name="cancellationToken">Refresh cancellation.</param>
        private async Task TryRefreshAsync(CancellationToken cancellationToken)
        {
            try
            {
                var snapshot = await LoadAsync(cancellationToken).ConfigureAwait(false);
                Publish(snapshot, publishRuntime: false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                StorageServerSharedConfigurationLogMessages.RefreshFailed(_logger, ex);
            }
        }

        /// <summary>Opens an NntpDB session and reads the Storage <c>nntpsharedconfig</c> projection.</summary>
        /// <param name="cancellationToken">Load cancellation.</param>
        /// <returns>Validated shared configuration.</returns>
        private async Task<NntpSharedConfiguration> LoadAsync(CancellationToken cancellationToken)
        {
            await using var session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
            return await StorageServerSharedConfigurationReader.ReadAsync(session, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Applies shared ACME/DNS/RabbitMQ fields to live options, updates <see cref="_current"/>,
        /// and optionally publishes the immutable listener runtime snapshot.
        /// </summary>
        /// <param name="snapshot">Validated shared configuration.</param>
        /// <param name="publishRuntime">
        /// When <see langword="true"/> (initial load), publishes <see cref="StorageServerRuntimeOptions"/> once.
        /// </param>
        private void Publish(NntpSharedConfiguration snapshot, bool publishRuntime)
        {
            var options = _options.Value;
            if (options.ServerId is not { } serverId || !ServerIdRules.IsInRange(serverId))
            {
                throw new InvalidOperationException("StorageServer:ServerId must be published before nntpsharedconfig.");
            }

            var fqdn = snapshot.RequireApplicationFqdn(StorageServerOptions.ApplicationPrefix, serverId);
            DnsZoneCoverage.RequireIdentitiesInDnsZone(
                CertificateIdentities.ForFqdn(fqdn, includeNewsHostname: false),
                snapshot.DnsSuffix);

            options.AcmeDirectoryUrl = snapshot.AcmeDirectoryUrl;
            options.AcmeRenewalThresholdDays = snapshot.AcmeRenewalThresholdDays;
            options.CloudFlareZoneId = snapshot.CloudFlareZoneId;
            options.DnsSuffix = snapshot.DnsSuffix;

            var acme = _acme.Value;
            snapshot.CopyAcmeDnsTo(acme);
            acme.Fqdn = fqdn;
            acme.IncludeNewsHostnameInCertificate = false;
            _ = RabbitMqSharedOptionsPublication.PublishFromShared(_rabbitMq, snapshot);
            _ = _rabbitMqService?.ReloadSharedConnectivityIfChanged(snapshot.RabbitMqConnectivityFingerprint());
            Volatile.Write(ref _current, new PublishedSnapshot(snapshot));

            if (publishRuntime)
            {
                var runtime = StorageServerRuntimeOptionsFactory.Create(options, acme, AppContext.BaseDirectory);
                _runtime.Publish(runtime with
                {
                    Listener = runtime.Listener with { MaxArticleBytes = snapshot.MaxArticleBytes },
                });
            }

            StorageServerSharedConfigurationLogMessages.SnapshotPublished(_logger, fqdn);
        }

        /// <summary>Immutable wrapper so <see cref="_current"/> can be published with a single volatile write.</summary>
        private sealed class PublishedSnapshot
        {
            /// <summary>Creates a published snapshot wrapper.</summary>
            /// <param name="value">Validated shared configuration.</param>
            internal PublishedSnapshot(NntpSharedConfiguration value) => Value = value;

            /// <summary>Gets the published shared configuration.</summary>
            internal NntpSharedConfiguration Value { get; }
        }
    }
}

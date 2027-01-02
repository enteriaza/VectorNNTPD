using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.OverviewDbService.NntpDb
{
    /// <summary>
    /// Loads <c>nntpsharedconfig</c> during startup and refreshes it on this service's own loop.
    /// </summary>
    /// <remarks>
    /// The initial load fails startup. A later refresh failure keeps the last known-good snapshot.
    /// This service publishes MySQL-exclusive RabbitMQ options for <see cref="RabbitMqService"/>.
    /// It does not declare topology, open broker channels, or project ACME/Cloudflare settings.
    /// </remarks>
    internal sealed class OverviewDbSharedConfigurationService : INntpSharedConfigurationCatalogue, IApplicationService
    {
        /// <summary>Refresh interval after a successful initial load.</summary>
        public static readonly TimeSpan RefreshInterval = TimeSpan.FromSeconds(60);

        private readonly NntpDbService _nntpDb;
        private readonly IOptions<RabbitMqOptions> _rabbitMq;
        private readonly IRabbitMqService _rabbitMqService;
        private readonly ILogger<OverviewDbSharedConfigurationService> _logger;
        private readonly TimeProvider _timeProvider;
        private readonly TimeSpan _interval;
        private readonly CancellationTokenSource _runCts = new();
        private PublishedSnapshot? _current;
        private Task? _execution;
        private int _started;

        /// <summary>Initializes a new instance of the <see cref="OverviewDbSharedConfigurationService"/> class.</summary>
        /// <param name="nntpDb">Started database service.</param>
        /// <param name="rabbitMq">Live RabbitMQ options. Shared connectivity and credentials are replaced from each snapshot.</param>
        /// <param name="rabbitMqService">Connection owner notified when shared AMQP connectivity changes.</param>
        /// <param name="logger">Lifecycle logger.</param>
        public OverviewDbSharedConfigurationService(
            NntpDbService nntpDb,
            IOptions<RabbitMqOptions> rabbitMq,
            IRabbitMqService rabbitMqService,
            ILogger<OverviewDbSharedConfigurationService> logger)
            : this(nntpDb, rabbitMq, rabbitMqService, logger, TimeProvider.System, RefreshInterval)
        {
        }

        /// <summary>Initializes a new instance with an explicit clock and interval (tests).</summary>
        /// <param name="nntpDb">Started database service.</param>
        /// <param name="rabbitMq">Live RabbitMQ options.</param>
        /// <param name="rabbitMqService">Connection owner notified when shared AMQP connectivity changes.</param>
        /// <param name="logger">Lifecycle logger.</param>
        /// <param name="timeProvider">Clock used by the refresh delay.</param>
        /// <param name="interval">Delay between refreshes.</param>
        internal OverviewDbSharedConfigurationService(
            NntpDbService nntpDb,
            IOptions<RabbitMqOptions> rabbitMq,
            IRabbitMqService rabbitMqService,
            ILogger<OverviewDbSharedConfigurationService> logger,
            TimeProvider timeProvider,
            TimeSpan interval)
        {
            ArgumentNullException.ThrowIfNull(nntpDb);
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentNullException.ThrowIfNull(rabbitMqService);
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentNullException.ThrowIfNull(timeProvider);
            ArgumentOutOfRangeException.ThrowIfLessThanOrEqual(interval, TimeSpan.Zero);
            _nntpDb = nntpDb;
            _rabbitMq = rabbitMq;
            _rabbitMqService = rabbitMqService;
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

        /// <summary>Gets whether a snapshot has been published (tests).</summary>
        internal bool HasSnapshot => Volatile.Read(ref _current) is not null;

        /// <inheritdoc />
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            OverviewDbSharedConfigurationLogMessages.InitialLoadStarted(_logger);
            try
            {
                var snapshot = await LoadAsync(cancellationToken).ConfigureAwait(false);
                Publish(snapshot);
                OverviewDbSharedConfigurationLogMessages.RefreshLoopStarted(_logger, _interval);
                _execution = RunAsync(_runCts.Token);
            }
            catch (Exception ex)
            {
                if (ex is not OperationCanceledException)
                {
                    OverviewDbSharedConfigurationLogMessages.InitialLoadFailed(_logger, ex);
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
                await execution.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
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
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
            }

            OverviewDbSharedConfigurationLogMessages.RefreshLoopStopped(_logger);
        }

        /// <summary>Loads and publishes a refresh snapshot; logs and retains prior state on non-fatal failure.</summary>
        /// <param name="cancellationToken">Refresh cancellation.</param>
        private async Task TryRefreshAsync(CancellationToken cancellationToken)
        {
            try
            {
                var snapshot = await LoadAsync(cancellationToken).ConfigureAwait(false);
                Publish(snapshot);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                OverviewDbSharedConfigurationLogMessages.RefreshFailed(_logger, ex);
            }
        }

        /// <summary>Opens an NntpDB session and reads the Common <c>nntpsharedconfig</c> projection.</summary>
        /// <param name="cancellationToken">Load cancellation.</param>
        /// <returns>Validated shared configuration.</returns>
        private async Task<NntpSharedConfiguration> LoadAsync(CancellationToken cancellationToken)
        {
            await using var session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
            return await NntpSharedConfigurationReader.ReadAsync(session, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>Publishes RabbitMQ options from <paramref name="snapshot"/> and records the known-good row.</summary>
        /// <param name="snapshot">Validated shared configuration.</param>
        private void Publish(NntpSharedConfiguration snapshot)
        {
            _ = RabbitMqSharedOptionsPublication.PublishFromShared(_rabbitMq, snapshot);
            _ = _rabbitMqService.ReloadSharedConnectivityIfChanged(snapshot.RabbitMqConnectivityFingerprint());
            Volatile.Write(ref _current, new PublishedSnapshot(snapshot));
            OverviewDbSharedConfigurationLogMessages.SnapshotPublished(_logger);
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

using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.NumberingService.Configuration;
using VectorNNTPD.NumberingService.Logging;

namespace VectorNNTPD.NumberingService.NntpDb
{
    /// <summary>
    /// Loads <c>nntpsharedconfig</c> and publishes MySQL-exclusive RabbitMQ options.
    /// When <see cref="NumberingRabbitMqEnvironment.HostVariable"/> is set, the dedicated
    /// broker override replaces connectivity after the MySQL snapshot is published.
    /// </summary>
    /// <param name="nntpDb">Started or startable NntpDB service.</param>
    /// <param name="rabbitMq">MySQL-exclusive RabbitMQ options accessor.</param>
    /// <param name="rabbitMqService">RabbitMQ service that reloads when connectivity changes.</param>
    /// <param name="logger">Structured logger.</param>
    internal sealed class NumberingSharedConfigurationService(
        NntpDbService nntpDb,
        IOptions<RabbitMqOptions> rabbitMq,
        IRabbitMqService rabbitMqService,
        ILogger<NumberingSharedConfigurationService> logger) : IApplicationService
    {
        /// <summary>MySQL NntpDB lifecycle used to open a session for the shared-config read.</summary>
        private readonly NntpDbService _nntpDb = nntpDb;

        /// <summary>Live RabbitMQ options accessor that receives the published snapshot.</summary>
        private readonly IOptions<RabbitMqOptions> _rabbitMq = rabbitMq;

        /// <summary>RabbitMQ service notified when published connectivity changes.</summary>
        private readonly IRabbitMqService _rabbitMqService = rabbitMqService;

        /// <summary>Logger for the dedicated-override event. Credentials are never written.</summary>
        private readonly ILogger<NumberingSharedConfigurationService> _logger = logger;

        /// <summary>1 after a successful start; reset to 0 when start throws so a retry can run.</summary>
        private int _started;

        /// <summary>Last published <c>prometheusurl</c>. Null until shared configuration starts.</summary>
        private string? _prometheusUrl;

        /// <summary>Gets the last published MySQL <c>prometheusurl</c>, or <see langword="null"/> before start.</summary>
        internal string? PrometheusUrl => Volatile.Read(ref _prometheusUrl);

        /// <inheritdoc />
        public string Name => "NntpSharedConfiguration";

        /// <inheritdoc />
        public Task? Execution => null;

        /// <summary>
        /// Reads MySQL shared configuration, publishes RabbitMQ options, optionally applies the
        /// dedicated-broker override, and reloads RabbitMQ connectivity if the fingerprint changed.
        /// A second call after a successful start is a no-op. On failure, the start flag is cleared
        /// and the exception is rethrown.
        /// </summary>
        /// <param name="cancellationToken">Cancels the MySQL session open and shared-config read.</param>
        /// <returns>A task that completes when options have been published.</returns>
        /// <exception cref="InvalidOperationException">The dedicated override is present and fails RabbitMQ validation.</exception>
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            try
            {
                await using var session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
                var snapshot = await NntpSharedConfigurationReader.ReadAsync(session, cancellationToken).ConfigureAwait(false);
                Volatile.Write(ref _prometheusUrl, snapshot.PrometheusUrl);
                var published = RabbitMqSharedOptionsPublication.PublishFromShared(_rabbitMq, snapshot);
                if (NumberingRabbitMqEnvironment.TryRead(out var dedicated))
                {
                    published = NumberingRabbitMqEnvironment.ApplyOverride(published);
                    var failures = new List<string>();
                    RabbitMqOptionsValidator.ValidateConnection(published, failures);
                    RabbitMqOptionsValidator.ValidateOptionalManagement(published, failures);
                    if (failures.Count > 0)
                    {
                        throw new InvalidOperationException(
                            "Dedicated NumberingService RabbitMQ override failed validation: " + string.Join(' ', failures));
                    }

                    if (_rabbitMq is RabbitMqSharedOptionsStore store)
                    {
                        store.Publish(published, mysqlPublished: true);
                    }

                    NumberingLogMessages.DedicatedRabbitMqOverride(
                        _logger,
                        dedicated.Host,
                        dedicated.Port,
                        dedicated.VirtualHost);
                    _ = _rabbitMqService.ReloadSharedConnectivityIfChanged(published.AmqpConnectivityFingerprint());
                    return;
                }

                _ = _rabbitMqService.ReloadSharedConnectivityIfChanged(snapshot.RabbitMqConnectivityFingerprint());
            }
            catch
            {
                Interlocked.Exchange(ref _started, 0);
                throw;
            }
        }

        /// <summary>Stop is a no-op. Published options remain until process exit.</summary>
        /// <param name="cancellationToken">Unused; stop does not wait on I/O.</param>
        /// <returns>A completed task.</returns>
        public Task StopAsync(CancellationToken cancellationToken) => Task.CompletedTask;
    }
}

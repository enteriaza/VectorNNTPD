using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.NntpDb;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Starts RabbitMQ for NumberingService membership consume and optional RabbitMQ logging.
    /// </summary>
    /// <remarks>
    /// Numbered catalogue ingest requires RabbitMQ. Broker failure fails startup.
    /// The optional log sink remains gated by <c>OverviewDb:Logging:RabbitMQ:Enabled</c>.
    /// </remarks>
    internal sealed class OverviewDbOptionalRabbitMqLoggingService : IApplicationService
    {
        private readonly OverviewDbOptions _options;
        private readonly OverviewDbSharedConfigurationService _shared;
        private readonly RabbitMqService _rabbitMq;
        private readonly OverviewDbRabbitMqConnectionObserver _observer;
        private int _started;

        /// <summary>Creates the optional RabbitMQ logging lifecycle service.</summary>
        public OverviewDbOptionalRabbitMqLoggingService(
            IOptions<OverviewDbOptions> options,
            OverviewDbSharedConfigurationService shared,
            RabbitMqService rabbitMq,
            OverviewDbRabbitMqConnectionObserver observer)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(shared);
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentNullException.ThrowIfNull(observer);
            _options = options.Value;
            _ = _options;
            _shared = shared;
            _rabbitMq = rabbitMq;
            _observer = observer;
        }

        /// <inheritdoc />
        public string Name => "OverviewDbOptionalRabbitMqLogging";

        /// <inheritdoc />
        public Task? Execution => _rabbitMq.Execution;

        /// <inheritdoc />
        public async Task StartAsync(CancellationToken cancellationToken)
        {
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return;
            }

            try
            {
                await _shared.StartAsync(cancellationToken).ConfigureAwait(false);
                await _rabbitMq.StartAsync(cancellationToken).ConfigureAwait(false);
                await _observer.StartAsync(cancellationToken).ConfigureAwait(false);
            }
            catch
            {
                Interlocked.Exchange(ref _started, 0);
                throw;
            }
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            await _observer.StopAsync(cancellationToken).ConfigureAwait(false);
            await _rabbitMq.StopAsync(cancellationToken).ConfigureAwait(false);
            await _shared.StopAsync(cancellationToken).ConfigureAwait(false);
        }
    }
}

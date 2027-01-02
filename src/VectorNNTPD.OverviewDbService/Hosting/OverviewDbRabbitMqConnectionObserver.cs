using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.OverviewDbService.Logging;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Observes Common <see cref="IRabbitMqService"/> connection readiness and replacement.
    /// </summary>
    /// <remarks>
    /// <para>
    /// This service does not connect, reconnect, or dispose the broker connection. Common
    /// <c>RabbitMqService</c> owns those operations. Observation starts only after that owner
    /// has completed its initial connect.
    /// </para>
    /// <para>
    /// After a successful start, a lost connection is a degraded runtime state. The lifecycle remains
    /// Running while Common reconnects. This observer records replacement; it does not invent a
    /// second readiness state.
    /// </para>
    /// </remarks>
    internal sealed class OverviewDbRabbitMqConnectionObserver : IApplicationService
    {
        private readonly IRabbitMqService _rabbitMq;
        private readonly ILogger<OverviewDbRabbitMqConnectionObserver> _logger;
        private int _started;
        private int _subscribed;

        /// <summary>Creates the observer over the process RabbitMQ connection owner.</summary>
        /// <param name="rabbitMq">Common connection owner. This observer never disposes it.</param>
        /// <param name="logger">Observation logger.</param>
        public OverviewDbRabbitMqConnectionObserver(
            IRabbitMqService rabbitMq,
            ILogger<OverviewDbRabbitMqConnectionObserver> logger)
        {
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentNullException.ThrowIfNull(logger);
            _rabbitMq = rabbitMq;
            _logger = logger;
        }

        /// <inheritdoc />
        public string Name => "RabbitMqConnectionObserver";

        /// <inheritdoc />
        public Task? Execution => null;

        /// <summary>Gets the number of times this observer subscribed to <see cref="IRabbitMqService.ConnectionReplaced"/>.</summary>
        internal int SubscribeCount { get; private set; }

        /// <summary>Gets the number of replacement generations observed after start.</summary>
        internal int ReplacementCount { get; private set; }

        /// <summary>Gets whether the observer currently holds a <see cref="IRabbitMqService.ConnectionReplaced"/> subscription.</summary>
        internal bool IsSubscribed => Volatile.Read(ref _subscribed) == 1;

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (Interlocked.Exchange(ref _started, 1) == 1)
            {
                return Task.CompletedTask;
            }

            if (!_rabbitMq.IsReady)
            {
                Interlocked.Exchange(ref _started, 0);
                OverviewDbRabbitMqLogMessages.ConnectionNotReady(_logger);
                throw new InvalidOperationException("RabbitMQ connection is not ready.");
            }

            _rabbitMq.ConnectionReplaced += OnConnectionReplaced;
            Interlocked.Exchange(ref _subscribed, 1);
            SubscribeCount++;
            OverviewDbRabbitMqLogMessages.ConnectionReady(_logger, _rabbitMq.ConnectionGeneration);
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task StopAsync(CancellationToken cancellationToken)
        {
            _ = cancellationToken;
            Unsubscribe();
            return Task.CompletedTask;
        }

        private void OnConnectionReplaced(object? sender, RabbitMqConnectionReplacedEventArgs args)
        {
            if (!args.IsReplacement)
            {
                return;
            }

            ReplacementCount++;
            OverviewDbRabbitMqLogMessages.ConnectionReplaced(_logger, args.ConnectionGeneration);
        }

        private void Unsubscribe()
        {
            if (Interlocked.Exchange(ref _subscribed, 0) == 0)
            {
                return;
            }

            _rabbitMq.ConnectionReplaced -= OnConnectionReplaced;
            OverviewDbRabbitMqLogMessages.ObservationStopped(_logger);
        }
    }
}

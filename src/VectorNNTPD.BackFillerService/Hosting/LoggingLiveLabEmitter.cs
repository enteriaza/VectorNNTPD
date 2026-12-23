using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace VectorNNTPD.BackFillerService.Hosting
{
    /// <summary>
    /// Optional lab-only log marker emitter. Activated when
    /// <c>VECTORNNTPD_LOGGING_LIVE_LAB=1</c>. Not used in production deployments.
    /// </summary>
    /// <remarks>
    /// Emits identifiable Information, Warning, and Error events after a short delay so
    /// RabbitMQ / syslog sinks have a connected process. Fatal is intentionally omitted
    /// because it trips the BackFiller process-boundary failure path. When
    /// <c>VECTORNNTPD_LOGGING_LIVE_LAB_STOP_FILE</c> is set, the emitter stops the host
    /// after the recovery burst so Serilog disposal can flush pending RabbitMQ events.
    /// </remarks>
    internal sealed class LoggingLiveLabEmitter : IHostedService
    {
        /// <summary>Environment variable that enables this emitter.</summary>
        internal const string EnvironmentVariable = "VECTORNNTPD_LOGGING_LIVE_LAB";

        /// <summary>Stable marker token written into each lab event message.</summary>
        internal const string MarkerPrefix = "BACKFILLER_LOGGING_LIVE_LAB";

        private readonly ILogger<LoggingLiveLabEmitter> _logger;
        private readonly IHostApplicationLifetime _lifetime;
        private readonly string _markerId;
        private CancellationTokenSource? _cts;
        private Task? _run;

        /// <summary>Creates the lab emitter.</summary>
        /// <param name="logger">Logger that flows through the host Serilog pipeline.</param>
        /// <param name="lifetime">Host lifetime used for orderly lab shutdown.</param>
        public LoggingLiveLabEmitter(
            ILogger<LoggingLiveLabEmitter> logger,
            IHostApplicationLifetime lifetime)
        {
            _logger = logger;
            _lifetime = lifetime;
            _markerId = Environment.GetEnvironmentVariable("VECTORNNTPD_LOGGING_LIVE_LAB_ID")
                ?? DateTime.UtcNow.ToString("yyyyMMddHHmmssfff");
        }

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            _run = EmitAsync(_cts.Token);
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public async Task StopAsync(CancellationToken cancellationToken)
        {
            if (_cts is null)
            {
                return;
            }

            await _cts.CancelAsync().ConfigureAwait(false);
            if (_run is not null)
            {
                try
                {
                    await _run.WaitAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    // Cancellation is the expected outcome of this wait.
                }
            }

            _cts.Dispose();
            _cts = null;
        }

        /// <summary>Reports whether the process environment requests this lab emitter.</summary>
        /// <returns><see langword="true"/> when the environment variable equals <c>1</c>.</returns>
        internal static bool IsRequested() =>
            string.Equals(
                Environment.GetEnvironmentVariable(EnvironmentVariable),
                "1",
                StringComparison.Ordinal);

        private async Task EmitAsync(CancellationToken cancellationToken)
        {
            // Wait past ACME / Article Work consumer storm so the RabbitMQ logging queue is not saturated.
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(45), cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            _logger.LogInformation(
                "{MarkerPrefix} information markerId={MarkerId} level=Information",
                MarkerPrefix,
                _markerId);
            _logger.LogWarning(
                "{MarkerPrefix} warning markerId={MarkerId} level=Warning",
                MarkerPrefix,
                _markerId);
            _logger.LogError(
                new InvalidOperationException($"lab-exception-{_markerId}"),
                "{MarkerPrefix} error markerId={MarkerId} level=Error",
                MarkerPrefix,
                _markerId);

            try
            {
                await Task.Delay(TimeSpan.FromSeconds(25), cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }

            _logger.LogInformation(
                "{MarkerPrefix} recovery markerId={MarkerId} level=Information",
                MarkerPrefix,
                _markerId);
            _logger.LogWarning(
                "{MarkerPrefix} shutdown-flush markerId={MarkerId} level=Warning",
                MarkerPrefix,
                _markerId);

            var stopFile = Environment.GetEnvironmentVariable("VECTORNNTPD_LOGGING_LIVE_LAB_STOP_FILE");
            if (string.IsNullOrWhiteSpace(stopFile))
            {
                return;
            }

            while (!cancellationToken.IsCancellationRequested)
            {
                if (File.Exists(stopFile))
                {
                    _logger.LogInformation(
                        "{MarkerPrefix} stop-file markerId={MarkerId} level=Information",
                        MarkerPrefix,
                        _markerId);
                    _lifetime.StopApplication();
                    return;
                }

                try
                {
                    await Task.Delay(TimeSpan.FromMilliseconds(250), cancellationToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return;
                }
            }
        }
    }
}

using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;

namespace VectorNNTPD.StorageService.Hosting
{
    /// <summary>
    /// Optional lab-only log marker emitter. Activated when
    /// <c>VECTORNNTPD_LOGGING_LIVE_LAB=1</c>. Not used in production deployments.
    /// </summary>
    /// <remarks>
    /// Emits identifiable Information, Warning, and Error events after a short delay so
    /// RabbitMQ / syslog sinks have a connected process. Fatal is intentionally omitted
    /// because it trips the Storage process-boundary failure path. When
    /// <c>VECTORNNTPD_LOGGING_LIVE_LAB_STOP_FILE</c> is set, the emitter stops the host
    /// after the recovery burst so Serilog disposal can flush pending RabbitMQ events.
    /// </remarks>
    internal sealed class LoggingLiveLabEmitter : IHostedService
    {
        /// <summary>Environment variable that enables this emitter when set to <c>1</c>.</summary>
        internal const string EnvironmentVariable = "VECTORNNTPD_LOGGING_LIVE_LAB";

        /// <summary>Stable marker token written into each lab event message template.</summary>
        internal const string MarkerPrefix = "STORAGE_LOGGING_LIVE_LAB";

        /// <summary>Logger that flows through the host Serilog pipeline.</summary>
        private readonly ILogger<LoggingLiveLabEmitter> _logger;

        /// <summary>Host lifetime used to stop the process when a stop file appears.</summary>
        private readonly IHostApplicationLifetime _lifetime;

        /// <summary>
        /// Correlation id from <c>VECTORNNTPD_LOGGING_LIVE_LAB_ID</c>, or a UTC timestamp when unset.
        /// </summary>
        private readonly string _markerId;

        /// <summary>Linked CTS cancelled on hosted-service stop.</summary>
        private CancellationTokenSource? _cts;

        /// <summary>Background emit loop task.</summary>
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

        /// <summary>Starts the background marker emit loop without blocking host start.</summary>
        /// <param name="cancellationToken">Linked into the emit-loop CTS.</param>
        public Task StartAsync(CancellationToken cancellationToken)
        {
            _cts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
            _run = EmitAsync(_cts.Token);
            return Task.CompletedTask;
        }

        /// <summary>Cancels the emit loop and waits for it to observe cancellation.</summary>
        /// <param name="cancellationToken">Deadline for waiting on the emit loop.</param>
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

        /// <summary>
        /// Emits the initial and recovery marker bursts, then optionally waits for a stop file
        /// before calling <see cref="IHostApplicationLifetime.StopApplication"/>.
        /// </summary>
        /// <param name="cancellationToken">Cancels delays and the stop-file wait.</param>
        private async Task EmitAsync(CancellationToken cancellationToken)
        {
            try
            {
                await Task.Delay(TimeSpan.FromSeconds(5), cancellationToken).ConfigureAwait(false);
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

            // Second burst after an operator may have closed the broker connection.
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

            // Wait until the orchestrator creates the stop file (disconnect probe window).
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

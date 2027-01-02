using System.Diagnostics;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Logging;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Integrates <see cref="ApplicationLifecycle"/> with the .NET Generic Host.
    /// </summary>
    /// <remarks>
    /// <see cref="StartAsync"/> starts supervised application services and reaches
    /// <see cref="ApplicationState.Running"/> before the background wait loop begins.
    /// Store recovery and membership listener bind complete during lifecycle start, before Running is reported.
    /// RabbitMQ is started only when OverviewDb logging to RabbitMQ is enabled.
    /// Unexpected supervised-service termination stops the Generic Host via
    /// <see cref="OverviewDbHostShutdown"/>.
    /// </remarks>
    internal sealed class OverviewDbHostedService : BackgroundService
    {
        private readonly ApplicationLifecycle _lifecycle;
        private readonly OverviewDbHostShutdown _hostShutdown;
        private readonly IOptions<OverviewDbOptions> _options;
        private readonly ILogger<OverviewDbHostedService> _logger;

        /// <summary>Creates the Generic Host bridge over the Common application lifecycle.</summary>
        /// <param name="lifecycle">Application lifecycle to start, wait on, and stop.</param>
        /// <param name="hostShutdown">Shutdown coordinator shared with unexpected-termination handling.</param>
        /// <param name="options">OverviewDB options.</param>
        /// <param name="logger">Hosted-service logger.</param>
        public OverviewDbHostedService(
            ApplicationLifecycle lifecycle,
            OverviewDbHostShutdown hostShutdown,
            IOptions<OverviewDbOptions> options,
            ILogger<OverviewDbHostedService> logger)
        {
            ArgumentNullException.ThrowIfNull(lifecycle);
            ArgumentNullException.ThrowIfNull(hostShutdown);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);

            _lifecycle = lifecycle;
            _hostShutdown = hostShutdown;
            _options = options;
            _logger = logger;
        }

        /// <summary>
        /// Starts the application lifecycle to Running, then starts the background wait loop.
        /// </summary>
        /// <param name="cancellationToken">Cancels lifecycle start.</param>
        public override async Task StartAsync(CancellationToken cancellationToken)
        {
            var sw = Stopwatch.StartNew();
            HostingLogMessages.HostStartingApplication(_logger, _options.Value.ApplicationName);

            await _lifecycle.StartAsync(cancellationToken).ConfigureAwait(false);

            HostingLogMessages.ApplicationEnteredRunning(_logger, sw.ElapsedMilliseconds);

            await base.StartAsync(cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Waits on the application lifecycle until cancellation, unexpected termination, or clean stop.
        /// </summary>
        /// <param name="stoppingToken">Host stopping token.</param>
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            try
            {
                await _lifecycle.WaitAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
                HostingLogMessages.HostedServiceExecutionCanceled(_logger);
            }
            catch (InvalidOperationException ex)
            {
                HostingLogMessages.UnexpectedApplicationServiceTermination(_logger, ex);
                _hostShutdown.NotifyUnexpectedTermination();
            }
        }

        /// <summary>
        /// Requests one-shot application shutdown, then stops the background service base type.
        /// </summary>
        /// <param name="cancellationToken">Cancels shutdown wait.</param>
        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            HostingLogMessages.HostStoppingApplication(_logger, _options.Value.ApplicationName);

            try
            {
                await _hostShutdown.RequestShutdownAsync(cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                await base.StopAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }
}

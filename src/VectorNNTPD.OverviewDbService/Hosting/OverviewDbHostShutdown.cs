using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Logging;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Ensures application shutdown is initiated exactly once and coordinates with the Generic Host lifetime.
    /// </summary>
    internal sealed class OverviewDbHostShutdown
    {
        private readonly ApplicationLifecycle _lifecycle;
        private readonly IHostApplicationLifetime _hostApplicationLifetime;
        private readonly IOptions<OverviewDbOptions> _options;
        private readonly ILogger<OverviewDbHostShutdown> _logger;
        private readonly object _sync = new();
        private Task? _shutdownTask;
        private int _shutdownRequested;

        /// <summary>Creates a one-shot shutdown coordinator for the Common application lifecycle.</summary>
        /// <param name="lifecycle">Application lifecycle to stop.</param>
        /// <param name="hostApplicationLifetime">Host lifetime stopped on unexpected termination.</param>
        /// <param name="options">OverviewDB options for diagnostic application name.</param>
        /// <param name="logger">Shutdown logger.</param>
        public OverviewDbHostShutdown(
            ApplicationLifecycle lifecycle,
            IHostApplicationLifetime hostApplicationLifetime,
            IOptions<OverviewDbOptions> options,
            ILogger<OverviewDbHostShutdown> logger)
        {
            ArgumentNullException.ThrowIfNull(lifecycle);
            ArgumentNullException.ThrowIfNull(hostApplicationLifetime);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);

            _lifecycle = lifecycle;
            _hostApplicationLifetime = hostApplicationLifetime;
            _options = options;
            _logger = logger;
        }

        /// <summary>
        /// Requests a single graceful application shutdown. Subsequent calls await the same operation.
        /// </summary>
        /// <param name="cancellationToken">Propagated to <see cref="ApplicationLifecycle.StopAsync"/>.</param>
        /// <returns>The shared shutdown task.</returns>
        public Task RequestShutdownAsync(CancellationToken cancellationToken)
        {
            lock (_sync)
            {
                if (_shutdownTask is not null)
                {
                    return _shutdownTask;
                }

                if (Interlocked.Exchange(ref _shutdownRequested, 1) == 0)
                {
                    HostingLogMessages.ShutdownRequestedOnce(_logger, _options.Value.ApplicationName);
                }

                _shutdownTask = ShutdownCoreAsync(cancellationToken);
                return _shutdownTask;
            }
        }

        /// <summary>Stops the Generic Host after an unexpected application-service termination.</summary>
        public void NotifyUnexpectedTermination()
        {
            HostingLogMessages.RequestingHostStop(_logger);
            _hostApplicationLifetime.StopApplication();
        }

        private async Task ShutdownCoreAsync(CancellationToken cancellationToken)
        {
            try
            {
                await _lifecycle.StopAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                HostingLogMessages.ShutdownCompletedWithFailure(_logger, ex);
                throw;
            }
        }
    }
}

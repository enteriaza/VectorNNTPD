using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Logging;

namespace VectorNNTPD.StorageService.Hosting
{

    /// <summary>
    /// Ensures application shutdown is initiated exactly once and coordinates with the generic host lifetime.
    /// </summary>
    public sealed class StorageServerHostShutdown
    {
        /// <summary>Supervised application lifecycle stopped by <see cref="RequestShutdownAsync"/>.</summary>
        private readonly ApplicationLifecycle _lifecycle;

        /// <summary>Generic Host lifetime used to stop the process after unexpected service failure.</summary>
        private readonly IHostApplicationLifetime _hostApplicationLifetime;

        /// <summary>Bound StorageServer options (application name for shutdown diagnostics).</summary>
        private readonly IOptions<StorageServerOptions> _options;

        /// <summary>Logger for one-shot shutdown diagnostics.</summary>
        private readonly ILogger<StorageServerHostShutdown> _logger;

        /// <summary>Serializes first-shutdown task publication.</summary>
        private readonly object _sync = new();

        /// <summary>Shared shutdown task returned to every concurrent caller after the first request.</summary>
        private Task? _shutdownTask;

        /// <summary>0 until the first shutdown request; then 1 for the life of the process.</summary>
        private int _shutdownRequested;

        /// <summary>
        /// Creates a one-shot shutdown coordinator for the Common application lifecycle.
        /// </summary>
        /// <param name="lifecycle">Application lifecycle to stop.</param>
        /// <param name="hostApplicationLifetime">Host lifetime stopped on unexpected termination.</param>
        /// <param name="options">StorageServer options for diagnostic application name.</param>
        /// <param name="logger">Shutdown logger.</param>
        public StorageServerHostShutdown(
            ApplicationLifecycle lifecycle,
            IHostApplicationLifetime hostApplicationLifetime,
            IOptions<StorageServerOptions> options,
            ILogger<StorageServerHostShutdown> logger)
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

        /// <summary>
        /// Stops the Generic Host after an unexpected application-service termination.
        /// Always stops the host; <see cref="StorageServerOptions.StopHostOnUnexpectedServiceTermination"/>
        /// cannot disable this path.
        /// </summary>
        public void NotifyUnexpectedTermination()
        {
            HostingLogMessages.RequestingHostStop(_logger);
            _hostApplicationLifetime.StopApplication();
        }

        /// <summary>Stops the application lifecycle and rethrows failures after logging.</summary>
        /// <param name="cancellationToken">Cancellation for lifecycle stop.</param>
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

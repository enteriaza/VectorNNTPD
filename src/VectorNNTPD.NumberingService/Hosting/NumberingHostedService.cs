using VectorNNTPD.Common.Core;

namespace VectorNNTPD.NumberingService.Hosting
{
    /// <summary>Generic Host bridge over the Common application lifecycle.</summary>
    /// <param name="lifecycle">Application lifecycle to start, wait on, and stop.</param>
    /// <param name="hostShutdown">One-shot shutdown coordinator shared with unexpected-termination handling.</param>
    /// <remarks>
    /// <see cref="StartAsync"/> starts supervised application services before the background wait loop
    /// begins. Unexpected supervised-service termination stops the Generic Host through
    /// <see cref="NumberingHostShutdown"/>.
    /// </remarks>
    internal sealed class NumberingHostedService(
        ApplicationLifecycle lifecycle,
        NumberingHostShutdown hostShutdown) : BackgroundService
    {
        /// <summary>Common application lifecycle started, awaited, and stopped by this hosted service.</summary>
        private readonly ApplicationLifecycle _lifecycle = lifecycle;

        /// <summary>One-shot shutdown coordinator shared with unexpected-termination handling.</summary>
        private readonly NumberingHostShutdown _hostShutdown = hostShutdown;

        /// <summary>
        /// Starts the application lifecycle, then starts the background wait loop.
        /// </summary>
        /// <param name="cancellationToken">Cancels lifecycle start.</param>
        /// <returns>A task that completes when lifecycle start and the hosted-service start have finished.</returns>
        public override async Task StartAsync(CancellationToken cancellationToken)
        {
            await _lifecycle.StartAsync(cancellationToken).ConfigureAwait(false);
            await base.StartAsync(cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Waits on the application lifecycle until cancellation, unexpected termination, or clean stop.
        /// </summary>
        /// <param name="stoppingToken">Host stopping token.</param>
        /// <returns>A task that completes when the wait ends.</returns>
        /// <remarks>
        /// Cancellation of <paramref name="stoppingToken"/> is treated as a normal stop wait.
        /// <see cref="ApplicationLifecycle.WaitAsync"/> throws <see cref="InvalidOperationException"/>
        /// when a supervised service terminates while the application is Running; that path requests
        /// Generic Host stop.
        /// </remarks>
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            try
            {
                await _lifecycle.WaitAsync(stoppingToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (stoppingToken.IsCancellationRequested)
            {
            }
            catch (InvalidOperationException)
            {
                _hostShutdown.NotifyUnexpectedTermination();
            }
        }

        /// <summary>
        /// Requests one-shot lifecycle shutdown, then stops the hosted-service wait loop.
        /// </summary>
        /// <param name="cancellationToken">Propagated to the shutdown coordinator.</param>
        /// <returns>A task that completes when shutdown has been requested and the wait loop has stopped.</returns>
        public override async Task StopAsync(CancellationToken cancellationToken)
        {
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

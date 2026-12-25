using VectorNNTPD.Common.Core;

namespace VectorNNTPD.NumberingService.Hosting
{
    /// <summary>One-shot NumberingService shutdown coordinator.</summary>
    /// <param name="lifecycle">Application lifecycle to stop once.</param>
    /// <param name="hostApplicationLifetime">Host lifetime stopped on unexpected termination.</param>
    /// <remarks>
    /// The first <see cref="RequestShutdownAsync"/> starts <see cref="ApplicationLifecycle.StopAsync"/>.
    /// Later callers await that same task. The first caller's cancellation token is the one passed
    /// to the lifecycle stop.
    /// </remarks>
    internal sealed class NumberingHostShutdown(
        ApplicationLifecycle lifecycle,
        IHostApplicationLifetime hostApplicationLifetime)
    {
        /// <summary>Application lifecycle stopped once by <see cref="RequestShutdownAsync"/>.</summary>
        private readonly ApplicationLifecycle _lifecycle = lifecycle;

        /// <summary>Generic Host lifetime stopped after unexpected supervised-service termination.</summary>
        private readonly IHostApplicationLifetime _hostApplicationLifetime = hostApplicationLifetime;

        /// <summary>Serializes first-shutdown publication of <see cref="_shutdownTask"/>.</summary>
        private readonly Lock _sync = new();

        /// <summary>In-flight lifecycle stop. Later callers await this task.</summary>
        private Task? _shutdownTask;

        /// <summary>Stops the application lifecycle once.</summary>
        /// <param name="cancellationToken">Passed to the first lifecycle stop. Later callers ignore a new token and await the in-flight stop.</param>
        /// <returns>The shared shutdown task.</returns>
        public Task RequestShutdownAsync(CancellationToken cancellationToken)
        {
            lock (_sync)
            {
                return _shutdownTask ??= _lifecycle.StopAsync(cancellationToken);
            }
        }

        /// <summary>Stops the Generic Host after unexpected service termination.</summary>
        public void NotifyUnexpectedTermination() => _hostApplicationLifetime.StopApplication();
    }
}

using VectorNNTPD.Common.Core;

namespace VectorNNTPD.StorageService.Hosting.Systemd
{

    /// <summary>
    /// Lifecycle-based application health used for systemd watchdog decisions.
    /// </summary>
    public sealed class ApplicationHealth : IApplicationHealth
    {
        /// <summary>Application lifecycle whose Running / shutdown / unexpected-termination state drives health.</summary>
        private readonly ApplicationLifecycle _lifecycle;

        /// <summary>
        /// Creates a health view over <paramref name="lifecycle"/>.
        /// </summary>
        /// <param name="lifecycle">Supervised application lifecycle.</param>
        public ApplicationHealth(ApplicationLifecycle lifecycle)
        {
            ArgumentNullException.ThrowIfNull(lifecycle);
            _lifecycle = lifecycle;
        }

        /// <inheritdoc />
        public bool IsHealthyForWatchdog =>
            _lifecycle is { State: ApplicationState.Running, UnexpectedTermination.IsCompleted: false, ShutdownRequested: false };
    }
}

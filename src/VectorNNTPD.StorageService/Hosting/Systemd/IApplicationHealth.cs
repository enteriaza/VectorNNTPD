namespace VectorNNTPD.StorageService.Hosting.Systemd
{

    /// <summary>
    /// Application health view used for systemd watchdog keep-alives.
    /// </summary>
    /// <remarks>
    /// Health is lifecycle-based only: NNTP session, spool, and RabbitMQ data-plane checks are not
    /// consulted. Keep-alives stop when the process is no longer in a steady running state.
    /// </remarks>
    public interface IApplicationHealth
    {
        /// <summary>
        /// Gets whether the process may send systemd watchdog keep-alives.
        /// </summary>
        /// <value>
        /// <see langword="true"/> when lifecycle state is
        /// <see cref="VectorNNTPD.Common.Core.ApplicationState.Running"/>,
        /// no unexpected supervised-service termination has completed, and shutdown has not been requested.
        /// </value>
        bool IsHealthyForWatchdog { get; }
    }
}

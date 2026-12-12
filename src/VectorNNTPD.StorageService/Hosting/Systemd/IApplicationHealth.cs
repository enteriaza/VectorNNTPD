namespace VectorNNTPD.StorageService.Hosting.Systemd
{
    /// <summary>
    /// Application health view used for systemd watchdog keep-alives.
    /// </summary>
    /// <remarks>
    /// Health combines Common lifecycle steady-state with the validity of the TLS certificate currently
    /// published for new handshakes (served identity). Spool and RabbitMQ data-plane checks are not consulted.
    /// On-disk certificate-file presence is not sufficient; expiry of the served leaf stops keep-alives even
    /// when the lifecycle remains <see cref="VectorNNTPD.Common.Core.ApplicationState.Running"/>.
    /// </remarks>
    public interface IApplicationHealth
    {
        /// <summary>
        /// Gets whether the process may send systemd watchdog keep-alives.
        /// </summary>
        /// <value>
        /// <see langword="true"/> when lifecycle state is
        /// <see cref="VectorNNTPD.Common.Core.ApplicationState.Running"/>,
        /// no unexpected supervised-service termination has completed, shutdown has not been requested,
        /// a served certificate has been observed as available, and the current clock is still before that
        /// certificate's not-after (and not before its not-before when recorded).
        /// </value>
        bool IsHealthyForWatchdog { get; }
    }
}

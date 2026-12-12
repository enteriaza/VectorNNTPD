using Microsoft.Extensions.Hosting.Systemd;
using VectorNNTPD.StorageService.Logging;

namespace VectorNNTPD.StorageService.Hosting.Systemd
{

    /// <summary>
    /// Forwards notifications to the official <see cref="ISystemdNotifier"/> when registered and enabled.
    /// </summary>
    public sealed class SystemdNotifyBridge : ISystemdNotifyBridge
    {
        /// <summary>Prebuilt <c>READY=1</c> service state.</summary>
        private static readonly ServiceState Ready = ServiceState.Ready;

        /// <summary>Prebuilt <c>STOPPING=1</c> service state.</summary>
        private static readonly ServiceState Stopping = ServiceState.Stopping;

        /// <summary>Prebuilt <c>WATCHDOG=1</c> service state.</summary>
        private static readonly ServiceState Watchdog = new("WATCHDOG=1");

        /// <summary>First registered systemd notifier, or <see langword="null"/> when none.</summary>
        private readonly ISystemdNotifier? _notifier;

        /// <summary>Notify bridge logger.</summary>
        private readonly ILogger<SystemdNotifyBridge> _logger;

        /// <summary>
        /// Creates a bridge over the first registered <see cref="ISystemdNotifier"/>.
        /// </summary>
        /// <param name="systemdNotifiers">Registered notifiers (may be empty).</param>
        /// <param name="logger">Notify logger.</param>
        public SystemdNotifyBridge(
            IEnumerable<ISystemdNotifier> systemdNotifiers,
            ILogger<SystemdNotifyBridge> logger)
        {
            ArgumentNullException.ThrowIfNull(systemdNotifiers);
            ArgumentNullException.ThrowIfNull(logger);

            _notifier = systemdNotifiers.FirstOrDefault();
            _logger = logger;
        }

        /// <inheritdoc />
        public bool IsEnabled => _notifier?.IsEnabled == true;

        /// <inheritdoc />
        public void NotifyReady() => Notify(Ready, "READY=1");

        /// <inheritdoc />
        public void NotifyStopping() => Notify(Stopping, "STOPPING=1");

        /// <summary>
        /// Sends <c>STATUS=</c> with <paramref name="status"/> when notify is enabled.
        /// </summary>
        /// <param name="status">Human-readable status without newlines or NUL.</param>
        /// <exception cref="ArgumentException"><paramref name="status"/> is blank or contains newline/NUL.</exception>
        public void NotifyStatus(string status)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(status);
            if (status.Contains('\n', StringComparison.Ordinal) || status.Contains('\0', StringComparison.Ordinal))
            {
                throw new ArgumentException("Status must not contain newlines or NUL characters.", nameof(status));
            }

            Notify(new ServiceState("STATUS=" + status), "STATUS");
        }

        /// <inheritdoc />
        public void NotifyWatchdog() => Notify(Watchdog, "WATCHDOG=1");

        /// <summary>
        /// Delivers <paramref name="state"/> when a notifier is enabled; logs and rethrows on failure.
        /// </summary>
        /// <param name="state">Systemd service state payload.</param>
        /// <param name="label">Diagnostic label for structured logging.</param>
        private void Notify(ServiceState state, string label)
        {
            if (_notifier is null || !_notifier.IsEnabled)
            {
                return;
            }

            try
            {
                _notifier.Notify(state);
                SystemdLogMessages.NotificationSent(_logger, label);
            }
            catch (Exception ex)
            {
                SystemdLogMessages.NotificationFailed(_logger, ex, label);
                throw;
            }
        }
    }
}

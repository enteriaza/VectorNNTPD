using VectorNNTPD.Common.Core;
using VectorNNTPD.NumberingService.Logging;

namespace VectorNNTPD.NumberingService.Hosting.Systemd
{
    /// <summary>
    /// Publishes systemd readiness and status notifications from application lifecycle transitions.
    /// </summary>
    /// <remarks>
    /// Readiness is reported at most once, and only after a successful transition to
    /// <see cref="ApplicationState.Running"/>. Startup failure never reports ready. Once shutdown
    /// begins, further readiness notifications are suppressed.
    /// </remarks>
    public sealed class SystemdLifecycleNotifier : IHostedService, IDisposable
    {
        /// <summary>Common application lifecycle whose transitions drive notifications.</summary>
        private readonly ApplicationLifecycle _lifecycle;

        /// <summary>Bridge that delivers notifications to systemd when enabled.</summary>
        private readonly ISystemdNotifyBridge _notify;

        /// <summary>Process relationship to systemd.</summary>
        private readonly ISystemdRuntime _runtime;

        /// <summary>Lifecycle-notification logger.</summary>
        private readonly ILogger<SystemdLifecycleNotifier> _logger;

        /// <summary>Protects last-status deduplication.</summary>
        private readonly Lock _sync = new();

        /// <summary>1 after <c>READY=1</c> has been sent or suppressed by shutdown.</summary>
        private int _readySent;

        /// <summary>1 after <c>STOPPING=1</c> has been sent.</summary>
        private int _stoppingSent;

        /// <summary>Last STATUS text sent, used to suppress duplicates.</summary>
        private string? _lastStatus;

        /// <summary>True while this notifier is subscribed to <see cref="ApplicationLifecycle.StateChanged"/>.</summary>
        private bool _subscribed;

        /// <summary>
        /// Initializes a notifier that observes lifecycle transitions immediately, including
        /// transitions that occur before <see cref="StartAsync"/> runs.
        /// </summary>
        /// <param name="lifecycle">Application lifecycle to observe.</param>
        /// <param name="notify">Systemd notify bridge.</param>
        /// <param name="runtime">Systemd runtime detection.</param>
        /// <param name="logger">Lifecycle-notification logger.</param>
        public SystemdLifecycleNotifier(
            ApplicationLifecycle lifecycle,
            ISystemdNotifyBridge notify,
            ISystemdRuntime runtime,
            ILogger<SystemdLifecycleNotifier> logger)
        {
            ArgumentNullException.ThrowIfNull(lifecycle);
            ArgumentNullException.ThrowIfNull(notify);
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(logger);

            _lifecycle = lifecycle;
            _notify = notify;
            _runtime = runtime;
            _logger = logger;

            // Subscribe in the constructor so transitions are observed even if this hosted
            // service's StartAsync runs after ApplicationLifecycle has begun starting.
            _lifecycle.StateChanged += OnStateChanged;
            _subscribed = true;
        }

        /// <inheritdoc />
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (_runtime.IsLinux && (_runtime.IsSystemdService || _notify.IsEnabled))
            {
                NumberingSystemdLogMessages.LifecycleNotificationsActivated(
                    _logger,
                    _notify.IsEnabled,
                    _runtime.IsSystemdService);
            }

            // Synchronize with current state in case transitions already occurred.
            var current = _lifecycle.State;
            OnStateChanged(_lifecycle, new ApplicationStateChangedEventArgs(current, current));
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public Task StopAsync(CancellationToken cancellationToken)
        {
            Unsubscribe();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public void Dispose() => Unsubscribe();

        /// <summary>Unsubscribes from lifecycle transitions. Safe to call more than once.</summary>
        private void Unsubscribe()
        {
            if (!_subscribed)
            {
                return;
            }

            _lifecycle.StateChanged -= OnStateChanged;
            _subscribed = false;
        }

        /// <summary>Maps a lifecycle transition onto STATUS, READY, and STOPPING notifications.</summary>
        /// <param name="sender">Lifecycle that raised the event.</param>
        /// <param name="e">Transition, or the current state when used for synchronization.</param>
        private void OnStateChanged(object? sender, ApplicationStateChangedEventArgs e)
        {
            // When called for synchronization, FromState == ToState == current.
            var state = e.ToState;
            switch (state)
            {
                case ApplicationState.Starting:
                    TryNotifyStatus("Starting: initializing application services");
                    break;

                case ApplicationState.Running:
                    TryNotifyStatus("Running: application initialization completed");
                    TryNotifyReady();
                    break;

                case ApplicationState.Stopping:
                    TryNotifyStopping();
                    TryNotifyStatus("Stopping: graceful shutdown in progress");
                    break;

                case ApplicationState.Stopped:
                    TryNotifyStopping();
                    TryNotifyStatus("Stopped");
                    break;

                case ApplicationState.Created:
                    break;

                default:
                    TryNotifyStatus($"State={state}");
                    break;
            }
        }

        /// <summary>Sends <c>READY=1</c> at most once while the application is Running.</summary>
        private void TryNotifyReady()
        {
            if (!_notify.IsEnabled)
            {
                return;
            }

            if (_lifecycle.ShutdownRequested || _lifecycle.State != ApplicationState.Running)
            {
                return;
            }

            if (Interlocked.Exchange(ref _readySent, 1) != 0)
            {
                return;
            }

            _notify.NotifyReady();
            NumberingSystemdLogMessages.ReadinessReported(_logger);
        }

        /// <summary>Sends <c>STOPPING=1</c> at most once and suppresses later READY notifications.</summary>
        private void TryNotifyStopping()
        {
            if (!_notify.IsEnabled)
            {
                return;
            }

            if (Interlocked.Exchange(ref _stoppingSent, 1) != 0)
            {
                return;
            }

            // Once stopping, readiness must not be reported later.
            Interlocked.Exchange(ref _readySent, 1);

            _notify.NotifyStopping();
            NumberingSystemdLogMessages.StoppingReported(_logger);
        }

        /// <summary>Sends a STATUS notification when notify is enabled and the text changed.</summary>
        /// <param name="status">Status text without newlines.</param>
        private void TryNotifyStatus(string status)
        {
            if (!_notify.IsEnabled)
            {
                return;
            }

            lock (_sync)
            {
                if (string.Equals(_lastStatus, status, StringComparison.Ordinal))
                {
                    return;
                }

                _lastStatus = status;
            }

            _notify.NotifyStatus(status);
            NumberingSystemdLogMessages.StatusReported(_logger, status);
        }
    }
}

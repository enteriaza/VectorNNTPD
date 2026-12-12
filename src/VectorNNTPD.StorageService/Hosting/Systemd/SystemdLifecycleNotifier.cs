using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Logging;

namespace VectorNNTPD.StorageService.Hosting.Systemd
{

    /// <summary>
    /// Publishes systemd readiness and status notifications after both host and application startup complete.
    /// </summary>
    /// <remarks>
    /// Readiness is reported at most once, only after <see cref="IHostApplicationLifetime.ApplicationStarted"/>
    /// and a successful transition to <see cref="ApplicationState.Running"/>. Transient notify failures are
    /// retried until readiness succeeds or shutdown/disposal suppresses it.
    /// </remarks>
    public sealed class SystemdLifecycleNotifier : IHostedService, IDisposable
    {
        /// <summary>Delay before the first readiness retry and between subsequent retries.</summary>
        internal static readonly TimeSpan ReadyRetryInterval = TimeSpan.FromSeconds(1);

        /// <summary>Application lifecycle whose state drives STATUS/READY/STOPPING notifications.</summary>
        private readonly ApplicationLifecycle _lifecycle;

        /// <summary>Host lifetime used to observe ApplicationStarted / ApplicationStopping.</summary>
        private readonly IHostApplicationLifetime _hostLifetime;

        /// <summary>Health gate required before READY=1 is sent.</summary>
        private readonly IApplicationHealth _health;

        /// <summary>Systemd notify bridge.</summary>
        private readonly ISystemdNotifyBridge _notify;

        /// <summary>Platform/systemd detection for activation diagnostics.</summary>
        private readonly ISystemdRuntime _runtime;

        /// <summary>Bound StorageServer systemd notify option flags.</summary>
        private readonly IOptions<StorageServerOptions> _options;

        /// <summary>Time provider used to schedule READY retries.</summary>
        private readonly TimeProvider _time;

        /// <summary>Lifecycle notify logger.</summary>
        private readonly ILogger<SystemdLifecycleNotifier> _logger;

        /// <summary>Protects last-status dedupe and ready-retry timer publication.</summary>
        private readonly object _sync = new();

        /// <summary>Registration for <see cref="IHostApplicationLifetime.ApplicationStarted"/>.</summary>
        private CancellationTokenRegistration _startedRegistration;

        /// <summary>Registration for <see cref="IHostApplicationLifetime.ApplicationStopping"/>.</summary>
        private CancellationTokenRegistration _stoppingRegistration;

        /// <summary>Periodic READY retry timer; disposed when readiness succeeds or is suppressed.</summary>
        private ITimer? _readyRetryTimer;

        /// <summary>1 while subscriptions are active; 0 after unsubscribe/dispose.</summary>
        private int _active;

        /// <summary>1 after ApplicationStarted has fired for this process.</summary>
        private int _applicationStartedSeen;

        /// <summary>1 after READY succeeded or readiness was suppressed (terminal).</summary>
        private int _readyTerminal;

        /// <summary>1 while a READY attempt is in flight (re-entrancy guard).</summary>
        private int _readyAttempt;

        /// <summary>1 after the first READY failure has been logged at warning severity.</summary>
        private int _readyFailureLogged;

        /// <summary>1 after STOPPING=1 has been sent (or skipped) once.</summary>
        private int _stoppingSent;

        /// <summary>Last STATUS text sent, used to suppress duplicate notifications.</summary>
        private string? _lastStatus;

        /// <summary>
        /// Creates the systemd lifecycle notifier over the Common application lifecycle.
        /// </summary>
        /// <param name="lifecycle">Application lifecycle.</param>
        /// <param name="hostLifetime">Generic Host lifetime.</param>
        /// <param name="health">Watchdog/readiness health gate.</param>
        /// <param name="notify">Systemd notify bridge.</param>
        /// <param name="runtime">Systemd environment detection.</param>
        /// <param name="options">StorageServer options.</param>
        /// <param name="logger">Notifier logger.</param>
        /// <param name="time">Time provider for READY retries.</param>
        public SystemdLifecycleNotifier(
            ApplicationLifecycle lifecycle,
            IHostApplicationLifetime hostLifetime,
            IApplicationHealth health,
            ISystemdNotifyBridge notify,
            ISystemdRuntime runtime,
            IOptions<StorageServerOptions> options,
            ILogger<SystemdLifecycleNotifier> logger,
            TimeProvider time)
        {
            ArgumentNullException.ThrowIfNull(lifecycle);
            ArgumentNullException.ThrowIfNull(hostLifetime);
            ArgumentNullException.ThrowIfNull(health);
            ArgumentNullException.ThrowIfNull(notify);
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentNullException.ThrowIfNull(time);

            _lifecycle = lifecycle;
            _hostLifetime = hostLifetime;
            _health = health;
            _notify = notify;
            _runtime = runtime;
            _options = options;
            _logger = logger;
            _time = time;
        }

        /// <summary>
        /// Subscribes to lifecycle and host lifetime events and publishes the current STATUS immediately.
        /// </summary>
        /// <param name="cancellationToken">Unused; subscriptions are synchronous.</param>
        public Task StartAsync(CancellationToken cancellationToken)
        {
            if (_runtime.IsLinux && (_runtime.IsSystemdService || _notify.IsEnabled))
            {
                SystemdLogMessages.LifecycleNotificationsActivated(
                    _logger,
                    _notify.IsEnabled,
                    _runtime.IsSystemdService);
            }

            if (Interlocked.Exchange(ref _active, 1) != 0)
            {
                return Task.CompletedTask;
            }

            _lifecycle.StateChanged += OnStateChanged;
            _startedRegistration = _hostLifetime.ApplicationStarted.Register(OnApplicationStarted);
            _stoppingRegistration = _hostLifetime.ApplicationStopping.Register(OnApplicationStopping);

            var current = _lifecycle.State;
            OnStateChanged(_lifecycle, new ApplicationStateChangedEventArgs(current, current));
            return Task.CompletedTask;
        }

        /// <summary>Sends STOPPING/STATUS and unsubscribes from lifecycle events.</summary>
        /// <param name="cancellationToken">Unused.</param>
        public Task StopAsync(CancellationToken cancellationToken)
        {
            OnApplicationStopping();
            Unsubscribe();
            return Task.CompletedTask;
        }

        /// <summary>Unsubscribes from lifecycle events and suppresses further READY attempts.</summary>
        public void Dispose() => Unsubscribe();

        /// <summary>Idempotently clears subscriptions and suppresses readiness.</summary>
        private void Unsubscribe()
        {
            if (Interlocked.Exchange(ref _active, 0) == 0)
            {
                return;
            }

            SuppressReadiness();
            _lifecycle.StateChanged -= OnStateChanged;
            _startedRegistration.Dispose();
            _stoppingRegistration.Dispose();
        }

        /// <summary>Records ApplicationStarted and attempts READY=1 when Running and healthy.</summary>
        private void OnApplicationStarted()
        {
            if (Volatile.Read(ref _active) == 0)
            {
                return;
            }

            Interlocked.Exchange(ref _applicationStartedSeen, 1);
            TryNotifyReady();
        }

        /// <summary>Sends STOPPING=1 once (when enabled) and a stopping STATUS.</summary>
        private void OnApplicationStopping()
        {
            TryNotifyStopping();
            TryNotifyStatus("Stopping: graceful shutdown in progress");
        }

        /// <summary>Maps lifecycle state transitions to STATUS text and READY/STOPPING attempts.</summary>
        /// <param name="sender">Event source (unused).</param>
        /// <param name="e">State transition args.</param>
        private void OnStateChanged(object? sender, ApplicationStateChangedEventArgs e)
        {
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
                    OnApplicationStopping();
                    break;

                case ApplicationState.Stopped:
                    OnApplicationStopping();
                    TryNotifyStatus("Stopped");
                    break;

                case ApplicationState.Created:
                    break;

                default:
                    TryNotifyStatus($"State={state}");
                    break;
            }
        }

        /// <summary>
        /// Sends READY=1 at most once after ApplicationStarted, Running, and healthy; retries transient notify failures.
        /// </summary>
        private void TryNotifyReady()
        {
            if (Volatile.Read(ref _active) == 0
                || Volatile.Read(ref _applicationStartedSeen) == 0
                || !_options.Value.Systemd.NotifyReadyOnApplicationRunning)
            {
                return;
            }

            if (!_notify.IsEnabled)
            {
                return;
            }

            if (Volatile.Read(ref _readyTerminal) != 0
                || _lifecycle.ShutdownRequested
                || _lifecycle.State != ApplicationState.Running
                || !_health.IsHealthyForWatchdog)
            {
                return;
            }

            if (Interlocked.CompareExchange(ref _readyAttempt, 1, 0) != 0)
            {
                return;
            }

            try
            {
                if (Volatile.Read(ref _active) == 0
                    || Volatile.Read(ref _readyTerminal) != 0
                    || _lifecycle.ShutdownRequested
                    || _lifecycle.State != ApplicationState.Running
                    || !_health.IsHealthyForWatchdog)
                {
                    return;
                }

                try
                {
                    _notify.NotifyReady();
                    Interlocked.Exchange(ref _readyTerminal, 1);
                    StopReadyRetries();
                    SystemdLogMessages.ReadinessReported(_logger);
                }
                catch (Exception ex) when (ex is IOException
                                           or ObjectDisposedException
                                           or InvalidOperationException
                                           or UnauthorizedAccessException)
                {
                    if (Interlocked.Exchange(ref _readyFailureLogged, 1) == 0)
                    {
                        SystemdLogMessages.NotificationFailed(_logger, ex, "READY=1");
                    }
                    else
                    {
                        SystemdLogMessages.ReadinessRetryScheduled(_logger, ReadyRetryInterval);
                    }

                    ScheduleReadyRetry();
                }
            }
            finally
            {
                Interlocked.Exchange(ref _readyAttempt, 0);
            }
        }

        /// <summary>Sends STOPPING=1 once when enabled, then suppresses further READY attempts.</summary>
        private void TryNotifyStopping()
        {
            if (!_options.Value.Systemd.NotifyStoppingOnApplicationShutdown)
            {
                SuppressReadiness();
                return;
            }

            if (!_notify.IsEnabled)
            {
                SuppressReadiness();
                return;
            }

            if (Interlocked.Exchange(ref _stoppingSent, 1) != 0)
            {
                return;
            }

            SuppressReadiness();

            try
            {
                _notify.NotifyStopping();
                SystemdLogMessages.StoppingReported(_logger);
            }
            catch (Exception ex) when (ex is IOException
                                       or ObjectDisposedException
                                       or InvalidOperationException
                                       or UnauthorizedAccessException)
            {
                SystemdLogMessages.NotificationFailed(_logger, ex, "STOPPING=1");
            }
        }

        /// <summary>Sends STATUS= when enabled and <paramref name="status"/> differs from the last sent value.</summary>
        /// <param name="status">Human-readable status text.</param>
        private void TryNotifyStatus(string status)
        {
            if (!_options.Value.Systemd.ReportLifecycleStatus || !_notify.IsEnabled)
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

            try
            {
                _notify.NotifyStatus(status);
                SystemdLogMessages.StatusReported(_logger, status);
            }
            catch (Exception ex) when (ex is IOException
                                       or ObjectDisposedException
                                       or InvalidOperationException
                                       or UnauthorizedAccessException)
            {
                SystemdLogMessages.NotificationFailed(_logger, ex, "STATUS");
            }
        }

        /// <summary>Starts a periodic READY retry timer if one is not already running.</summary>
        private void ScheduleReadyRetry()
        {
            if (Volatile.Read(ref _active) == 0 || Volatile.Read(ref _readyTerminal) != 0)
            {
                return;
            }

            lock (_sync)
            {
                if (Volatile.Read(ref _active) == 0
                    || Volatile.Read(ref _readyTerminal) != 0
                    || _readyRetryTimer is not null)
                {
                    return;
                }

                _readyRetryTimer = _time.CreateTimer(
                    static state => ((SystemdLifecycleNotifier)state!).TryNotifyReady(),
                    this,
                    ReadyRetryInterval,
                    ReadyRetryInterval);
            }
        }

        /// <summary>Disposes the READY retry timer if present.</summary>
        private void StopReadyRetries()
        {
            ITimer? timer;
            lock (_sync)
            {
                timer = _readyRetryTimer;
                _readyRetryTimer = null;
            }

            timer?.Dispose();
        }

        /// <summary>Marks readiness terminal and stops retries so READY cannot be sent later.</summary>
        private void SuppressReadiness()
        {
            Interlocked.Exchange(ref _readyTerminal, 1);
            StopReadyRetries();
        }
    }
}

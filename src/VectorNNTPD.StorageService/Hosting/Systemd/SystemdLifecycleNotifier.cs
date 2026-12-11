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

        private readonly ApplicationLifecycle _lifecycle;
        private readonly IHostApplicationLifetime _hostLifetime;
        private readonly IApplicationHealth _health;
        private readonly ISystemdNotifyBridge _notify;
        private readonly ISystemdRuntime _runtime;
        private readonly IOptions<StorageServerOptions> _options;
        private readonly TimeProvider _time;
        private readonly ILogger<SystemdLifecycleNotifier> _logger;
        private readonly object _sync = new();
        private CancellationTokenRegistration _startedRegistration;
        private CancellationTokenRegistration _stoppingRegistration;
        private ITimer? _readyRetryTimer;
        private int _active;
        private int _applicationStartedSeen;
        private int _readyTerminal;
        private int _readyAttempt;
        private int _readyFailureLogged;
        private int _stoppingSent;
        private string? _lastStatus;

        /// <summary>
        /// Initializes a new instance of the <see cref="SystemdLifecycleNotifier"/> class.
        /// </summary>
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

        /// <inheritdoc />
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

        /// <inheritdoc />
        public Task StopAsync(CancellationToken cancellationToken)
        {
            OnApplicationStopping();
            Unsubscribe();
            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public void Dispose() => Unsubscribe();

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

        private void OnApplicationStarted()
        {
            if (Volatile.Read(ref _active) == 0)
            {
                return;
            }

            Interlocked.Exchange(ref _applicationStartedSeen, 1);
            TryNotifyReady();
        }

        private void OnApplicationStopping()
        {
            TryNotifyStopping();
            TryNotifyStatus("Stopping: graceful shutdown in progress");
        }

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

        private void SuppressReadiness()
        {
            Interlocked.Exchange(ref _readyTerminal, 1);
            StopReadyRetries();
        }
    }
}

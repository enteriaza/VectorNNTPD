using VectorNNTPD.NumberingService.Logging;

namespace VectorNNTPD.NumberingService.Hosting.Systemd
{
    /// <summary>
    /// Sends systemd watchdog keep-alives while the application is healthy.
    /// </summary>
    /// <remarks>
    /// The watchdog is disabled unless systemd configured <c>WATCHDOG_USEC</c> for this process and
    /// notify is enabled. Heartbeats stop when shutdown begins or the application becomes unhealthy.
    /// Unexpected failures stop the host. The heartbeat interval is half the systemd deadline.
    /// </remarks>
    public sealed class SystemdWatchdogService : BackgroundService
    {
        /// <summary>Process relationship to systemd.</summary>
        private readonly ISystemdRuntime _runtime;

        /// <summary>Bridge that delivers watchdog keep-alives.</summary>
        private readonly ISystemdNotifyBridge _notify;

        /// <summary>Health gate for keep-alives.</summary>
        private readonly IApplicationHealth _health;

        /// <summary>Host lifetime stopped when the watchdog loop fails.</summary>
        private readonly IHostApplicationLifetime _hostLifetime;

        /// <summary>Watchdog logger.</summary>
        private readonly ILogger<SystemdWatchdogService> _logger;

        /// <summary>Heartbeat interval while the loop is active.</summary>
        private TimeSpan _interval;

        /// <summary>1 while the watchdog loop is active.</summary>
        private int _active;

        /// <summary>
        /// Initializes the watchdog service.
        /// </summary>
        /// <param name="runtime">Systemd runtime detection.</param>
        /// <param name="notify">Systemd notify bridge.</param>
        /// <param name="health">Application health used to gate keep-alives.</param>
        /// <param name="hostLifetime">Host lifetime stopped on watchdog-loop failure.</param>
        /// <param name="logger">Watchdog logger.</param>
        public SystemdWatchdogService(
            ISystemdRuntime runtime,
            ISystemdNotifyBridge notify,
            IApplicationHealth health,
            IHostApplicationLifetime hostLifetime,
            ILogger<SystemdWatchdogService> logger)
        {
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(notify);
            ArgumentNullException.ThrowIfNull(health);
            ArgumentNullException.ThrowIfNull(hostLifetime);
            ArgumentNullException.ThrowIfNull(logger);

            _runtime = runtime;
            _notify = notify;
            _health = health;
            _hostLifetime = hostLifetime;
            _logger = logger;
        }

        /// <summary>Gets a value indicating whether the watchdog loop is active.</summary>
        public bool IsActive => Volatile.Read(ref _active) != 0;

        /// <summary>Gets the heartbeat interval when active; otherwise <see cref="TimeSpan.Zero"/>.</summary>
        public TimeSpan HeartbeatInterval => _interval;

        /// <inheritdoc />
        public override Task StartAsync(CancellationToken cancellationToken)
        {
            if (!ShouldActivate(out var reason))
            {
                NumberingSystemdLogMessages.WatchdogRemainDisabled(_logger, reason);
                return Task.CompletedTask;
            }

            var timeout = _runtime.WatchdogTimeout
                ?? throw new InvalidOperationException("Watchdog timeout unexpectedly unavailable.");

            _interval = SystemdWatchdogInterval.Calculate(timeout);

            Interlocked.Exchange(ref _active, 1);
            NumberingSystemdLogMessages.WatchdogActivated(_logger, timeout, _interval);

            return base.StartAsync(cancellationToken);
        }

        /// <inheritdoc />
        protected override async Task ExecuteAsync(CancellationToken stoppingToken)
        {
            if (Volatile.Read(ref _active) == 0)
            {
                return;
            }

            using var linked = CancellationTokenSource.CreateLinkedTokenSource(
                stoppingToken,
                _hostLifetime.ApplicationStopping);

            try
            {
                using var timer = new PeriodicTimer(_interval);
                while (await timer.WaitForNextTickAsync(linked.Token).ConfigureAwait(false))
                {
                    if (!_health.IsHealthyForWatchdog)
                    {
                        NumberingSystemdLogMessages.WatchdogKeepAliveSkippedUnhealthy(_logger);
                        continue;
                    }

                    try
                    {
                        _notify.NotifyWatchdog();
                        NumberingSystemdLogMessages.WatchdogKeepAliveSent(_logger);
                    }
                    // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
                    catch (Exception ex)
                    {
                        NumberingSystemdLogMessages.WatchdogNotificationFailed(_logger, ex);
                        throw;
                    }
                }
            }
            catch (OperationCanceledException) when (linked.IsCancellationRequested)
            {
                NumberingSystemdLogMessages.WatchdogDeactivated(_logger);
            }
            // codeql[cs/catch-of-all-exceptions] Service/process boundary must observe every non-fatal failure without aborting the host.
            catch (Exception ex)
            {
                NumberingSystemdLogMessages.WatchdogLoopFailed(_logger, ex);
                Interlocked.Exchange(ref _active, 0);
                _hostLifetime.StopApplication();
                throw;
            }
            finally
            {
                Interlocked.Exchange(ref _active, 0);
            }
        }

        /// <inheritdoc />
        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            Interlocked.Exchange(ref _active, 0);
            NumberingSystemdLogMessages.WatchdogStopping(_logger);
            await base.StopAsync(cancellationToken).ConfigureAwait(false);
        }

        /// <summary>Returns whether this process should send watchdog keep-alives.</summary>
        /// <param name="reason">Activation or disable reason written to the log.</param>
        /// <returns><see langword="true"/> when Linux, notify, and <c>WATCHDOG_USEC</c> are all present.</returns>
        private bool ShouldActivate(out string reason)
        {
            if (!_runtime.IsLinux)
            {
                reason = "non-Linux platform";
                return false;
            }

            if (!_runtime.IsWatchdogConfigured || _runtime.WatchdogTimeout is null)
            {
                reason = "systemd did not configure WATCHDOG_USEC for this process";
                return false;
            }

            if (!_notify.IsEnabled)
            {
                reason = "systemd notify is not enabled";
                return false;
            }

            reason = "ok";
            return true;
        }
    }
}

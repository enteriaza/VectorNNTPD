using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Logging;

namespace VectorNNTPD.StorageService.Hosting.Systemd
{

    /// <summary>
    /// Sends systemd watchdog keep-alives while the application is healthy.
    /// </summary>
    /// <remarks>
    /// Activates only on Linux when <see cref="StorageServerSystemdOptions.EnableWatchdog"/> is true,
    /// <c>WATCHDOG_USEC</c> applies to this process, and systemd notify is enabled. Keep-alives are
    /// skipped while <see cref="IApplicationHealth.IsHealthyForWatchdog"/> is false. A fatal loop
    /// failure clears active state and stops the Generic Host.
    /// </remarks>
    public sealed class SystemdWatchdogService : BackgroundService
    {
        /// <summary>Platform/systemd environment detection.</summary>
        private readonly ISystemdRuntime _runtime;

        /// <summary>Notify bridge used to send <c>WATCHDOG=1</c>.</summary>
        private readonly ISystemdNotifyBridge _notify;

        /// <summary>Lifecycle health gate for keep-alives.</summary>
        private readonly IApplicationHealth _health;

        /// <summary>Host lifetime cancelled when the watchdog loop fails fatally.</summary>
        private readonly IHostApplicationLifetime _hostLifetime;

        /// <summary>Bound StorageServer options (systemd watchdog fraction and enable flag).</summary>
        private readonly IOptions<StorageServerOptions> _options;

        /// <summary>Watchdog logger.</summary>
        private readonly ILogger<SystemdWatchdogService> _logger;

        /// <summary>Computed heartbeat interval while active; otherwise unused.</summary>
        private TimeSpan _interval;

        /// <summary>1 while the keep-alive loop is active; otherwise 0.</summary>
        private int _active;

        /// <summary>
        /// Creates the systemd watchdog keep-alive hosted service.
        /// </summary>
        /// <param name="runtime">Systemd environment detection.</param>
        /// <param name="notify">Notify bridge.</param>
        /// <param name="health">Health gate for keep-alives.</param>
        /// <param name="hostLifetime">Host lifetime for fatal-loop stop.</param>
        /// <param name="options">StorageServer options.</param>
        /// <param name="logger">Watchdog logger.</param>
        public SystemdWatchdogService(
            ISystemdRuntime runtime,
            ISystemdNotifyBridge notify,
            IApplicationHealth health,
            IHostApplicationLifetime hostLifetime,
            IOptions<StorageServerOptions> options,
            ILogger<SystemdWatchdogService> logger)
        {
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(notify);
            ArgumentNullException.ThrowIfNull(health);
            ArgumentNullException.ThrowIfNull(hostLifetime);
            ArgumentNullException.ThrowIfNull(options);
            ArgumentNullException.ThrowIfNull(logger);

            _runtime = runtime;
            _notify = notify;
            _health = health;
            _hostLifetime = hostLifetime;
            _options = options;
            _logger = logger;
        }

        /// <summary>Gets whether the watchdog keep-alive loop is currently active.</summary>
        /// <value><see langword="true"/> after successful activation until stop or fatal loop failure.</value>
        public bool IsActive => Volatile.Read(ref _active) != 0;

        /// <summary>Gets the heartbeat interval when active; otherwise <see cref="TimeSpan.Zero"/>.</summary>
        /// <value>Interval derived from <c>WATCHDOG_USEC</c> and the configured fraction.</value>
        public TimeSpan HeartbeatInterval => _interval;

        /// <summary>
        /// Activates the keep-alive loop when systemd watchdog is configured for this process;
        /// otherwise remains disabled without starting the background timer.
        /// </summary>
        /// <param name="cancellationToken">Passed to the base start when activating.</param>
        public override Task StartAsync(CancellationToken cancellationToken)
        {
            if (!ShouldActivate(out var reason))
            {
                SystemdLogMessages.WatchdogRemainDisabled(_logger, reason);
                return Task.CompletedTask;
            }

            var timeout = _runtime.WatchdogTimeout
                ?? throw new InvalidOperationException("Watchdog timeout unexpectedly unavailable.");

            _interval = SystemdWatchdogInterval.Calculate(
                timeout,
                _options.Value.Systemd.WatchdogIntervalFraction);

            Interlocked.Exchange(ref _active, 1);
            SystemdLogMessages.WatchdogActivated(_logger, timeout, _interval);

            return base.StartAsync(cancellationToken);
        }

        /// <summary>
        /// Periodically sends <c>WATCHDOG=1</c> while healthy until host stopping or fatal failure.
        /// </summary>
        /// <param name="stoppingToken">Host stopping token.</param>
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
                        SystemdLogMessages.WatchdogKeepAliveSkippedUnhealthy(_logger);
                        continue;
                    }

                    try
                    {
                        _notify.NotifyWatchdog();
                        SystemdLogMessages.WatchdogKeepAliveSent(_logger);
                    }
                    // codeql[cs/catch-of-all-exceptions] A notify failure is logged and left for systemd's watchdog deadline.
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        SystemdLogMessages.WatchdogNotificationFailed(_logger, ex);
                    }
                }
            }
            catch (OperationCanceledException) when (linked.IsCancellationRequested)
            {
                SystemdLogMessages.WatchdogDeactivated(_logger);
            }
            catch (Exception ex)
            {
                SystemdLogMessages.WatchdogLoopFailed(_logger, ex);
                Interlocked.Exchange(ref _active, 0);
                _hostLifetime.StopApplication();
                throw;
            }
            finally
            {
                Interlocked.Exchange(ref _active, 0);
            }
        }

        /// <summary>Clears active state and stops the background service.</summary>
        /// <param name="cancellationToken">Passed to the base stop.</param>
        public override async Task StopAsync(CancellationToken cancellationToken)
        {
            Interlocked.Exchange(ref _active, 0);
            SystemdLogMessages.WatchdogStopping(_logger);
            await base.StopAsync(cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Evaluates whether watchdog keep-alives should run for this process.
        /// </summary>
        /// <param name="reason">Human-readable activation or skip reason for diagnostics.</param>
        /// <returns><see langword="true"/> when the keep-alive loop should start.</returns>
        private bool ShouldActivate(out string reason)
        {
            if (!_options.Value.Systemd.EnableWatchdog)
            {
                reason = "EnableWatchdog is false";
                return false;
            }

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

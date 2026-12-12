namespace VectorNNTPD.StorageService.Logging
{
    /// <summary>
    /// Source-generated structured log messages for systemd notify and watchdog events.
    /// </summary>
    internal static partial class SystemdLogMessages
    {
        /// <summary>Information: systemd lifecycle notifications are activated for this process.</summary>
        /// <param name="logger">Systemd logger.</param>
        /// <param name="NotifyEnabled">Whether notify sockets are enabled.</param>
        /// <param name="IsSystemdService">Whether the process was detected as a systemd service.</param>
        [LoggerMessage(
            EventId = 1300,
            Level = LogLevel.Information,
            Message = "systemd lifecycle notifications activated (notifyEnabled={NotifyEnabled}, isSystemdService={IsSystemdService}")]
        public static partial void LifecycleNotificationsActivated(
            ILogger logger,
            bool NotifyEnabled,
            bool IsSystemdService);

        /// <summary>Information: READY was reported after successful application initialization.</summary>
        /// <param name="logger">Systemd logger.</param>
        [LoggerMessage(
            EventId = 1301,
            Level = LogLevel.Information,
            Message = "Reported systemd readiness after successful application initialization")]
        public static partial void ReadinessReported(ILogger logger);

        /// <summary>Information: STOPPING was reported for graceful shutdown.</summary>
        /// <param name="logger">Systemd logger.</param>
        [LoggerMessage(
            EventId = 1302,
            Level = LogLevel.Information,
            Message = "Reported systemd STOPPING notification for graceful shutdown")]
        public static partial void StoppingReported(ILogger logger);

        /// <summary>Information: a STATUS= payload was reported to systemd.</summary>
        /// <param name="logger">Systemd logger.</param>
        /// <param name="Status">Status text.</param>
        [LoggerMessage(
            EventId = 1303,
            Level = LogLevel.Information,
            Message = "Reported systemd status: {Status}")]
        public static partial void StatusReported(ILogger logger, string Status);

        /// <summary>Debug: a systemd notification was sent successfully.</summary>
        /// <param name="logger">Systemd logger.</param>
        /// <param name="Notification">Notification name or payload label.</param>
        [LoggerMessage(
            EventId = 1304,
            Level = LogLevel.Debug,
            Message = "Sent systemd notification {Notification}")]
        public static partial void NotificationSent(ILogger logger, string Notification);

        /// <summary>Error: sending a systemd notification failed.</summary>
        /// <param name="logger">Systemd logger.</param>
        /// <param name="exception">Send fault.</param>
        /// <param name="Notification">Notification name or payload label.</param>
        [LoggerMessage(
            EventId = 1305,
            Level = LogLevel.Error,
            Message = "Failed to send systemd notification {Notification}")]
        public static partial void NotificationFailed(ILogger logger, Exception exception, string Notification);

        /// <summary>Information: systemd runtime detection summary for notify/watchdog.</summary>
        /// <param name="logger">Systemd logger.</param>
        /// <param name="IsSystemdService">Whether the process was detected as a systemd service.</param>
        /// <param name="NotifyEnabled">Whether notify is enabled.</param>
        /// <param name="WatchdogConfigured">Whether a watchdog deadline was configured.</param>
        /// <param name="WatchdogTimeout">Configured watchdog timeout when present.</param>
        /// <param name="Detail">Additional detection detail text.</param>
        [LoggerMessage(
            EventId = 1306,
            Level = LogLevel.Information,
            Message = "systemd runtime detection: isSystemdService={IsSystemdService}, notifyEnabled={NotifyEnabled}, watchdogConfigured={WatchdogConfigured}, watchdogTimeout={WatchdogTimeout}, detail={Detail}")]
        public static partial void RuntimeDetection(
            ILogger logger,
            bool IsSystemdService,
            bool NotifyEnabled,
            bool WatchdogConfigured,
            TimeSpan? WatchdogTimeout,
            string Detail);

        /// <summary>Warning: WATCHDOG_USEC was malformed and is ignored.</summary>
        /// <param name="logger">Systemd logger.</param>
        [LoggerMessage(
            EventId = 1307,
            Level = LogLevel.Warning,
            Message = "Ignoring malformed systemd watchdog configuration (WATCHDOG_USEC is not a positive integer)")]
        public static partial void MalformedWatchdogUsec(ILogger logger);

        /// <summary>Warning: WATCHDOG_PID was malformed and is ignored.</summary>
        /// <param name="logger">Systemd logger.</param>
        [LoggerMessage(
            EventId = 1308,
            Level = LogLevel.Warning,
            Message = "Ignoring systemd watchdog configuration because WATCHDOG_PID is malformed")]
        public static partial void MalformedWatchdogPid(ILogger logger);

        /// <summary>Information: watchdog is configured for a different PID; keep-alives stay disabled.</summary>
        /// <param name="logger">Systemd logger.</param>
        [LoggerMessage(
            EventId = 1309,
            Level = LogLevel.Information,
            Message = "systemd watchdog is configured for a different PID; watchdog keep-alives will remain disabled")]
        public static partial void WatchdogConfiguredForDifferentPid(ILogger logger);

        /// <summary>Warning: WATCHDOG_USEC was out of range and is ignored.</summary>
        /// <param name="logger">Systemd logger.</param>
        [LoggerMessage(
            EventId = 1310,
            Level = LogLevel.Warning,
            Message = "Ignoring systemd watchdog configuration because WATCHDOG_USEC is out of range")]
        public static partial void WatchdogUsecOutOfRange(ILogger logger);

        /// <summary>Information: watchdog remains disabled for an explicit reason.</summary>
        /// <param name="logger">Systemd logger.</param>
        /// <param name="Reason">Human-readable disable reason.</param>
        [LoggerMessage(
            EventId = 1311,
            Level = LogLevel.Information,
            Message = "systemd watchdog remain disabled ({Reason})")]
        public static partial void WatchdogRemainDisabled(ILogger logger, string Reason);

        /// <summary>Information: watchdog keep-alives were activated.</summary>
        /// <param name="logger">Systemd logger.</param>
        /// <param name="WatchdogTimeout">Configured watchdog deadline.</param>
        /// <param name="HeartbeatInterval">Keep-alive interval.</param>
        [LoggerMessage(
            EventId = 1312,
            Level = LogLevel.Information,
            Message = "systemd watchdog activated. Deadline={WatchdogTimeout}, heartbeatInterval={HeartbeatInterval}")]
        public static partial void WatchdogActivated(
            ILogger logger,
            TimeSpan WatchdogTimeout,
            TimeSpan HeartbeatInterval);

        /// <summary>Debug: keep-alive skipped because the application is unhealthy.</summary>
        /// <param name="logger">Systemd logger.</param>
        [LoggerMessage(
            EventId = 1313,
            Level = LogLevel.Debug,
            Message = "Skipping systemd watchdog keep-alive because the application is unhealthy")]
        public static partial void WatchdogKeepAliveSkippedUnhealthy(ILogger logger);

        /// <summary>Trace: a watchdog keep-alive was sent.</summary>
        /// <param name="logger">Systemd logger.</param>
        [LoggerMessage(
            EventId = 1314,
            Level = LogLevel.Trace,
            Message = "Sent systemd watchdog keep-alive")]
        public static partial void WatchdogKeepAliveSent(ILogger logger);

        /// <summary>Error: watchdog notification send failed.</summary>
        /// <param name="logger">Systemd logger.</param>
        /// <param name="exception">Send fault.</param>
        [LoggerMessage(
            EventId = 1315,
            Level = LogLevel.Error,
            Message = "systemd watchdog notification failed")]
        public static partial void WatchdogNotificationFailed(ILogger logger, Exception exception);

        /// <summary>Information: watchdog deactivated because shutdown began.</summary>
        /// <param name="logger">Systemd logger.</param>
        [LoggerMessage(
            EventId = 1316,
            Level = LogLevel.Information,
            Message = "systemd watchdog deactivated due to shutdown")]
        public static partial void WatchdogDeactivated(ILogger logger);

        /// <summary>Critical: watchdog loop failed unexpectedly; host stop is requested.</summary>
        /// <param name="logger">Systemd logger.</param>
        /// <param name="exception">Loop fault.</param>
        [LoggerMessage(
            EventId = 1317,
            Level = LogLevel.Critical,
            Message = "systemd watchdog loop failed unexpectedly; requesting host stop")]
        public static partial void WatchdogLoopFailed(ILogger logger, Exception exception);

        /// <summary>Information: watchdog stop has been requested.</summary>
        /// <param name="logger">Systemd logger.</param>
        [LoggerMessage(
            EventId = 1318,
            Level = LogLevel.Information,
            Message = "systemd watchdog stopping")]
        public static partial void WatchdogStopping(ILogger logger);

        /// <summary>Warning: readiness notification will be retried after a delay.</summary>
        /// <param name="logger">Systemd logger.</param>
        /// <param name="RetryInterval">Delay before the next READY attempt.</param>
        [LoggerMessage(
            EventId = 1319,
            Level = LogLevel.Warning,
            Message = "Retrying systemd readiness notification after {RetryInterval}")]
        public static partial void ReadinessRetryScheduled(ILogger logger, TimeSpan RetryInterval);
    }
}

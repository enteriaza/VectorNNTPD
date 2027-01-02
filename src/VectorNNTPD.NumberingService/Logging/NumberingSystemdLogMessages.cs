namespace VectorNNTPD.NumberingService.Logging
{
    /// <summary>
    /// Source-generated structured log messages for systemd notify and watchdog events.
    /// </summary>
    internal static partial class NumberingSystemdLogMessages
    {
        /// <summary>
        /// Information event 4300: systemd lifecycle notifications are active for this process.
        /// Structured properties: <c>NotifyEnabled</c>, <c>IsSystemdService</c>.
        /// </summary>
        [LoggerMessage(
            EventId = 4300,
            Level = LogLevel.Information,
            Message = "systemd lifecycle notifications activated (notifyEnabled={NotifyEnabled}, isSystemdService={IsSystemdService})")]
        internal static partial void LifecycleNotificationsActivated(
            ILogger logger,
            bool NotifyEnabled,
            bool IsSystemdService);

        /// <summary>Information event 4301: <c>READY=1</c> was sent after application initialization.</summary>
        [LoggerMessage(
            EventId = 4301,
            Level = LogLevel.Information,
            Message = "Reported systemd readiness after successful application initialization")]
        internal static partial void ReadinessReported(ILogger logger);

        /// <summary>Information event 4302: <c>STOPPING=1</c> was sent for graceful shutdown.</summary>
        [LoggerMessage(
            EventId = 4302,
            Level = LogLevel.Information,
            Message = "Reported systemd STOPPING notification for graceful shutdown")]
        internal static partial void StoppingReported(ILogger logger);

        /// <summary>
        /// Information event 4303: a systemd STATUS notification was sent.
        /// Structured property: <c>Status</c>.
        /// </summary>
        [LoggerMessage(
            EventId = 4303,
            Level = LogLevel.Information,
            Message = "Reported systemd status: {Status}")]
        internal static partial void StatusReported(ILogger logger, string Status);

        /// <summary>
        /// Debug event 4304: a systemd notification was delivered.
        /// Structured property: <c>Notification</c>.
        /// </summary>
        [LoggerMessage(
            EventId = 4304,
            Level = LogLevel.Debug,
            Message = "Sent systemd notification {Notification}")]
        internal static partial void NotificationSent(ILogger logger, string Notification);

        /// <summary>
        /// Error event 4305: a systemd notification failed.
        /// Structured property: <c>Notification</c>.
        /// </summary>
        [LoggerMessage(
            EventId = 4305,
            Level = LogLevel.Error,
            Message = "Failed to send systemd notification {Notification}")]
        internal static partial void NotificationFailed(ILogger logger, Exception exception, string Notification);

        /// <summary>
        /// Information event 4306: systemd runtime detection completed.
        /// Structured properties: <c>IsSystemdService</c>, <c>NotifyEnabled</c>, <c>WatchdogConfigured</c>,
        /// <c>WatchdogTimeout</c>, <c>Detail</c>.
        /// </summary>
        [LoggerMessage(
            EventId = 4306,
            Level = LogLevel.Information,
            Message = "systemd runtime detection: isSystemdService={IsSystemdService}, notifyEnabled={NotifyEnabled}, watchdogConfigured={WatchdogConfigured}, watchdogTimeout={WatchdogTimeout}, detail={Detail}")]
        internal static partial void RuntimeDetection(
            ILogger logger,
            bool IsSystemdService,
            bool NotifyEnabled,
            bool WatchdogConfigured,
            TimeSpan? WatchdogTimeout,
            string Detail);

        /// <summary>Warning event 4307: <c>WATCHDOG_USEC</c> was not a positive integer.</summary>
        [LoggerMessage(
            EventId = 4307,
            Level = LogLevel.Warning,
            Message = "Ignoring malformed systemd watchdog configuration (WATCHDOG_USEC is not a positive integer)")]
        internal static partial void MalformedWatchdogUsec(ILogger logger);

        /// <summary>Warning event 4308: <c>WATCHDOG_PID</c> was malformed.</summary>
        [LoggerMessage(
            EventId = 4308,
            Level = LogLevel.Warning,
            Message = "Ignoring systemd watchdog configuration because WATCHDOG_PID is malformed")]
        internal static partial void MalformedWatchdogPid(ILogger logger);

        /// <summary>Information event 4309: watchdog keep-alives stay disabled because the configured PID is not this process.</summary>
        [LoggerMessage(
            EventId = 4309,
            Level = LogLevel.Information,
            Message = "systemd watchdog is configured for a different PID; watchdog keep-alives will remain disabled")]
        internal static partial void WatchdogConfiguredForDifferentPid(ILogger logger);

        /// <summary>Warning event 4310: <c>WATCHDOG_USEC</c> was outside the representable range.</summary>
        [LoggerMessage(
            EventId = 4310,
            Level = LogLevel.Warning,
            Message = "Ignoring systemd watchdog configuration because WATCHDOG_USEC is out of range")]
        internal static partial void WatchdogUsecOutOfRange(ILogger logger);

        /// <summary>
        /// Information event 4311: the watchdog loop stayed disabled.
        /// Structured property: <c>Reason</c>.
        /// </summary>
        [LoggerMessage(
            EventId = 4311,
            Level = LogLevel.Information,
            Message = "systemd watchdog remain disabled ({Reason})")]
        internal static partial void WatchdogRemainDisabled(ILogger logger, string Reason);

        /// <summary>
        /// Information event 4312: the watchdog loop started.
        /// Structured properties: <c>WatchdogTimeout</c>, <c>HeartbeatInterval</c>.
        /// </summary>
        [LoggerMessage(
            EventId = 4312,
            Level = LogLevel.Information,
            Message = "systemd watchdog activated. Deadline={WatchdogTimeout}, heartbeatInterval={HeartbeatInterval}")]
        internal static partial void WatchdogActivated(
            ILogger logger,
            TimeSpan WatchdogTimeout,
            TimeSpan HeartbeatInterval);

        /// <summary>Debug event 4313: a watchdog keep-alive was skipped because the application is not healthy.</summary>
        [LoggerMessage(
            EventId = 4313,
            Level = LogLevel.Debug,
            Message = "Skipping systemd watchdog keep-alive because the application is unhealthy")]
        internal static partial void WatchdogKeepAliveSkippedUnhealthy(ILogger logger);

        /// <summary>Trace event 4314: a watchdog keep-alive was sent.</summary>
        [LoggerMessage(
            EventId = 4314,
            Level = LogLevel.Trace,
            Message = "Sent systemd watchdog keep-alive")]
        internal static partial void WatchdogKeepAliveSent(ILogger logger);

        /// <summary>Error event 4315: a watchdog keep-alive failed.</summary>
        [LoggerMessage(
            EventId = 4315,
            Level = LogLevel.Error,
            Message = "systemd watchdog notification failed")]
        internal static partial void WatchdogNotificationFailed(ILogger logger, Exception exception);

        /// <summary>Information event 4316: the watchdog loop stopped because shutdown started.</summary>
        [LoggerMessage(
            EventId = 4316,
            Level = LogLevel.Information,
            Message = "systemd watchdog deactivated due to shutdown")]
        internal static partial void WatchdogDeactivated(ILogger logger);

        /// <summary>Critical event 4317: the watchdog loop failed and the host is stopping.</summary>
        [LoggerMessage(
            EventId = 4317,
            Level = LogLevel.Critical,
            Message = "systemd watchdog loop failed unexpectedly; requesting host stop")]
        internal static partial void WatchdogLoopFailed(ILogger logger, Exception exception);

        /// <summary>Information event 4318: the watchdog hosted service is stopping.</summary>
        [LoggerMessage(
            EventId = 4318,
            Level = LogLevel.Information,
            Message = "systemd watchdog stopping")]
        internal static partial void WatchdogStopping(ILogger logger);
    }
}

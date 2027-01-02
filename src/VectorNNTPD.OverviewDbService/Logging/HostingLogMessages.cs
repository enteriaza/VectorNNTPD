namespace VectorNNTPD.OverviewDbService.Logging
{
    /// <summary>
    /// Source-generated structured log messages for Generic Host and store lifecycle events.
    /// </summary>
    internal static partial class HostingLogMessages
    {
        /// <summary>Information: host is starting the OverviewDB application.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="ApplicationName">Host application name.</param>
        [LoggerMessage(
            EventId = 1200,
            Level = LogLevel.Information,
            Message = "Host starting application {ApplicationName}")]
        public static partial void HostStartingApplication(ILogger logger, string ApplicationName);

        /// <summary>Information: Common application lifecycle reached Running.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="ElapsedMs">Milliseconds from host start to Running.</param>
        [LoggerMessage(
            EventId = 1201,
            Level = LogLevel.Information,
            Message = "Application entered Running state after {ElapsedMs} ms. Host startup continuing")]
        public static partial void ApplicationEnteredRunning(ILogger logger, long ElapsedMs);

        /// <summary>Information: hosted service execution canceled because the host is shutting down.</summary>
        /// <param name="logger">Hosting logger.</param>
        [LoggerMessage(
            EventId = 1202,
            Level = LogLevel.Information,
            Message = "Hosted service execution canceled due to host shutdown")]
        public static partial void HostedServiceExecutionCanceled(ILogger logger);

        /// <summary>Critical: an application service terminated unexpectedly while the host was running.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="exception">Unexpected termination fault.</param>
        [LoggerMessage(
            EventId = 1203,
            Level = LogLevel.Critical,
            Message = "Background hosted service observed unexpected application-service termination")]
        public static partial void UnexpectedApplicationServiceTermination(ILogger logger, Exception exception);

        /// <summary>Information: host is stopping the OverviewDB application.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="ApplicationName">Host application name.</param>
        [LoggerMessage(
            EventId = 1204,
            Level = LogLevel.Information,
            Message = "Host stopping application {ApplicationName}")]
        public static partial void HostStoppingApplication(ILogger logger, string ApplicationName);

        /// <summary>Information: application shutdown was requested exactly once.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="ApplicationName">Host application name.</param>
        [LoggerMessage(
            EventId = 1205,
            Level = LogLevel.Information,
            Message = "Application shutdown requested exactly once for {ApplicationName}")]
        public static partial void ShutdownRequestedOnce(ILogger logger, string ApplicationName);

        /// <summary>Critical: requesting host stop after unexpected application-service termination.</summary>
        /// <param name="logger">Hosting logger.</param>
        [LoggerMessage(
            EventId = 1207,
            Level = LogLevel.Critical,
            Message = "Requesting host stop due to unexpected application-service termination")]
        public static partial void RequestingHostStop(ILogger logger);

        /// <summary>Error: application shutdown completed with failure.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="exception">Shutdown failure.</param>
        [LoggerMessage(
            EventId = 1208,
            Level = LogLevel.Error,
            Message = "Application shutdown completed with failure")]
        public static partial void ShutdownCompletedWithFailure(ILogger logger, Exception exception);

        /// <summary>Information: OverviewDB store opened and existing partitions recovered.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="DataDirectory">Resolved store root.</param>
        [LoggerMessage(
            EventId = 1,
            Level = LogLevel.Information,
            Message = "OverviewDB store opened and recovered at {DataDirectory}.")]
        public static partial void StoreOpened(ILogger logger, string DataDirectory);

        /// <summary>Error: OverviewDB store open or recovery failed.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="exception">Open or recovery failure.</param>
        /// <param name="DataDirectory">Resolved store root.</param>
        [LoggerMessage(
            EventId = 2,
            Level = LogLevel.Error,
            Message = "OverviewDB store open or recovery failed at {DataDirectory}.")]
        public static partial void StoreOpenFailed(ILogger logger, Exception exception, string DataDirectory);

        /// <summary>Information: OverviewDB store disposed.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="DataDirectory">Resolved store root.</param>
        [LoggerMessage(
            EventId = 3,
            Level = LogLevel.Information,
            Message = "OverviewDB store disposed at {DataDirectory}.")]
        public static partial void StoreDisposed(ILogger logger, string DataDirectory);

        /// <summary>Error: OverviewDB store disposal failed.</summary>
        /// <param name="logger">Hosting logger.</param>
        /// <param name="exception">Disposal failure.</param>
        /// <param name="DataDirectory">Resolved store root.</param>
        [LoggerMessage(
            EventId = 4,
            Level = LogLevel.Error,
            Message = "OverviewDB store disposal failed at {DataDirectory}.")]
        public static partial void StoreDisposeFailed(ILogger logger, Exception exception, string DataDirectory);
    }
}

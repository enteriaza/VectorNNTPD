namespace VectorNNTPD.OverviewDbService.NntpDb
{
    /// <summary>Source-generated logs for the OverviewDB <c>nntpsharedconfig</c> load. Secrets are never logged.</summary>
    internal static partial class OverviewDbSharedConfigurationLogMessages
    {
        /// <summary>Information: initial <c>nntpsharedconfig</c> load is starting (fail-closed on error).</summary>
        /// <param name="logger">Shared-configuration logger.</param>
        [LoggerMessage(
            EventId = 1400,
            Level = LogLevel.Information,
            Message = "Loading initial nntpsharedconfig")]
        public static partial void InitialLoadStarted(ILogger logger);

        /// <summary>Information: a validated snapshot was published and RabbitMQ options were replaced from MySQL.</summary>
        /// <param name="logger">Shared-configuration logger.</param>
        [LoggerMessage(
            EventId = 1401,
            Level = LogLevel.Information,
            Message = "Published nntpsharedconfig RabbitMQ settings from MySQL")]
        public static partial void SnapshotPublished(ILogger logger);

        /// <summary>Error: initial load failed; the application will not start.</summary>
        /// <param name="logger">Shared-configuration logger.</param>
        /// <param name="exception">Load fault.</param>
        [LoggerMessage(
            EventId = 1402,
            Level = LogLevel.Error,
            Message = "Initial nntpsharedconfig load failed; application will not start")]
        public static partial void InitialLoadFailed(ILogger logger, Exception exception);

        /// <summary>Error: refresh failed; the last known-good snapshot is retained.</summary>
        /// <param name="logger">Shared-configuration logger.</param>
        /// <param name="exception">Refresh fault.</param>
        [LoggerMessage(
            EventId = 1403,
            Level = LogLevel.Error,
            Message = "nntpsharedconfig refresh failed; retaining the last known-good snapshot")]
        public static partial void RefreshFailed(ILogger logger, Exception exception);

        /// <summary>Information: periodic refresh loop started after a successful initial load.</summary>
        /// <param name="logger">Shared-configuration logger.</param>
        /// <param name="interval">Delay between refreshes.</param>
        [LoggerMessage(
            EventId = 1404,
            Level = LogLevel.Information,
            Message = "nntpsharedconfig refresh loop started (interval {Interval})")]
        public static partial void RefreshLoopStarted(ILogger logger, TimeSpan interval);

        /// <summary>Information: periodic refresh loop stopped.</summary>
        /// <param name="logger">Shared-configuration logger.</param>
        [LoggerMessage(
            EventId = 1405,
            Level = LogLevel.Information,
            Message = "nntpsharedconfig refresh loop stopped")]
        public static partial void RefreshLoopStopped(ILogger logger);
    }
}

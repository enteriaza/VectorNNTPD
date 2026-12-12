namespace VectorNNTPD.StorageService.Storage
{
    /// <summary>
    /// Source-generated StorageSpool / capacity monitor log messages.
    /// Never logs credentials or article payloads. Emission is subject to logger filtering.
    /// </summary>
    internal static partial class StorageCapacityLogMessages
    {
        /// <summary>Logs event 2970 (information): the capacity monitor loop started.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="HotDirectory">Configured hot spool directory.</param>
        /// <param name="HotMaxBytes">Configured logical hot maximum.</param>
        /// <param name="JbodCount">Number of configured JBOD paths.</param>
        /// <param name="IntervalMs">Monitor interval in milliseconds.</param>
        [LoggerMessage(
            EventId = 2970,
            Level = LogLevel.Information,
            Message = "StorageSpool monitor started (hot={HotDirectory} hotMaxBytes={HotMaxBytes} jbodCount={JbodCount} intervalMs={IntervalMs})")]
        public static partial void MonitorStarted(
            ILogger logger,
            string HotDirectory,
            long HotMaxBytes,
            int JbodCount,
            int IntervalMs);

        /// <summary>Logs event 2971 (warning): a storage path became unavailable for measurement.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Path">Configured path that failed.</param>
        /// <param name="Role">Path role (for example <c>hot</c>).</param>
        /// <param name="Error">Non-secret failure reason.</param>
        [LoggerMessage(
            EventId = 2971,
            Level = LogLevel.Warning,
            Message = "StorageSpool path unavailable (path={Path} role={Role} error={Error})")]
        public static partial void PathUnavailable(ILogger logger, string Path, string Role, string Error);

        /// <summary>Logs event 2972 (information): a previously unavailable path became measurable again.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Path">Configured path that recovered.</param>
        /// <param name="Role">Path role (for example <c>hot</c>).</param>
        /// <param name="TotalBytes">Measured filesystem total.</param>
        /// <param name="AvailableBytes">Measured filesystem free bytes.</param>
        [LoggerMessage(
            EventId = 2972,
            Level = LogLevel.Information,
            Message = "StorageSpool path available again (path={Path} role={Role} totalBytes={TotalBytes} availableBytes={AvailableBytes})")]
        public static partial void PathAvailableAgain(
            ILogger logger,
            string Path,
            string Role,
            long TotalBytes,
            long AvailableBytes);

        /// <summary>
        /// Logs event 2973 (information): advertised JBOD aggregate capacity changed
        /// (<c>totalBytes</c>/<c>usedBytes</c>/<c>availableBytes</c>).
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="TotalBytes">Advertised total bytes.</param>
        /// <param name="UsedBytes">Advertised used bytes.</param>
        /// <param name="AvailableBytes">Advertised available bytes.</param>
        /// <param name="AvailableJbod">Count of JBOD rows included and available.</param>
        /// <param name="UnavailableJbod">Count of JBOD rows excluded or unavailable.</param>
        [LoggerMessage(
            EventId = 2973,
            Level = LogLevel.Information,
            Message = "StorageSpool capacity changed (totalBytes={TotalBytes} usedBytes={UsedBytes} availableBytes={AvailableBytes} availableJbod={AvailableJbod} unavailableJbod={UnavailableJbod})")]
        public static partial void CapacityChanged(
            ILogger logger,
            long TotalBytes,
            long UsedBytes,
            long AvailableBytes,
            int AvailableJbod,
            int UnavailableJbod);

        /// <summary>Logs event 2974 (information): the capacity monitor stopped.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        [LoggerMessage(
            EventId = 2974,
            Level = LogLevel.Information,
            Message = "StorageSpool monitor stopped")]
        public static partial void MonitorStopped(ILogger logger);

        /// <summary>Logs event 2975 (information): StorageSpool configuration was loaded at monitor start.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="HotDirectory">Configured hot spool directory.</param>
        /// <param name="HotMaxBytes">Configured logical hot maximum.</param>
        /// <param name="JbodCount">Number of configured JBOD paths.</param>
        [LoggerMessage(
            EventId = 2975,
            Level = LogLevel.Information,
            Message = "StorageSpool configuration loaded (hot={HotDirectory} hotMaxBytes={HotMaxBytes} jbodCount={JbodCount})")]
        public static partial void ConfigurationLoaded(
            ILogger logger,
            string HotDirectory,
            long HotMaxBytes,
            int JbodCount);

        /// <summary>Logs event 2976 (information): one configured JBOD path at startup.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Path">Configured JBOD path.</param>
        /// <param name="Index">Zero-based configuration index.</param>
        [LoggerMessage(
            EventId = 2976,
            Level = LogLevel.Information,
            Message = "StorageSpool JBOD path configured (path={Path} index={Index})")]
        public static partial void JbodPathConfigured(ILogger logger, string Path, int Index);
    }
}

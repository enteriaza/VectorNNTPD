namespace VectorNNTPD.StorageService.Storage
{
    /// <summary>Source-generated StorageSpool / capacity monitor log messages.</summary>
    internal static partial class StorageCapacityLogMessages
    {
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

        [LoggerMessage(
            EventId = 2971,
            Level = LogLevel.Warning,
            Message = "StorageSpool path unavailable (path={Path} role={Role} error={Error})")]
        public static partial void PathUnavailable(ILogger logger, string Path, string Role, string Error);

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

        [LoggerMessage(
            EventId = 2974,
            Level = LogLevel.Information,
            Message = "StorageSpool monitor stopped")]
        public static partial void MonitorStopped(ILogger logger);

        [LoggerMessage(
            EventId = 2975,
            Level = LogLevel.Information,
            Message = "StorageSpool configuration loaded (hot={HotDirectory} hotMaxBytes={HotMaxBytes} jbodCount={JbodCount})")]
        public static partial void ConfigurationLoaded(
            ILogger logger,
            string HotDirectory,
            long HotMaxBytes,
            int JbodCount);

        [LoggerMessage(
            EventId = 2976,
            Level = LogLevel.Information,
            Message = "StorageSpool JBOD path configured (path={Path} index={Index})")]
        public static partial void JbodPathConfigured(ILogger logger, string Path, int Index);
    }
}

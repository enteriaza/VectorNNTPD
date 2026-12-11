namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>Source-generated SMART monitoring logs.</summary>
    internal static partial class SmartLogMessages
    {
        [LoggerMessage(
            EventId = 7300,
            Level = LogLevel.Information,
            Message = "SMART monitoring started (enabled={Enabled} platform={Platform} intervalMs={IntervalMs} maxConcurrency={MaxConcurrency})")]
        internal static partial void Started(
            ILogger logger,
            bool Enabled,
            string Platform,
            int IntervalMs,
            int MaxConcurrency);

        [LoggerMessage(EventId = 7301, Level = LogLevel.Information, Message = "SMART monitoring stopped")]
        internal static partial void Stopped(ILogger logger);

        [LoggerMessage(
            EventId = 7302,
            Level = LogLevel.Information,
            Message = "SMART device discovered (deviceKey={DeviceKey} protocol={Protocol} path={DevicePath} volumeId={VolumeId} generation={Generation})")]
        internal static partial void DeviceDiscovered(
            ILogger logger,
            string DeviceKey,
            string Protocol,
            string? DevicePath,
            string? VolumeId,
            int? Generation);

        [LoggerMessage(
            EventId = 7303,
            Level = LogLevel.Information,
            Message = "SMART collection completed (deviceKey={DeviceKey} status={Status} health={Health} durationMs={DurationMs} volumeId={VolumeId})")]
        internal static partial void CollectionCompleted(
            ILogger logger,
            string DeviceKey,
            string Status,
            string? Health,
            int DurationMs,
            string? VolumeId);

        [LoggerMessage(
            EventId = 7304,
            Level = LogLevel.Warning,
            Message = "SMART collection failed (deviceKey={DeviceKey} status={Status} detail={Detail})")]
        internal static partial void CollectionFailed(
            ILogger logger,
            string DeviceKey,
            string Status,
            string? Detail);

        [LoggerMessage(
            EventId = 7305,
            Level = LogLevel.Warning,
            Message = "SMART health changed (deviceKey={DeviceKey} from={FromHealth} to={ToHealth} volumeId={VolumeId} reasons={Reasons})")]
        internal static partial void HealthChanged(
            ILogger logger,
            string DeviceKey,
            string? FromHealth,
            string ToHealth,
            string? VolumeId,
            string Reasons);

        [LoggerMessage(
            EventId = 7306,
            Level = LogLevel.Warning,
            Message = "SMART history persistence failed (deviceKey={DeviceKey} error={Error})")]
        internal static partial void HistoryPersistFailed(ILogger logger, string DeviceKey, string Error);

        [LoggerMessage(
            EventId = 7307,
            Level = LogLevel.Debug,
            Message = "SMART collection skipped for transport backoff (deviceKey={DeviceKey} remainingMs={RemainingMs} consecutiveFailures={ConsecutiveFailures})")]
        internal static partial void CollectionBackoffSkipped(
            ILogger logger,
            string DeviceKey,
            int RemainingMs,
            int ConsecutiveFailures);
    }
}

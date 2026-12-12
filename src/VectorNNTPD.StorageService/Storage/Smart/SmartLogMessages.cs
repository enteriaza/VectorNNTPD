namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>Source-generated SMART monitoring logs.</summary>
    internal static partial class SmartLogMessages
    {
        /// <summary>Information: SMART monitoring started.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="Enabled">Whether collection is enabled.</param>
        /// <param name="Platform">Discovery platform name.</param>
        /// <param name="IntervalMs">Monitoring interval in milliseconds.</param>
        /// <param name="MaxConcurrency">Max concurrent collections.</param>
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

        /// <summary>Information: SMART monitoring stopped.</summary>
        /// <param name="logger">Logger.</param>
        [LoggerMessage(EventId = 7301, Level = LogLevel.Information, Message = "SMART monitoring stopped")]
        internal static partial void Stopped(ILogger logger);

        /// <summary>Information: physical device discovered for SMART.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="DeviceKey">History key.</param>
        /// <param name="Protocol">Protocol name.</param>
        /// <param name="DevicePath">OS device path.</param>
        /// <param name="VolumeId">Correlated volume id.</param>
        /// <param name="Generation">Correlated generation.</param>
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

        /// <summary>Information: successful SMART collection completed.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="DeviceKey">History key.</param>
        /// <param name="Status">Collection status name.</param>
        /// <param name="Health">Assessed health name.</param>
        /// <param name="DurationMs">Duration in milliseconds.</param>
        /// <param name="VolumeId">Correlated volume id.</param>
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

        /// <summary>Warning: SMART collection failed or epoch invalidated.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="DeviceKey">History key.</param>
        /// <param name="Status">Status or failure class name.</param>
        /// <param name="Detail">Non-secret detail.</param>
        [LoggerMessage(
            EventId = 7304,
            Level = LogLevel.Warning,
            Message = "SMART collection failed (deviceKey={DeviceKey} status={Status} detail={Detail})")]
        internal static partial void CollectionFailed(
            ILogger logger,
            string DeviceKey,
            string Status,
            string? Detail);

        /// <summary>Warning: SMART health state changed for a device.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="DeviceKey">History key.</param>
        /// <param name="FromHealth">Previous health name.</param>
        /// <param name="ToHealth">New health name.</param>
        /// <param name="VolumeId">Correlated volume id.</param>
        /// <param name="Reasons">Joined assessment reasons.</param>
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

        /// <summary>Warning: observation history persistence failed.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="DeviceKey">History key.</param>
        /// <param name="Error">Non-secret error text.</param>
        [LoggerMessage(
            EventId = 7306,
            Level = LogLevel.Warning,
            Message = "SMART history persistence failed (deviceKey={DeviceKey} error={Error})")]
        internal static partial void HistoryPersistFailed(ILogger logger, string DeviceKey, string Error);

        /// <summary>Debug: collection skipped due to transport failure backoff.</summary>
        /// <param name="logger">Logger.</param>
        /// <param name="DeviceKey">History key.</param>
        /// <param name="RemainingMs">Remaining backoff in milliseconds.</param>
        /// <param name="ConsecutiveFailures">Consecutive transport failures.</param>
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

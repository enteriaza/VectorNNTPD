namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Source-generated migration logs (no article payloads).</summary>
    internal static partial class HotSegmentMigrationLogMessages
    {
        [LoggerMessage(
            EventId = 7601,
            Level = LogLevel.Information,
            Message = "Hot segment migration started (jbodWorkers={WorkerCount} copyBufferBytes={CopyBufferBytes} flushBeforePublish={FlushBeforePublish})")]
        internal static partial void MigrationStarted(
            ILogger logger,
            int WorkerCount,
            int CopyBufferBytes,
            bool FlushBeforePublish);

        [LoggerMessage(
            EventId = 7602,
            Level = LogLevel.Information,
            Message = "Hot segment migration physical disk (volumeId={VolumeId} path={Path} physicalKey={PhysicalKey} detail={Detail})")]
        internal static partial void PhysicalDiskBound(
            ILogger logger,
            string VolumeId,
            string Path,
            string PhysicalKey,
            string Detail);

        [LoggerMessage(
            EventId = 7603,
            Level = LogLevel.Information,
            Message = "Hot segment migrated (segmentId={SegmentId} bytes={Bytes} volumeId={VolumeId} copyMs={CopyMs} miBps={MiBps} flushMs={FlushMs} deleteMs={DeleteMs})")]
        internal static partial void SegmentMigrated(
            ILogger logger,
            uint SegmentId,
            long Bytes,
            string VolumeId,
            double CopyMs,
            double MiBps,
            double FlushMs,
            double DeleteMs);

        [LoggerMessage(
            EventId = 7604,
            Level = LogLevel.Warning,
            Message = "Hot segment migration failed (segmentId={SegmentId} volumeId={VolumeId} errorType={ErrorType})")]
        internal static partial void SegmentMigrationFailed(
            ILogger logger,
            uint SegmentId,
            string VolumeId,
            string ErrorType);

        [LoggerMessage(
            EventId = 7605,
            Level = LogLevel.Warning,
            Message = "Hot segment migration destination unavailable (volumeId={VolumeId} path={Path} errorType={ErrorType})")]
        internal static partial void DestinationUnavailable(
            ILogger logger,
            string VolumeId,
            string Path,
            string ErrorType);

        [LoggerMessage(
            EventId = 7606,
            Level = LogLevel.Warning,
            Message = "Hot segment migration destination ineligible (volumeId={VolumeId} path={Path} reason={Reason} volumeState={VolumeState} smartHealth={SmartHealth} smartFresh={SmartFresh} detail={Detail})")]
        internal static partial void DestinationIneligible(
            ILogger logger,
            string VolumeId,
            string Path,
            string Reason,
            string VolumeState,
            string SmartHealth,
            bool SmartFresh,
            string Detail);

        [LoggerMessage(
            EventId = 7607,
            Level = LogLevel.Information,
            Message = "Hot segment migration destination eligible (volumeId={VolumeId} path={Path} volumeState={VolumeState} smartHealth={SmartHealth})")]
        internal static partial void DestinationEligible(
            ILogger logger,
            string VolumeId,
            string Path,
            string VolumeState,
            string SmartHealth);

        [LoggerMessage(
            EventId = 7608,
            Level = LogLevel.Warning,
            Message = "Hot segment migration aborted for health (segmentId={SegmentId} volumeId={VolumeId} reason={Reason} detail={Detail})")]
        internal static partial void MigrationAbortedForHealth(
            ILogger logger,
            uint SegmentId,
            string VolumeId,
            string Reason,
            string Detail);

        [LoggerMessage(
            EventId = 7609,
            Level = LogLevel.Error,
            Message = "Hot segment migration physical identity changed (volumeId={VolumeId} path={Path} boundKey={BoundKey} currentKey={CurrentKey})")]
        internal static partial void PhysicalIdentityChanged(
            ILogger logger,
            string VolumeId,
            string Path,
            string BoundKey,
            string CurrentKey);

        [LoggerMessage(
            EventId = 7610,
            Level = LogLevel.Warning,
            Message = "Hot segment migration paused for cold capacity (segmentId={SegmentId} volumeId={VolumeId} reason={Reason} detail={Detail})")]
        internal static partial void MigrationPausedForCapacity(
            ILogger logger,
            uint SegmentId,
            string VolumeId,
            string Reason,
            string Detail);
    }
}

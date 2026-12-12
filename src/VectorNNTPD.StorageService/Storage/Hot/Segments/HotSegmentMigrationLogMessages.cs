namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Source-generated migration logs (no article payloads).</summary>
    internal static partial class HotSegmentMigrationLogMessages
    {
        /// <summary>Information: migration workers started.</summary>
        /// <remarks>Emitted only when the logger level enables the declared severity; filtering may suppress it.</remarks>
        [LoggerMessage(
            EventId = 7601,
            Level = LogLevel.Information,
            Message = "Hot segment migration started (jbodWorkers={WorkerCount} copyBufferBytes={CopyBufferBytes} flushBeforePublish={FlushBeforePublish})")]
        internal static partial void MigrationStarted(
            ILogger logger,
            int WorkerCount,
            int CopyBufferBytes,
            bool FlushBeforePublish);

        /// <summary>Information: JBOD path bound to a physical disk identity.</summary>
        /// <remarks>Emitted only when the logger level enables the declared severity; filtering may suppress it.</remarks>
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

        /// <summary>Information: segment copy published on cold and hot source deleted.</summary>
        /// <remarks>Emitted only when the logger level enables the declared severity; filtering may suppress it.</remarks>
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

        /// <summary>Error: segment migration attempt failed.</summary>
        /// <remarks>Emitted only when the logger level enables the declared severity; filtering may suppress it.</remarks>
        [LoggerMessage(
            EventId = 7604,
            Level = LogLevel.Warning,
            Message = "Hot segment migration failed (segmentId={SegmentId} volumeId={VolumeId} errorType={ErrorType})")]
        internal static partial void SegmentMigrationFailed(
            ILogger logger,
            uint SegmentId,
            string VolumeId,
            string ErrorType);

        /// <summary>Warning: destination temporarily unavailable.</summary>
        /// <remarks>Emitted only when the logger level enables the declared severity; filtering may suppress it.</remarks>
        [LoggerMessage(
            EventId = 7605,
            Level = LogLevel.Warning,
            Message = "Hot segment migration destination unavailable (volumeId={VolumeId} path={Path} errorType={ErrorType})")]
        internal static partial void DestinationUnavailable(
            ILogger logger,
            string VolumeId,
            string Path,
            string ErrorType);

        /// <summary>Warning: destination failed health eligibility.</summary>
        /// <remarks>Emitted only when the logger level enables the declared severity; filtering may suppress it.</remarks>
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

        /// <summary>Information: destination became eligible again.</summary>
        /// <remarks>Emitted only when the logger level enables the declared severity; filtering may suppress it.</remarks>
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

        /// <summary>Error: in-flight migration aborted for destination health.</summary>
        /// <remarks>Emitted only when the logger level enables the declared severity; filtering may suppress it.</remarks>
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

        /// <summary>Error: bound physical identity changed under a path.</summary>
        /// <remarks>Emitted only when the logger level enables the declared severity; filtering may suppress it.</remarks>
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

        /// <summary>Warning: worker paused waiting for cold capacity.</summary>
        /// <remarks>Emitted only when the logger level enables the declared severity; filtering may suppress it.</remarks>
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

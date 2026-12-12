namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Source-generated cold capacity / eviction logs.</summary>
    internal static partial class ColdJbodCapacityLogMessages
    {
        [LoggerMessage(
            EventId = 7620,
            Level = LogLevel.Information,
            Message = "Cold JBOD capacity reserved (volumeId={VolumeId} requiredBytes={RequiredBytes} maxColdBytes={MaxColdBytes} accountedBytes={AccountedBytes} reservedBytes={ReservedBytes} evicted={EvictedCount})")]
        internal static partial void CapacityReserved(
            ILogger logger,
            string VolumeId,
            long RequiredBytes,
            long MaxColdBytes,
            long AccountedBytes,
            long ReservedBytes,
            int EvictedCount);

        [LoggerMessage(
            EventId = 7621,
            Level = LogLevel.Warning,
            Message = "Cold JBOD capacity exhausted (volumeId={VolumeId} reason={Reason} requiredBytes={RequiredBytes} maxColdBytes={MaxColdBytes} accountedBytes={AccountedBytes} fsAvailable={FilesystemAvailableBytes} detail={Detail})")]
        internal static partial void CapacityExhausted(
            ILogger logger,
            string VolumeId,
            string Reason,
            long RequiredBytes,
            long MaxColdBytes,
            long AccountedBytes,
            long FilesystemAvailableBytes,
            string Detail);

        [LoggerMessage(
            EventId = 7622,
            Level = LogLevel.Information,
            Message = "Cold segment evicted for capacity (segmentId={SegmentId} volumeId={VolumeId} bytes={Bytes} retainedColdBytes={RetainedColdBytes})")]
        internal static partial void ColdSegmentEvicted(
            ILogger logger,
            uint SegmentId,
            string VolumeId,
            long Bytes,
            long RetainedColdBytes);

        [LoggerMessage(
            EventId = 7623,
            Level = LogLevel.Warning,
            Message = "Cold segment eviction delete deferred or failed (segmentId={SegmentId} volumeId={VolumeId} errorType={ErrorType})")]
        internal static partial void ColdEvictionDeleteDeferred(
            ILogger logger,
            uint SegmentId,
            string VolumeId,
            string ErrorType);
    }
}
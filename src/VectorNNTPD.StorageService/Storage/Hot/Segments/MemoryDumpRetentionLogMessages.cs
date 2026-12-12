namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Source-generated retention logs for <see cref="MemoryDumpSegmentStore"/> (no article payloads).</summary>
    internal static partial class MemoryDumpRetentionLogMessages
    {
        [LoggerMessage(
            EventId = 7500,
            Level = LogLevel.Information,
            Message = "Hot segment retention ready (maxBytes={MaxBytes} retainedBytes={RetainedBytes} retainedSegments={RetainedSegments} availableBytes={AvailableBytes})")]
        internal static partial void RetentionReady(
            ILogger logger,
            long MaxBytes,
            long RetainedBytes,
            int RetainedSegments,
            long AvailableBytes);

        [LoggerMessage(
            EventId = 7501,
            Level = LogLevel.Information,
            Message = "Hot segment eviction (segmentId={SegmentId} segmentBytes={SegmentBytes} retainedBytesBefore={RetainedBytesBefore} retainedBytesAfter={RetainedBytesAfter} reason={Reason})")]
        internal static partial void SegmentEvicted(
            ILogger logger,
            uint SegmentId,
            long SegmentBytes,
            long RetainedBytesBefore,
            long RetainedBytesAfter,
            string Reason);

        [LoggerMessage(
            EventId = 7502,
            Level = LogLevel.Warning,
            Message = "Hot segment eviction waiting for readers (segmentId={SegmentId} readerRefs={ReaderRefs})")]
        internal static partial void EvictionReaderDrain(
            ILogger logger,
            uint SegmentId,
            int ReaderRefs);

        [LoggerMessage(
            EventId = 7503,
            Level = LogLevel.Error,
            Message = "Hot segment eviction delete failed (segmentId={SegmentId} path={Path} errorType={ErrorType})")]
        internal static partial void EvictionDeleteFailed(
            ILogger logger,
            uint SegmentId,
            string Path,
            string ErrorType);

        [LoggerMessage(
            EventId = 7507,
            Level = LogLevel.Warning,
            Message = "Hot segment orphan temporary deleted at startup (path={Path} bytes={Bytes})")]
        internal static partial void OrphanTempDeleted(ILogger logger, string Path, long Bytes);

        [LoggerMessage(
            EventId = 7508,
            Level = LogLevel.Warning,
            Message = "Hot segment file skipped during inventory (path={Path} reason={Reason})")]
        internal static partial void InventorySkipped(ILogger logger, string Path, string Reason);

        [LoggerMessage(
            EventId = 7509,
            Level = LogLevel.Information,
            Message = "Hot segment startup eviction complete (maxBytes={MaxBytes} retainedBytes={RetainedBytes} retainedSegments={RetainedSegments} evicted={EvictedCount})")]
        internal static partial void StartupEvictionComplete(
            ILogger logger,
            long MaxBytes,
            long RetainedBytes,
            int RetainedSegments,
            int EvictedCount);

        [LoggerMessage(
            EventId = 7510,
            Level = LogLevel.Error,
            Message = "Hot segment dump failed (segmentId={SegmentId} tempPath={TempPath} finalPath={FinalPath} persistenceMode={PersistenceMode})")]
        internal static partial void SegmentDumpFailed(
            ILogger logger,
            Exception ex,
            uint SegmentId,
            string TempPath,
            string FinalPath,
            string PersistenceMode);
    }
}

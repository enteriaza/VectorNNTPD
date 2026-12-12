namespace VectorNNTPD.StorageService.Storage.Reconciliation
{
    /// <summary>Source-generated reconciliation logs (no Message-IDs or article payloads).</summary>
    internal static partial class StorageReconciliationLogMessages
    {
        [LoggerMessage(
            EventId = 7800,
            Level = LogLevel.Information,
            Message = "Storage reconciliation started (workers={WorkerCount} enabled={Enabled})")]
        public static partial void Started(ILogger logger, int WorkerCount, bool Enabled);

        [LoggerMessage(
            EventId = 7801,
            Level = LogLevel.Information,
            Message = "Storage reconciliation worker started (volumeId={VolumeId} durableKey={DurableKey} path={JbodPath})")]
        public static partial void WorkerStarted(ILogger logger, string VolumeId, string DurableKey, string JbodPath);

        [LoggerMessage(
            EventId = 7802,
            Level = LogLevel.Information,
            Message = "Storage reconciliation worker summary (volumeId={VolumeId} generation={Generation} state={State} files={Files} validated={Validated} orphans={Orphans} missing={Missing} corrupt={Corrupt} skipped={Skipped} missingSqliteArticles={MissingSqliteArticles} staleSqliteArticles={StaleSqliteArticles} articleConflicts={ArticleConflicts} retries={Retries} bytes={Bytes} checkpoint={Checkpoint} fullTraversal={FullTraversal})")]
        public static partial void WorkerSummary(
            ILogger logger,
            string VolumeId,
            long Generation,
            string State,
            long Files,
            long Validated,
            long Orphans,
            long Missing,
            long Corrupt,
            long Skipped,
            long MissingSqliteArticles,
            long StaleSqliteArticles,
            long ArticleConflicts,
            long Retries,
            long Bytes,
            string Checkpoint,
            bool FullTraversal);

        [LoggerMessage(
            EventId = 7803,
            Level = LogLevel.Warning,
            Message = "Storage reconciliation discrepancy (kind={Kind} volumeId={VolumeId} segmentId={SegmentId} path={RelativePath} detail={Detail})")]
        public static partial void Discrepancy(
            ILogger logger,
            string Kind,
            string VolumeId,
            string SegmentId,
            string RelativePath,
            string Detail);

        [LoggerMessage(
            EventId = 7804,
            Level = LogLevel.Warning,
            Message = "Storage reconciliation worker paused (volumeId={VolumeId} reason={Reason})")]
        public static partial void WorkerPaused(ILogger logger, string VolumeId, string Reason);

        [LoggerMessage(
            EventId = 7805,
            Level = LogLevel.Error,
            Message = "Storage reconciliation worker fault contained (volumeId={VolumeId} error={ErrorType})")]
        public static partial void WorkerFaultContained(ILogger logger, Exception exception, string VolumeId, string ErrorType);

        [LoggerMessage(
            EventId = 7806,
            Level = LogLevel.Information,
            Message = "Storage reconciliation stopped")]
        public static partial void Stopped(ILogger logger);

        [LoggerMessage(
            EventId = 7807,
            Level = LogLevel.Information,
            Message = "Storage reconciliation full traversal completed (volumeId={VolumeId} generation={Generation})")]
        public static partial void FullTraversalCompleted(ILogger logger, string VolumeId, long Generation);
    }
}

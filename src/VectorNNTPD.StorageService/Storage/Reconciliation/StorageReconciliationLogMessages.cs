namespace VectorNNTPD.StorageService.Storage.Reconciliation
{
    /// <summary>Source-generated reconciliation logs (no Message-IDs or article payloads).</summary>
    internal static partial class StorageReconciliationLogMessages
    {
        /// <summary>
        /// Information (EventId 7800): coordinator started (or reported disabled).
        /// </summary>
        /// <param name="logger">Target logger.</param>
        /// <param name="WorkerCount">Number of JBOD workers spawned.</param>
        /// <param name="Enabled">Whether reconciliation is enabled and the index is open.</param>
        [LoggerMessage(
            EventId = 7800,
            Level = LogLevel.Information,
            Message = "Storage reconciliation started (workers={WorkerCount} enabled={Enabled})")]
        public static partial void Started(ILogger logger, int WorkerCount, bool Enabled);

        /// <summary>
        /// Information (EventId 7801): one JBOD worker entered its background loop.
        /// </summary>
        /// <param name="logger">Target logger.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="DurableKey">Durable checkpoint key.</param>
        /// <param name="JbodPath">Absolute JBOD path.</param>
        [LoggerMessage(
            EventId = 7801,
            Level = LogLevel.Information,
            Message = "Storage reconciliation worker started (volumeId={VolumeId} durableKey={DurableKey} path={JbodPath})")]
        public static partial void WorkerStarted(ILogger logger, string VolumeId, string DurableKey, string JbodPath);

        /// <summary>
        /// Information (EventId 7802): periodic or end-of-generation worker summary counters.
        /// </summary>
        /// <param name="logger">Target logger.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="Generation">Scan generation.</param>
        /// <param name="State">Worker state name.</param>
        /// <param name="Files">Files discovered.</param>
        /// <param name="Validated">Segments validated.</param>
        /// <param name="Orphans">Orphan physical segments (this generation).</param>
        /// <param name="OrphanBytes">Physical orphan bytes (this generation).</param>
        /// <param name="Missing">Missing physical segments.</param>
        /// <param name="Corrupt">Corrupt/incomplete segments.</param>
        /// <param name="Skipped">Lifecycle skips.</param>
        /// <param name="MissingSqliteArticles">Physical articles absent from SQLite.</param>
        /// <param name="StaleSqliteArticles">SQLite articles absent from physical.</param>
        /// <param name="ArticleConflicts">Metadata conflicts.</param>
        /// <param name="Retries">Transient retry count.</param>
        /// <param name="Bytes">Bytes read.</param>
        /// <param name="Checkpoint">Last completed relative path.</param>
        /// <param name="FullTraversal">Whether a full listing traversal finished.</param>
        /// <param name="LastDetectionUtc">ISO-8601 last successful full traversal, or empty.</param>
        [LoggerMessage(
            EventId = 7802,
            Level = LogLevel.Information,
            Message = "Storage reconciliation worker summary (volumeId={VolumeId} generation={Generation} state={State} files={Files} validated={Validated} orphans={Orphans} orphanBytes={OrphanBytes} missing={Missing} corrupt={Corrupt} skipped={Skipped} missingSqliteArticles={MissingSqliteArticles} staleSqliteArticles={StaleSqliteArticles} articleConflicts={ArticleConflicts} retries={Retries} bytes={Bytes} checkpoint={Checkpoint} fullTraversal={FullTraversal} lastDetectionUtc={LastDetectionUtc})")]
        public static partial void WorkerSummary(
            ILogger logger,
            string VolumeId,
            long Generation,
            string State,
            long Files,
            long Validated,
            long Orphans,
            long OrphanBytes,
            long Missing,
            long Corrupt,
            long Skipped,
            long MissingSqliteArticles,
            long StaleSqliteArticles,
            long ArticleConflicts,
            long Retries,
            long Bytes,
            string Checkpoint,
            bool FullTraversal,
            string LastDetectionUtc);

        /// <summary>
        /// Information (EventId 7808): coordinator aggregate orphan visibility snapshot.
        /// </summary>
        /// <param name="logger">Target logger.</param>
        /// <param name="Orphans">Aggregate final orphan segments across workers.</param>
        /// <param name="OrphanBytes">Aggregate orphan physical bytes.</param>
        /// <param name="HotOrphans">Hot-pool orphan segments.</param>
        /// <param name="HotOrphanBytes">Hot-pool orphan bytes.</param>
        /// <param name="ColdOrphans">Cold/JBOD orphan segments.</param>
        /// <param name="ColdOrphanBytes">Cold/JBOD orphan bytes.</param>
        /// <param name="LastDetectionUtc">Latest successful full traversal across workers, or empty.</param>
        /// <param name="InventoryComplete">Whether every worker has completed at least one full traversal.</param>
        /// <param name="DetectionPartial">Whether any worker is paused/failed or reports an error.</param>
        [LoggerMessage(
            EventId = 7808,
            Level = LogLevel.Information,
            Message = "Storage reconciliation orphan inventory (orphans={Orphans} orphanBytes={OrphanBytes} hotOrphans={HotOrphans} hotOrphanBytes={HotOrphanBytes} coldOrphans={ColdOrphans} coldOrphanBytes={ColdOrphanBytes} lastDetectionUtc={LastDetectionUtc} inventoryComplete={InventoryComplete} detectionPartial={DetectionPartial})")]
        public static partial void OrphanInventorySummary(
            ILogger logger,
            long Orphans,
            long OrphanBytes,
            long HotOrphans,
            long HotOrphanBytes,
            long ColdOrphans,
            long ColdOrphanBytes,
            string LastDetectionUtc,
            bool InventoryComplete,
            bool DetectionPartial);

        /// <summary>
        /// Warning (EventId 7803): one read-only discrepancy observation (no repair).
        /// </summary>
        /// <param name="logger">Target logger.</param>
        /// <param name="Kind">Discrepancy kind name.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="SegmentId">Segment id text, or empty.</param>
        /// <param name="RelativePath">Relative path, or empty.</param>
        /// <param name="Detail">Non-secret detail.</param>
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

        /// <summary>
        /// Warning (EventId 7804): worker paused (for example missing directory).
        /// </summary>
        /// <param name="logger">Target logger.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="Reason">Pause reason token.</param>
        [LoggerMessage(
            EventId = 7804,
            Level = LogLevel.Warning,
            Message = "Storage reconciliation worker paused (volumeId={VolumeId} reason={Reason})")]
        public static partial void WorkerPaused(ILogger logger, string VolumeId, string Reason);

        /// <summary>
        /// Error (EventId 7805): worker fault contained; StorageService continues.
        /// </summary>
        /// <param name="logger">Target logger.</param>
        /// <param name="exception">Caught exception (structured).</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="ErrorType">Exception type or fault category.</param>
        [LoggerMessage(
            EventId = 7805,
            Level = LogLevel.Error,
            Message = "Storage reconciliation worker fault contained (volumeId={VolumeId} error={ErrorType})")]
        public static partial void WorkerFaultContained(ILogger logger, Exception exception, string VolumeId, string ErrorType);

        /// <summary>
        /// Information (EventId 7806): coordinator stopped.
        /// </summary>
        /// <param name="logger">Target logger.</param>
        [LoggerMessage(
            EventId = 7806,
            Level = LogLevel.Information,
            Message = "Storage reconciliation stopped")]
        public static partial void Stopped(ILogger logger);

        /// <summary>
        /// Information (EventId 7807): one generation finished its filesystem listing traversal.
        /// </summary>
        /// <param name="logger">Target logger.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="Generation">Completed generation.</param>
        [LoggerMessage(
            EventId = 7807,
            Level = LogLevel.Information,
            Message = "Storage reconciliation full traversal completed (volumeId={VolumeId} generation={Generation})")]
        public static partial void FullTraversalCompleted(ILogger logger, string VolumeId, long Generation);
    }
}

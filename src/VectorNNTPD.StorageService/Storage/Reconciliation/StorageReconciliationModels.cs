namespace VectorNNTPD.StorageService.Storage.Reconciliation
{
    /// <summary>Worker lifecycle state exposed for metrics and diagnostics.</summary>
    public enum StorageReconciliationWorkerState
    {
        /// <summary>Worker has not started.</summary>
        NotStarted = 0,

        /// <summary>Actively enumerating or validating.</summary>
        Running = 1,

        /// <summary>Volume unavailable or backoff after transient errors.</summary>
        Paused = 2,

        /// <summary>Worker faulted; will retry according to policy.</summary>
        Failed = 3,

        /// <summary>Stopped by cancellation or coordinator shutdown.</summary>
        Stopped = 4,
    }

    /// <summary>Classification of a read-only reconciliation finding.</summary>
    /// <remarks>
    /// Discrepancies are reported only. Workers never import, repair, or delete SQLite rows or
    /// segment files; offline <see cref="Index.StorageIndexRebuilder"/> is required for repair.
    /// </remarks>
    public enum StorageReconciliationDiscrepancyKind
    {
        /// <summary>SQLite Published segment whose expected file is missing on a usable volume.</summary>
        MissingPhysicalSegment = 1,

        /// <summary>Physical <c>.hsg</c> with no corresponding Published SQLite segment/articles.</summary>
        OrphanPhysicalSegment = 2,

        /// <summary>Physical article present but absent from SQLite.</summary>
        MissingSqliteArticle = 3,

        /// <summary>SQLite article that does not match a physical record.</summary>
        StaleSqliteArticle = 4,

        /// <summary>Conflicting offset/length/identity between SQLite and physical.</summary>
        ArticleMetadataConflict = 5,

        /// <summary>Corrupt or incomplete physical segment (preserved; not repaired).</summary>
        CorruptOrIncompleteSegment = 6,

        /// <summary>Volume/path temporarily unavailable (not classified as missing).</summary>
        VolumeUnavailable = 7,

        /// <summary>Skipped due to lifecycle (PendingDelete, migration temp, etc.).</summary>
        SkippedLifecycle = 8,
    }

    /// <summary>One read-only discrepancy report (no mutations applied).</summary>
    /// <param name="Kind">Discrepancy class.</param>
    /// <param name="VolumeId">Logical JBOD volume id (<c>jbod-NNNN</c>).</param>
    /// <param name="DurableVolumeKey">Physical durable key when known; otherwise volume id.</param>
    /// <param name="SegmentId">Segment id when known.</param>
    /// <param name="RelativePath">Path relative to the volume root when known.</param>
    /// <param name="Detail">Non-secret diagnostic detail.</param>
    public readonly record struct StorageReconciliationDiscrepancy(
        StorageReconciliationDiscrepancyKind Kind,
        string VolumeId,
        string DurableVolumeKey,
        uint? SegmentId,
        string? RelativePath,
        string Detail);

    /// <summary>In-memory snapshot of one worker's progress counters.</summary>
    public sealed class StorageReconciliationWorkerSnapshot
    {
        /// <summary>Logical volume id.</summary>
        /// <value>Configured <c>jbod-NNNN</c> (or equivalent) label.</value>
        public string VolumeId { get; set; } = string.Empty;

        /// <summary>Durable physical key used for checkpoints.</summary>
        /// <value>Physical disk key when resolved; may fall back to volume id in degraded labs.</value>
        public string DurableVolumeKey { get; set; } = string.Empty;

        /// <summary>Configured JBOD root path (not durable identity).</summary>
        /// <value>Absolute JBOD path.</value>
        public string JbodPath { get; set; } = string.Empty;

        /// <summary>Current worker state.</summary>
        /// <value>Lifecycle state for metrics.</value>
        public StorageReconciliationWorkerState State { get; set; }

        /// <summary>Current scan generation.</summary>
        /// <value>Monotonic generation counter for resume checkpoints.</value>
        public long ScanGeneration { get; set; }

        /// <summary>Path currently being processed.</summary>
        /// <value>Absolute path under validation, or <see langword="null"/> when idle.</value>
        public string? CurrentPath { get; set; }

        /// <summary>Last completed relative path checkpoint.</summary>
        /// <value>Relative path resume marker within the current generation.</value>
        public string? LastCompletedRelativePath { get; set; }

        /// <summary>Whether the current generation completed a full traversal.</summary>
        /// <value>
        /// <see langword="true"/> after the ordered listing finishes; does not imply every segment
        /// was validated or that discrepancies were repaired.
        /// </value>
        public bool FullTraversalCompleted { get; set; }

        /// <summary>Files discovered on the filesystem pass.</summary>
        /// <value>Count of enumerated published cold segment paths considered this generation.</value>
        public long FilesDiscovered { get; set; }

        /// <summary>Segments opened and validated.</summary>
        /// <value>Count of physical files that reached scan/compare.</value>
        public long SegmentsValidated { get; set; }

        /// <summary>Physical article records examined.</summary>
        /// <value>Sum of scanned article locators across validated files.</value>
        public long ArticlesExamined { get; set; }

        /// <summary>Bytes read while validating.</summary>
        /// <value>Approximate bytes accounted during header/content reads.</value>
        public long BytesRead { get; set; }

        /// <summary>SQLite Published segments whose expected files were absent.</summary>
        /// <value>Counter for <see cref="StorageReconciliationDiscrepancyKind.MissingPhysicalSegment"/>.</value>
        public long MissingPhysicalSegments { get; set; }

        /// <summary>Physical <c>.hsg</c> files with no Published SQLite segment/articles.</summary>
        /// <value>Counter for <see cref="StorageReconciliationDiscrepancyKind.OrphanPhysicalSegment"/>.</value>
        public long OrphanPhysicalSegments { get; set; }

        /// <summary>
        /// Aggregate physical bytes of confirmed final orphan <c>.hsg</c> files observed this generation.
        /// </summary>
        /// <remarks>
        /// Physical filesystem consumption for Class B orphans only. Not logical retention inventory
        /// (<see cref="Index.IndexedSegmentRow.FileLengthBytes"/>) and not a complete pool inventory
        /// until <see cref="FullTraversalCompleted"/> is true with no worker failure.
        /// </remarks>
        /// <value>Sum of orphan file lengths when known.</value>
        public long OrphanPhysicalBytes { get; set; }

        /// <summary>
        /// UTC time of the last completed full traversal for this worker (null until one finishes).
        /// </summary>
        /// <value>Detection success timestamp for operator visibility.</value>
        public DateTimeOffset? LastFullTraversalUtc { get; set; }

        /// <summary>Physical articles absent from SQLite.</summary>
        /// <value>Counter for <see cref="StorageReconciliationDiscrepancyKind.MissingSqliteArticle"/>.</value>
        public long MissingSqliteArticles { get; set; }

        /// <summary>SQLite articles absent from the physical segment.</summary>
        /// <value>Counter for <see cref="StorageReconciliationDiscrepancyKind.StaleSqliteArticle"/>.</value>
        public long StaleSqliteArticles { get; set; }

        /// <summary>Offset/length/segment mismatches between SQLite and physical records.</summary>
        /// <value>Counter for <see cref="StorageReconciliationDiscrepancyKind.ArticleMetadataConflict"/>.</value>
        public long ArticleConflicts { get; set; }

        /// <summary>Corrupt or incomplete physical segments (reported, not repaired).</summary>
        /// <value>Counter for <see cref="StorageReconciliationDiscrepancyKind.CorruptOrIncompleteSegment"/>.</value>
        public long CorruptOrIncomplete { get; set; }

        /// <summary>Lifecycle skips (PendingDelete, migration temps, and similar).</summary>
        /// <value>Counter for <see cref="StorageReconciliationDiscrepancyKind.SkippedLifecycle"/>.</value>
        public long SkippedLifecycle { get; set; }

        /// <summary>Transient retries (I/O races, volume unavailable observations).</summary>
        /// <value>Incremented on contained transient faults.</value>
        public long RetryCount { get; set; }

        /// <summary>Last error type/message (non-secret).</summary>
        /// <value>Diagnostic text, or <see langword="null"/> when clear.</value>
        public string? LastError { get; set; }

        /// <summary>Discrepancies recorded this process lifetime (bounded sample).</summary>
        /// <value>Recent findings retained for tests/diagnostics; not a complete history.</value>
        public List<StorageReconciliationDiscrepancy> RecentDiscrepancies { get; } = new();
    }
}

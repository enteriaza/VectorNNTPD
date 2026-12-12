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

    /// <summary>One Phase 1 discrepancy report (no mutations applied).</summary>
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
        public string VolumeId { get; set; } = string.Empty;

        /// <summary>Durable physical key used for checkpoints.</summary>
        public string DurableVolumeKey { get; set; } = string.Empty;

        /// <summary>Configured JBOD root path (not durable identity).</summary>
        public string JbodPath { get; set; } = string.Empty;

        /// <summary>Current worker state.</summary>
        public StorageReconciliationWorkerState State { get; set; }

        /// <summary>Current scan generation.</summary>
        public long ScanGeneration { get; set; }

        /// <summary>Path currently being processed.</summary>
        public string? CurrentPath { get; set; }

        /// <summary>Last completed relative path checkpoint.</summary>
        public string? LastCompletedRelativePath { get; set; }

        /// <summary>Whether the current generation completed a full traversal.</summary>
        public bool FullTraversalCompleted { get; set; }

        /// <summary>Files discovered on the filesystem pass.</summary>
        public long FilesDiscovered { get; set; }

        /// <summary>Segments opened and validated.</summary>
        public long SegmentsValidated { get; set; }

        /// <summary>Physical article records examined.</summary>
        public long ArticlesExamined { get; set; }

        /// <summary>Bytes read while validating.</summary>
        public long BytesRead { get; set; }

        /// <summary>Missing physical segments (class A).</summary>
        public long MissingPhysicalSegments { get; set; }

        /// <summary>Orphan physical segments (class B).</summary>
        public long OrphanPhysicalSegments { get; set; }

        /// <summary>Missing SQLite articles (class C).</summary>
        public long MissingSqliteArticles { get; set; }

        /// <summary>Stale SQLite articles (class C).</summary>
        public long StaleSqliteArticles { get; set; }

        /// <summary>Metadata conflicts (class C).</summary>
        public long ArticleConflicts { get; set; }

        /// <summary>Corrupt/incomplete segments.</summary>
        public long CorruptOrIncomplete { get; set; }

        /// <summary>Lifecycle skips.</summary>
        public long SkippedLifecycle { get; set; }

        /// <summary>Transient retries.</summary>
        public long RetryCount { get; set; }

        /// <summary>Last error type/message (non-secret).</summary>
        public string? LastError { get; set; }

        /// <summary>Discrepancies recorded this process lifetime (bounded sample).</summary>
        public List<StorageReconciliationDiscrepancy> RecentDiscrepancies { get; } = new();
    }
}

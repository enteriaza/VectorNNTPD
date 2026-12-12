namespace VectorNNTPD.StorageService.Storage.Hot.Segments
{
    /// <summary>Options for the production double-buffered in-memory segment + async disk dump store.</summary>
    public sealed class MemoryDumpSegmentOptions
    {
        /// <summary>Default active/sealed segment capacity (512 MiB).</summary>
        public const int DefaultSegmentCapacityBytes = 512 * 1024 * 1024;

        /// <summary>Root directory for completed <c>.hsg</c> segment files (and <c>.hsg.tmp</c> dumps).</summary>
        public required string RootDirectory { get; init; }

        /// <summary>
        /// Fixed capacity of each of the two reusable segment buffers.
        /// Not an article-size policy: records that exceed an empty buffer's usable capacity
        /// are published via a temporary solo segment (same dump worker).
        /// </summary>
        public int SegmentCapacityBytes { get; init; } = DefaultSegmentCapacityBytes;

        /// <summary>FileStream buffer size used for sequential sealed-segment dumps.</summary>
        public int DumpBufferBytes { get; init; } = 4 * 1024 * 1024;

        /// <summary>
        /// When writing the sealed buffer, maximum octets per WriteAsync call.
        /// Values ≤ 0 write the entire used span in one call (no extra full-segment copy).
        /// Default 4 MiB: measured ~2× faster page-cache WriteAsync than a single ~256 MiB write
        /// on the development NVMe path, with matching complete-pipeline gains under NoForcedFlush.
        /// </summary>
        public int DumpWriteChunkBytes { get; init; } = 4 * 1024 * 1024;

        /// <summary>
        /// Persistence policy for sealed segment publication.
        /// </summary>
        /// <value>
        /// Defaults to <see cref="MemoryDumpPersistenceMode.NoForcedFlush"/> (page-cache), matching
        /// <c>StorageServer:StorageSpool:RWCache:FlushToDiskOnPublish=false</c> and the StorageService host mapping.
        /// Opt in to <see cref="MemoryDumpPersistenceMode.FlushBeforePublish"/> via
        /// <c>FlushToDiskOnPublish=true</c> or by setting this property explicitly.
        /// </value>
        public MemoryDumpPersistenceMode PersistenceMode { get; init; } = MemoryDumpPersistenceMode.NoForcedFlush;

        /// <summary>
        /// True when <see cref="PersistenceMode"/> is <see cref="MemoryDumpPersistenceMode.FlushBeforePublish"/>.
        /// </summary>
        public bool FlushSegmentToDiskBeforePublish =>
            PersistenceMode == MemoryDumpPersistenceMode.FlushBeforePublish;

        /// <summary>
        /// Retention target for aggregate retained hot segment files (<c>.hsg</c>), matching
        /// <c>StorageServer:StorageSpool:RWCache:MaxBytes</c>. After each successful publication the store evicts
        /// oldest segments until usage is at or below this target. Temporary overage is allowed;
        /// dumps never fail because of retention.
        /// </summary>
        public long LogicalMaxBytes { get; init; } = 1L << 40;

        /// <summary>
        /// When true, enables diagnostic-only fine-grained append-gate attribution for the framed publish path.
        /// Does not change publish semantics. Intended for controlled local benches only.
        /// </summary>
        public bool EnableAppendGateAttribution { get; init; }
    }
}

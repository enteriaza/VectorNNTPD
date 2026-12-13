using System.ComponentModel.DataAnnotations;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Bindable physical storage layout under section <see cref="SectionName"/>.
    /// </summary>
    /// <remarks>
    /// <see cref="RWCache"/> is a size-capped writable working area. <see cref="ROCache"/> entries are
    /// independent filesystems (no RAID/aggregation). Configuration validity does not require paths
    /// to exist or be mounted. Bound from <c>VectorNNTPD.StorageService.{Environment}.json</c> under
    /// <c>StorageServer:StorageSpool</c>.
    /// </remarks>
    public sealed class StorageSpoolOptions
    {
        /// <summary>JSON / options section path bound by the host.</summary>
        public const string SectionName = "StorageServer:StorageSpool";

        /// <summary>Default RW-cache logical retention target (1 TiB).</summary>
        public const long DefaultHotSpoolMaxBytes = 1L << 40;

        /// <summary>Default filesystem capacity monitor interval (5 seconds).</summary>
        public static readonly TimeSpan DefaultMonitorInterval = TimeSpan.FromSeconds(5);

        /// <summary>Writable RW-cache path, logical size cap, flush durability, and migration settings.</summary>
        [Required]
        public StorageRWCacheOptions RWCache { get; set; } = new();

        /// <summary>Independent read-only/cold filesystem roots (no RAID aggregation).</summary>
        [Required]
        [MinLength(1)]
        public StorageROCacheOptions[] ROCache { get; set; } = [];

        /// <summary>How often filesystem capacity is refreshed for healthy cold-volume aggregation.</summary>
        public TimeSpan MonitorInterval { get; set; } = DefaultMonitorInterval;

        /// <summary>Default per-volume outstanding I/O admission limit.</summary>
        public const int DefaultVolumeIoMaxOutstanding = 32;

        /// <summary>Default recovering-state outstanding I/O admission limit.</summary>
        public const int DefaultVolumeIoRecoveringMaxOutstanding = 4;

        /// <summary>Default transient failure count before Suspect → Missing.</summary>
        public const int DefaultVolumeTransientFailureThreshold = 3;

        /// <summary>Per-volume outstanding I/O admission limit while Healthy.</summary>
        public int VolumeIoMaxOutstanding { get; set; } = DefaultVolumeIoMaxOutstanding;

        /// <summary>Outstanding I/O admission limit while a volume is Recovering (must be ≤ Healthy limit).</summary>
        public int VolumeIoRecoveringMaxOutstanding { get; set; } = DefaultVolumeIoRecoveringMaxOutstanding;

        /// <summary>Transient failure count that escalates Suspect to Missing.</summary>
        public int VolumeTransientFailureThreshold { get; set; } = DefaultVolumeTransientFailureThreshold;

        /// <summary>
        /// How many simultaneously unhealthy members imply a controller-correlated loss event.
        /// </summary>
        public int ControllerCorrelatedLossThreshold { get; set; } = 2;

        /// <summary>Maximum concurrent volume recoveries after a group failure.</summary>
        public int VolumeRecoveryMaxConcurrency { get; set; } = 2;
    }

    /// <summary>
    /// Writable RW-cache directory, logical retention target, single flush setting, and migration settings.
    /// </summary>
    public sealed class StorageRWCacheOptions
    {
        /// <summary>RW-cache directory path (Windows or Linux; need not exist at bind time).</summary>
        [Required]
        public string Path { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets the retention target for aggregate retained hot segment files in bytes
        /// (default 1 TiB). This is not the physical disk size. The memory-dump segment store
        /// publishes first, then evicts oldest segments until usage converges to this target
        /// (temporary overage is allowed).
        /// </summary>
        [Range(1, long.MaxValue)]
        public long MaxBytes { get; set; } = StorageSpoolOptions.DefaultHotSpoolMaxBytes;

        /// <summary>
        /// Single operator-facing flush setting for both RW-cache article publication and migration
        /// destination publication before the cold segment becomes authoritative.
        /// </summary>
        /// <value>
        /// Default <see langword="false"/>: page-cache durability (no forced flush before rename).
        /// When <see langword="true"/>, forces <c>Flush(flushToDisk: true)</c> on the respective
        /// temp file before publish (hot dump path and migration cold temp).
        /// </value>
        /// <remarks>
        /// Maps to <see cref="Storage.Hot.Segments.MemoryDumpPersistenceMode.FlushBeforePublish"/>
        /// for RW-cache dumps, and drives migration destination flush before cold rename.
        /// Forced flush is an OS durable-writeback request; it does not prove power-loss survival
        /// against hardware that incorrectly acknowledges flushes. See <c>docs/storage.md</c>.
        /// </remarks>
        public bool FlushToDiskOnPublish { get; set; }

        /// <summary>
        /// Mandatory NVMe→SATA sealed-segment migration settings.
        /// Startup always validates distinct physical disks and destination usability per ROCache entry.
        /// </summary>
        public HotSegmentMigrationOptions Migration { get; set; } = new();
    }

    /// <summary>One independent ROCache / cold filesystem path.</summary>
    public sealed class StorageROCacheOptions
    {
        /// <summary>ROCache root path (for example <c>E:\</c> or a Linux mount; need not exist at bind time).</summary>
        [Required]
        public string Path { get; set; } = string.Empty;

        /// <summary>
        /// Optional permanent logical volume id (<c>jbod-NNNN</c>). When empty, the slot index
        /// seeds <c>jbod-{index:0000}</c> on first inventory creation.
        /// </summary>
        public string? VolumeId { get; set; }
    }
}

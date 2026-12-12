using System.ComponentModel.DataAnnotations;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Bindable physical storage layout under section <see cref="SectionName"/>.
    /// </summary>
    /// <remarks>
    /// Hot spool is a size-capped working area. JBOD entries are independent filesystems
    /// (no RAID/aggregation). Configuration validity does not require paths to exist or be mounted.
    /// </remarks>
    public sealed class StorageSpoolOptions
    {
        /// <summary>JSON / options section name bound by the host.</summary>
        public const string SectionName = "StorageSpool";

        /// <summary>Default hot-spool logical retention target (1 TiB).</summary>
        public const long DefaultHotSpoolMaxBytes = 1L << 40;

        /// <summary>Default filesystem capacity monitor interval (5 seconds).</summary>
        public static readonly TimeSpan DefaultMonitorInterval = TimeSpan.FromSeconds(5);

        /// <summary>Hot-spool directory, logical size cap, article-store durability, and migration settings.</summary>
        [Required]
        public StorageHotSpoolOptions Hot { get; set; } = new();

        /// <summary>Independent JBOD filesystem roots (no RAID aggregation).</summary>
        [Required]
        [MinLength(1)]
        public StorageJbodSpoolOptions[] Jbod { get; set; } = [];

        /// <summary>How often filesystem capacity is refreshed for healthy-JBOD aggregation.</summary>
        public TimeSpan MonitorInterval { get; set; } = DefaultMonitorInterval;

        /// <summary>
        /// Gets or sets the server-local directory for the authoritative volume inventory
        /// (not stored solely on JBOD disks). Relative paths resolve against
        /// <see cref="AppContext.BaseDirectory"/>.
        /// </summary>
        public string InventoryDirectory { get; set; } = DefaultInventoryDirectory;

        /// <summary>Default inventory directory name under the application base directory.</summary>
        public const string DefaultInventoryDirectory = "volume-inventory";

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

    /// <summary>Hot-spool directory, logical retention target, durability, and migration settings.</summary>
    public sealed class StorageHotSpoolOptions
    {
        /// <summary>Hot spool directory path (Windows or Linux; need not exist at bind time).</summary>
        [Required]
        public string Directory { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets the retention target for aggregate retained hot segment files in bytes
        /// (default 1 TiB). This is not the physical disk size. The memory-dump segment store
        /// publishes first, then evicts oldest segments until usage converges to this target
        /// (temporary overage is allowed).
        /// </summary>
        [Range(1, long.MaxValue)]
        public long MaxBytes { get; set; } = StorageSpoolOptions.DefaultHotSpoolMaxBytes;

        /// <summary>Hot segment durability settings (flush-before-publish).</summary>
        public HotArticleStoreOptions ArticleStore { get; set; } = new();

        /// <summary>
        /// Mandatory NVMe→SATA sealed-segment migration settings.
        /// Startup always validates distinct physical disks and destination usability per JBOD entry.
        /// </summary>
        public HotSegmentMigrationOptions Migration { get; set; } = new();
    }

    /// <summary>One independent JBOD filesystem path.</summary>
    public sealed class StorageJbodSpoolOptions
    {
        /// <summary>JBOD root path (for example <c>E:\</c> or a Linux mount; need not exist at bind time).</summary>
        [Required]
        public string Path { get; set; } = string.Empty;

        /// <summary>
        /// Optional permanent logical volume id (<c>jbod-NNNN</c>). When empty, the slot index
        /// seeds <c>jbod-{index:0000}</c> on first inventory creation.
        /// </summary>
        public string? VolumeId { get; set; }
    }
}

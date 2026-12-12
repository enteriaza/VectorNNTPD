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
        /// <summary>Configuration section name.</summary>
        public const string SectionName = "StorageSpool";

        /// <summary>Default hot-spool logical maximum (1 TiB).</summary>
        public const long DefaultHotSpoolMaxBytes = 1L << 40;

        /// <summary>Default filesystem monitor interval.</summary>
        public static readonly TimeSpan DefaultMonitorInterval = TimeSpan.FromSeconds(5);

        /// <summary>Gets or sets the hot spool configuration.</summary>
        [Required]
        public StorageHotSpoolOptions Hot { get; set; } = new();

        /// <summary>Gets or sets independent JBOD filesystem paths.</summary>
        [Required]
        [MinLength(1)]
        public StorageJbodSpoolOptions[] Jbod { get; set; } = [];

        /// <summary>Gets or sets how often filesystem capacity is refreshed.</summary>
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

        /// <summary>Gets or sets the per-volume outstanding I/O admission limit.</summary>
        public int VolumeIoMaxOutstanding { get; set; } = DefaultVolumeIoMaxOutstanding;

        /// <summary>Gets or sets the recovering-state outstanding I/O admission limit.</summary>
        public int VolumeIoRecoveringMaxOutstanding { get; set; } = DefaultVolumeIoRecoveringMaxOutstanding;

        /// <summary>Gets or sets how many transient failures escalate Suspect to Missing.</summary>
        public int VolumeTransientFailureThreshold { get; set; } = DefaultVolumeTransientFailureThreshold;

        /// <summary>
        /// Gets or sets how many simultaneously unhealthy members imply a controller reset.
        /// </summary>
        public int ControllerCorrelatedLossThreshold { get; set; } = 2;

        /// <summary>Gets or sets max concurrent volume recoveries after a group failure.</summary>
        public int VolumeRecoveryMaxConcurrency { get; set; } = 2;
    }

    /// <summary>Hot-spool directory and logical size cap.</summary>
    public sealed class StorageHotSpoolOptions
    {
        /// <summary>Gets or sets the hot spool directory path (Windows or Linux).</summary>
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
        /// <summary>Gets or sets the JBOD root path (for example <c>E:\</c> or a Linux mount).</summary>
        [Required]
        public string Path { get; set; } = string.Empty;

        /// <summary>
        /// Optional permanent logical volume id (<c>jbod-NNNN</c>). When empty, the slot index
        /// seeds <c>jbod-{index:0000}</c> on first inventory creation.
        /// </summary>
        public string? VolumeId { get; set; }
    }
}

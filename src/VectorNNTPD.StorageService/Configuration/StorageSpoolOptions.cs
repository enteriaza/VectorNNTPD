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
    }

    /// <summary>Hot-spool directory and logical size cap.</summary>
    public sealed class StorageHotSpoolOptions
    {
        /// <summary>Gets or sets the hot spool directory path (Windows or Linux).</summary>
        [Required]
        public string Directory { get; set; } = string.Empty;

        /// <summary>
        /// Gets or sets the logical hot-spool maximum in bytes (default 1 TiB).
        /// This is not the physical disk size.
        /// </summary>
        [Range(1, long.MaxValue)]
        public long MaxBytes { get; set; } = StorageSpoolOptions.DefaultHotSpoolMaxBytes;
    }

    /// <summary>One independent JBOD filesystem path.</summary>
    public sealed class StorageJbodSpoolOptions
    {
        /// <summary>Gets or sets the JBOD root path (for example <c>E:\</c> or a Linux mount).</summary>
        [Required]
        public string Path { get; set; } = string.Empty;
    }
}

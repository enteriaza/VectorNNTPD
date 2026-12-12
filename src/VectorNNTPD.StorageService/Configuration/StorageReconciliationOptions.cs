using System.ComponentModel.DataAnnotations;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Background read-only segment reconciliation under <see cref="SectionName"/>.
    /// </summary>
    /// <remarks>
    /// Discovers discrepancies between SQLite and physical <c>.hsg</c> files without mutating the
    /// authoritative index or segment files (read-only). Does not participate in startup readiness.
    /// Defaults are conservative operator starting points, not measured SATA baselines.
    /// </remarks>
    public sealed class StorageReconciliationOptions
    {
        /// <summary>JSON / options section name bound by the host.</summary>
        public const string SectionName = "StorageReconciliation";

        /// <summary>Default per-JBOD-worker sequential read budget (8 MiB/s).</summary>
        public const long DefaultMaxBytesPerSecond = 8L * 1024 * 1024;

        /// <summary>Default delay after each validated file before the next read.</summary>
        public static readonly TimeSpan DefaultPauseBetweenFiles = TimeSpan.FromMilliseconds(5);

        /// <summary>Default delay when a JBOD root is missing or unreadable.</summary>
        public static readonly TimeSpan DefaultUnavailableBackoff = TimeSpan.FromSeconds(30);

        /// <summary>Default SQLite progress file name under <see cref="ProgressDirectory"/>.</summary>
        public const string DefaultProgressFileName = "reconcile-progress.db";

        /// <summary>
        /// When <see langword="false"/>, the coordinator starts but does not spawn per-volume workers.
        /// </summary>
        /// <value><see langword="true"/> to run reconciliation workers; default <see langword="true"/>.</value>
        public bool Enabled { get; set; } = true;

        /// <summary>
        /// Directory for the sidecar progress database (system volume). Relative paths resolve
        /// against <see cref="AppContext.BaseDirectory"/>. Empty uses <c>StorageSpool:InventoryDirectory</c>.
        /// </summary>
        public string ProgressDirectory { get; set; } = string.Empty;

        /// <summary>Progress SQLite file name within <see cref="ProgressDirectory"/>.</summary>
        [Required]
        public string ProgressFileName { get; set; } = DefaultProgressFileName;

        /// <summary>
        /// Soft sequential read budget <b>per JBOD worker</b> (bytes/second). Zero disables pacing.
        /// Fourteen workers at the default yields a theoretical aggregate of 112 MiB/s; that is not a
        /// measured SATA pool limit and must not be treated as one without hardware evidence.
        /// </summary>
        [Range(0, long.MaxValue)]
        public long MaxBytesPerSecond { get; set; } = DefaultMaxBytesPerSecond;
        /// <summary>Delay after each file validation to yield to foreground I/O.</summary>
        public TimeSpan PauseBetweenFiles { get; set; } = DefaultPauseBetweenFiles;

        /// <summary>Backoff when a JBOD root is missing or unreadable.</summary>
        public TimeSpan UnavailableBackoff { get; set; } = DefaultUnavailableBackoff;

        /// <summary>When true, attempt OS background I/O / thread priority on supported platforms.</summary>
        public bool UseBackgroundThreadPriority { get; set; } = true;

        /// <summary>Maximum consecutive transient I/O failures before the worker enters Paused.</summary>
        [Range(1, 1_000)]
        public int TransientFailureThreshold { get; set; } = 5;
    }
}

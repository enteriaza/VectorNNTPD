using System.ComponentModel.DataAnnotations;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Mandatory NVMe→SATA sealed-segment migration settings under <see cref="StorageHotSpoolOptions"/>.
    /// Concurrency is fixed at one active migration per JBOD entry; there is no enable/disable switch.
    /// Cold destinations are derived from each <see cref="StorageJbodSpoolOptions.Path"/> via
    /// <c>SegmentPathLayout.GetColdSegmentPath</c> (256 hex shards under the JBOD path) — not configured here.
    /// </summary>
    public sealed class HotSegmentMigrationOptions
    {
        /// <summary>Default async copy buffer (4 MiB) sized to run alongside hot ingestion.</summary>
        public const int DefaultCopyBufferBytes = 4 * 1024 * 1024;

        /// <summary>Default idle poll interval when no eligible sealed segment is ready.</summary>
        public static readonly TimeSpan DefaultPollInterval = TimeSpan.FromSeconds(5);

        /// <summary>Default minimum delay after a failed migration attempt before retry.</summary>
        public static readonly TimeSpan DefaultRetryBackoff = TimeSpan.FromSeconds(15);

        /// <summary>Async copy buffer size in bytes (64 KiB–64 MiB; default 4 MiB).</summary>
        /// <value>Default <see cref="DefaultCopyBufferBytes"/>.</value>
        [Range(64 * 1024, 64 * 1024 * 1024)]
        public int CopyBufferBytes { get; set; } = DefaultCopyBufferBytes;

        /// <summary>
        /// When true, <c>Flush(true)</c> the destination before atomic publish.
        /// Default false (copy + rename completion; not durable-media confirmation).
        /// </summary>
        public bool FlushDestinationBeforePublish { get; set; }

        /// <summary>Idle poll interval for workers seeking eligible segments.</summary>
        public TimeSpan PollInterval { get; set; } = DefaultPollInterval;

        /// <summary>Minimum delay after a failed attempt before the same worker retries work.</summary>
        public TimeSpan RetryBackoff { get; set; } = DefaultRetryBackoff;
    }
}

using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Logging;

namespace VectorNNTPD.NumberingService.Configuration
{
    /// <summary>
    /// Host configuration bound from the <see cref="SectionName"/> JSON section.
    /// </summary>
    /// <remarks>
    /// Heartbeat interval (1,000 ms) and Redis TTL (2 seconds) are implementation constants, not JSON settings.
    /// Logging uses Common <see cref="HostLoggingOptions"/> and <see cref="HostFileLogging"/> under
    /// <c>Numbering:Logging</c>.
    /// </remarks>
    public sealed class NumberingOptions : IApplicationLifecycleOptions
    {
        /// <summary>Configuration section name.</summary>
        public const string SectionName = "Numbering";

        /// <summary>
        /// Checkpoint and log root. Relative paths resolve under the application base directory.
        /// </summary>
        public string DataDirectory { get; set; } = "numbering";

        /// <summary>
        /// Ordinary / low-activity reservation size in article numbers.
        /// </summary>
        public ulong RangeSizeOrdinary { get; set; } = 10_000;

        /// <summary>
        /// Moderate-activity reservation size. Must be at least <see cref="RangeSizeOrdinary"/>.
        /// </summary>
        public ulong RangeSizeModerate { get; set; } = 25_000;

        /// <summary>
        /// Busy-activity reservation size. Must be at least <see cref="RangeSizeModerate"/>.
        /// </summary>
        public ulong RangeSizeBusy { get; set; } = 50_000;

        /// <summary>
        /// Very-busy reservation size. Must be at least <see cref="RangeSizeBusy"/>.
        /// </summary>
        public ulong RangeSizeVeryBusy { get; set; } = 100_000;

        /// <summary>
        /// Remaining reserved numbers that trigger asynchronous replenishment.
        /// Must be positive and less than <see cref="RangeSizeOrdinary"/>.
        /// </summary>
        public ulong RangeReplenishThreshold { get; set; } = 2_000;

        /// <summary>
        /// Allocator partition count. Validated range is 1 through 4,096.
        /// </summary>
        public int AllocatorPartitionCount { get; set; } = 256;

        /// <summary>
        /// Checkpoint partition count. Validated range is 1 through 4,096.
        /// </summary>
        public int CheckpointPartitionCount { get; set; } = 256;

        /// <summary>
        /// Interval in milliseconds between durable checkpoint flushes of every active group. Must be at least 1.
        /// </summary>
        public int CheckpointIntervalMs { get; set; } = 1_000;

        /// <summary>
        /// Checkpoint compaction interval in milliseconds. Must be at least 1.
        /// </summary>
        public int CheckpointCompactionIntervalMs { get; set; } = 10_000;

        /// <summary>
        /// Membership-index retention window. <see cref="TimeSpan.Zero"/> retains every committed
        /// identity for the lifetime of the OverviewDB catalogue. A positive finite window is not
        /// a production setting because replay and catalogue membership are unbounded.
        /// Independent of Redis HistoryDB retention.
        /// </summary>
        public TimeSpan IdentityRetention { get; set; } = TimeSpan.Zero;

        /// <summary>
        /// Bloom-filter memory budget in bytes. Must be at least 8 and fit in the Bloom bit array.
        /// The filter occupies this fixed size and does not grow with identity count.
        /// </summary>
        public long BloomFilterMemoryBytes { get; set; } = 536_870_912;

        /// <summary>
        /// Target Bloom-filter false-positive probability. Must be greater than 0 and less than 1.
        /// </summary>
        public double BloomFilterFalsePositiveRate { get; set; } = 0.01;

        /// <summary>
        /// Maximum membership rows deleted by one expiry batch. Must be at least 1.
        /// </summary>
        public int MembershipCleanupBatchSize { get; set; } = 10_000;

        /// <summary>
        /// RabbitMQ consumer prefetch. Must be at least 1.
        /// </summary>
        public ushort Prefetch { get; set; } = 256;

        /// <summary>
        /// Outstanding publisher-confirm window. Validated range is 1 through 128.
        /// </summary>
        public int PublishConfirmWindow { get; set; } = 64;

        /// <summary>
        /// Publisher confirm timeout. Required and must be greater than zero.
        /// Operational JSON value is 5,000 ms.
        /// </summary>
        public TimeSpan? PublishConfirmTimeout { get; set; }

        /// <summary>
        /// Maximum tombstones retained on one live publisher channel.
        /// Required and must be at least 1. Operational JSON value is 256.
        /// </summary>
        public int? PublicationTombstoneLimit { get; set; }

        /// <summary>
        /// Maximum in-flight input batches. The input work channel bound is the larger of this
        /// value and <see cref="Prefetch"/>.
        /// </summary>
        public int MaxInFlight { get; set; } = 1_024;

        /// <summary>
        /// Maximum NMIB body bytes. Required and must be at least the batch header plus CRC trailer.
        /// </summary>
        public int? MaxNmibBodyBytes { get; set; }

        /// <summary>
        /// Maximum NMOB body bytes. Required and must be at least the batch header plus CRC trailer.
        /// </summary>
        public int? MaxNmobBodyBytes { get; set; }

        /// <summary>
        /// Maximum NMCB body bytes. Required and must be at least the batch header plus CRC trailer.
        /// </summary>
        public int? MaxNmcbBodyBytes { get; set; }

        /// <summary>
        /// Maximum records in one outbound batch. Must be at least 1.
        /// </summary>
        public int MaxBatchRecords { get; set; } = 2_048;

        /// <summary>
        /// Outbound linger in milliseconds before a partial batch is published. Zero is allowed.
        /// </summary>
        public int BatchLingerMs { get; set; } = 2;

        /// <summary>
        /// Callback backlog that pauses input consumption. Must be at least 1.
        /// </summary>
        public int CallbackBacklogLimit { get; set; } = 100_000;

        /// <summary>
        /// Owner lease duration in seconds. Lease renewal uses one third of this interval.
        /// </summary>
        public int LeaseSeconds { get; set; } = 15;

        /// <summary>
        /// Common host logging targets bound from <c>Numbering:Logging</c>.
        /// File logs use <see cref="HostFileLogging"/>.
        /// </summary>
        public HostLoggingOptions Logging { get; set; } = new();

        /// <inheritdoc />
        public string ApplicationName { get; set; } = ApplicationJsonConfiguration.EntryAssemblyName;

        /// <inheritdoc />
        public TimeSpan GracefulShutdownTimeout { get; set; } = TimeSpan.FromSeconds(30);

        /// <inheritdoc />
        public TimeSpan? StartupTimeout { get; set; }

        /// <inheritdoc />
        public bool StopHostOnUnexpectedServiceTermination { get; set; } = true;
    }
}

namespace VectorNNTPD.OverviewDbService.Log
{
    /// <summary>
    /// Configuration for one partition append log.
    /// </summary>
    public sealed class AppendLogOptions
    {
        /// <summary>Directory that holds the partition segments.</summary>
        public required string Directory { get; init; }

        /// <summary>Ownership partition identity written into every segment header.</summary>
        public ulong PartitionId { get; init; }

        /// <summary>
        /// Maximum records written before a durable flush.
        /// The default 20,000 is a configurable starting value, not a format constant.
        /// </summary>
        public int MaxPendingRecords { get; init; } = 20_000;

        /// <summary>
        /// Maximum time the writer waits to fill a commit group.
        /// The default 5 ms is a configurable starting value, not a format constant.
        /// </summary>
        public TimeSpan CommitInterval { get; init; } = TimeSpan.FromMilliseconds(5);

        /// <summary>
        /// Maximum segment file size in bytes, including the 64-byte header.
        /// </summary>
        public long MaxSegmentBytes { get; init; } = 256L * 1024 * 1024;

        /// <summary>Clock used for commit-interval waits. Tests may substitute a deterministic clock.</summary>
        public ICommitClock Clock { get; init; } = SystemCommitClock.Instance;

        /// <summary>Durability primitives. Tests may substitute a fault injector.</summary>
        public IDurableStorage Storage { get; init; } = PlatformDurableStorage.Instance;
    }

    /// <summary>
    /// Completes an append only after the covering durable flush succeeds.
    /// </summary>
    public readonly record struct AppendReceipt(ulong LogSeq, ulong SegmentId);
}

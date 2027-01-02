using VectorNNTPD.OverviewDbService.Log;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Catalogue
{
    /// <summary>Configuration for one local ownership partition.</summary>
    public sealed class PartitionOptions
    {
        /// <summary>Partition root that holds the log and sidecars.</summary>
        public required string Directory { get; init; }

        /// <summary>Ownership partition identity written into log segment headers.</summary>
        public ulong PartitionId { get; init; }

        /// <summary>Maximum records the partition writer groups before a durable commit.</summary>
        public int MaxPendingRecords { get; init; } = 20_000;

        /// <summary>Maximum time the partition writer waits to fill a commit group.</summary>
        public TimeSpan CommitInterval { get; init; } = TimeSpan.FromMilliseconds(5);

        /// <summary>Maximum log segment size in bytes.</summary>
        public long MaxSegmentBytes { get; init; } = 256L * 1024 * 1024;

        /// <summary>Maximum admitted but unfinished ingestion batches. Additional producers wait.</summary>
        public int MaxPendingBatches { get; init; } = 64;

        /// <summary>Maximum admitted but unfinished encoded batch bytes. Additional producers wait.</summary>
        public int MaxPendingBytes { get; init; } = 64 * 1024 * 1024;

        /// <summary>Clock used for commit-interval waits.</summary>
        public ICommitClock Clock { get; init; } = SystemCommitClock.Instance;

        /// <summary>Durability primitives.</summary>
        public IDurableStorage Storage { get; init; } = PlatformDurableStorage.Instance;

        /// <summary>Optional benchmark recorder for durable group commits. Production leaves this unset.</summary>
        internal PartitionCommitTrace? CommitTrace { get; init; }

        /// <summary>
        /// Live placement authority. When set, open and durable ingest fail closed unless this process
        /// is the recorded owner at the live generation.
        /// </summary>
        public IOverviewDbPlacementCatalogue? Placement { get; init; }

        /// <summary>
        /// Generation observed when the partition was opened. Ignored when <see cref="Placement"/> is unset.
        /// </summary>
        public ulong Generation { get; init; }
    }
}

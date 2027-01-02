using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>Configuration for one local locator shard store.</summary>
    public sealed class LocatorShardOptions
    {
        /// <summary>OverviewDB data directory. The shard lives under <c>locator/{shardId:x16}/</c>.</summary>
        public required string DataDirectory { get; init; }

        /// <summary>Physical locator shard identity. Stage 2 does not map virtual buckets to this identity.</summary>
        public ulong ShardId { get; init; }

        /// <summary>
        /// Maximum segment file size in bytes, including the 64-byte header.
        /// </summary>
        public long MaxSegmentBytes { get; init; } = 256L * 1024 * 1024;

        /// <summary>Durability primitives. Tests may substitute a fault injector.</summary>
        public IDurableStorage Storage { get; init; } = PlatformDurableStorage.Instance;
    }
}

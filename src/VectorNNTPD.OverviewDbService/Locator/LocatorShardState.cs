namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>Decoded <c>state.ovls</c> recovery sidecar.</summary>
    public sealed class LocatorShardState
    {
        /// <summary>Physical locator shard identity.</summary>
        public ulong ShardId { get; init; }

        /// <summary>Last locator log sequence known to have been durably committed.</summary>
        public ulong LastCommittedLogSeq { get; init; }
    }
}

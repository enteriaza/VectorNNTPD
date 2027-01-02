namespace VectorNNTPD.OverviewDbService.Locator
{
    /// <summary>Decoded OVLL locator segment header.</summary>
    public sealed class LocatorSegmentHeader
    {
        /// <summary>Physical locator shard identity.</summary>
        public ulong ShardId { get; init; }

        /// <summary>Segment identity.</summary>
        public ulong SegmentId { get; init; }

        /// <summary>First implicit log sequence stored in this segment.</summary>
        public ulong FirstLogSeq { get; init; }

        /// <summary>Unix seconds when the segment was created.</summary>
        public ulong CreatedUnix { get; init; }
    }
}

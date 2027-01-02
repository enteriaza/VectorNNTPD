namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>Durable locator-shard movement row.</summary>
    /// <param name="MovementId">Stable movement identity.</param>
    /// <param name="ShardId">Physical shard identity.</param>
    /// <param name="SourceServerId">Owner when the movement started.</param>
    /// <param name="DestinationServerId">Registered destination server.</param>
    /// <param name="SourceGeneration">Source generation recorded at movement start.</param>
    /// <param name="Phase">Durable movement phase.</param>
    /// <param name="SourceLogSeq">Source locator log watermark observed at last catch-up.</param>
    /// <param name="DestinationLogSeq">Destination staging log watermark observed at last catch-up.</param>
    /// <param name="RecordCount">Verified membership-reference count, or zero before verification.</param>
    public sealed record OverviewDbLocatorMovementRecord(
        ulong MovementId,
        ulong ShardId,
        int SourceServerId,
        int DestinationServerId,
        ulong SourceGeneration,
        OverviewDbLocatorMovementPhase Phase,
        ulong SourceLogSeq,
        ulong DestinationLogSeq,
        int RecordCount);
}

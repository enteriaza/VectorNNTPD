namespace VectorNNTPD.OverviewDbService.Logging
{
    /// <summary>Source-generated placement catalogue lifecycle messages. Connection strings are never logged.</summary>
    internal static partial class PlacementLogMessages
    {
        /// <summary>Information: catalogue schema verified and local server registered.</summary>
        [LoggerMessage(
            EventId = 1600,
            Level = LogLevel.Information,
            Message = "OverviewDB placement catalogue ready ServerId={ServerId} SchemaVersion={SchemaVersion}")]
        public static partial void CatalogueReady(ILogger logger, int ServerId, int SchemaVersion);

        /// <summary>Information: locator shard map verified and locally owned shards counted.</summary>
        [LoggerMessage(
            EventId = 1603,
            Level = LogLevel.Information,
            Message = "OverviewDB locator catalogue ready ServerId={ServerId} SchemaVersion={SchemaVersion} ShardCount={ShardCount} OwnedShardCount={OwnedShardCount}")]
        public static partial void LocatorCatalogueReady(
            ILogger logger,
            int ServerId,
            int SchemaVersion,
            int ShardCount,
            int OwnedShardCount);

        /// <summary>Error: catalogue startup failed. Writes remain closed.</summary>
        [LoggerMessage(
            EventId = 1601,
            Level = LogLevel.Error,
            Message = "OverviewDB placement catalogue startup failed")]
        public static partial void CatalogueStartupFailed(ILogger logger, Exception exception);

        /// <summary>Information: replacement Open tail published after drain completion.</summary>
        [LoggerMessage(
            EventId = 1602,
            Level = LogLevel.Information,
            Message = "OverviewDB replacement tail published NewsgroupId={NewsgroupId} PreviousPartitionId={PreviousPartitionId} ReplacementPartitionId={ReplacementPartitionId} ServerId={ServerId} Generation={Generation} GrantLow={GrantLow} GrantHigh={GrantHigh}")]
        public static partial void ReplacementPublished(
            ILogger logger,
            ulong NewsgroupId,
            ulong PreviousPartitionId,
            ulong ReplacementPartitionId,
            int ServerId,
            ulong Generation,
            ulong GrantLow,
            ulong GrantHigh);
    }
}

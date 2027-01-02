namespace VectorNNTPD.OverviewDbService.Logging
{
    /// <summary>Source-generated locator shard and listener diagnostics. Message-IDs are never logged.</summary>
    internal static partial class LocatorLogMessages
    {
        /// <summary>Information: locally owned shard recovered and opened.</summary>
        [LoggerMessage(
            EventId = 1900,
            Level = LogLevel.Information,
            Message = "OverviewDB locator shard opened ShardId={ShardId} Generation={Generation} State={State} ServerId={ServerId}")]
        public static partial void ShardOpened(
            ILogger logger,
            ulong ShardId,
            ulong Generation,
            string State,
            int ServerId);

        /// <summary>Error: locally owned shard marked Unavailable.</summary>
        [LoggerMessage(
            EventId = 1901,
            Level = LogLevel.Error,
            Message = "OverviewDB locator shard unavailable ShardId={ShardId} Generation={Generation} Reason={Reason}")]
        public static partial void ShardUnavailable(ILogger logger, ulong ShardId, ulong Generation, string Reason);

        /// <summary>Warning: locator write or lookup rejected.</summary>
        [LoggerMessage(
            EventId = 1902,
            Level = LogLevel.Warning,
            Message = "OverviewDB locator operation rejected ShardId={ShardId} Reason={Reason}")]
        public static partial void OperationRejected(ILogger logger, ulong ShardId, string Reason);

        /// <summary>Error: locator shard fence lost.</summary>
        [LoggerMessage(
            EventId = 1903,
            Level = LogLevel.Error,
            Message = "OverviewDB locator shard fence lost ShardId={ShardId} Generation={Generation}")]
        public static partial void FenceLost(ILogger logger, ulong ShardId, ulong Generation);

        /// <summary>Information: locator append completed after fence confirmation.</summary>
        [LoggerMessage(
            EventId = 1904,
            Level = LogLevel.Information,
            Message = "OverviewDB locator append completed ShardId={ShardId} Status={Status}")]
        public static partial void AppendCompleted(ILogger logger, ulong ShardId, string Status);

        /// <summary>Information: sibling locator listener bound and serving OVDL UpsertConfirm.</summary>
        [LoggerMessage(
            EventId = 1905,
            Level = LogLevel.Information,
            Message = "OverviewDB locator listener started ListenEndpoint={ListenEndpoint} AdvertisedEndpoint={AdvertisedEndpoint} ServerId={ServerId}")]
        public static partial void ListenerStarted(
            ILogger logger,
            string ListenEndpoint,
            string AdvertisedEndpoint,
            int ServerId);

        /// <summary>Information: sibling locator listener stopped.</summary>
        [LoggerMessage(
            EventId = 1906,
            Level = LogLevel.Information,
            Message = "OverviewDB locator listener stopped ListenEndpoint={ListenEndpoint}")]
        public static partial void ListenerStopped(ILogger logger, string ListenEndpoint);

        /// <summary>Warning: locator connection rejected by the source allow-list.</summary>
        [LoggerMessage(
            EventId = 1907,
            Level = LogLevel.Warning,
            Message = "OverviewDB locator connection rejected Source={Source}")]
        public static partial void ConnectionRejected(ILogger logger, string Source);

        /// <summary>Error: locator listener could not bind.</summary>
        [LoggerMessage(
            EventId = 1908,
            Level = LogLevel.Error,
            Message = "OverviewDB locator listener unavailable ListenEndpoint={ListenEndpoint}")]
        public static partial void ListenerUnavailable(ILogger logger, Exception exception, string ListenEndpoint);

        /// <summary>Error: locator shard host startup failed.</summary>
        [LoggerMessage(
            EventId = 1909,
            Level = LogLevel.Error,
            Message = "OverviewDB locator shard host startup failed")]
        public static partial void HostStartupFailed(ILogger logger, Exception exception);

        /// <summary>Information: one locator RPC completed. Message-IDs are never logged.</summary>
        [LoggerMessage(
            EventId = 1910,
            Level = LogLevel.Information,
            Message = "OverviewDB locator RPC completed ShardId={ShardId} Status={Status} ElapsedMs={ElapsedMs} SuccessCount={SuccessCount} FailureCount={FailureCount}")]
        public static partial void RpcCompleted(
            ILogger logger,
            ulong ShardId,
            byte Status,
            long ElapsedMs,
            long SuccessCount,
            long FailureCount);

        /// <summary>Warning: one locator connection failed or sent a malformed frame.</summary>
        [LoggerMessage(
            EventId = 1911,
            Level = LogLevel.Warning,
            Message = "OverviewDB locator connection failed")]
        public static partial void ConnectionFailed(ILogger logger, Exception exception);

        /// <summary>Information: one locator lookup RPC completed. Message-IDs are never logged.</summary>
        [LoggerMessage(
            EventId = 1912,
            Level = LogLevel.Information,
            Message = "OverviewDB locator lookup completed ShardId={ShardId} Status={Status} MembershipCount={MembershipCount} ElapsedMs={ElapsedMs} SuccessCount={SuccessCount} FailureCount={FailureCount}")]
        public static partial void LookupRpcCompleted(
            ILogger logger,
            ulong ShardId,
            byte Status,
            int MembershipCount,
            long ElapsedMs,
            long SuccessCount,
            long FailureCount);

        /// <summary>Information: one group-less Message-ID resolution completed. Message-IDs are never logged.</summary>
        [LoggerMessage(
            EventId = 1913,
            Level = LogLevel.Information,
            Message = "OverviewDB group-less lookup completed Status={Status} MembershipCount={MembershipCount} ElapsedMs={ElapsedMs} LookupCount={LookupCount} FailureCount={FailureCount}")]
        public static partial void GroupLessLookupCompleted(
            ILogger logger,
            string Status,
            int MembershipCount,
            long ElapsedMs,
            long LookupCount,
            long FailureCount);

        /// <summary>Information: one locator rebuild attempt finished. Message-IDs are never logged.</summary>
        [LoggerMessage(
            EventId = 1914,
            Level = LogLevel.Information,
            Message = "OverviewDB locator rebuild completed ShardId={ShardId} Generation={Generation} Status={Status} PartitionsEnumerated={PartitionsEnumerated} PartitionsVerified={PartitionsVerified} ReferencesReconstructed={ReferencesReconstructed} DuplicateReferences={DuplicateReferences} ElapsedMs={ElapsedMs}")]
        public static partial void RebuildCompleted(
            ILogger logger,
            ulong ShardId,
            ulong Generation,
            string Status,
            int PartitionsEnumerated,
            int PartitionsVerified,
            int ReferencesReconstructed,
            int DuplicateReferences,
            long ElapsedMs);

        /// <summary>Error: locator rebuild failed and the shard remains unavailable.</summary>
        [LoggerMessage(
            EventId = 1915,
            Level = LogLevel.Error,
            Message = "OverviewDB locator rebuild failed ShardId={ShardId} Generation={Generation} Reason={Reason}")]
        public static partial void RebuildFailed(
            ILogger logger,
            ulong ShardId,
            ulong Generation,
            string Reason);

        /// <summary>Information: locator movement phase changed.</summary>
        [LoggerMessage(
            EventId = 1916,
            Level = LogLevel.Information,
            Message = "OverviewDB locator movement ShardId={ShardId} MovementId={MovementId} Phase={Phase} DestinationServerId={DestinationServerId} Records={Records}")]
        public static partial void MovePhase(
            ILogger logger,
            ulong ShardId,
            ulong MovementId,
            string Phase,
            int DestinationServerId,
            int Records);

        /// <summary>Information: locator movement finished.</summary>
        [LoggerMessage(
            EventId = 1917,
            Level = LogLevel.Information,
            Message = "OverviewDB locator movement finished ShardId={ShardId} MovementId={MovementId} Status={Status} ElapsedMs={ElapsedMs}")]
        public static partial void MoveFinished(
            ILogger logger,
            ulong ShardId,
            ulong MovementId,
            string Status,
            long ElapsedMs);

        /// <summary>Error: locator movement failed and the shard remains unavailable or restored before switch.</summary>
        [LoggerMessage(
            EventId = 1918,
            Level = LogLevel.Error,
            Message = "OverviewDB locator movement failed ShardId={ShardId} MovementId={MovementId} Reason={Reason}")]
        public static partial void MoveFailed(
            ILogger logger,
            ulong ShardId,
            ulong MovementId,
            string Reason);
    }
}

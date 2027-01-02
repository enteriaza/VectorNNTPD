using Microsoft.Extensions.Logging;

namespace VectorNNTPD.OverviewDbService.Logging
{
    /// <summary>Source-generated membership RPC diagnostics. Article bodies are never logged.</summary>
    internal static partial class MembershipLogMessages
    {
        /// <summary>Information: membership listener bound to the catalogue endpoint.</summary>
        [LoggerMessage(
            EventId = 1800,
            Level = LogLevel.Information,
            Message = "OverviewDB membership listener started Endpoint={Endpoint} ServerId={ServerId}")]
        public static partial void ListenerStarted(ILogger logger, string Endpoint, int ServerId);

        /// <summary>Information: membership listener stopped.</summary>
        [LoggerMessage(
            EventId = 1801,
            Level = LogLevel.Information,
            Message = "OverviewDB membership listener stopped Endpoint={Endpoint}")]
        public static partial void ListenerStopped(ILogger logger, string Endpoint);

        /// <summary>Information: one membership request completed. Status distinguishes lookup and durable publish outcomes.</summary>
        [LoggerMessage(
            EventId = 1802,
            Level = LogLevel.Information,
            Message = "OverviewDB membership request Operation={Operation} MessageId={MessageId} Newsgroup={Newsgroup} PartitionId={PartitionId} ServerId={ServerId} Generation={Generation} ArticleNumber={ArticleNumber} ProducerSeq={ProducerSeq} Status={Status} ElapsedMs={ElapsedMs}")]
        public static partial void RequestCompleted(
            ILogger logger,
            byte Operation,
            string MessageId,
            string Newsgroup,
            ulong PartitionId,
            int ServerId,
            ulong Generation,
            ulong ArticleNumber,
            ulong ProducerSeq,
            byte Status,
            long ElapsedMs);

        /// <summary>Warning: one membership request failed before a classified response.</summary>
        [LoggerMessage(
            EventId = 1803,
            Level = LogLevel.Warning,
            Message = "OverviewDB membership request failed Operation={Operation} MessageId={MessageId} PartitionId={PartitionId} Generation={Generation}")]
        public static partial void RequestFailed(
            ILogger logger,
            Exception exception,
            byte Operation,
            string MessageId,
            ulong PartitionId,
            ulong Generation);

        /// <summary>Warning: accepted membership connection failed.</summary>
        [LoggerMessage(
            EventId = 1804,
            Level = LogLevel.Warning,
            Message = "OverviewDB membership connection failed")]
        public static partial void ConnectionFailed(ILogger logger, Exception exception);

        /// <summary>Error: membership listener could not bind the catalogue endpoint.</summary>
        [LoggerMessage(
            EventId = 1805,
            Level = LogLevel.Error,
            Message = "OverviewDB membership listener unavailable Endpoint={Endpoint}")]
        public static partial void ListenerUnavailable(ILogger logger, Exception exception, string Endpoint);

        /// <summary>Information: sealed-tail drain evaluation after a durable membership commit.</summary>
        [LoggerMessage(
            EventId = 1807,
            Level = LogLevel.Information,
            Message = "OverviewDB sealed drain PartitionId={PartitionId} ServerId={ServerId} Generation={Generation} SealBoundary={SealBoundary} DrainState={DrainState} Evaluation={Evaluation} ProducerSeq={ProducerSeq} LastAssignedSeq={LastAssignedSeq} LastCommittedSeq={LastCommittedSeq} RemainingGrant={RemainingGrant} FailureReason={FailureReason}")]
        public static partial void DrainEvaluated(
            ILogger logger,
            ulong PartitionId,
            int ServerId,
            ulong Generation,
            ulong SealBoundary,
            string DrainState,
            string Evaluation,
            ulong ProducerSeq,
            ulong LastAssignedSeq,
            ulong LastCommittedSeq,
            ulong RemainingGrant,
            string FailureReason);

        /// <summary>Warning: ingest rejected because sealed-tail drain is already complete.</summary>
        [LoggerMessage(
            EventId = 1808,
            Level = LogLevel.Warning,
            Message = "OverviewDB post-drain ingest rejected PartitionId={PartitionId} ServerId={ServerId} Generation={Generation} ProducerId={ProducerId} ProducerSeq={ProducerSeq}")]
        public static partial void DrainRejected(
            ILogger logger,
            ulong PartitionId,
            int ServerId,
            ulong Generation,
            ulong ProducerId,
            ulong ProducerSeq);

        /// <summary>Warning: membership connection rejected by the source allow-list.</summary>
        [LoggerMessage(
            EventId = 1806,
            Level = LogLevel.Warning,
            Message = "OverviewDB membership connection rejected Source={Source}")]
        public static partial void ConnectionRejected(ILogger logger, string Source);

        /// <summary>Error: NumberingService NMOB ingest failed and the delivery was negatively acknowledged.</summary>
        [LoggerMessage(
            EventId = 1809,
            Level = LogLevel.Error,
            Message = "OverviewDB numbering membership consume failed")]
        public static partial void NumberingConsumeFailed(ILogger logger, Exception exception);
    }
}

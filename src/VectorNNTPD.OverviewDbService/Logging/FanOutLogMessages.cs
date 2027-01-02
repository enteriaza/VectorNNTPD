using Microsoft.Extensions.Logging;

namespace VectorNNTPD.OverviewDbService.Logging
{
    /// <summary>Source-generated multi-group fan-out diagnostics. Article bodies are never logged.</summary>
    internal static partial class FanOutLogMessages
    {
        /// <summary>Information: one membership reached a durable or already-present state.</summary>
        [LoggerMessage(
            EventId = 1700,
            Level = LogLevel.Information,
            Message = "OverviewDB membership published MessageId={MessageId} Newsgroup={Newsgroup} PartitionId={PartitionId} ServerId={ServerId} ArticleNumber={ArticleNumber} ProducerSeq={ProducerSeq} State={State}")]
        public static partial void MembershipPublished(
            ILogger logger,
            string MessageId,
            string Newsgroup,
            ulong PartitionId,
            int ServerId,
            ulong ArticleNumber,
            ulong ProducerSeq,
            string State);

        /// <summary>Warning: one membership failed and remains retryable.</summary>
        [LoggerMessage(
            EventId = 1701,
            Level = LogLevel.Warning,
            Message = "OverviewDB membership publication failed MessageId={MessageId} Newsgroup={Newsgroup} PartitionId={PartitionId} ServerId={ServerId} Reason={Reason}")]
        public static partial void MembershipFailed(
            ILogger logger,
            string MessageId,
            string Newsgroup,
            ulong PartitionId,
            int ServerId,
            string Reason);

        /// <summary>Information: logical publication finished with a partial or complete membership set.</summary>
        [LoggerMessage(
            EventId = 1702,
            Level = LogLevel.Information,
            Message = "OverviewDB fan-out completed MessageId={MessageId} MembershipCount={MembershipCount} AllDurable={AllDurable}")]
        public static partial void FanOutCompleted(
            ILogger logger,
            string MessageId,
            int MembershipCount,
            bool AllDurable);
    }
}

using Microsoft.Extensions.Logging;

namespace VectorNNTPD.TransitService.ArticleIngestion.OverviewDb
{
    /// <summary>Source-generated OverviewDB publisher-pool log messages.</summary>
    internal static partial class OverviewDbPublisherPoolLogMessages
    {
        [LoggerMessage(
            EventId = 2110,
            Level = LogLevel.Information,
            Message = "OverviewDB publisher pool starting (min={MinWorkers}, max={MaxWorkers}, publishConcurrency={PublishConcurrency})")]
        public static partial void PoolStarting(
            ILogger logger,
            int MinWorkers,
            int MaxWorkers,
            int PublishConcurrency);

        [LoggerMessage(
            EventId = 2111,
            Level = LogLevel.Information,
            Message = "OverviewDB publisher pool stopped (workers={Workers})")]
        public static partial void PoolStopped(ILogger logger, int Workers);

        [LoggerMessage(
            EventId = 2112,
            Level = LogLevel.Information,
            Message = "OverviewDB publisher pool scaled up to {Workers} (pressure={Pressure:F3})")]
        public static partial void ScaledUp(ILogger logger, int Workers, double Pressure);

        [LoggerMessage(
            EventId = 2113,
            Level = LogLevel.Information,
            Message = "OverviewDB publisher pool scaled down to {Workers} (pressure={Pressure:F3})")]
        public static partial void ScaledDown(ILogger logger, int Workers, double Pressure);

        [LoggerMessage(
            EventId = 2114,
            Level = LogLevel.Error,
            Message = "OverviewDB publisher worker faulted")]
        public static partial void WorkerFaulted(ILogger logger, Exception exception);

        /// <summary>Information: one frozen membership's durable publication state. Article bodies are never logged.</summary>
        [LoggerMessage(
            EventId = 2115,
            Level = LogLevel.Information,
            Message = "OverviewDB membership journal ProducerId={ProducerId} LogicalSeq={LogicalSeq} MessageId={MessageId} Newsgroup={Newsgroup} PartitionId={PartitionId} ServerId={ServerId} Generation={Generation} ArticleNumber={ArticleNumber} ProducerSeq={ProducerSeq} State={State} RetryCount={RetryCount} LastFailure={LastFailure} Complete={Complete}")]
        public static partial void MembershipState(
            ILogger logger,
            ulong ProducerId,
            ulong LogicalSeq,
            string MessageId,
            string Newsgroup,
            ulong PartitionId,
            int ServerId,
            ulong Generation,
            ulong ArticleNumber,
            ulong ProducerSeq,
            string State,
            int RetryCount,
            string LastFailure,
            bool Complete);
    }
}

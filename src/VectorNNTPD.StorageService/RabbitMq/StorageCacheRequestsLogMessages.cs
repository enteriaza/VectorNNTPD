namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>Source-generated StorageService <c>cache.requests</c> consumer log messages.</summary>
    internal static partial class StorageCacheRequestsLogMessages
    {
        [LoggerMessage(
            EventId = 2950,
            Level = LogLevel.Information,
            Message = "cache exchange declared (exchange={Exchange} type={ExchangeType})")]
        public static partial void ExchangeDeclared(ILogger logger, string Exchange, string ExchangeType);

        [LoggerMessage(
            EventId = 2951,
            Level = LogLevel.Information,
            Message = "cache shared queue declared (queue={Queue} queueType={QueueType} hostCount={HostCount})")]
        public static partial void QueueDeclared(ILogger logger, string Queue, string QueueType, int HostCount);

        [LoggerMessage(
            EventId = 2952,
            Level = LogLevel.Information,
            Message = "cache shared queue bound (queue={Queue} exchange={Exchange})")]
        public static partial void QueueBound(ILogger logger, string Queue, string Exchange);

        [LoggerMessage(
            EventId = 2953,
            Level = LogLevel.Information,
            Message = "cache shared-queue consumer started (queue={Queue} workers={WorkerCount} prefetch={Prefetch})")]
        public static partial void ConsumerStarted(ILogger logger, string Queue, int WorkerCount, int Prefetch);

        [LoggerMessage(
            EventId = 2954,
            Level = LogLevel.Information,
            Message = "cache shared-queue consumer stopping (queue={Queue})")]
        public static partial void ConsumerStopping(ILogger logger, string Queue);

        [LoggerMessage(
            EventId = 2955,
            Level = LogLevel.Information,
            Message = "cache shared-queue consumer stopped (queue={Queue})")]
        public static partial void ConsumerStopped(ILogger logger, string Queue);

        [LoggerMessage(
            EventId = 2956,
            Level = LogLevel.Debug,
            Message = "cache.requests request received (correlationId={CorrelationId} requestId={RequestId})")]
        public static partial void RequestReceived(ILogger logger, string? CorrelationId, string? RequestId);

        [LoggerMessage(
            EventId = 2957,
            Level = LogLevel.Debug,
            Message = "cache.requests request rejected (reason={Reason})")]
        public static partial void RequestRejected(ILogger logger, string Reason);

        [LoggerMessage(
            EventId = 2958,
            Level = LogLevel.Debug,
            Message = "cache.requests delivery acknowledged (deliveryTag={DeliveryTag} correlationId={CorrelationId})")]
        public static partial void DeliveryAcknowledged(ILogger logger, ulong DeliveryTag, string? CorrelationId);

        [LoggerMessage(
            EventId = 2959,
            Level = LogLevel.Debug,
            Message = "cache.requests miss acknowledged without reply (requestId={RequestId} correlationId={CorrelationId})")]
        public static partial void RequestMiss(ILogger logger, Guid RequestId, string? CorrelationId);

        [LoggerMessage(
            EventId = 2960,
            Level = LogLevel.Debug,
            Message = "cache.requests positive reply published (requestId={RequestId} correlationId={CorrelationId} fqdn={Fqdn} ListenerPort={ListenerPort})")]
        public static partial void ReplyPublished(
            ILogger logger,
            Guid RequestId,
            string? CorrelationId,
            string Fqdn,
            int ListenerPort);

        [LoggerMessage(
            EventId = 2961,
            Level = LogLevel.Warning,
            Message = "cache.requests worker failed (worker={WorkerIndex} queue={Queue})")]
        public static partial void WorkerFailed(ILogger logger, Exception exception, int WorkerIndex, string Queue);

        [LoggerMessage(
            EventId = 2965,
            Level = LogLevel.Warning,
            Message = "cache.requests reply publish failed (requestId={RequestId} correlationId={CorrelationId} replyTo={ReplyTo})")]
        public static partial void ReplyPublishFailed(
            ILogger logger,
            Exception exception,
            Guid RequestId,
            string? CorrelationId,
            string? ReplyTo);

        [LoggerMessage(
            EventId = 2966,
            Level = LogLevel.Warning,
            Message = "cache.requests reply unroutable — terminal NACK without requeue (requestId={RequestId} correlationId={CorrelationId} replyTo={ReplyTo})")]
        public static partial void ReplyUnroutableTerminal(
            ILogger logger,
            Exception exception,
            Guid RequestId,
            string? CorrelationId,
            string? ReplyTo);

        [LoggerMessage(
            EventId = 2962,
            Level = LogLevel.Information,
            Message = "cache shared-queue consumers reattached after connection replacement (generation={Generation} queue={Queue})")]
        public static partial void ConsumersReattached(ILogger logger, long Generation, string Queue);

        [LoggerMessage(
            EventId = 2963,
            Level = LogLevel.Warning,
            Message = "cache shared-queue consumer reattach failed (generation={Generation} queue={Queue})")]
        public static partial void ConsumersReattachFailed(ILogger logger, Exception exception, long Generation, string Queue);

        [LoggerMessage(
            EventId = 2964,
            Level = LogLevel.Warning,
            Message = "cache shared-queue rejected delivery from unexpected exchange (exchange={Exchange} deliveryTag={DeliveryTag})")]
        public static partial void UnknownExchangeRejected(ILogger logger, string Exchange, ulong DeliveryTag);
    }
}

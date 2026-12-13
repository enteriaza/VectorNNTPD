namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// Source-generated StorageService shared-cache consumer log messages (<c>cache.requests</c> path
    /// and exclusive <c>cache.{fqdn}</c> lifecycle). Never logs credentials or article payloads.
    /// Emission is subject to logger filtering.
    /// </summary>
    internal static partial class StorageCacheRequestsLogMessages
    {
        /// <summary>Logs event 2950 (information): a cache fanout exchange was declared.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Exchange">Declared exchange name.</param>
        /// <param name="ExchangeType">AMQP exchange type (fanout).</param>
        [LoggerMessage(
            EventId = 2950,
            Level = LogLevel.Information,
            Message = "cache exchange declared (exchange={Exchange} type={ExchangeType})")]
        public static partial void ExchangeDeclared(ILogger logger, string Exchange, string ExchangeType);

        /// <summary>Logs event 2951 (information): the exclusive per-instance queue was declared.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Queue">Exclusive <c>cache.{fqdn}</c> queue name.</param>
        /// <param name="QueueType">Broker queue type (classic).</param>
        /// <param name="HostCount">Configured RabbitMQ host count at declare time.</param>
        [LoggerMessage(
            EventId = 2951,
            Level = LogLevel.Information,
            Message = "cache shared queue declared (queue={Queue} queueType={QueueType} hostCount={HostCount})")]
        public static partial void QueueDeclared(ILogger logger, string Queue, string QueueType, int HostCount);

        /// <summary>Logs event 2952 (information): the exclusive queue was bound to a cache exchange.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Queue">Exclusive queue name.</param>
        /// <param name="Exchange">Bound exchange name.</param>
        [LoggerMessage(
            EventId = 2952,
            Level = LogLevel.Information,
            Message = "cache shared queue bound (queue={Queue} exchange={Exchange})")]
        public static partial void QueueBound(ILogger logger, string Queue, string Exchange);

        /// <summary>Logs event 2953 (information): shared-queue consumers started.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Queue">Exclusive queue being consumed.</param>
        /// <param name="WorkerCount">Number of workers started.</param>
        /// <param name="Prefetch">Per-worker BasicQoS prefetch.</param>
        [LoggerMessage(
            EventId = 2953,
            Level = LogLevel.Information,
            Message = "cache shared-queue consumer started (queue={Queue} workers={WorkerCount} prefetch={Prefetch})")]
        public static partial void ConsumerStarted(ILogger logger, string Queue, int WorkerCount, int Prefetch);

        /// <summary>Logs event 2954 (information): shared-queue consumer stop began.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Queue">Exclusive queue being stopped.</param>
        [LoggerMessage(
            EventId = 2954,
            Level = LogLevel.Information,
            Message = "cache shared-queue consumer stopping (queue={Queue})")]
        public static partial void ConsumerStopping(ILogger logger, string Queue);

        /// <summary>Logs event 2955 (information): shared-queue consumer stop completed.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Queue">Exclusive queue that stopped.</param>
        [LoggerMessage(
            EventId = 2955,
            Level = LogLevel.Information,
            Message = "cache shared-queue consumer stopped (queue={Queue})")]
        public static partial void ConsumerStopped(ILogger logger, string Queue);

        /// <summary>Logs event 2956 (debug): a <c>cache.requests</c> delivery was accepted for processing.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="CorrelationId">AMQP correlation id when present.</param>
        /// <param name="RequestId">Request-id header when present.</param>
        [LoggerMessage(
            EventId = 2956,
            Level = LogLevel.Debug,
            Message = "cache.requests request received (correlationId={CorrelationId} requestId={RequestId})")]
        public static partial void RequestReceived(ILogger logger, string? CorrelationId, string? RequestId);

        /// <summary>Logs event 2957 (debug): a request was rejected (parse/validation) and ACK'd without reply.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Reason">Non-secret rejection reason.</param>
        [LoggerMessage(
            EventId = 2957,
            Level = LogLevel.Debug,
            Message = "cache.requests request rejected (reason={Reason})")]
        public static partial void RequestRejected(ILogger logger, string Reason);

        /// <summary>Logs event 2958 (debug): a delivery was ACK'd after handling.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="DeliveryTag">AMQP delivery tag that was acknowledged.</param>
        /// <param name="CorrelationId">AMQP correlation id when present.</param>
        [LoggerMessage(
            EventId = 2958,
            Level = LogLevel.Debug,
            Message = "cache.requests delivery acknowledged (deliveryTag={DeliveryTag} correlationId={CorrelationId})")]
        public static partial void DeliveryAcknowledged(ILogger logger, ulong DeliveryTag, string? CorrelationId);

        /// <summary>
        /// Logs event 2959 (debug): silence-on-miss ACK (not ready, not in RAM published index, or miss).
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="RequestId">Parsed lookup request id.</param>
        /// <param name="CorrelationId">AMQP correlation id when present.</param>
        [LoggerMessage(
            EventId = 2959,
            Level = LogLevel.Debug,
            Message = "cache.requests miss acknowledged without reply (requestId={RequestId} correlationId={CorrelationId})")]
        public static partial void RequestMiss(ILogger logger, Guid RequestId, string? CorrelationId);

        /// <summary>Logs event 2960 (debug): a mandatory positive reply was confirmed published.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="RequestId">Lookup request id echoed in the reply.</param>
        /// <param name="CorrelationId">AMQP correlation id used on the reply.</param>
        /// <param name="Fqdn">This StorageService FQDN advertised in the reply.</param>
        /// <param name="ListenerPort">TLS feed listen port advertised in the reply.</param>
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

        /// <summary>Logs event 2961 (warning): a shared-queue worker faulted.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="exception">Fault exception.</param>
        /// <param name="WorkerIndex">Zero-based worker index.</param>
        /// <param name="Queue">Exclusive queue the worker was consuming.</param>
        [LoggerMessage(
            EventId = 2961,
            Level = LogLevel.Warning,
            Message = "cache.requests worker failed (worker={WorkerIndex} queue={Queue})")]
        public static partial void WorkerFailed(ILogger logger, Exception exception, int WorkerIndex, string Queue);

        /// <summary>
        /// Logs event 2969 (warning): mandatory reply publish failed with an uncertain/transient error
        /// (delivery NACK'd with requeue).
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="exception">Publish failure exception.</param>
        /// <param name="RequestId">Lookup request id.</param>
        /// <param name="CorrelationId">AMQP correlation id when present.</param>
        /// <param name="ReplyTo">AMQP ReplyTo queue that was targeted.</param>
        [LoggerMessage(
            EventId = 2969,
            Level = LogLevel.Warning,
            Message = "cache.requests reply publish failed (requestId={RequestId} correlationId={CorrelationId} replyTo={ReplyTo})")]
        public static partial void ReplyPublishFailed(
            ILogger logger,
            Exception exception,
            Guid RequestId,
            string? CorrelationId,
            string? ReplyTo);

        /// <summary>
        /// Logs event 2966 (warning): mandatory reply was confirmed unroutable; delivery NACK'd without
        /// requeue (terminal discard; no DLX on <c>cache.{fqdn}</c>).
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="exception">Unroutable publication exception.</param>
        /// <param name="RequestId">Lookup request id.</param>
        /// <param name="CorrelationId">AMQP correlation id when present.</param>
        /// <param name="ReplyTo">AMQP ReplyTo queue that returned unroutable.</param>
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

        /// <summary>Logs event 2962 (information): consumers reattached after connection replacement.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Generation">New RabbitMQ connection generation.</param>
        /// <param name="Queue">Exclusive queue redeclared and consumed.</param>
        [LoggerMessage(
            EventId = 2962,
            Level = LogLevel.Information,
            Message = "cache shared-queue consumers reattached after connection replacement (generation={Generation} queue={Queue})")]
        public static partial void ConsumersReattached(ILogger logger, long Generation, string Queue);

        /// <summary>Logs event 2963 (warning): consumer reattach after connection replacement failed.</summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="exception">Reattach failure exception.</param>
        /// <param name="Generation">Connection generation that failed reattach.</param>
        /// <param name="Queue">Exclusive queue that was being reattached.</param>
        [LoggerMessage(
            EventId = 2963,
            Level = LogLevel.Warning,
            Message = "cache shared-queue consumer reattach failed (generation={Generation} queue={Queue})")]
        public static partial void ConsumersReattachFailed(ILogger logger, Exception exception, long Generation, string Queue);

        /// <summary>
        /// Logs event 2964 (warning): a delivery arrived from an unexpected exchange and was ACK-dropped.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Exchange">Unexpected exchange name (may be empty).</param>
        /// <param name="DeliveryTag">AMQP delivery tag that was ACK'd.</param>
        [LoggerMessage(
            EventId = 2964,
            Level = LogLevel.Warning,
            Message = "cache shared-queue rejected delivery from unexpected exchange (exchange={Exchange} deliveryTag={DeliveryTag})")]
        public static partial void UnknownExchangeRejected(ILogger logger, string Exchange, ulong DeliveryTag);

        /// <summary>
        /// Logs event 2965 (warning): reattach did not quiesce within the shutdown budget; stop continues
        /// with the live fence held so a late completion cannot publish workers.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="Queue">Exclusive queue name.</param>
        /// <param name="BudgetMilliseconds">Shutdown budget applied to reattach quiescence.</param>
        [LoggerMessage(
            EventId = 2965,
            Level = LogLevel.Warning,
            Message = "cache shared-queue reattach did not quiesce within shutdown budget (queue={Queue} budgetMs={BudgetMilliseconds}); continuing stop with live fence held")]
        public static partial void ConsumersReattachQuiesceBudgetExceeded(
            ILogger logger,
            string Queue,
            long BudgetMilliseconds);

        /// <summary>
        /// Logs event 2968 (warning): publisher-confirm wait timed out; publication outcome is uncertain
        /// and the delivery is NACK'd with requeue.
        /// </summary>
        /// <param name="logger">Logger that receives the event.</param>
        /// <param name="RequestId">Lookup request id.</param>
        /// <param name="CorrelationId">AMQP correlation id when present.</param>
        /// <param name="ReplyTo">AMQP ReplyTo queue that was targeted.</param>
        /// <param name="TimeoutMilliseconds">Configured confirm timeout that elapsed.</param>
        [LoggerMessage(
            EventId = 2968,
            Level = LogLevel.Warning,
            Message = "cache.requests reply publish confirm timed out (requestId={RequestId} correlationId={CorrelationId} replyTo={ReplyTo} timeoutMs={TimeoutMilliseconds}); NACK with requeue")]
        public static partial void ReplyPublishConfirmTimedOut(
            ILogger logger,
            Guid RequestId,
            string? CorrelationId,
            string? ReplyTo,
            long TimeoutMilliseconds);
    }
}

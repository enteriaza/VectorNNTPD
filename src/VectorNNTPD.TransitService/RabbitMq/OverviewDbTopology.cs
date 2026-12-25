namespace VectorNNTPD.TransitService.RabbitMq
{
    /// <summary>
    /// Broker topology for the one-way OverviewDB ingest handoff.
    /// </summary>
    /// <remarks>
    /// Publishes through the default exchange with routing key
    /// <see cref="QueueName"/>. No dedicated exchange, bind, reply queue, or RPC
    /// topology is declared.
    /// </remarks>
    internal static class OverviewDbTopology
    {
        /// <summary>
        /// Durable quorum queue consumed independently by OverviewDB.
        /// </summary>
        /// <remarks>
        /// Declared with <c>x-queue-type=quorum</c>. Per-message AMQP expiration is
        /// supported on the current broker; there is no queue-wide <c>x-message-ttl</c>.
        /// </remarks>
        internal const string QueueName = "overviewdb.queue";

        /// <summary>Default-exchange routing key; equal to <see cref="QueueName"/>.</summary>
        internal const string RoutingKey = QueueName;

        /// <summary>AMQP default exchange (empty name).</summary>
        internal const string DefaultExchange = "";

        /// <summary>Broker argument that selects the RabbitMQ queue type.</summary>
        internal const string QueueTypeArgumentName = RabbitMqArticleRetrievalEndpoints.QueueTypeArgumentName;

        /// <summary>Required queue type for the OverviewDB ingest queue.</summary>
        internal const string QuorumQueueType = RabbitMqArticleRetrievalEndpoints.QuorumQueueType;

        /// <summary>Queue arguments applied during declaration.</summary>
        internal static IReadOnlyDictionary<string, object?> QueueArguments { get; } =
            new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [QueueTypeArgumentName] = QuorumQueueType,
            };

        /// <summary>
        /// Empty expiration. OverviewDB handoffs omit AMQP expiration so a consumer
        /// outage cannot discard queued submissions.
        /// </summary>
        internal const string ExpirationMilliseconds = "";

        /// <summary>
        /// AMQP mandatory flag. Unroutable publications are returned to the publisher
        /// instead of being confirmed and dropped.
        /// </summary>
        internal const bool Mandatory = true;
    }
}

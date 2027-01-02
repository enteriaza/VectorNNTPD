namespace VectorNNTPD.OverviewDbService.RabbitMq
{
    /// <summary>
    /// Broker topology for the existing ReaderService and TransitService OverviewDB handoff.
    /// </summary>
    /// <remarks>
    /// <para>
    /// Publishers send through the AMQP default exchange with routing key
    /// <see cref="QueueName"/>. The default exchange delivers each publication to the
    /// queue whose name equals that routing key. No dedicated exchange, explicit binding,
    /// reply queue, or RPC topology is part of this contract.
    /// </para>
    /// <para>
    /// These values match the duplicated Reader and Transit <c>OverviewDbTopology</c>
    /// declarations. Common does not own application topology. OverviewDB must declare
    /// the queue with exactly these arguments so an existing publisher-created queue
    /// remains compatible.
    /// </para>
    /// </remarks>
    internal static class OverviewDbTopology
    {
        /// <summary>
        /// Durable quorum queue used by the OverviewDB ingest handoff.
        /// </summary>
        /// <remarks>
        /// Declared with <c>x-queue-type=quorum</c>. Per-message AMQP expiration is
        /// a publisher property; there is no queue-wide <c>x-message-ttl</c>.
        /// </remarks>
        internal const string QueueName = "overviewdb.queue";

        /// <summary>Default-exchange routing key; equal to <see cref="QueueName"/>.</summary>
        internal const string RoutingKey = QueueName;

        /// <summary>AMQP default exchange (empty name).</summary>
        internal const string DefaultExchange = "";

        /// <summary>Broker argument that selects the RabbitMQ queue type.</summary>
        internal const string QueueTypeArgumentName = "x-queue-type";

        /// <summary>Required queue type for the OverviewDB ingest queue.</summary>
        internal const string QuorumQueueType = "quorum";

        /// <summary>Queue arguments applied during declaration.</summary>
        /// <remarks>
        /// The dictionary contains only <see cref="QueueTypeArgumentName"/>. It does not
        /// include <c>x-max-length</c>, <c>x-message-ttl</c>, or dead-letter arguments.
        /// </remarks>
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
        /// AMQP mandatory flag used by the existing publishers. Unroutable publications
        /// are returned to the publisher instead of being confirmed and dropped.
        /// </summary>
        internal const bool Mandatory = true;

        /// <summary>Durable queue declaration flag used by Reader and Transit.</summary>
        internal const bool QueueDurable = true;

        /// <summary>Exclusive queue declaration flag used by Reader and Transit.</summary>
        internal const bool QueueExclusive = false;

        /// <summary>Auto-delete queue declaration flag used by Reader and Transit.</summary>
        internal const bool QueueAutoDelete = false;
    }
}

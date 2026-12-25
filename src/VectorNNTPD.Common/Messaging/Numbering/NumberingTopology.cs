namespace VectorNNTPD.Common.Messaging.Numbering
{
    /// <summary>
    /// Numbering RabbitMQ topology names and queue arguments shared by producers, NumberingService, and OverviewDB.
    /// </summary>
    /// <remarks>
    /// Common owns the connection. Each host declares the entities it publishes or consumes.
    /// Declaration is idempotent. Existing incompatible entities fail closed.
    /// </remarks>
    internal static class NumberingTopology
    {
        /// <summary>Direct exchange for numbering input, membership, callback, and snapshot traffic.</summary>
        internal const string Exchange = "numbering.exchange";

        /// <summary>Quorum input queue bound to <see cref="Exchange"/>. Rejected messages dead-letter to <see cref="DeadLetterQueue"/>.</summary>
        internal const string InputQueue = "numbering.input";

        /// <summary>Quorum queue that receives numbered NMOB membership batches for OverviewDB.</summary>
        internal const string OverviewDbInputQueue = "overviewdb.numbering.input";

        /// <summary>Quorum queue that receives OverviewDB NMCB callbacks.</summary>
        internal const string CallbackQueue = "numbering.callback";

        /// <summary>Quorum queue that receives NMSR group-snapshot requests.</summary>
        internal const string SnapshotQueue = "overviewdb.numbering.snapshot";

        /// <summary>Dead-letter exchange for numbering input.</summary>
        internal const string DeadLetterExchange = "numbering.dlx";

        /// <summary>Dead-letter queue bound to <see cref="DeadLetterExchange"/>.</summary>
        internal const string DeadLetterQueue = "numbering.dlq";

        /// <summary>AMQP argument name that selects the queue type.</summary>
        internal const string QueueTypeArgumentName = "x-queue-type";

        /// <summary>Quorum queue type value.</summary>
        internal const string QuorumQueueType = "quorum";

        /// <summary>AMQP argument that names the dead-letter exchange.</summary>
        internal const string DeadLetterExchangeArgument = "x-dead-letter-exchange";

        /// <summary>AMQP argument that names the dead-letter routing key.</summary>
        internal const string DeadLetterRoutingKeyArgument = "x-dead-letter-routing-key";

        /// <summary>Queue arguments for quorum queues without dead-lettering.</summary>
        internal static IReadOnlyDictionary<string, object?> QuorumArguments { get; } =
            new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [QueueTypeArgumentName] = QuorumQueueType,
            };

        /// <summary>Queue arguments for the numbering input queue, including dead-letter routing.</summary>
        internal static IReadOnlyDictionary<string, object?> InputQueueArguments { get; } =
            new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [QueueTypeArgumentName] = QuorumQueueType,
                [DeadLetterExchangeArgument] = DeadLetterExchange,
                [DeadLetterRoutingKeyArgument] = DeadLetterQueue,
            };
    }
}

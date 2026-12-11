using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// Interim <c>cache.requests</c> delivery handler: receive, log, and ACK. No RPC reply.
    /// </summary>
    /// <remarks>
    /// Consumption and RPC response publication are separate responsibilities. This interim
    /// processor never reads <c>ReplyTo</c>, never constructs a lookup response, and never
    /// publishes. Outcome-dependent RPC replies will be added later when storage lookup exists.
    /// Cancellation before ACK leaves the delivery unsettled (at-least-once).
    /// </remarks>
    internal static class StorageCacheRequestsProcessor
    {
        /// <summary>Outcome of one delivery attempt.</summary>
        internal enum Settlement
        {
            /// <summary>Delivery was acknowledged. No RPC response was published.</summary>
            Acknowledged = 0,

            /// <summary>Cancellation observed before ACK; caller must not ACK.</summary>
            Cancelled = 1,
        }

        /// <summary>
        /// Logs receipt of <paramref name="delivery"/> and acknowledges it on
        /// <paramref name="consumeChannel"/>. Does not publish.
        /// </summary>
        internal static async Task<Settlement> ProcessAsync(
            RabbitMqManualAckDelivery delivery,
            IRabbitMqManualAckChannel consumeChannel,
            ILogger logger,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(consumeChannel);
            ArgumentNullException.ThrowIfNull(logger);

            if (cancellationToken.IsCancellationRequested)
            {
                return Settlement.Cancelled;
            }

            StorageCacheRequestsLogMessages.RequestReceived(
                logger,
                delivery.CorrelationId,
                delivery.RequestIdHeader);

            if (cancellationToken.IsCancellationRequested)
            {
                return Settlement.Cancelled;
            }

            await consumeChannel.BasicAckAsync(delivery.DeliveryTag, cancellationToken).ConfigureAwait(false);
            StorageCacheRequestsLogMessages.DeliveryAcknowledged(
                logger,
                delivery.DeliveryTag,
                delivery.CorrelationId);
            return Settlement.Acknowledged;
        }
    }
}

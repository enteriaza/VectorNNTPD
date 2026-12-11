using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// Routes shared-queue deliveries to request or advertisement processors by AMQP exchange.
    /// </summary>
    /// <remarks>
    /// The single per-instance queue is bound to both <c>cache.requests</c> and
    /// <c>cache.broadcast</c>. Unknown exchanges are logged and ACK-dropped (no DLX), matching
    /// the malformed-advertisement drop policy. Processors remain independently testable.
    /// </remarks>
    internal static class StorageCacheDeliveryDispatcher
    {
        /// <summary>Dispatch settlement outcome.</summary>
        internal enum Settlement
        {
            /// <summary>Delivery acknowledged.</summary>
            Acknowledged = 0,

            /// <summary>Delivery NACK'd without requeue.</summary>
            NackNoRequeue = 1,

            /// <summary>Cancellation before settlement.</summary>
            Cancelled = 2,
        }

        /// <summary>
        /// Dispatches <paramref name="delivery"/> using <see cref="RabbitMqManualAckDelivery.Exchange"/>.
        /// </summary>
        internal static async Task<Settlement> DispatchAsync(
            RabbitMqManualAckDelivery delivery,
            IRabbitMqManualAckChannel consumeChannel,
            IStorageFleetRegistry registry,
            string localFqdn,
            TimeProvider timeProvider,
            ILogger logger,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(consumeChannel);
            ArgumentNullException.ThrowIfNull(registry);
            ArgumentNullException.ThrowIfNull(timeProvider);
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentException.ThrowIfNullOrWhiteSpace(localFqdn);

            if (cancellationToken.IsCancellationRequested)
            {
                return Settlement.Cancelled;
            }

            var exchange = delivery.Exchange?.Trim() ?? string.Empty;
            if (string.Equals(exchange, CacheFleetTopology.RequestsExchangeName, StringComparison.Ordinal))
            {
                var request = await StorageCacheRequestsProcessor.ProcessAsync(
                        delivery,
                        consumeChannel,
                        logger,
                        cancellationToken)
                    .ConfigureAwait(false);
                return request switch
                {
                    StorageCacheRequestsProcessor.Settlement.Acknowledged => Settlement.Acknowledged,
                    StorageCacheRequestsProcessor.Settlement.Cancelled => Settlement.Cancelled,
                    _ => Settlement.Acknowledged,
                };
            }

            if (string.Equals(exchange, CacheFleetTopology.BroadcastExchangeName, StringComparison.Ordinal))
            {
                var broadcast = await StorageCacheBroadcastProcessor.ProcessAsync(
                        delivery,
                        consumeChannel,
                        registry,
                        localFqdn,
                        timeProvider,
                        logger,
                        cancellationToken)
                    .ConfigureAwait(false);
                return broadcast switch
                {
                    StorageCacheBroadcastProcessor.Settlement.Acknowledged => Settlement.Acknowledged,
                    StorageCacheBroadcastProcessor.Settlement.NackNoRequeue => Settlement.NackNoRequeue,
                    StorageCacheBroadcastProcessor.Settlement.Cancelled => Settlement.Cancelled,
                    _ => Settlement.Acknowledged,
                };
            }

            StorageCacheRequestsLogMessages.UnknownExchangeRejected(
                logger,
                exchange,
                delivery.DeliveryTag);
            await consumeChannel.BasicAckAsync(delivery.DeliveryTag, cancellationToken).ConfigureAwait(false);
            return Settlement.Acknowledged;
        }
    }
}

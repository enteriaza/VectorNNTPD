using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// Routes shared-queue deliveries to request or advertisement processors by AMQP exchange.
    /// </summary>
    /// <remarks>
    /// The single per-instance queue <c>cache.{fqdn}</c> is bound to both <c>cache.requests</c> and
    /// <c>cache.broadcast</c>. Unknown exchanges are logged and ACK-dropped (no DLX), matching
    /// the malformed-advertisement drop policy. Processors remain independently testable.
    /// Request-path settlement (mandatory reply, unroutable NACK without requeue, other publish
    /// failures NACK-requeue) is owned by <see cref="StorageCacheRequestsProcessor"/>.
    /// </remarks>
    internal static class StorageCacheDeliveryDispatcher
    {
        /// <summary>Dispatch settlement outcome returned to the worker for observation.</summary>
        internal enum Settlement
        {
            /// <summary>Delivery acknowledged (hit after reply, silence-on-miss, or deliberate drop).</summary>
            Acknowledged = 0,

            /// <summary>
            /// Delivery NACK'd without requeue (terminal; for requests, confirmed unroutable ReplyTo).
            /// </summary>
            NackNoRequeue = 1,

            /// <summary>Cancellation before settlement; worker must not ACK or NACK.</summary>
            Cancelled = 2,

            /// <summary>Delivery NACK'd with requeue (retryable reply publish failure).</summary>
            NackRequeue = 3,
        }

        /// <summary>
        /// Dispatches <paramref name="delivery"/> using <see cref="RabbitMqManualAckDelivery.Exchange"/>.
        /// </summary>
        /// <param name="delivery">Manual-ack delivery from the exclusive <c>cache.{fqdn}</c> queue.</param>
        /// <param name="consumeChannel">Worker-owned consume channel used for ACK/NACK settlement.</param>
        /// <param name="publishChannel">Worker-owned confirm publish channel for mandatory RPC replies.</param>
        /// <param name="store">Hot article store used for RAM presence lookups on the request path.</param>
        /// <param name="runtime">Published StorageServer runtime identity (FQDN, ports, server id).</param>
        /// <param name="isRetrievalEndpointReady">
        /// Returns whether the NNTP feed listener is accepting; false forces silence-on-miss.
        /// </param>
        /// <param name="registry">Peer fleet registry updated by broadcast advertisements.</param>
        /// <param name="localFqdn">This instance's FQDN; used to ignore self advertisements.</param>
        /// <param name="timeProvider">UTC clock for advertisement receive timestamps.</param>
        /// <param name="logger">Structured logger for reject/unknown-exchange diagnostics.</param>
        /// <param name="publishConfirmTimeout">
        /// Bound for request-path reply confirms (<c>RabbitMQ:PublishConfirmTimeoutSeconds</c>).
        /// </param>
        /// <param name="cancellationToken">Cancels before settlement; leaves the delivery unsettled.</param>
        /// <returns>
        /// Mapped <see cref="Settlement"/> from the request or broadcast processor, or
        /// <see cref="Settlement.Acknowledged"/> after ACK-dropping an unknown exchange.
        /// </returns>
        internal static async Task<Settlement> DispatchAsync(
            RabbitMqManualAckDelivery delivery,
            IRabbitMqManualAckChannel consumeChannel,
            IRabbitMqPublishChannel publishChannel,
            IHotArticleStore store,
            StorageServerRuntimeOptions runtime,
            Func<bool> isRetrievalEndpointReady,
            IStorageFleetRegistry registry,
            string localFqdn,
            TimeProvider timeProvider,
            ILogger logger,
            TimeSpan publishConfirmTimeout,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(consumeChannel);
            ArgumentNullException.ThrowIfNull(publishChannel);
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(isRetrievalEndpointReady);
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
                        publishChannel,
                        store,
                        runtime,
                        isRetrievalEndpointReady,
                        logger,
                        publishConfirmTimeout,
                        cancellationToken)
                    .ConfigureAwait(false);
                return request switch
                {
                    StorageCacheRequestsProcessor.Settlement.Acknowledged => Settlement.Acknowledged,
                    StorageCacheRequestsProcessor.Settlement.Cancelled => Settlement.Cancelled,
                    StorageCacheRequestsProcessor.Settlement.NackRequeue => Settlement.NackRequeue,
                    StorageCacheRequestsProcessor.Settlement.NackNoRequeue => Settlement.NackNoRequeue,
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

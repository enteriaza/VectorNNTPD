using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// <c>cache.requests</c> article-presence handler: RAM lookup, positive RPC reply, then ACK.
    /// </summary>
    /// <remarks>
    /// Reuses the Reader/Transit <see cref="StorageArticleLookupRequest"/> /
    /// <see cref="StorageArticleLookupResponse"/> wire contract. Misses, invalid bodies, and
    /// not-ready states are silence-on-miss (ACK without reply). A positive reply is published
    /// to the request <c>ReplyTo</c> queue on the default exchange with the request
    /// <c>CorrelationId</c> (<c>mandatory: true</c>); ACK occurs only after a successful
    /// publisher confirm (not a return). A confirmed mandatory unroutable return
    /// (<see cref="RabbitMqPublicationUnroutableException"/>) is terminal: NACK without requeue
    /// (no DLX on <c>cache.{fqdn}</c> → broker discard). Other publish failures NACK-requeue
    /// (at-least-once). Cancellation before settlement leaves the delivery unsettled.
    /// </remarks>
    internal static class StorageCacheRequestsProcessor
    {
        /// <summary>Outcome of one delivery attempt.</summary>
        internal enum Settlement
        {
            /// <summary>Delivery acknowledged (hit after reply, or deliberate silence-on-miss).</summary>
            Acknowledged = 0,

            /// <summary>Cancellation observed before settlement; caller must not ACK.</summary>
            Cancelled = 1,

            /// <summary>Uncertain/transient reply publish failure; delivery NACK'd with requeue.</summary>
            NackRequeue = 2,

            /// <summary>
            /// Mandatory reply returned unroutable; delivery NACK'd without requeue (terminal discard).
            /// </summary>
            NackNoRequeue = 3,
        }

        /// <summary>
        /// Processes one <c>cache.requests</c> delivery: parse, RAM presence check, optional reply, settle.
        /// </summary>
        internal static async Task<Settlement> ProcessAsync(
            RabbitMqManualAckDelivery delivery,
            IRabbitMqManualAckChannel consumeChannel,
            IRabbitMqPublishChannel publishChannel,
            IHotArticleStore store,
            StorageServerRuntimeOptions runtime,
            Func<bool> isRetrievalEndpointReady,
            ILogger logger,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(consumeChannel);
            ArgumentNullException.ThrowIfNull(publishChannel);
            ArgumentNullException.ThrowIfNull(store);
            ArgumentNullException.ThrowIfNull(runtime);
            ArgumentNullException.ThrowIfNull(isRetrievalEndpointReady);
            ArgumentNullException.ThrowIfNull(logger);

            if (cancellationToken.IsCancellationRequested)
            {
                return Settlement.Cancelled;
            }

            StorageCacheRequestsLogMessages.RequestReceived(
                logger,
                delivery.CorrelationId,
                delivery.RequestIdHeader);

            if (!TryParseRequest(delivery, out var parsed, out var parseReason) || parsed is null)
            {
                StorageCacheRequestsLogMessages.RequestRejected(logger, parseReason);
                return await AckAsync(consumeChannel, delivery, logger, cancellationToken).ConfigureAwait(false);
            }

            var request = parsed;

            if (cancellationToken.IsCancellationRequested)
            {
                return Settlement.Cancelled;
            }

            if (!store.IsReady
                || !isRetrievalEndpointReady()
                || !store.ContainsPublished(HashedMessageId.FromArticleId(request.ArticleId)))
            {
                StorageCacheRequestsLogMessages.RequestMiss(
                    logger,
                    request.RequestId,
                    delivery.CorrelationId);
                return await AckAsync(consumeChannel, delivery, logger, cancellationToken).ConfigureAwait(false);
            }

            if (string.IsNullOrWhiteSpace(delivery.CorrelationId)
                || string.IsNullOrWhiteSpace(delivery.ReplyTo))
            {
                StorageCacheRequestsLogMessages.RequestRejected(
                    logger,
                    "Positive lookup requires AMQP CorrelationId and ReplyTo.");
                return await AckAsync(consumeChannel, delivery, logger, cancellationToken).ConfigureAwait(false);
            }

            if (cancellationToken.IsCancellationRequested)
            {
                return Settlement.Cancelled;
            }

            var response = new StorageArticleLookupResponse(
                StorageArticleLookupWireProtocol.CurrentVersion,
                request.RequestId,
                runtime.ServerId,
                runtime.Fqdn,
                request.ArticleId,
                runtime.BindPortTls);

            byte[] body;
            try
            {
                body = StorageArticleLookupWireProtocol.SerializeResponseV1(response);
            }
            catch (InvalidOperationException ex)
            {
                StorageCacheRequestsLogMessages.RequestRejected(logger, ex.Message);
                return await AckAsync(consumeChannel, delivery, logger, cancellationToken).ConfigureAwait(false);
            }

            try
            {
                await publishChannel.PublishConfirmedAsync(
                        new RabbitMqConfirmedPublication(
                            Exchange: string.Empty,
                            RoutingKey: delivery.ReplyTo,
                            MessageId: Guid.NewGuid().ToString("D"),
                            AppId: runtime.Fqdn,
                            CorrelationId: delivery.CorrelationId,
                            ContentType: StorageArticleLookupWireProtocol.JsonContentType,
                            RequestIdHeader: request.RequestId.ToString("D"),
                            ExpirationMilliseconds: CacheFleetTopology.LookupExpirationMilliseconds,
                            Persistent: false,
                            Mandatory: true,
                            Body: body),
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Publication outcome uncertain — leave the original delivery unsettled.
                return Settlement.Cancelled;
            }
            catch (RabbitMqPublicationUnroutableException ex)
            {
                // Definitive mandatory basic.return: ReplyTo is gone. Do not requeue (storm).
                StorageCacheRequestsLogMessages.ReplyUnroutableTerminal(
                    logger,
                    ex,
                    request.RequestId,
                    delivery.CorrelationId,
                    delivery.ReplyTo);
                await consumeChannel.BasicNackAsync(delivery.DeliveryTag, requeue: false, CancellationToken.None)
                    .ConfigureAwait(false);
                return Settlement.NackNoRequeue;
            }
            catch (Exception ex)
            {
                StorageCacheRequestsLogMessages.ReplyPublishFailed(
                    logger,
                    ex,
                    request.RequestId,
                    delivery.CorrelationId,
                    delivery.ReplyTo);
                if (cancellationToken.IsCancellationRequested)
                {
                    return Settlement.Cancelled;
                }

                await consumeChannel.BasicNackAsync(delivery.DeliveryTag, requeue: true, cancellationToken)
                    .ConfigureAwait(false);
                return Settlement.NackRequeue;
            }

            StorageCacheRequestsLogMessages.ReplyPublished(
                logger,
                request.RequestId,
                delivery.CorrelationId,
                runtime.Fqdn,
                runtime.BindPortTls);
            return await AckAsync(consumeChannel, delivery, logger, cancellationToken).ConfigureAwait(false);
        }

        private static bool TryParseRequest(
            RabbitMqManualAckDelivery delivery,
            out StorageArticleLookupRequest? request,
            out string reason)
        {
            if (!string.IsNullOrWhiteSpace(delivery.ContentType)
                && !string.Equals(
                    delivery.ContentType,
                    StorageArticleLookupWireProtocol.JsonContentType,
                    StringComparison.OrdinalIgnoreCase))
            {
                request = null;
                reason = "Unexpected content type.";
                return false;
            }

            return StorageArticleLookupWireProtocol.TryParseRequestV1(delivery.Body.Span, out request, out reason);
        }

        private static async Task<Settlement> AckAsync(
            IRabbitMqManualAckChannel consumeChannel,
            RabbitMqManualAckDelivery delivery,
            ILogger logger,
            CancellationToken cancellationToken)
        {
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

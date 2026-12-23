using System.Diagnostics;
using System.Runtime.CompilerServices;
using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;
using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// <c>cache.requests</c> article-presence handler: RAM lookup, positive RPC reply, then ACK.
    /// </summary>
    /// <remarks>
    /// Reuses the Reader/Transit <see cref="StorageArticleLookupRequest"/> /
    /// <see cref="StorageArticleLookupResponse"/> wire contract. Presence is
    /// <see cref="IHotArticleStore.ContainsPublished"/> — the in-memory published index (RAM),
    /// not a durable SQLite or filesystem dump probe. Misses, invalid bodies, store-not-ready,
    /// listener-not-ready, and missing CorrelationId/ReplyTo on a would-be hit are silence-on-miss
    /// (ACK without reply). A positive reply is published to the request <c>ReplyTo</c> queue on
    /// the default exchange with the request <c>CorrelationId</c> (<c>mandatory: true</c>); ACK
    /// occurs only after a successful publisher confirm (not a return). A confirmed mandatory
    /// unroutable return (<see cref="RabbitMqPublicationUnroutableException"/>) is terminal: NACK
    /// without requeue (no DLX on <c>cache.{fqdn}</c> → broker discard). Other publish failures and
    /// publisher-confirm timeouts NACK-requeue (at-least-once; timeout means the broker may already
    /// have the reply). Caller cancellation before settlement leaves the delivery unsettled.
    /// Confirm waits are bounded by <c>RabbitMQ:PublishConfirmTimeoutSeconds</c>.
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
        /// <param name="delivery">Manual-ack delivery from the exclusive shared cache queue.</param>
        /// <param name="consumeChannel">Channel that owns ACK/NACK for <paramref name="delivery"/>.</param>
        /// <param name="publishChannel">Confirm publish channel for the mandatory ReplyTo publish.</param>
        /// <param name="store">Hot store; presence uses <see cref="IHotArticleStore.ContainsPublished"/> only.</param>
        /// <param name="runtime">Runtime identity fields copied into a positive reply.</param>
        /// <param name="isRetrievalEndpointReady">
        /// When false, the delivery is treated as a miss (ACK, no reply) even if the article is indexed.
        /// </param>
        /// <param name="logger">Structured request/reply diagnostic logger.</param>
        /// <param name="publishConfirmTimeout">
        /// Bound for the mandatory reply <c>PublishConfirmedAsync</c> wait
        /// (<c>RabbitMQ:PublishConfirmTimeoutSeconds</c>).
        /// </param>
        /// <param name="cancellationToken">Cancels before ACK/NACK; leaves the delivery unsettled.</param>
        /// <returns>Settlement outcome for the worker; see <see cref="Settlement"/> members.</returns>
        /// <exception cref="ArgumentNullException">Thrown when a required dependency is null.</exception>
        internal static async Task<Settlement> ProcessAsync(
            RabbitMqManualAckDelivery delivery,
            IRabbitMqManualAckChannel consumeChannel,
            IRabbitMqPublishChannel publishChannel,
            IHotArticleStore store,
            StorageServerRuntimeOptions runtime,
            Func<bool> isRetrievalEndpointReady,
            ILogger logger,
            TimeSpan publishConfirmTimeout,
            CancellationToken cancellationToken)
        {
            // Captured once so the in-flight gauge is decremented on the instance that was incremented.
            var metrics = StoragePrometheusMetrics.Current;
            var startTimestamp = Stopwatch.GetTimestamp();
            metrics.RecordCacheRequestReceived();
            metrics.AdjustCacheRequestsInFlight(1);
            var replied = new StrongBox<bool>();
            try
            {
                var settlement = await ProcessCoreAsync(
                        delivery,
                        consumeChannel,
                        publishChannel,
                        store,
                        runtime,
                        isRetrievalEndpointReady,
                        logger,
                        publishConfirmTimeout,
                        replied,
                        cancellationToken)
                    .ConfigureAwait(false);

                // Cancelled leaves the delivery unsettled: no terminal outcome is recorded for it.
                var outcome = settlement switch
                {
                    Settlement.Acknowledged => replied.Value
                        ? StoragePrometheusOutcomes.CacheRequest.Hit
                        : StoragePrometheusOutcomes.CacheRequest.MissSilent,
                    Settlement.NackRequeue => StoragePrometheusOutcomes.CacheRequest.NackRequeue,
                    Settlement.NackNoRequeue => StoragePrometheusOutcomes.CacheRequest.NackDrop,
                    _ => null,
                };
                if (outcome is not null)
                {
                    metrics.RecordCacheRequestOutcome(outcome);
                    metrics.ObserveCacheRequestSeconds(Stopwatch.GetElapsedTime(startTimestamp).TotalSeconds);
                }

                return settlement;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                metrics.RecordCacheRequestOutcome(StoragePrometheusOutcomes.CacheRequest.Error);
                throw;
            }
            finally
            {
                metrics.AdjustCacheRequestsInFlight(-1);
            }
        }

        /// <summary>Delivery handling behind <see cref="ProcessAsync"/>; carries no metrics other than the reply flag.</summary>
        /// <param name="delivery">Manual-ack delivery.</param>
        /// <param name="consumeChannel">Channel that owns ACK/NACK.</param>
        /// <param name="publishChannel">Confirm publish channel for the reply.</param>
        /// <param name="store">Hot store presence source.</param>
        /// <param name="runtime">Runtime identity copied into a positive reply.</param>
        /// <param name="isRetrievalEndpointReady">False forces a silent miss.</param>
        /// <param name="logger">Diagnostic logger.</param>
        /// <param name="publishConfirmTimeout">Bound for the reply publisher confirm.</param>
        /// <param name="replied">Set to <see langword="true"/> once the positive reply is confirmed, before the ACK.</param>
        /// <param name="cancellationToken">Cancels before ACK/NACK.</param>
        /// <returns>Settlement outcome.</returns>
        private static async Task<Settlement> ProcessCoreAsync(
            RabbitMqManualAckDelivery delivery,
            IRabbitMqManualAckChannel consumeChannel,
            IRabbitMqPublishChannel publishChannel,
            IHotArticleStore store,
            StorageServerRuntimeOptions runtime,
            Func<bool> isRetrievalEndpointReady,
            ILogger logger,
            TimeSpan publishConfirmTimeout,
            StrongBox<bool> replied,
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
                await StoragePublishConfirm.PublishConfirmedAsync(
                        publishChannel,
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
                        publishConfirmTimeout,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                // Caller/shutdown cancel — publication outcome uncertain; leave unsettled (shutdown path).
                return Settlement.Cancelled;
            }
            catch (OperationCanceledException)
            {
                // Confirm deadline elapsed while the caller token is still live. The broker may already
                // have the reply; do not ACK. NACK-requeue preserves at-least-once without treating
                // timeout as proof the publish never happened.
                StorageCacheRequestsLogMessages.ReplyPublishConfirmTimedOut(
                    logger,
                    request.RequestId,
                    delivery.CorrelationId,
                    delivery.ReplyTo,
                    (long)publishConfirmTimeout.TotalMilliseconds);
                await consumeChannel.BasicNackAsync(delivery.DeliveryTag, requeue: true, CancellationToken.None)
                    .ConfigureAwait(false);
                return Settlement.NackRequeue;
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
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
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
            replied.Value = true;
            return await AckAsync(consumeChannel, delivery, logger, cancellationToken).ConfigureAwait(false);
        }

        /// <summary>
        /// Validates content-type (when present) and deserializes a v1 lookup request body.
        /// </summary>
        /// <param name="delivery">Delivery whose body and content-type are inspected.</param>
        /// <param name="request">Parsed request on success; otherwise <see langword="null"/>.</param>
        /// <param name="reason">Non-secret reject reason when parsing fails.</param>
        /// <returns><see langword="true"/> when <paramref name="request"/> is usable.</returns>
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

        /// <summary>
        /// ACKs <paramref name="delivery"/> unless cancellation was already requested.
        /// </summary>
        /// <param name="consumeChannel">Channel that owns the delivery tag.</param>
        /// <param name="delivery">Delivery being settled as acknowledged.</param>
        /// <param name="logger">Logger for the acknowledge diagnostic.</param>
        /// <param name="cancellationToken">When cancelled, returns <see cref="Settlement.Cancelled"/> without ACK.</param>
        /// <returns><see cref="Settlement.Acknowledged"/> or <see cref="Settlement.Cancelled"/>.</returns>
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

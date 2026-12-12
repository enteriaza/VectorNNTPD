using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// Processes <c>cache.broadcast</c> deliveries into <see cref="IStorageFleetRegistry"/>.
    /// </summary>
    /// <remarks>
    /// Reader-compatible: self advertisements ignored, malformed payloads ACK-dropped (no DLX),
    /// processing failures NACK without requeue. ACK occurs only after successful handling.
    /// </remarks>
    internal static class StorageCacheBroadcastProcessor
    {
        /// <summary>Settlement outcome for one advertisement delivery.</summary>
        internal enum Settlement
        {
            /// <summary>Delivery acknowledged after successful or deliberate drop handling.</summary>
            Acknowledged = 0,

            /// <summary>Delivery NACK'd without requeue after a processing failure.</summary>
            NackNoRequeue = 1,

            /// <summary>Cancellation observed before settlement.</summary>
            Cancelled = 2,
        }

        /// <summary>
        /// Deserializes and applies one fleet advertisement or Draining announcement, then settles.
        /// </summary>
        internal static async Task<Settlement> ProcessAsync(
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

            try
            {
                if (!string.Equals(
                        delivery.ContentType,
                        StorageServerAdvertisementWireProtocol.JsonContentType,
                        StringComparison.OrdinalIgnoreCase)
                    && !string.IsNullOrWhiteSpace(delivery.ContentType))
                {
                    StorageCacheBroadcastLogMessages.PayloadRejected(logger, "Unexpected content type.");
                    await consumeChannel.BasicAckAsync(delivery.DeliveryTag, cancellationToken)
                        .ConfigureAwait(false);
                    return Settlement.Acknowledged;
                }

                var receivedAt = timeProvider.GetUtcNow();

                if (StorageServerLifecycleWireProtocol.TryParseV1(
                        delivery.Body.Span,
                        out var announcement,
                        out var lifecycleReason,
                        out var lifecycleRecognized))
                {
                    if (announcement is null)
                    {
                        StorageCacheBroadcastLogMessages.PayloadRejected(logger, lifecycleReason);
                    }
                    else if (IsSelf(announcement.Fqdn, localFqdn))
                    {
                        StorageCacheBroadcastLogMessages.SelfAdvertisementIgnored(logger, announcement.Fqdn);
                    }
                    else
                    {
                        _ = registry.ApplyLifecycle(announcement, receivedAt, localFqdn);
                    }

                    await consumeChannel.BasicAckAsync(delivery.DeliveryTag, cancellationToken)
                        .ConfigureAwait(false);
                    return Settlement.Acknowledged;
                }

                if (lifecycleRecognized)
                {
                    StorageCacheBroadcastLogMessages.PayloadRejected(logger, lifecycleReason);
                    await consumeChannel.BasicAckAsync(delivery.DeliveryTag, cancellationToken)
                        .ConfigureAwait(false);
                    return Settlement.Acknowledged;
                }

                if (!StorageServerAdvertisementWireProtocol.TryParseV1(
                        delivery.Body.Span,
                        out var advertisement,
                        out var reason)
                    || advertisement is null)
                {
                    StorageCacheBroadcastLogMessages.PayloadRejected(logger, reason);
                    await consumeChannel.BasicAckAsync(delivery.DeliveryTag, cancellationToken)
                        .ConfigureAwait(false);
                    return Settlement.Acknowledged;
                }

                if (IsSelf(advertisement.Fqdn, localFqdn))
                {
                    StorageCacheBroadcastLogMessages.SelfAdvertisementIgnored(logger, advertisement.Fqdn);
                    await consumeChannel.BasicAckAsync(delivery.DeliveryTag, cancellationToken)
                        .ConfigureAwait(false);
                    return Settlement.Acknowledged;
                }

                if (registry.ApplyAdvertisement(advertisement, receivedAt, localFqdn))
                {
                    StorageCacheBroadcastLogMessages.PeerAdvertisementApplied(
                        logger,
                        advertisement.Fqdn,
                        advertisement.ServerId,
                        advertisement.TotalBytes,
                        advertisement.AvailableBytes);
                }

                await consumeChannel.BasicAckAsync(delivery.DeliveryTag, cancellationToken)
                    .ConfigureAwait(false);
                return Settlement.Acknowledged;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return Settlement.Cancelled;
            }
            catch (Exception ex)
            {
                StorageCacheBroadcastLogMessages.DeliveryFailed(logger, ex);
                try
                {
                    await consumeChannel
                        .BasicNackAsync(delivery.DeliveryTag, requeue: false, CancellationToken.None)
                        .ConfigureAwait(false);
                }
                catch (Exception nackEx)
                {
                    StorageCacheBroadcastLogMessages.DeliveryFailed(logger, nackEx);
                }

                return Settlement.NackNoRequeue;
            }
        }

        private static bool IsSelf(string fqdn, string localFqdn) =>
            !string.IsNullOrWhiteSpace(localFqdn)
            && string.Equals(fqdn.Trim(), localFqdn.Trim(), StringComparison.OrdinalIgnoreCase);
    }
}

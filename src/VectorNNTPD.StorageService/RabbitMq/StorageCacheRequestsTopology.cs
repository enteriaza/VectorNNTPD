using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// Declares both cache fanout exchanges, the single per-instance FQDN queue, and both bindings.
    /// </summary>
    /// <remarks>
    /// Queue naming follows Common <see cref="CacheFleetTopology.BuildStorageServerRequestQueueName"/>:
    /// <c>cache.{normalized-fqdn}</c> (for example <c>cache.cache01.usenet.ninja</c>). That one
    /// durable queue is bound to both <c>cache.requests</c> and <c>cache.broadcast</c>. Queue type
    /// and arguments mirror BackFiller Article Work: classic for one configured RabbitMQ host,
    /// quorum for two or more, with the same <c>x-max-length</c>, <c>x-message-ttl</c>, and
    /// quorum-only <c>x-delivery-limit</c> / <c>x-quorum-initial-group-size</c> knobs from
    /// <see cref="RabbitMqOptions"/>. Both message flows therefore share queue-level length and TTL
    /// limits. Declaration is idempotent for compatible entities; inequivalent arguments fail closed.
    /// </remarks>
    internal static class StorageCacheRequestsTopology
    {
        /// <summary>Broker argument that selects the RabbitMQ queue type.</summary>
        internal const string QueueTypeArgumentName = "x-queue-type";

        /// <summary>Queue type for a single configured RabbitMQ host.</summary>
        internal const string ClassicQueueType = "classic";

        /// <summary>Queue type for two or more configured RabbitMQ hosts.</summary>
        internal const string QuorumQueueType = "quorum";

        /// <summary>Broker argument for the initial quorum replica group size at queue creation.</summary>
        internal const string QuorumInitialGroupSizeArgumentName = "x-quorum-initial-group-size";

        /// <summary>Broker argument that caps how many times a quorum message may be delivered.</summary>
        internal const string DeliveryLimitArgumentName = "x-delivery-limit";

        /// <summary>Broker argument that caps ready messages retained on the instance queue.</summary>
        internal const string MaxLengthArgumentName = "x-max-length";

        /// <summary>Broker argument that expires ready messages retained on the instance queue.</summary>
        internal const string MessageTtlArgumentName = "x-message-ttl";

        /// <summary>Fanout exchange that carries fleet article-presence lookups.</summary>
        internal const string RequestsExchangeName = CacheFleetTopology.RequestsExchangeName;

        /// <summary>Fanout exchange that carries StorageService capacity advertisements.</summary>
        internal const string BroadcastExchangeName = CacheFleetTopology.BroadcastExchangeName;

        /// <summary>Builds the durable per-instance queue name for <paramref name="storageServerFqdn"/>.</summary>
        internal static string BuildQueueName(string storageServerFqdn) =>
            CacheFleetTopology.BuildStorageServerRequestQueueName(storageServerFqdn);

        /// <summary>
        /// Declares both durable fanout exchanges, the per-instance queue, and both empty-key bindings.
        /// </summary>
        /// <param name="channel">Caller-owned topology or manual-ack channel on the current connection.</param>
        /// <param name="storageServerFqdn">Generated StorageService FQDN (for example <c>cache01.usenet.ninja</c>).</param>
        /// <param name="rabbitMq">Live RabbitMQ options supplying hosts and Article Work queue knobs.</param>
        /// <param name="cancellationToken">Token passed to each declare and bind call.</param>
        internal static async Task DeclareAsync(
            IRabbitMqManualAckChannel channel,
            string storageServerFqdn,
            RabbitMqOptions rabbitMq,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(channel);
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentException.ThrowIfNullOrWhiteSpace(storageServerFqdn);

            var queueName = BuildQueueName(storageServerFqdn);
            await channel.ExchangeDeclareAsync(
                    RequestsExchangeName,
                    CacheFleetTopology.FanoutExchangeType,
                    durable: true,
                    autoDelete: false,
                    arguments: null,
                    cancellationToken)
                .ConfigureAwait(false);

            await channel.ExchangeDeclareAsync(
                    BroadcastExchangeName,
                    CacheFleetTopology.BroadcastExchangeType,
                    durable: true,
                    autoDelete: false,
                    arguments: null,
                    cancellationToken)
                .ConfigureAwait(false);

            await channel.QueueDeclareAsync(
                    queueName,
                    durable: true,
                    exclusive: false,
                    autoDelete: false,
                    arguments: BuildQueueArguments(rabbitMq),
                    cancellationToken)
                .ConfigureAwait(false);

            await channel.QueueBindAsync(
                    queueName,
                    RequestsExchangeName,
                    routingKey: string.Empty,
                    arguments: null,
                    cancellationToken)
                .ConfigureAwait(false);

            await channel.QueueBindAsync(
                    queueName,
                    BroadcastExchangeName,
                    routingKey: string.Empty,
                    arguments: null,
                    cancellationToken)
                .ConfigureAwait(false);
        }

        /// <summary>
        /// Builds durable instance-queue arguments from Hosts-derived topology and configured queue policy.
        /// </summary>
        /// <param name="rabbitMq">Live RabbitMQ options. Article Work knobs are reused for this queue.</param>
        /// <returns>Argument dictionary for <c>Queue.Declare</c>.</returns>
        internal static Dictionary<string, object?> BuildQueueArguments(RabbitMqOptions rabbitMq)
        {
            ArgumentNullException.ThrowIfNull(rabbitMq);

            var topology = ArticleWorkQueueTopology.FromConfiguredHosts(rabbitMq.Hosts);
            var maxLength = (long)(rabbitMq.ArticleWorkQueueMaxLength ?? 10000);
            var messageTtl = (long)(rabbitMq.ArticleWorkQueueMessageTtlMilliseconds ?? 60000);
            if (topology.Kind == ArticleWorkQueueKind.Classic)
            {
                return new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    [QueueTypeArgumentName] = ClassicQueueType,
                    [MaxLengthArgumentName] = maxLength,
                    [MessageTtlArgumentName] = messageTtl,
                };
            }

            return new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [QueueTypeArgumentName] = QuorumQueueType,
                [QuorumInitialGroupSizeArgumentName] = (long)topology.QuorumInitialGroupSize!.Value,
                [DeliveryLimitArgumentName] = (long)(rabbitMq.ArticleWorkDeliveryLimit ?? 5),
                [MaxLengthArgumentName] = maxLength,
                [MessageTtlArgumentName] = messageTtl,
            };
        }

        /// <summary>Resolves classic versus quorum from <paramref name="rabbitMq"/> hosts.</summary>
        internal static ArticleWorkQueueTopology ResolveQueueTopology(RabbitMqOptions rabbitMq)
        {
            ArgumentNullException.ThrowIfNull(rabbitMq);
            return ArticleWorkQueueTopology.FromConfiguredHosts(rabbitMq.Hosts);
        }
    }
}

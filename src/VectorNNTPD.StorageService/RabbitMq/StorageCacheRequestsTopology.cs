using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.StorageService.RabbitMq
{
    /// <summary>
    /// Declares both cache fanout exchanges, the single per-instance FQDN queue, and both bindings.
    /// </summary>
    /// <remarks>
    /// Queue naming follows Common <see cref="CacheFleetTopology.BuildStorageServerRequestQueueName"/>:
    /// <c>cache.{normalized-fqdn}</c> (for example <c>cache.cache01.usenet.ninja</c>). That queue is
    /// declared <c>durable: false</c>, <c>exclusive: true</c>, and <c>autoDelete: true</c> on the
    /// same AMQP connection used for consumption, so RabbitMQ itself enforces one live owner per
    /// FQDN and deletes the queue when that connection disappears. Cache requests are therefore not
    /// retained while StorageService is offline. Queue arguments are classic only (exclusive queues
    /// cannot be quorum) and reuse Article Work <c>x-max-length</c> / <c>x-message-ttl</c> knobs.
    /// Declaration is idempotent for compatible entities on the owning connection; a second live
    /// connection fails closed at declare. There is no DLX: terminal NACK without requeue discards.
    /// </remarks>
    internal static class StorageCacheRequestsTopology
    {
        /// <summary>Broker argument that selects the RabbitMQ queue type.</summary>
        internal const string QueueTypeArgumentName = "x-queue-type";

        /// <summary>Exclusive request queues are always classic (quorum cannot be exclusive).</summary>
        internal const string ClassicQueueType = "classic";

        /// <summary>Broker argument that caps ready messages retained on the instance queue.</summary>
        internal const string MaxLengthArgumentName = "x-max-length";

        /// <summary>Broker argument that expires ready messages retained on the instance queue.</summary>
        internal const string MessageTtlArgumentName = "x-message-ttl";

        /// <summary>Fanout exchange that carries fleet article-presence lookups (<c>cache.requests</c>).</summary>
        internal const string RequestsExchangeName = CacheFleetTopology.RequestsExchangeName;

        /// <summary>Fanout exchange that carries StorageService capacity advertisements (<c>cache.broadcast</c>).</summary>
        internal const string BroadcastExchangeName = CacheFleetTopology.BroadcastExchangeName;

        /// <summary>
        /// Async-local test seam storage so parallel test classes cannot observe each other's hooks.
        /// </summary>
        private static readonly AsyncLocal<Func<CancellationToken, Task>?> TestAfterQueueDeclareBeforeBind =
            new();

        /// <summary>
        /// Test seam: awaited after exclusive queue declare and before either queue bind.
        /// </summary>
        internal static Func<CancellationToken, Task>? TestAfterQueueDeclareBeforeBindAsync
        {
            get => TestAfterQueueDeclareBeforeBind.Value;
            set => TestAfterQueueDeclareBeforeBind.Value = value;
        }

        /// <summary>Normalizes an FQDN the same way request-queue naming does.</summary>
        /// <param name="storageServerFqdn">Raw StorageService FQDN (trimmed and lower-cased).</param>
        /// <returns>Normalized FQDN used inside <c>cache.{fqdn}</c> queue naming.</returns>
        /// <exception cref="ArgumentException">Thrown when <paramref name="storageServerFqdn"/> is null or whitespace.</exception>
        internal static string NormalizeFqdn(string storageServerFqdn)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(storageServerFqdn);
            return storageServerFqdn.Trim().ToLowerInvariant();
        }

        /// <summary>Builds the exclusive per-instance queue name for <paramref name="storageServerFqdn"/>.</summary>
        /// <param name="storageServerFqdn">Generated StorageService FQDN (normalized by Common naming).</param>
        /// <returns>Queue name of the form <c>cache.{normalized-fqdn}</c>.</returns>
        internal static string BuildQueueName(string storageServerFqdn) =>
            CacheFleetTopology.BuildStorageServerRequestQueueName(storageServerFqdn);

        /// <summary>
        /// Declares both durable fanout exchanges, the exclusive auto-delete per-instance queue, and both empty-key bindings.
        /// </summary>
        /// <param name="channel">Caller-owned topology or manual-ack channel on the owning connection.</param>
        /// <param name="storageServerFqdn">Generated StorageService FQDN (for example <c>cache01.usenet.ninja</c>).</param>
        /// <param name="rabbitMq">Live RabbitMQ options supplying Article Work queue length/TTL knobs.</param>
        /// <param name="cancellationToken">Token passed to each declare and bind call.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="channel"/> or <paramref name="rabbitMq"/> is null.</exception>
        /// <exception cref="ArgumentException">Thrown when <paramref name="storageServerFqdn"/> is null or whitespace.</exception>
        /// <exception cref="InvalidOperationException">
        /// Thrown when the exclusive queue cannot be claimed (another live owner or broker rejection).
        /// </exception>
        internal static async Task DeclareAsync(
            IRabbitMqManualAckChannel channel,
            string storageServerFqdn,
            RabbitMqOptions rabbitMq,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(channel);
            ArgumentNullException.ThrowIfNull(rabbitMq);
            ArgumentException.ThrowIfNullOrWhiteSpace(storageServerFqdn);

            var normalizedFqdn = NormalizeFqdn(storageServerFqdn);
            var queueName = BuildQueueName(normalizedFqdn);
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

            try
            {
                await channel.QueueDeclareAsync(
                        queueName,
                        durable: false,
                        exclusive: true,
                        autoDelete: true,
                        arguments: BuildQueueArguments(rabbitMq),
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new InvalidOperationException(
                    "StorageServer exclusive request queue '"
                    + queueName
                    + "' could not be claimed for FQDN '"
                    + normalizedFqdn
                    + "'. Another live StorageService instance may already own this identity, "
                    + "or RabbitMQ rejected the declaration. Cache request consumers will not start.",
                    ex);
            }

            var afterDeclare = TestAfterQueueDeclareBeforeBindAsync;
            if (afterDeclare is not null)
            {
                await afterDeclare(cancellationToken).ConfigureAwait(false);
            }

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
        /// Builds classic exclusive-queue arguments from configured Article Work length/TTL knobs.
        /// </summary>
        /// <param name="rabbitMq">Live RabbitMQ options. Article Work knobs are reused for this queue.</param>
        /// <returns>Argument dictionary for <c>Queue.Declare</c> (<c>x-queue-type</c>, <c>x-max-length</c>, <c>x-message-ttl</c>).</returns>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="rabbitMq"/> is null.</exception>
        internal static Dictionary<string, object?> BuildQueueArguments(RabbitMqOptions rabbitMq)
        {
            ArgumentNullException.ThrowIfNull(rabbitMq);

            var maxLength = (long)(rabbitMq.ArticleWorkQueueMaxLength ?? 10000);
            var messageTtl = (long)(rabbitMq.ArticleWorkQueueMessageTtlMilliseconds ?? 60000);
            return new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                [QueueTypeArgumentName] = ClassicQueueType,
                [MaxLengthArgumentName] = maxLength,
                [MessageTtlArgumentName] = messageTtl,
            };
        }
    }
}

using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.RabbitMq
{
    /// <summary>
    /// Regresses shared-queue delivery dispatch: <c>cache.requests</c> hit publish+ACK,
    /// <c>cache.broadcast</c> fleet registry updates, self-broadcast ignore, unroutable reply
    /// NACK-without-requeue, and ACK-drop of unknown/malformed traffic.
    /// </summary>
    public sealed class StorageCacheDeliveryDispatcherTests
    {
        /// <summary>
        /// Asserts a requests-exchange hit publishes a mandatory reply then ACKs the delivery without mutating the fleet registry.
        /// </summary>
        [Fact]
        public async Task RequestsExchange_Hit_PublishesAndAcks()
        {
            var channel = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            var registry = new StorageFleetRegistry();
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var articleId = ArticleId.ParseLowerHex(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var correlationId = Guid.NewGuid().ToString("D");
            var delivery = CreateDelivery(
                11,
                StorageArticleLookupWireProtocol.SerializeRequestV1(
                    new StorageArticleLookupRequest(
                        StorageArticleLookupWireProtocol.CurrentVersion,
                        Guid.NewGuid(),
                        articleId)),
                CacheFleetTopology.RequestsExchangeName,
                correlationId: correlationId,
                replyTo: "nntpd.reply");

            var settlement = await StorageCacheDeliveryDispatcher.DispatchAsync(
                delivery,
                channel,
                publish,
                store,
                runtime,
                static () => true,
                registry,
                runtime.Fqdn,
                TimeProvider.System,
                NullLogger.Instance,
                TimeSpan.FromSeconds(10),
                CancellationToken.None);

            Assert.Equal(StorageCacheDeliveryDispatcher.Settlement.Acknowledged, settlement);
            Assert.Equal([11UL], channel.Acks);
            Assert.Single(publish.Publications);
            Assert.Empty(registry.Snapshot());
        }

        /// <summary>
        /// Asserts a peer advertisement on the broadcast exchange updates the fleet registry and ACKs without publishing a reply.
        /// </summary>
        [Fact]
        public async Task BroadcastExchange_UpdatesRegistry_AndAcks()
        {
            var channel = new RecordingManualAckChannel(generation: 2);
            var publish = new RecordingPublishChannel(generation: 2);
            var registry = new StorageFleetRegistry();
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var peer = new StorageServerAdvertisement(
                1,
                2,
                "cache02.usenet.ninja",
                10_000,
                4_000,
                6_000,
                DateTimeOffset.Parse("2026-03-20T12:00:00Z"),
                1191);
            var delivery = CreateDelivery(
                7,
                StorageServerAdvertisementWireProtocol.SerializeV1(peer),
                CacheFleetTopology.BroadcastExchangeName,
                contentType: StorageServerAdvertisementWireProtocol.JsonContentType);

            var settlement = await StorageCacheDeliveryDispatcher.DispatchAsync(
                delivery,
                channel,
                publish,
                new PresenceHotArticleStore(),
                runtime,
                static () => true,
                registry,
                "cache01.usenet.ninja",
                TimeProvider.System,
                NullLogger.Instance,
                TimeSpan.FromSeconds(10),
                CancellationToken.None);

            Assert.Equal(StorageCacheDeliveryDispatcher.Settlement.Acknowledged, settlement);
            Assert.Equal([7UL], channel.Acks);
            Assert.True(registry.TryGet("cache02.usenet.ninja", out var entry));
            Assert.Equal(10_000, entry.TotalBytes);
            Assert.Empty(publish.Publications);
        }

        /// <summary>
        /// Asserts an advertisement for this instance's FQDN is ACKed but not inserted into the fleet registry.
        /// </summary>
        [Fact]
        public async Task SelfBroadcast_IsIgnored_ButAcked()
        {
            var channel = new RecordingManualAckChannel(generation: 3);
            var publish = new RecordingPublishChannel(generation: 3);
            var registry = new StorageFleetRegistry();
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var self = new StorageServerAdvertisement(
                1,
                1,
                "cache01.usenet.ninja",
                1,
                0,
                1,
                DateTimeOffset.UtcNow,
                1191);
            var delivery = CreateDelivery(
                3,
                StorageServerAdvertisementWireProtocol.SerializeV1(self),
                CacheFleetTopology.BroadcastExchangeName,
                contentType: StorageServerAdvertisementWireProtocol.JsonContentType);

            await StorageCacheDeliveryDispatcher.DispatchAsync(
                delivery,
                channel,
                publish,
                new PresenceHotArticleStore(),
                runtime,
                static () => true,
                registry,
                "cache01.usenet.ninja",
                TimeProvider.System,
                NullLogger.Instance,
                TimeSpan.FromSeconds(10),
                CancellationToken.None);

            Assert.Equal([3UL], channel.Acks);
            Assert.False(registry.TryGet("cache01.usenet.ninja", out _));
        }

        /// <summary>
        /// Asserts a confirmed-unroutable reply maps to NACK without requeue and does not ACK the request delivery.
        /// </summary>
        [Fact]
        public async Task RequestsExchange_UnroutableReply_MapsToNackNoRequeue()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "test");
            connection.BeforePublish = static (_, _) =>
                throw new RabbitMqPublicationUnroutableException();
            var channel = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1, connection);
            var registry = new StorageFleetRegistry();
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var articleId = ArticleId.ParseLowerHex(
                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb01");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                44,
                StorageArticleLookupWireProtocol.SerializeRequestV1(
                    new StorageArticleLookupRequest(
                        StorageArticleLookupWireProtocol.CurrentVersion,
                        Guid.NewGuid(),
                        articleId)),
                CacheFleetTopology.RequestsExchangeName,
                correlationId: Guid.NewGuid().ToString("D"),
                replyTo: "vanished-reply");

            var settlement = await StorageCacheDeliveryDispatcher.DispatchAsync(
                delivery,
                channel,
                publish,
                store,
                runtime,
                static () => true,
                registry,
                runtime.Fqdn,
                TimeProvider.System,
                NullLogger.Instance,
                TimeSpan.FromSeconds(10),
                CancellationToken.None);

            Assert.Equal(StorageCacheDeliveryDispatcher.Settlement.NackNoRequeue, settlement);
            Assert.Empty(channel.Acks);
            Assert.Equal([(44UL, false)], channel.Nacks);
        }

        /// <summary>
        /// Asserts deliveries from an unknown exchange are ACK-dropped with no registry update or reply publish.
        /// </summary>
        [Fact]
        public async Task UnknownExchange_IsAckDropped_WithoutRegistryUpdate()
        {
            var channel = new RecordingManualAckChannel(generation: 4);
            var publish = new RecordingPublishChannel(generation: 4);
            var registry = new StorageFleetRegistry();
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var delivery = CreateDelivery(
                9,
                "nope"u8.ToArray(),
                "other.exchange");

            var settlement = await StorageCacheDeliveryDispatcher.DispatchAsync(
                delivery,
                channel,
                publish,
                new PresenceHotArticleStore(),
                runtime,
                static () => true,
                registry,
                "cache01.usenet.ninja",
                TimeProvider.System,
                NullLogger.Instance,
                TimeSpan.FromSeconds(10),
                CancellationToken.None);

            Assert.Equal(StorageCacheDeliveryDispatcher.Settlement.Acknowledged, settlement);
            Assert.Equal([9UL], channel.Acks);
            Assert.Empty(registry.Snapshot());
        }

        /// <summary>
        /// Asserts a malformed broadcast body is ACK-dropped without NACK or registry mutation.
        /// </summary>
        [Fact]
        public async Task MalformedBroadcast_IsAckDropped()
        {
            var channel = new RecordingManualAckChannel(generation: 5);
            var publish = new RecordingPublishChannel(generation: 5);
            var registry = new StorageFleetRegistry();
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var delivery = CreateDelivery(
                5,
                "{not-json"u8.ToArray(),
                CacheFleetTopology.BroadcastExchangeName,
                contentType: StorageServerAdvertisementWireProtocol.JsonContentType);

            await StorageCacheDeliveryDispatcher.DispatchAsync(
                delivery,
                channel,
                publish,
                new PresenceHotArticleStore(),
                runtime,
                static () => true,
                registry,
                "cache01.usenet.ninja",
                TimeProvider.System,
                NullLogger.Instance,
                TimeSpan.FromSeconds(10),
                CancellationToken.None);

            Assert.Equal([5UL], channel.Acks);
            Assert.Empty(channel.Nacks);
            Assert.Empty(registry.Snapshot());
        }

        /// <summary>Builds a manual-ack delivery stamped with the given exchange and optional RPC fields.</summary>
        /// <param name="tag">Delivery tag recorded in ACK/NACK assertions.</param>
        /// <param name="body">Wire body octets.</param>
        /// <param name="exchange">AMQP exchange name used for dispatch routing.</param>
        /// <param name="correlationId">Optional RPC correlation id.</param>
        /// <param name="replyTo">Optional reply queue name.</param>
        /// <param name="contentType">Optional content type (advertisement JSON when set).</param>
        /// <returns>Delivery consumed by <see cref="StorageCacheDeliveryDispatcher.DispatchAsync"/>.</returns>
        private static RabbitMqManualAckDelivery CreateDelivery(
            ulong tag,
            byte[] body,
            string exchange,
            string? correlationId = null,
            string? replyTo = null,
            string? contentType = null) =>
            new(
                tag,
                body,
                correlationId,
                replyTo,
                contentType,
                null,
                Redelivered: false,
                RoutingKey: string.Empty,
                Exchange: exchange,
                ConsumerTag: "test",
                Generation: 1);
    }
}

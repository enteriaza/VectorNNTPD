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
    public sealed class StorageCacheDeliveryDispatcherTests
    {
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
                CancellationToken.None);

            Assert.Equal(StorageCacheDeliveryDispatcher.Settlement.Acknowledged, settlement);
            Assert.Equal([11UL], channel.Acks);
            Assert.Single(publish.Publications);
            Assert.Empty(registry.Snapshot());
        }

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
                CancellationToken.None);

            Assert.Equal(StorageCacheDeliveryDispatcher.Settlement.Acknowledged, settlement);
            Assert.Equal([7UL], channel.Acks);
            Assert.True(registry.TryGet("cache02.usenet.ninja", out var entry));
            Assert.Equal(10_000, entry.TotalBytes);
            Assert.Empty(publish.Publications);
        }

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
                CancellationToken.None);

            Assert.Equal([3UL], channel.Acks);
            Assert.False(registry.TryGet("cache01.usenet.ninja", out _));
        }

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
                CancellationToken.None);

            Assert.Equal(StorageCacheDeliveryDispatcher.Settlement.NackNoRequeue, settlement);
            Assert.Empty(channel.Acks);
            Assert.Equal([(44UL, false)], channel.Nacks);
        }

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
                CancellationToken.None);

            Assert.Equal(StorageCacheDeliveryDispatcher.Settlement.Acknowledged, settlement);
            Assert.Equal([9UL], channel.Acks);
            Assert.Empty(registry.Snapshot());
        }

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
                CancellationToken.None);

            Assert.Equal([5UL], channel.Acks);
            Assert.Empty(channel.Nacks);
            Assert.Empty(registry.Snapshot());
        }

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

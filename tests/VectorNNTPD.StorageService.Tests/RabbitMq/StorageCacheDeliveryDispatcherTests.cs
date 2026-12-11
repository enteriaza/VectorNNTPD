using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.RabbitMq
{
    public sealed class StorageCacheDeliveryDispatcherTests
    {
        [Fact]
        public async Task RequestsExchange_AcksOnly_WithoutPublishingOrTouchingRegistry()
        {
            var channel = new RecordingManualAckChannel(generation: 1);
            var registry = new StorageFleetRegistry();
            var delivery = CreateDelivery(
                11,
                "request"u8.ToArray(),
                CacheFleetTopology.RequestsExchangeName,
                correlationId: Guid.NewGuid().ToString("D"));

            var settlement = await StorageCacheDeliveryDispatcher.DispatchAsync(
                delivery,
                channel,
                registry,
                "cache01.usenet.ninja",
                TimeProvider.System,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheDeliveryDispatcher.Settlement.Acknowledged, settlement);
            Assert.Equal([11UL], channel.Acks);
            Assert.Empty(channel.Nacks);
            Assert.Empty(registry.Snapshot());
        }

        [Fact]
        public async Task BroadcastExchange_UpdatesRegistry_AndAcks()
        {
            var channel = new RecordingManualAckChannel(generation: 2);
            var registry = new StorageFleetRegistry();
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
                registry,
                "cache01.usenet.ninja",
                TimeProvider.System,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheDeliveryDispatcher.Settlement.Acknowledged, settlement);
            Assert.Equal([7UL], channel.Acks);
            Assert.True(registry.TryGet("cache02.usenet.ninja", out var entry));
            Assert.Equal(10_000, entry.TotalBytes);
        }

        [Fact]
        public async Task SelfBroadcast_IsIgnored_ButAcked()
        {
            var channel = new RecordingManualAckChannel(generation: 3);
            var registry = new StorageFleetRegistry();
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
                registry,
                "cache01.usenet.ninja",
                TimeProvider.System,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal([3UL], channel.Acks);
            Assert.False(registry.TryGet("cache01.usenet.ninja", out _));
        }

        [Fact]
        public async Task UnknownExchange_IsAckDropped_WithoutRegistryUpdate()
        {
            var channel = new RecordingManualAckChannel(generation: 4);
            var registry = new StorageFleetRegistry();
            var delivery = CreateDelivery(
                9,
                "nope"u8.ToArray(),
                "other.exchange");

            var settlement = await StorageCacheDeliveryDispatcher.DispatchAsync(
                delivery,
                channel,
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
            var registry = new StorageFleetRegistry();
            var delivery = CreateDelivery(
                5,
                "{not-json"u8.ToArray(),
                CacheFleetTopology.BroadcastExchangeName,
                contentType: StorageServerAdvertisementWireProtocol.JsonContentType);

            await StorageCacheDeliveryDispatcher.DispatchAsync(
                delivery,
                channel,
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
            string? contentType = null) =>
            new(
                tag,
                body,
                correlationId,
                null,
                contentType,
                null,
                Redelivered: false,
                RoutingKey: string.Empty,
                Exchange: exchange,
                ConsumerTag: "test",
                Generation: 1);
    }
}

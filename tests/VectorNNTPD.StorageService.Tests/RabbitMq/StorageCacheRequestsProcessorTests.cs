using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.RabbitMq
{
    /// <summary>Regresses interim <c>cache.requests</c> consume-and-ACK settlement (no RPC reply).</summary>
    public sealed class StorageCacheRequestsProcessorTests
    {
        [Fact]
        public async Task Delivery_IsAcknowledged_WithoutPublishing()
        {
            var consume = new RecordingManualAckChannel(generation: 3);
            var publish = new RecordingPublishChannel(generation: 3);
            var correlationId = Guid.NewGuid().ToString("D");
            var delivery = CreateDelivery(
                1,
                "test-payload"u8.ToArray(),
                correlationId,
                "nntpd.01.abc.cache.lookup");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, settlement);
            Assert.Equal([1UL], consume.Acks);
            Assert.Empty(consume.Rejects);
            Assert.Empty(publish.Publications);
        }

        [Fact]
        public async Task ReplyTo_IsIgnored_AndNoResponseIsPublished()
        {
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            var delivery = CreateDelivery(
                7,
                """{"version":1,"requestId":"00000000-0000-0000-0000-000000000001","articleId":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"}"""u8.ToArray(),
                Guid.NewGuid().ToString("D"),
                "dedicated-reply-queue");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, settlement);
            Assert.Equal([7UL], consume.Acks);
            Assert.Empty(publish.Publications);
        }

        [Fact]
        public async Task Cancellation_BeforeSettlement_DoesNotAck()
        {
            var consume = new RecordingManualAckChannel(generation: 1);
            using var cts = new CancellationTokenSource();
            cts.Cancel();
            var delivery = CreateDelivery(2, "body"u8.ToArray(), Guid.NewGuid().ToString("D"), "reply-queue");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                NullLogger.Instance,
                cts.Token);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Cancelled, settlement);
            Assert.Empty(consume.Acks);
        }

        [Fact]
        public async Task MissingReplyToAndCorrelationId_StillAcks_WithoutPublishing()
        {
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            var delivery = CreateDelivery(5, "anything"u8.ToArray(), correlationId: null, replyTo: null);

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, settlement);
            Assert.Equal([5UL], consume.Acks);
            Assert.Empty(publish.Publications);
        }

        private static RabbitMqManualAckDelivery CreateDelivery(
            ulong deliveryTag,
            ReadOnlyMemory<byte> body,
            string? correlationId,
            string? replyTo,
            string? requestIdHeader = null) =>
            new(
                deliveryTag,
                body.ToArray(),
                correlationId,
                replyTo,
                StorageArticleLookupWireProtocol.JsonContentType,
                requestIdHeader,
                Redelivered: false,
                RoutingKey: string.Empty,
                Exchange: CacheFleetTopology.RequestsExchangeName,
                ConsumerTag: "test",
                Generation: 1);
    }
}

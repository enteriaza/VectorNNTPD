using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.RabbitMq
{
    /// <summary>Regresses <c>cache.requests</c> presence RPC settlement and reply publication.</summary>
    public sealed class StorageCacheRequestsProcessorTests
    {
        [Fact]
        public async Task Hit_PublishesPositiveResponse_ThenAcks()
        {
            var consume = new RecordingManualAckChannel(generation: 3);
            var publish = new RecordingPublishChannel(generation: 3);
            var runtime = CreateRuntime();
            var articleId = ArticleId.ParseLowerHex(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var requestId = Guid.Parse("00000000-0000-0000-0000-000000000001");
            var correlationId = Guid.NewGuid().ToString("D");
            const string replyTo = "nntpd.01.abc.cache.lookup";
            var delivery = CreateDelivery(
                1,
                SerializeRequest(requestId, articleId),
                correlationId,
                replyTo);

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                runtime,
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, settlement);
            Assert.Equal([1UL], consume.Acks);
            Assert.Empty(consume.Nacks);
            var publication = Assert.Single(publish.Publications);
            Assert.Equal(string.Empty, publication.Exchange);
            Assert.Equal(replyTo, publication.RoutingKey);
            Assert.Equal(correlationId, publication.CorrelationId);
            Assert.Equal(StorageArticleLookupWireProtocol.JsonContentType, publication.ContentType);
            Assert.Equal(requestId.ToString("D"), publication.RequestIdHeader);
            Assert.Equal(CacheFleetTopology.LookupExpirationMilliseconds, publication.ExpirationMilliseconds);
            Assert.False(publication.Persistent);
            Assert.True(publication.Mandatory);
            Assert.True(
                StorageArticleLookupWireProtocol.TryParseResponseV1(
                    publication.Body.Span,
                    out var response,
                    out _));
            Assert.NotNull(response);
            Assert.Equal(requestId, response!.RequestId);
            Assert.Equal(runtime.ServerId, response.ServerId);
            Assert.Equal(runtime.Fqdn, response.Fqdn);
            Assert.Equal(articleId, response.ArticleId);
            Assert.Equal(runtime.BindPortTls, response.ListenerPort);
        }

        [Fact]
        public async Task Miss_AcksWithoutPublishing()
        {
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            var articleId = ArticleId.ParseLowerHex(
                "bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb");
            var delivery = CreateDelivery(
                7,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "dedicated-reply-queue");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                new PresenceHotArticleStore(),
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, settlement);
            Assert.Equal([7UL], consume.Acks);
            Assert.Empty(publish.Publications);
        }

        [Fact]
        public async Task ListenerNotReady_AcksWithoutPublishing_EvenWhenPresent()
        {
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            var articleId = ArticleId.ParseLowerHex(
                "cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                8,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "reply-queue");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => false,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, settlement);
            Assert.Equal([8UL], consume.Acks);
            Assert.Empty(publish.Publications);
        }

        [Fact]
        public async Task StoreNotReady_AcksWithoutPublishing()
        {
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            var articleId = ArticleId.ParseLowerHex(
                "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd");
            var store = new PresenceHotArticleStore { IsReady = false };
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                9,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "reply-queue");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, settlement);
            Assert.Empty(publish.Publications);
            Assert.Equal(0, store.ContainsPublishedCalls);
        }

        [Fact]
        public async Task InvalidRequest_AcksWithoutPublishing()
        {
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            var delivery = CreateDelivery(5, "not-json"u8.ToArray(), Guid.NewGuid().ToString("D"), "reply");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                new PresenceHotArticleStore(),
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, settlement);
            Assert.Equal([5UL], consume.Acks);
            Assert.Empty(publish.Publications);
        }

        [Fact]
        public async Task HitWithoutReplyTo_AcksWithoutPublishing()
        {
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            var articleId = ArticleId.ParseLowerHex(
                "eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                4,
                SerializeRequest(Guid.NewGuid(), articleId),
                correlationId: Guid.NewGuid().ToString("D"),
                replyTo: null);

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, settlement);
            Assert.Empty(publish.Publications);
        }

        [Fact]
        public async Task PublishFailure_NacksWithRequeue_AndDoesNotAck()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "test");
            connection.BeforePublish = static (_, _) =>
                throw new InvalidOperationException("broker confirm failed");
            var consume = new RecordingManualAckChannel(generation: 2);
            var publish = new RecordingPublishChannel(generation: 2, connection);
            var articleId = ArticleId.ParseLowerHex(
                "ffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffffff");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                11,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "reply-queue");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.NackRequeue, settlement);
            Assert.Empty(consume.Acks);
            Assert.Equal([(11UL, true)], consume.Nacks);
        }

        [Fact]
        public async Task UnroutableReply_NacksWithoutRequeue_AndDoesNotAck()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "test");
            connection.BeforePublish = static (_, _) =>
                throw new RabbitMqPublicationUnroutableException();
            var consume = new RecordingManualAckChannel(generation: 2);
            var publish = new RecordingPublishChannel(generation: 2, connection);
            var articleId = ArticleId.ParseLowerHex(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa01");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var requestId = Guid.Parse("00000000-0000-0000-0000-0000000000aa");
            const string replyTo = "vanished-reader-reply-queue";
            var delivery = CreateDelivery(
                21,
                SerializeRequest(requestId, articleId),
                Guid.NewGuid().ToString("D"),
                replyTo);

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.NackNoRequeue, settlement);
            Assert.Empty(consume.Acks);
            Assert.Equal([(21UL, false)], consume.Nacks);
            Assert.Empty(consume.Rejects);
            Assert.Empty(publish.Publications);
        }

        [Fact]
        public async Task UnroutableReply_DoesNotRequeue_SoSecondProcessIsOnlyViaNewDelivery()
        {
            // Terminal NACK (requeue:false) means the broker must not redeliver this tag.
            // A second ProcessAsync only happens if a distinct delivery arrives — not a storm loop.
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "test");
            var publishAttempts = 0;
            connection.BeforePublish = (_, _) =>
            {
                Interlocked.Increment(ref publishAttempts);
                throw new RabbitMqPublicationUnroutableException();
            };
            var consume = new RecordingManualAckChannel(generation: 2);
            var publish = new RecordingPublishChannel(generation: 2, connection);
            var articleId = ArticleId.ParseLowerHex(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa02");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                22,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "gone-reply");

            var first = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);
            Assert.Equal(StorageCacheRequestsProcessor.Settlement.NackNoRequeue, first);
            Assert.Equal(1, publishAttempts);
            Assert.Equal([(22UL, false)], consume.Nacks);

            // Same delivery tag settled again would be invalid; a new tag is a new request.
            var secondDelivery = CreateDelivery(
                23,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "gone-reply");
            var second = await StorageCacheRequestsProcessor.ProcessAsync(
                secondDelivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);
            Assert.Equal(StorageCacheRequestsProcessor.Settlement.NackNoRequeue, second);
            Assert.Equal(2, publishAttempts);
            Assert.Equal([(22UL, false), (23UL, false)], consume.Nacks);
            Assert.Empty(consume.Acks);
        }

        [Fact]
        public async Task ConfirmWithoutReturn_AcksAfterSuccessfulPublish()
        {
            // RecordingPublishChannel completes PublishConfirmedAsync without a return → success path.
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            var articleId = ArticleId.ParseLowerHex(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa03");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                31,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "alive-reply");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, settlement);
            Assert.Equal([31UL], consume.Acks);
            Assert.Empty(consume.Nacks);
            Assert.Single(publish.Publications);
            Assert.True(publish.Publications[0].Mandatory);
        }

        [Fact]
        public async Task ConnectionLossBeforeConfirm_NacksWithRequeue_LeavesAtLeastOnce()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "test");
            connection.BeforePublish = static (_, _) =>
                throw new InvalidOperationException("RabbitMQ publish channel is not open.");
            var consume = new RecordingManualAckChannel(generation: 2);
            var publish = new RecordingPublishChannel(generation: 2, connection);
            var articleId = ArticleId.ParseLowerHex(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa04");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                41,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "reply-queue");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.NackRequeue, settlement);
            Assert.Empty(consume.Acks);
            Assert.Equal([(41UL, true)], consume.Nacks);
        }

        [Fact]
        public async Task CancellationWhileAwaitingConfirm_LeavesDeliveryUnsettled()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "test");
            using var cts = new CancellationTokenSource();
            connection.BeforePublish = (_, token) =>
            {
                cts.Cancel();
                token.ThrowIfCancellationRequested();
                return Task.CompletedTask;
            };
            var consume = new RecordingManualAckChannel(generation: 2);
            var publish = new RecordingPublishChannel(generation: 2, connection);
            var articleId = ArticleId.ParseLowerHex(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa05");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                51,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "reply-queue");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                cts.Token);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Cancelled, settlement);
            Assert.Empty(consume.Acks);
            Assert.Empty(consume.Nacks);
            Assert.Empty(publish.Publications);
        }

        [Fact]
        public async Task ChannelFailureDuringUncertainPublish_DoesNotDoubleSettleAsAck()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "test");
            connection.BeforePublish = static (_, _) =>
                throw new InvalidOperationException("channel fault during publication");
            var consume = new RecordingManualAckChannel(generation: 2);
            var publish = new RecordingPublishChannel(generation: 2, connection);
            var articleId = ArticleId.ParseLowerHex(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa06");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                61,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "reply-queue");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.NackRequeue, settlement);
            Assert.Empty(consume.Acks);
            Assert.Single(consume.Nacks);
            Assert.True(consume.Nacks[0].Requeue);
        }

        [Fact]
        public async Task NoDlx_TerminalUnroutableReject_DoesNotRequeue()
        {
            // Topology declares no DLX on cache.{fqdn}; requeue:false is broker discard, not dead-letter.
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "test");
            connection.BeforePublish = static (_, _) =>
                throw new RabbitMqPublicationUnroutableException();
            var consume = new RecordingManualAckChannel(generation: 2);
            var publish = new RecordingPublishChannel(generation: 2, connection);
            var articleId = ArticleId.ParseLowerHex(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa07");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                71,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "missing-reply");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.NackNoRequeue, settlement);
            Assert.All(consume.Nacks, static n => Assert.False(n.Requeue));
            Assert.Empty(consume.Acks);
        }

        [Fact]
        public async Task Cancellation_BeforeSettlement_DoesNotAck()
        {
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            using var cts = new CancellationTokenSource();
            cts.Cancel();
            var delivery = CreateDelivery(
                2,
                SerializeRequest(
                    Guid.NewGuid(),
                    ArticleId.ParseLowerHex(
                        "1111111111111111111111111111111111111111111111111111111111111111")),
                Guid.NewGuid().ToString("D"),
                "reply-queue");

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                new PresenceHotArticleStore(),
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                cts.Token);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Cancelled, settlement);
            Assert.Empty(consume.Acks);
            Assert.Empty(publish.Publications);
        }

        [Fact]
        public async Task EndpointUsesRuntimeBindPortTls_NotHardCoded()
        {
            var options = StorageServerTestOptions.CreateValid();
            options.BindPortTls = 2443;
            options.ServerId = 7;
            var runtime = StorageServerRuntimeOptionsFactory.Create(options);
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            var articleId = ArticleId.ParseLowerHex(
                "2222222222222222222222222222222222222222222222222222222222222222");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                3,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "reply");

            await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                runtime,
                static () => true,
                NullLogger.Instance,
                CancellationToken.None);

            var publication = Assert.Single(publish.Publications);
            Assert.True(
                StorageArticleLookupWireProtocol.TryParseResponseV1(
                    publication.Body.Span,
                    out var response,
                    out _));
            Assert.Equal(2443, response! .ListenerPort);
            Assert.Equal(7, response.ServerId);
            Assert.Equal(runtime.Fqdn, response.Fqdn);
        }

        private static StorageServerRuntimeOptions CreateRuntime() =>
            StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());

        private static byte[] SerializeRequest(Guid requestId, ArticleId articleId) =>
            StorageArticleLookupWireProtocol.SerializeRequestV1(
                new StorageArticleLookupRequest(
                    StorageArticleLookupWireProtocol.CurrentVersion,
                    requestId,
                    articleId));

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

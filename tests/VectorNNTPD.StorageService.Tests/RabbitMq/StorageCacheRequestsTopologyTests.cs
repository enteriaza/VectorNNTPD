using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.RabbitMq
{
    /// <summary>Regresses the shared <c>cache.{fqdn}</c> topology bound to both fanouts.</summary>
    public sealed class StorageCacheRequestsTopologyTests
    {
        [Fact]
        public void QueueName_IsCachePrefixedNormalizedFqdn()
        {
            Assert.Equal(
                "cache.cache01.usenet.ninja",
                StorageCacheRequestsTopology.BuildQueueName("Cache01.Usenet.Ninja"));
            Assert.Equal(
                CacheFleetTopology.BuildStorageServerRequestQueueName("cache02.usenet.ninja"),
                StorageCacheRequestsTopology.BuildQueueName("cache02.usenet.ninja"));
            Assert.DoesNotContain("fleet", StorageCacheRequestsTopology.BuildQueueName("cache01.usenet.ninja"), StringComparison.Ordinal);
        }

        [Fact]
        public void SingleHost_SelectsClassicQueueArguments()
        {
            var options = CreateOptions(hosts: ["127.0.0.1"]);
            var args = StorageCacheRequestsTopology.BuildQueueArguments(options);
            Assert.Equal("classic", Assert.IsType<string>(args["x-queue-type"]));
            Assert.Equal(10_000L, Assert.IsType<long>(args["x-max-length"]));
            Assert.Equal(60_000L, Assert.IsType<long>(args["x-message-ttl"]));
            Assert.False(args.ContainsKey("x-delivery-limit"));
            Assert.False(args.ContainsKey("x-quorum-initial-group-size"));
            Assert.Equal(ArticleWorkQueueKind.Classic, StorageCacheRequestsTopology.ResolveQueueTopology(options).Kind);
        }

        [Fact]
        public void MultipleHosts_SelectsQuorumQueueArguments()
        {
            var options = CreateOptions(hosts: ["rmq-a", "rmq-b", "rmq-c"]);
            options.ArticleWorkDeliveryLimit = 7;
            options.ArticleWorkQueueMaxLength = 2500;
            options.ArticleWorkQueueMessageTtlMilliseconds = 15_000;
            var args = StorageCacheRequestsTopology.BuildQueueArguments(options);
            Assert.Equal("quorum", Assert.IsType<string>(args["x-queue-type"]));
            Assert.Equal(3L, Assert.IsType<long>(args["x-quorum-initial-group-size"]));
            Assert.Equal(7L, Assert.IsType<long>(args["x-delivery-limit"]));
            Assert.Equal(2500L, Assert.IsType<long>(args["x-max-length"]));
            Assert.Equal(15_000L, Assert.IsType<long>(args["x-message-ttl"]));
            Assert.Equal(ArticleWorkQueueKind.Quorum, StorageCacheRequestsTopology.ResolveQueueTopology(options).Kind);
        }

        [Fact]
        public async Task DeclareAsync_DeclaresBothExchanges_OneQueue_AndBothBindings()
        {
            var channel = new RecordingManualAckChannel(generation: 1);
            var options = CreateOptions(hosts: ["127.0.0.1"]);
            await StorageCacheRequestsTopology.DeclareAsync(
                channel,
                "cache01.usenet.ninja",
                options,
                CancellationToken.None);

            Assert.Equal(
                [
                    ("cache.requests", "fanout", true, false),
                    ("cache.broadcast", "fanout", true, false),
                ],
                channel.Exchanges);
            var queue = Assert.Single(channel.Queues);
            Assert.Equal("cache.cache01.usenet.ninja", queue.Name);
            Assert.True(queue.Durable);
            Assert.False(queue.Exclusive);
            Assert.False(queue.AutoDelete);
            Assert.NotNull(queue.Arguments);
            Assert.Equal("classic", queue.Arguments!["x-queue-type"]);
            Assert.Equal(2, channel.Bindings.Count);
            Assert.Contains(
                channel.Bindings,
                static binding => binding is
                {
                    Queue: "cache.cache01.usenet.ninja",
                    Exchange: "cache.requests",
                    RoutingKey: "",
                });
            Assert.Contains(
                channel.Bindings,
                static binding => binding is
                {
                    Queue: "cache.cache01.usenet.ninja",
                    Exchange: "cache.broadcast",
                    RoutingKey: "",
                });
            Assert.DoesNotContain(channel.Queues, static q => q.Name.Contains("fleet", StringComparison.Ordinal));
        }

        [Fact]
        public async Task DeclareAsync_IsIdempotent_ForCompatibleRedeclaration()
        {
            var channel = new RecordingManualAckChannel(generation: 1);
            var options = CreateOptions(hosts: ["127.0.0.1"]);
            await StorageCacheRequestsTopology.DeclareAsync(
                channel,
                "cache01.usenet.ninja",
                options,
                CancellationToken.None);
            await StorageCacheRequestsTopology.DeclareAsync(
                channel,
                "cache01.usenet.ninja",
                options,
                CancellationToken.None);

            Assert.Equal(4, channel.Exchanges.Count);
            Assert.Equal(2, channel.Queues.Count);
            Assert.Equal(4, channel.Bindings.Count);
            Assert.All(channel.Queues, static q => Assert.Equal("cache.cache01.usenet.ninja", q.Name));
        }

        [Fact]
        public async Task MultipleHosts_DeclareQuorumSharedQueue()
        {
            var channel = new RecordingManualAckChannel(generation: 1);
            var options = CreateOptions(hosts: ["rmq-a", "rmq-b"]);
            await StorageCacheRequestsTopology.DeclareAsync(
                channel,
                "cache01.usenet.ninja",
                options,
                CancellationToken.None);

            var queue = Assert.Single(channel.Queues);
            Assert.Equal("quorum", queue.Arguments!["x-queue-type"]);
            Assert.Equal(2L, queue.Arguments!["x-quorum-initial-group-size"]);
        }

        private static RabbitMqOptions CreateOptions(string[] hosts) =>
            new()
            {
                Hosts = hosts,
                Port = 5672,
                VirtualHost = "/",
                EnableSsl = false,
                Username = "guest",
                Password = "guest",
                ArticleWorkDeliveryLimit = 5,
                ArticleWorkQueueMaxLength = 10000,
                ArticleWorkQueueMessageTtlMilliseconds = 60000,
            };
    }
}

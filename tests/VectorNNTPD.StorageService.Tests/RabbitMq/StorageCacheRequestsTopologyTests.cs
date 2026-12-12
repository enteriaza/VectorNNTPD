using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.RabbitMq
{
    /// <summary>
    /// Regresses exclusive <c>cache.{fqdn}</c> topology helpers: normalized queue naming, classic-only
    /// queue arguments, and declare/bind of both <c>cache.requests</c> and <c>cache.broadcast</c> fanouts.
    /// </summary>
    public sealed class StorageCacheRequestsTopologyTests
    {
        /// <summary>
        /// Asserts queue names are <c>cache.</c> plus invariant-lowercased FQDN and never contain fleet/identity suffixes.
        /// </summary>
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
            Assert.DoesNotContain("identity", StorageCacheRequestsTopology.BuildQueueName("cache01.usenet.ninja"), StringComparison.Ordinal);
        }

        /// <summary>Asserts FQDN normalization trims whitespace and lowercases invariantly for stable queue identity.</summary>
        [Fact]
        public void NormalizeFqdn_IsTrimmedInvariantLowercase()
        {
            Assert.Equal(
                "cache01.usenet.ninja",
                StorageCacheRequestsTopology.NormalizeFqdn("  Cache01.Usenet.Ninja  "));
            Assert.Equal(
                StorageCacheRequestsTopology.BuildQueueName("cache01.usenet.ninja"),
                StorageCacheRequestsTopology.BuildQueueName("CACHE01.USENET.NINJA"));
        }

        /// <summary>
        /// Asserts queue arguments always force classic type (never quorum), carry max-length/TTL, and omit delivery-limit.
        /// </summary>
        [Fact]
        public void BuildQueueArguments_AlwaysClassic_EvenWithMultipleHosts()
        {
            var single = CreateOptions(hosts: ["127.0.0.1"]);
            var multi = CreateOptions(hosts: ["rmq-a", "rmq-b", "rmq-c"]);
            multi.ArticleWorkDeliveryLimit = 7;
            multi.ArticleWorkQueueMaxLength = 2500;
            multi.ArticleWorkQueueMessageTtlMilliseconds = 15_000;

            var singleArgs = StorageCacheRequestsTopology.BuildQueueArguments(single);
            Assert.Equal("classic", Assert.IsType<string>(singleArgs["x-queue-type"]));
            Assert.Equal(10_000L, Assert.IsType<long>(singleArgs["x-max-length"]));
            Assert.Equal(60_000L, Assert.IsType<long>(singleArgs["x-message-ttl"]));
            Assert.False(singleArgs.ContainsKey("x-delivery-limit"));
            Assert.False(singleArgs.ContainsKey("x-quorum-initial-group-size"));

            var multiArgs = StorageCacheRequestsTopology.BuildQueueArguments(multi);
            Assert.Equal("classic", Assert.IsType<string>(multiArgs["x-queue-type"]));
            Assert.Equal(2500L, Assert.IsType<long>(multiArgs["x-max-length"]));
            Assert.Equal(15_000L, Assert.IsType<long>(multiArgs["x-message-ttl"]));
            Assert.False(multiArgs.ContainsKey("x-delivery-limit"));
            Assert.False(multiArgs.ContainsKey("x-quorum-initial-group-size"));
        }

        /// <summary>
        /// Asserts DeclareAsync declares both fanouts, one exclusive auto-delete classic queue, and bindings to both exchanges.
        /// </summary>
        [Fact]
        public async Task DeclareAsync_DeclaresExclusiveAutoDeleteQueue_AndBothBindings()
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
            Assert.False(queue.Durable);
            Assert.True(queue.Exclusive);
            Assert.True(queue.AutoDelete);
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
            Assert.DoesNotContain(channel.Queues, static q => q.Name.Contains("identity", StringComparison.Ordinal));
        }

        /// <summary>Asserts equivalent FQDN spellings declare the same exclusive queue name.</summary>
        [Fact]
        public async Task DeclareAsync_NormalizesEquivalentFqdnsToSameQueue()
        {
            var channel = new RecordingManualAckChannel(generation: 1);
            var options = CreateOptions(hosts: ["127.0.0.1"]);
            await StorageCacheRequestsTopology.DeclareAsync(
                channel,
                "  CACHE01.Usenet.Ninja  ",
                options,
                CancellationToken.None);

            var queue = Assert.Single(channel.Queues);
            Assert.Equal("cache.cache01.usenet.ninja", queue.Name);
            Assert.True(queue.Exclusive);
        }

        /// <summary>
        /// Asserts a compatible redeclare on the same channel repeats exchange/queue/bind calls without changing exclusivity flags.
        /// </summary>
        [Fact]
        public async Task DeclareAsync_IsIdempotent_ForCompatibleRedeclarationOnSameChannel()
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
            Assert.All(channel.Queues, static q =>
            {
                Assert.Equal("cache.cache01.usenet.ninja", q.Name);
                Assert.False(q.Durable);
                Assert.True(q.Exclusive);
                Assert.True(q.AutoDelete);
            });
        }

        /// <summary>
        /// Asserts multi-host RabbitMQ options still declare a classic exclusive auto-delete queue (no quorum group size).
        /// </summary>
        [Fact]
        public async Task MultipleHosts_StillDeclareClassicExclusiveQueue()
        {
            var channel = new RecordingManualAckChannel(generation: 1);
            var options = CreateOptions(hosts: ["rmq-a", "rmq-b"]);
            await StorageCacheRequestsTopology.DeclareAsync(
                channel,
                "cache01.usenet.ninja",
                options,
                CancellationToken.None);

            var queue = Assert.Single(channel.Queues);
            Assert.True(queue.Exclusive);
            Assert.False(queue.Durable);
            Assert.True(queue.AutoDelete);
            Assert.Equal("classic", queue.Arguments!["x-queue-type"]);
            Assert.False(queue.Arguments.ContainsKey("x-quorum-initial-group-size"));
        }

        /// <summary>Builds guest RabbitMQ options with the supplied host list and default Article Work queue limits.</summary>
        /// <param name="hosts">AMQP host entries (single or multi-node).</param>
        /// <returns>Options used by topology argument and declare tests.</returns>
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

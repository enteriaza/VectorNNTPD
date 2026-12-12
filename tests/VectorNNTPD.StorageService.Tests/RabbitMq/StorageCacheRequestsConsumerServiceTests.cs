using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.RabbitMq
{
    /// <summary>
    /// Regresses <see cref="StorageCacheRequestsConsumerService"/> orchestration: worker-count default,
    /// dual-exchange exclusive-queue declare/bind, classic queue under multi-host options, request/broadcast
    /// delivery handling on the shared queue, and worker-channel fault propagation.
    /// </summary>
    public sealed class StorageCacheRequestsConsumerServiceTests
    {
        /// <summary>Asserts the default CacheRequestsWorkerCount resolves to one worker.</summary>
        [Fact]
        public void ResolveWorkerCount_DefaultsToOne()
        {
            var options = StorageServerTestOptions.CreateValid();
            options.CacheRequestsWorkerCount = StorageServerOptions.DefaultCacheRequestsWorkerCount;
            Assert.Equal(1, StorageCacheRequestsConsumerService.ResolveWorkerCount(options));
        }

        /// <summary>
        /// Asserts StartAsync declares both fanouts, one exclusive queue with both bindings, N consume+publish channels,
        /// and StopAsync cancels/disposes those channels and clears WorkerCount.
        /// </summary>
        [Fact]
        public async Task StartAsync_DeclaresBothExchanges_OneQueue_BothBindings_AndWorkers()
        {
            var factory = new RecordingStorageServerRabbitMqConnectionFactory();
            await using var rabbit = CreateRabbitMq(factory, hosts: ["127.0.0.1"]);
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var storage = StorageServerTestOptions.CreateValid();
            storage.CacheRequestsWorkerCount = 3;
            var registry = new StorageFleetRegistry();
            var consumer = CreateConsumer(rabbit, runtime, storage, CreateRabbitMqOptions(["127.0.0.1"]), registry);

            await rabbit.StartAsync(CancellationToken.None);
            await consumer.StartAsync(CancellationToken.None);

            Assert.Equal(
                CacheFleetTopology.BuildStorageServerRequestQueueName(runtime.Fqdn),
                consumer.QueueName);
            Assert.Equal(3, consumer.WorkerCount);

            var connection = factory.LastConnection!;
            var declareChannel = Assert.Single(
                connection.ManualAckChannels,
                static channel => channel.ConsumeCount == 0);
            Assert.Equal(
                [
                    ("cache.requests", "fanout", true, false),
                    ("cache.broadcast", "fanout", true, false),
                ],
                declareChannel.Exchanges);
            var queue = Assert.Single(declareChannel.Queues);
            Assert.Equal(consumer.QueueName, queue.Name);
            Assert.False(queue.Durable);
            Assert.True(queue.Exclusive);
            Assert.True(queue.AutoDelete);
            Assert.Equal("classic", queue.Arguments!["x-queue-type"]);
            Assert.Equal(2, declareChannel.Bindings.Count);
            Assert.Contains(
                declareChannel.Bindings,
                binding => binding == (consumer.QueueName, "cache.requests", string.Empty));
            Assert.Contains(
                declareChannel.Bindings,
                binding => binding == (consumer.QueueName, "cache.broadcast", string.Empty));
            Assert.DoesNotContain(declareChannel.Queues, static q => q.Name.Contains("fleet", StringComparison.Ordinal));

            var consumeChannels = connection.ManualAckChannels
                .Where(static channel => channel.ConsumeCount > 0)
                .ToArray();
            Assert.Equal(3, consumeChannels.Length);
            Assert.All(consumeChannels, channel =>
            {
                Assert.Equal(consumer.QueueName, channel.ConsumedQueue);
                Assert.Equal((ushort)1, channel.PrefetchCount);
            });
            Assert.Equal(3, connection.PublishChannels.Count);
            Assert.Equal(3 + 1, connection.ManualAckChannels.Count);

            await consumer.StopAsync(CancellationToken.None);
            Assert.All(consumeChannels, static channel => Assert.Equal(1, channel.CancelCount));
            Assert.All(consumeChannels, static channel => Assert.Equal(1, channel.DisposeCount));
            Assert.All(connection.PublishChannels, static channel => Assert.Equal(1, channel.DisposeCount));
            Assert.Equal(0, consumer.WorkerCount);
        }

        /// <summary>
        /// Asserts multi-host options still declare a classic exclusive auto-delete queue without quorum arguments.
        /// </summary>
        [Fact]
        public async Task MultipleHosts_StillDeclareClassicExclusiveQueue()
        {
            var hosts = new[] { "rmq-a", "rmq-b" };
            var factory = new RecordingStorageServerRabbitMqConnectionFactory();
            await using var rabbit = CreateRabbitMq(factory, hosts);
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var consumer = CreateConsumer(
                rabbit,
                runtime,
                StorageServerTestOptions.CreateValid(),
                CreateRabbitMqOptions(hosts),
                new StorageFleetRegistry());

            await rabbit.StartAsync(CancellationToken.None);
            await consumer.StartAsync(CancellationToken.None);

            var declareChannel = Assert.Single(
                factory.LastConnection!.ManualAckChannels,
                static channel => channel.ConsumeCount == 0);
            var queue = Assert.Single(declareChannel.Queues);
            Assert.False(queue.Durable);
            Assert.True(queue.Exclusive);
            Assert.True(queue.AutoDelete);
            Assert.Equal("classic", queue.Arguments!["x-queue-type"]);
            Assert.False(queue.Arguments.ContainsKey("x-quorum-initial-group-size"));

            await consumer.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Asserts an invalid requests-exchange body through a live worker ACKs without publishing or registry updates.
        /// </summary>
        [Fact]
        public async Task RequestDelivery_InvalidBody_AcksWithoutPublishingResponse()
        {
            var factory = new RecordingStorageServerRabbitMqConnectionFactory();
            await using var rabbit = CreateRabbitMq(factory, hosts: ["127.0.0.1"]);
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var registry = new StorageFleetRegistry();
            var consumer = CreateConsumer(
                rabbit,
                runtime,
                StorageServerTestOptions.CreateValid(),
                CreateRabbitMqOptions(["127.0.0.1"]),
                registry);

            await rabbit.StartAsync(CancellationToken.None);
            await consumer.StartAsync(CancellationToken.None);

            var connection = factory.LastConnection!;
            var consume = Assert.Single(connection.ManualAckChannels, static c => c.ConsumeCount > 0);
            var publish = Assert.Single(connection.PublishChannels);
            var correlationId = Guid.NewGuid().ToString("D");

            await consume.DeliverAsync(
                11,
                "test-request"u8.ToArray(),
                correlationId,
                "nntpd.01.reply.cache.lookup",
                exchange: CacheFleetTopology.RequestsExchangeName);

            Assert.Equal([11UL], consume.Acks);
            Assert.Empty(consume.Rejects);
            Assert.Empty(publish.Publications);
            Assert.Empty(registry.Snapshot());

            await consumer.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Asserts a broadcast delivery on the shared queue updates the fleet registry and ACKs without a reply publish.
        /// </summary>
        [Fact]
        public async Task BroadcastDelivery_UpdatesRegistry_OnSameQueue()
        {
            var factory = new RecordingStorageServerRabbitMqConnectionFactory();
            await using var rabbit = CreateRabbitMq(factory, hosts: ["127.0.0.1"]);
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var registry = new StorageFleetRegistry();
            var consumer = CreateConsumer(
                rabbit,
                runtime,
                StorageServerTestOptions.CreateValid(),
                CreateRabbitMqOptions(["127.0.0.1"]),
                registry);

            await rabbit.StartAsync(CancellationToken.None);
            await consumer.StartAsync(CancellationToken.None);

            var consume = Assert.Single(factory.LastConnection!.ManualAckChannels, static c => c.ConsumeCount > 0);
            var peer = new StorageServerAdvertisement(
                1,
                2,
                "cache02.usenet.ninja",
                9_000,
                3_000,
                6_000,
                DateTimeOffset.UtcNow,
                1191);
            await consume.DeliverAsync(
                21,
                StorageServerAdvertisementWireProtocol.SerializeV1(peer),
                correlationId: string.Empty,
                replyTo: string.Empty,
                contentType: StorageServerAdvertisementWireProtocol.JsonContentType,
                exchange: CacheFleetTopology.BroadcastExchangeName);

            Assert.Equal([21UL], consume.Acks);
            Assert.True(registry.TryGet("cache02.usenet.ninja", out var entry));
            Assert.Equal(9_000, entry.TotalBytes);
            Assert.Empty(Assert.Single(factory.LastConnection!.PublishChannels).Publications);

            await consumer.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Asserts a worker channel fault completes the consumer Execution task faultedly while StopAsync still runs.
        /// </summary>
        [Fact]
        public async Task WorkerChannelFault_FaultsExecution()
        {
            var factory = new RecordingStorageServerRabbitMqConnectionFactory();
            await using var rabbit = CreateRabbitMq(factory, hosts: ["127.0.0.1"]);
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var consumer = CreateConsumer(
                rabbit,
                runtime,
                StorageServerTestOptions.CreateValid(),
                CreateRabbitMqOptions(["127.0.0.1"]),
                new StorageFleetRegistry());

            await rabbit.StartAsync(CancellationToken.None);
            await consumer.StartAsync(CancellationToken.None);

            var execution = consumer.Execution;
            Assert.NotNull(execution);
            Assert.False(execution.IsCompleted);

            var consume = Assert.Single(
                factory.LastConnection!.ManualAckChannels,
                static c => c.ConsumeCount > 0);
            consume.RaiseChannelFaulted("broker closed channel");

            var fault = await Record.ExceptionAsync(() => execution.WaitAsync(TimeSpan.FromSeconds(5)));
            Assert.NotNull(fault);

            await consumer.StopAsync(CancellationToken.None);
        }

        /// <summary>Constructs the production consumer with injected options and fleet registry.</summary>
        /// <param name="rabbit">RabbitMqService under test.</param>
        /// <param name="runtime">Runtime FQDN/identity snapshot.</param>
        /// <param name="storage">StorageServer options (worker count).</param>
        /// <param name="rabbitMq">RabbitMQ options (hosts/topology arguments).</param>
        /// <param name="registry">Fleet registry updated by broadcast deliveries.</param>
        /// <returns>Consumer service under test.</returns>
        private static StorageCacheRequestsConsumerService CreateConsumer(
            RabbitMqService rabbit,
            StorageServerRuntimeOptions runtime,
            StorageServerOptions storage,
            RabbitMqOptions rabbitMq,
            IStorageFleetRegistry registry) =>
            new(
                rabbit,
                runtime,
                Options.Create(rabbitMq),
                Options.Create(storage),
                registry,
                NullLogger<StorageCacheRequestsConsumerService>.Instance);

        /// <summary>Creates a RabbitMqService against the recording factory for the given hosts.</summary>
        /// <param name="factory">Recording connection factory.</param>
        /// <param name="hosts">AMQP host list copied into options.</param>
        /// <returns>Unstarted RabbitMqService.</returns>
        private static RabbitMqService CreateRabbitMq(
            IRabbitMqConnectionFactory factory,
            string[] hosts)
        {
            var options = CreateRabbitMqOptions(hosts);
            return new RabbitMqService(
                factory,
                Options.Create(options),
                new DelegateRabbitMqConnectionNameProvider(() => "VectorNNTPD.StorageService:cache01.usenet.ninja"),
                NullLogger<RabbitMqService>.Instance);
        }

        /// <summary>Guest RabbitMQ options for the supplied host list.</summary>
        /// <param name="hosts">AMQP hosts.</param>
        /// <returns>Options snapshot.</returns>
        private static RabbitMqOptions CreateRabbitMqOptions(string[] hosts) =>
            new()
            {
                Hosts = hosts,
                Port = 5672,
                VirtualHost = "/",
                EnableSsl = false,
                Username = "guest",
                Password = "guest",
                PoolReconnectBaseDelayMs = 50,
                PoolReconnectMaxDelayMs = 50,
                ArticleWorkDeliveryLimit = 5,
                ArticleWorkQueueMaxLength = 10000,
                ArticleWorkQueueMessageTtlMilliseconds = 60000,
            };
    }
}

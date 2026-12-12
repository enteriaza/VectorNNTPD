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
    /// Regresses exclusive <c>cache.{fqdn}</c> ownership via the recording double's exclusive-queue table.
    /// </summary>
    /// <remarks>
    /// Cross-connection exclusivity here is simulated by
    /// <see cref="RecordingExclusiveQueueOwnershipTable"/>. That proves declare-before-consume and
    /// fail-closed startup against the same flags production uses. It is not a live RabbitMQ broker
    /// proof of exclusive-queue semantics.
    /// </remarks>
    public sealed class StorageCacheRequestsExclusiveOwnershipTests
    {
        /// <summary>
        /// Asserts the first owner declares an exclusive auto-delete classic queue, holds it in the recording table, and starts a consumer.
        /// </summary>
        [Fact]
        public async Task FirstConnection_DeclaresBindsAndConsumesExclusiveQueue()
        {
            var factory = new RecordingStorageServerRabbitMqConnectionFactory();
            await using var rabbit = CreateRabbitMq(factory, "VectorNNTPD.StorageService:cache01.usenet.ninja");
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var consumer = CreateConsumer(rabbit, runtime);

            await rabbit.StartAsync(CancellationToken.None);
            await consumer.StartAsync(CancellationToken.None);

            Assert.Equal(
                CacheFleetTopology.BuildStorageServerRequestQueueName(runtime.Fqdn),
                consumer.QueueName);
            Assert.Equal(1, consumer.WorkerCount);

            var connection = factory.LastConnection!;
            var declareChannel = Assert.Single(
                connection.ManualAckChannels,
                static channel => channel.ConsumeCount == 0);
            var queue = Assert.Single(declareChannel.Queues);
            Assert.Equal(consumer.QueueName, queue.Name);
            Assert.False(queue.Durable);
            Assert.True(queue.Exclusive);
            Assert.True(queue.AutoDelete);
            Assert.True(factory.ExclusiveQueues.IsHeld(consumer.QueueName));
            Assert.Contains(
                connection.ManualAckChannels,
                static c => c.ConsumeCount > 0 && c.ConsumedQueue == "cache.cache01.usenet.ninja");

            await consumer.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Asserts a second connection for the same FQDN fails declare/claim, starts no workers, and never consumes.
        /// </summary>
        [Fact]
        public async Task SecondIndependentConnection_FailsDeclare_AndNeverConsumes()
        {
            var exclusiveQueues = new RecordingExclusiveQueueOwnershipTable();
            var firstFactory = new RecordingStorageServerRabbitMqConnectionFactory(exclusiveQueues);
            var secondFactory = new RecordingStorageServerRabbitMqConnectionFactory(exclusiveQueues);

            await using var firstRabbit = CreateRabbitMq(firstFactory, "VectorNNTPD.StorageService:owner-a");
            await using var secondRabbit = CreateRabbitMq(secondFactory, "VectorNNTPD.StorageService:owner-b");
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());

            var first = CreateConsumer(firstRabbit, runtime);
            await firstRabbit.StartAsync(CancellationToken.None);
            await first.StartAsync(CancellationToken.None);
            Assert.Equal(1, first.WorkerCount);
            var firstConsumeCount = firstFactory.LastConnection!.ManualAckChannels.Count(static c => c.ConsumeCount > 0);
            Assert.True(firstConsumeCount >= 1);

            var second = CreateConsumer(secondRabbit, runtime);
            await secondRabbit.StartAsync(CancellationToken.None);
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                () => second.StartAsync(CancellationToken.None));
            Assert.Contains("cache.cache01.usenet.ninja", ex.Message, StringComparison.Ordinal);
            Assert.Contains("could not be claimed", ex.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(0, second.WorkerCount);
            Assert.DoesNotContain(
                secondFactory.LastConnection!.ManualAckChannels,
                static c => c.ConsumeCount > 0);

            await first.StopAsync(CancellationToken.None);
        }

        /// <summary>Asserts distinct FQDNs can each own a queue and run workers concurrently.</summary>
        [Fact]
        public async Task DifferentFqdns_CanOperateConcurrently()
        {
            var exclusiveQueues = new RecordingExclusiveQueueOwnershipTable();
            var factoryA = new RecordingStorageServerRabbitMqConnectionFactory(exclusiveQueues);
            var factoryB = new RecordingStorageServerRabbitMqConnectionFactory(exclusiveQueues);
            await using var rabbitA = CreateRabbitMq(factoryA, "VectorNNTPD.StorageService:cache01");
            await using var rabbitB = CreateRabbitMq(factoryB, "VectorNNTPD.StorageService:cache02");

            var runtimeA = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var optionsB = StorageServerTestOptions.CreateValid();
            optionsB.ServerId = 2;
            var runtimeB = StorageServerRuntimeOptionsFactory.Create(optionsB);

            var consumerA = CreateConsumer(rabbitA, runtimeA);
            var consumerB = CreateConsumer(rabbitB, runtimeB);
            await rabbitA.StartAsync(CancellationToken.None);
            await rabbitB.StartAsync(CancellationToken.None);
            await consumerA.StartAsync(CancellationToken.None);
            await consumerB.StartAsync(CancellationToken.None);

            Assert.Equal(1, consumerA.WorkerCount);
            Assert.Equal(1, consumerB.WorkerCount);
            Assert.NotEqual(consumerA.QueueName, consumerB.QueueName);

            await consumerA.StopAsync(CancellationToken.None);
            await consumerB.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Asserts disposing the owning RabbitMqService releases exclusive ownership so a replacement instance can claim.
        /// </summary>
        [Fact]
        public async Task OwningConnectionDispose_ReleasesQueue_ForReplacementInstance()
        {
            var exclusiveQueues = new RecordingExclusiveQueueOwnershipTable();
            var firstFactory = new RecordingStorageServerRabbitMqConnectionFactory(exclusiveQueues);
            var secondFactory = new RecordingStorageServerRabbitMqConnectionFactory(exclusiveQueues);
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var queueName = CacheFleetTopology.BuildStorageServerRequestQueueName(runtime.Fqdn);

            await using (var firstRabbit = CreateRabbitMq(firstFactory, "VectorNNTPD.StorageService:owner-a"))
            {
                var first = CreateConsumer(firstRabbit, runtime);
                await firstRabbit.StartAsync(CancellationToken.None);
                await first.StartAsync(CancellationToken.None);
                Assert.True(exclusiveQueues.IsHeld(queueName));
                await first.StopAsync(CancellationToken.None);
            }

            // RabbitMqService dispose closes the owning AMQP connection → exclusive queue released.
            Assert.False(exclusiveQueues.IsHeld(queueName));

            await using var secondRabbit = CreateRabbitMq(secondFactory, "VectorNNTPD.StorageService:owner-b");
            var second = CreateConsumer(secondRabbit, runtime);
            await secondRabbit.StartAsync(CancellationToken.None);
            await second.StartAsync(CancellationToken.None);
            Assert.Equal(1, second.WorkerCount);
            Assert.True(exclusiveQueues.IsHeld(queueName));
            await second.StopAsync(CancellationToken.None);
        }

        /// <summary>Asserts a blank FQDN fails before any channel declare occurs.</summary>
        [Fact]
        public async Task MissingFqdn_FailsValidationBeforeDeclare()
        {
            var factory = new RecordingStorageServerRabbitMqConnectionFactory();
            await using var rabbit = CreateRabbitMq(factory, "VectorNNTPD.StorageService:missing-fqdn");
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid()) with
            {
                Fqdn = " ",
            };
            var consumer = CreateConsumer(rabbit, runtime);

            await rabbit.StartAsync(CancellationToken.None);
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                () => consumer.StartAsync(CancellationToken.None));
            Assert.Contains("FQDN", ex.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Empty(factory.LastConnection!.ManualAckChannels);
        }

        /// <summary>
        /// Asserts starting the consumer before RabbitMQ is ready fails closed with zero workers.
        /// </summary>
        [Fact]
        public async Task StartupFailureBeforeWorkers_LeavesNoConsumers()
        {
            var factory = new RecordingStorageServerRabbitMqConnectionFactory();
            await using var rabbit = CreateRabbitMq(factory, "VectorNNTPD.StorageService:not-ready");
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var consumer = CreateConsumer(rabbit, runtime);

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                () => consumer.StartAsync(CancellationToken.None));
            Assert.Contains("RabbitMQ connection is not ready", ex.Message, StringComparison.Ordinal);
            Assert.Equal(0, consumer.WorkerCount);
        }

        /// <summary>Asserts missing ServerId fails StorageServer options validation (not silently treated as zero).</summary>
        [Fact]
        public void ServerId_Missing_FailsOptionsValidation()
        {
            var options = StorageServerTestOptions.CreateValid();
            options.ServerId = null;
            var result = new StorageServerOptionsValidator().Validate(null, options);
            Assert.True(result.Failed);
            Assert.Contains(result.Failures!, static f => f.Contains("ServerId", StringComparison.Ordinal));
        }

        /// <summary>Constructs a cache consumer against the recording RabbitMQ service and fleet registry.</summary>
        /// <param name="rabbit">Started or unstarted RabbitMqService under test.</param>
        /// <param name="runtime">Runtime options supplying the FQDN/queue identity.</param>
        /// <returns>Consumer service ready for StartAsync.</returns>
        private static StorageCacheRequestsConsumerService CreateConsumer(
            RabbitMqService rabbit,
            StorageServerRuntimeOptions runtime) =>
            new(
                rabbit,
                runtime,
                Options.Create(CreateRabbitMqOptions()),
                Options.Create(StorageServerTestOptions.CreateValid()),
                new StorageFleetRegistry(),
                NullLogger<StorageCacheRequestsConsumerService>.Instance);

        /// <summary>Creates a RabbitMqService wired to the recording connection factory.</summary>
        /// <param name="factory">Recording factory (optionally sharing an exclusive-queue table).</param>
        /// <param name="connectionName">Logical AMQP connection name.</param>
        /// <returns>Unstarted RabbitMqService.</returns>
        private static RabbitMqService CreateRabbitMq(
            IRabbitMqConnectionFactory factory,
            string connectionName) =>
            new(
                factory,
                Options.Create(CreateRabbitMqOptions()),
                new DelegateRabbitMqConnectionNameProvider(() => connectionName),
                NullLogger<RabbitMqService>.Instance);

        /// <summary>Guest loopback RabbitMQ options used by exclusive-ownership recording tests.</summary>
        /// <returns>Options snapshot for the recording factory.</returns>
        private static RabbitMqOptions CreateRabbitMqOptions() =>
            new()
            {
                Hosts = ["127.0.0.1"],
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

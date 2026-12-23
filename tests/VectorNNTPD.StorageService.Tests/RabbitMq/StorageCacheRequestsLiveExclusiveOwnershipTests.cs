using System.Diagnostics;
using System.Net.Http.Headers;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Tests.Fixtures;

namespace VectorNNTPD.StorageService.Tests.RabbitMq
{
    /// <summary>
    /// Live three-node RabbitMQ cluster verification of exclusive <c>cache.{fqdn}</c> ownership:
    /// declare/consume, duplicate-owner reject, concurrent distinct FQDNs, connection dispose/abort
    /// queue deletion, owning-node stop failover, fanout routing only while owned, and reclaim after reconnect.
    /// </summary>
    /// <remarks>
    /// Opt-in only (<see cref="StorageRabbitMqClusterLabOptions.EnableEnvironmentVariable"/>). Uses the
    /// production <see cref="StorageCacheRequestsTopology"/> / <see cref="StorageCacheRequestsConsumerService"/>
    /// against real AMQP connections to distinct cluster nodes. Does not use
    /// <c>RecordingExclusiveQueueOwnershipTable</c>.
    /// </remarks>
    [Collection("LiveRabbitMqCluster")]
    public sealed class StorageCacheRequestsLiveExclusiveOwnershipTests
    {
        /// <summary>
        /// Asserts the first owner through node 1 declares a non-durable exclusive auto-delete classic queue and starts one worker.
        /// </summary>
        [Fact]
        public async Task A_FirstOwner_DeclaresExclusiveQueue_AndConsumes_ThroughNode1()
        {
            StorageRabbitMqClusterLabOptions.SkipUnlessEnabled();
            EnsureLabClusterReady();
            var fqdn = NewFqdn("owner-a");
            var queue = StorageCacheRequestsTopology.BuildQueueName(fqdn);

            await using var rabbit = await StartRabbitAsync(
                StorageRabbitMqClusterLabOptions.Node1,
                "n3-live-owner-a");
            var consumer = CreateConsumer(rabbit, fqdn, StorageRabbitMqClusterLabOptions.Node1);
            await consumer.StartAsync(CancellationToken.None);

            Assert.Equal(queue, consumer.QueueName);
            Assert.Equal(1, consumer.WorkerCount);
            var info = await WaitForQueueAsync(queue, present: true);
            Assert.False(info.Durable);
            Assert.True(info.Exclusive);
            Assert.True(info.AutoDelete);
            Assert.True(
                string.Equals(info.Type, "classic", StringComparison.OrdinalIgnoreCase)
                || string.IsNullOrEmpty(info.Type));

            await consumer.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Asserts a duplicate owner via node 2 fails claim, starts no workers, and leaves the original owner consuming.
        /// </summary>
        [Fact]
        public async Task B_DuplicateOwner_ThroughNode2_FailsDeclare_NeverConsumes_OwnerAContinues()
        {
            StorageRabbitMqClusterLabOptions.SkipUnlessEnabled();
            EnsureLabClusterReady();
            var fqdn = NewFqdn("dup");
            var queue = StorageCacheRequestsTopology.BuildQueueName(fqdn);

            await using var rabbitA = await StartRabbitAsync(
                StorageRabbitMqClusterLabOptions.Node1,
                "n3-live-dup-a");
            var consumerA = CreateConsumer(rabbitA, fqdn, StorageRabbitMqClusterLabOptions.Node1);
            await consumerA.StartAsync(CancellationToken.None);
            Assert.Equal(1, consumerA.WorkerCount);
            await WaitForQueueAsync(queue, present: true);

            await using var rabbitB = await StartRabbitAsync(
                StorageRabbitMqClusterLabOptions.Node2,
                "n3-live-dup-b");
            var consumerB = CreateConsumer(rabbitB, fqdn, StorageRabbitMqClusterLabOptions.Node2);
            var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                () => consumerB.StartAsync(CancellationToken.None));
            Assert.Contains(queue, ex.Message, StringComparison.Ordinal);
            Assert.Contains("could not be claimed", ex.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(0, consumerB.WorkerCount);

            // Owner A still owns and consumes.
            Assert.Equal(1, consumerA.WorkerCount);
            var stillHeld = await WaitForQueueAsync(queue, present: true);
            Assert.True(stillHeld.Exclusive);

            await consumerA.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Asserts distinct FQDNs on different nodes each own their exclusive queues and run workers concurrently.
        /// </summary>
        [Fact]
        public async Task C_DifferentFqdn_ThroughNode3_OperatesConcurrently()
        {
            StorageRabbitMqClusterLabOptions.SkipUnlessEnabled();
            EnsureLabClusterReady();
            var fqdnA = NewFqdn("conc-a");
            var fqdnC = NewFqdn("conc-c");
            var queueA = StorageCacheRequestsTopology.BuildQueueName(fqdnA);
            var queueC = StorageCacheRequestsTopology.BuildQueueName(fqdnC);

            await using var rabbitA = await StartRabbitAsync(
                StorageRabbitMqClusterLabOptions.Node1,
                "n3-live-conc-a");
            await using var rabbitC = await StartRabbitAsync(
                StorageRabbitMqClusterLabOptions.Node3,
                "n3-live-conc-c");
            var consumerA = CreateConsumer(rabbitA, fqdnA, StorageRabbitMqClusterLabOptions.Node1);
            var consumerC = CreateConsumer(rabbitC, fqdnC, StorageRabbitMqClusterLabOptions.Node3);
            await consumerA.StartAsync(CancellationToken.None);
            await consumerC.StartAsync(CancellationToken.None);

            Assert.Equal(1, consumerA.WorkerCount);
            Assert.Equal(1, consumerC.WorkerCount);
            Assert.NotEqual(queueA, queueC);
            await WaitForQueueAsync(queueA, present: true);
            await WaitForQueueAsync(queueC, present: true);

            await consumerA.StopAsync(CancellationToken.None);
            await consumerC.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Asserts disposing the owning RabbitMqService deletes the exclusive queue so a replacement on another node can claim it.
        /// </summary>
        [Fact]
        public async Task D_OwnerConnectionDispose_DeletesQueue_ReplacementCanClaim()
        {
            StorageRabbitMqClusterLabOptions.SkipUnlessEnabled();
            EnsureLabClusterReady();
            var fqdn = NewFqdn("release");
            var queue = StorageCacheRequestsTopology.BuildQueueName(fqdn);

            await using (var rabbitA = await StartRabbitAsync(
                             StorageRabbitMqClusterLabOptions.Node1,
                             "n3-live-release-a"))
            {
                var consumerA = CreateConsumer(rabbitA, fqdn, StorageRabbitMqClusterLabOptions.Node1);
                await consumerA.StartAsync(CancellationToken.None);
                await WaitForQueueAsync(queue, present: true);
                await consumerA.StopAsync(CancellationToken.None);
            }

            // Disposing RabbitMqService closes the owning AMQP connection → exclusive queue deleted.
            await WaitForQueueAsync(queue, present: false);

            await using var rabbitB = await StartRabbitAsync(
                StorageRabbitMqClusterLabOptions.Node2,
                "n3-live-release-b");
            var consumerB = CreateConsumer(rabbitB, fqdn, StorageRabbitMqClusterLabOptions.Node2);
            await consumerB.StartAsync(CancellationToken.None);
            Assert.Equal(1, consumerB.WorkerCount);
            var reclaimed = await WaitForQueueAsync(queue, present: true);
            Assert.True(reclaimed.Exclusive);
            await consumerB.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Asserts abrupt dispose of the owning AMQP connection deletes the exclusive queue cluster-wide without ordered consumer shutdown.
        /// </summary>
        [Fact]
        public async Task D_AbruptConnectionAbort_DeletesQueue_AcrossCluster()
        {
            StorageRabbitMqClusterLabOptions.SkipUnlessEnabled();
            EnsureLabClusterReady();
            var fqdn = NewFqdn("abort");
            var queue = StorageCacheRequestsTopology.BuildQueueName(fqdn);

            var options = StorageRabbitMqClusterLabOptions.CreateOptionsForNode(
                StorageRabbitMqClusterLabOptions.Node1);
            var factory = new RabbitMqClientConnectionFactory(
                NullLogger<RabbitMqClientConnectionFactory>.Instance);
            await using var connection = await factory.ConnectAsync(
                options,
                "n3-live-abort-owner",
                CancellationToken.None);
            await using (var channel = await connection
                           .CreateManualAckChannelAsync(generation: 1, CancellationToken.None))
            {
                await StorageCacheRequestsTopology.DeclareAsync(
                    channel,
                    fqdn,
                    options,
                    CancellationToken.None);
            }

            await WaitForQueueAsync(queue, present: true);

            // Abrupt dispose of the owning connection (no consumer cancel / channel close ordered shutdown).
            await connection.DisposeAsync();

            await WaitForQueueAsync(queue, present: false);
        }

        /// <summary>
        /// Asserts stopping the owning RabbitMQ node deletes the exclusive queue; a survivor can reclaim while a third owner is still rejected.
        /// </summary>
        [Fact]
        public async Task E_OwnerNodeStop_DeletesExclusiveQueue_ReplacementViaOtherNode()
        {
            StorageRabbitMqClusterLabOptions.SkipUnlessEnabled();
            EnsureLabClusterReady();
            var fqdn = NewFqdn("nodefail");
            var queue = StorageCacheRequestsTopology.BuildQueueName(fqdn);
            var node1Stopped = false;

            try
            {
                await using var rabbitA = await StartRabbitAsync(
                    StorageRabbitMqClusterLabOptions.Node1,
                    "n3-live-nodefail-a");
                var consumerA = CreateConsumer(rabbitA, fqdn, StorageRabbitMqClusterLabOptions.Node1);
                await consumerA.StartAsync(CancellationToken.None);
                await WaitForQueueAsync(queue, present: true);

                StopColocatedNode(1);
                node1Stopped = true;

                // Exclusive classic queue was hosted with the connection on node 1 — gone after node stop.
                // Management on node 1 is down; probe via rabbitmqctl on a surviving node.
                await WaitForQueueViaCtlAsync(erlangNode: 2, queue, present: false);

                // Remaining cluster members stay up.
                Assert.True(PingNode(2));
                Assert.True(PingNode(3));

                await using var rabbitB = await StartRabbitAsync(
                    StorageRabbitMqClusterLabOptions.Node2,
                    "n3-live-nodefail-b");
                var consumerB = CreateConsumer(rabbitB, fqdn, StorageRabbitMqClusterLabOptions.Node2);
                await consumerB.StartAsync(CancellationToken.None);
                Assert.Equal(1, consumerB.WorkerCount);
                await WaitForQueueViaCtlAsync(erlangNode: 2, queue, present: true);

                // Second owner still rejected while replacement owns.
                await using var rabbitC = await StartRabbitAsync(
                    StorageRabbitMqClusterLabOptions.Node3,
                    "n3-live-nodefail-c");
                var consumerC = CreateConsumer(rabbitC, fqdn, StorageRabbitMqClusterLabOptions.Node3);
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                    () => consumerC.StartAsync(CancellationToken.None));
                Assert.Contains(queue, ex.Message, StringComparison.Ordinal);
                Assert.Equal(0, consumerC.WorkerCount);

                await consumerB.StopAsync(CancellationToken.None);
            }
            finally
            {
                if (node1Stopped)
                {
                    StartColocatedNode(1);
                    AwaitNodeStartup(1);
                }
            }
        }

        /// <summary>
        /// Asserts fanout publishes deliver only to the exclusive owner, duplicate declare fails while held, and deletion leaves no durable stale queue.
        /// </summary>
        [Fact]
        public async Task F_RequestRouting_DeliversOnlyToOwner_AndNotAfterDeletion()
        {
            StorageRabbitMqClusterLabOptions.SkipUnlessEnabled();
            EnsureLabClusterReady();
            var fqdn = NewFqdn("route");
            var queue = StorageCacheRequestsTopology.BuildQueueName(fqdn);
            var delivered = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);

            await using var rabbitA = await StartRabbitAsync(
                StorageRabbitMqClusterLabOptions.Node1,
                "n3-live-route-a");
            Assert.True(rabbitA.TryGetCurrent(out var handle));
            await using (var declareChannel = await handle.Connection
                           .CreateManualAckChannelAsync(handle.Generation, CancellationToken.None))
            {
                await StorageCacheRequestsTopology.DeclareAsync(
                    declareChannel,
                    fqdn,
                    StorageRabbitMqClusterLabOptions.CreateOptionsForNode(StorageRabbitMqClusterLabOptions.Node1),
                    CancellationToken.None);
            }

            await using var consumeChannel = await handle.Connection
                .CreateManualAckChannelAsync(handle.Generation, CancellationToken.None);
            _ = await consumeChannel.BasicConsumeAsync(
                queue,
                prefetchCount: 1,
                onDelivery: async delivery =>
                {
                    delivered.TrySetResult(Encoding.UTF8.GetString(delivery.Body.Span));
                    await consumeChannel.BasicAckAsync(delivery.DeliveryTag, CancellationToken.None);
                },
                CancellationToken.None);

            await using var publisher = await StartRabbitAsync(
                StorageRabbitMqClusterLabOptions.Node2,
                "n3-live-route-pub");
            Assert.True(publisher.TryGetCurrent(out var pubHandle));
            await using (var pubChannel = await pubHandle.Connection
                           .CreatePublishChannelAsync(pubHandle.Generation, CancellationToken.None))
            {
                var body = Encoding.UTF8.GetBytes("n3-route-probe-" + Guid.NewGuid().ToString("N"));
                await pubChannel.PublishConfirmedAsync(
                    new RabbitMqConfirmedPublication(
                        CacheFleetTopology.RequestsExchangeName,
                        // Fanout ignores the key; Common publisher rejects empty keys.
                        RoutingKey: CacheFleetTopology.RequestsExchangeName,
                        MessageId: Guid.NewGuid().ToString("N"),
                        AppId: "n3-live",
                        CorrelationId: null,
                        ContentType: "text/plain",
                        RequestIdHeader: null,
                        ExpirationMilliseconds: "5000",
                        Persistent: false,
                        Mandatory: false,
                        body),
                    CancellationToken.None);

                var payload = await delivered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(Encoding.UTF8.GetString(body), payload);
            }

            // Duplicate owner still cannot attach while A holds the exclusive queue.
            await using var rabbitB = await StartRabbitAsync(
                StorageRabbitMqClusterLabOptions.Node3,
                "n3-live-route-b");
            Assert.True(rabbitB.TryGetCurrent(out var handleB));
            await using (var badDeclare = await handleB.Connection
                           .CreateManualAckChannelAsync(handleB.Generation, CancellationToken.None))
            {
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                    () => StorageCacheRequestsTopology.DeclareAsync(
                        badDeclare,
                        fqdn,
                        StorageRabbitMqClusterLabOptions.CreateOptionsForNode(StorageRabbitMqClusterLabOptions.Node3),
                        CancellationToken.None));
                Assert.Contains(queue, ex.Message, StringComparison.Ordinal);
            }

            await consumeChannel.DisposeAsync();
            await rabbitA.DisposeAsync();
            await WaitForQueueAsync(queue, present: false);

            // After deletion, a new publish to the fanout must not leave a durable stale queue.
            await using (var pubChannel = await pubHandle.Connection
                           .CreatePublishChannelAsync(pubHandle.Generation, CancellationToken.None))
            {
                await pubChannel.PublishConfirmedAsync(
                    new RabbitMqConfirmedPublication(
                        CacheFleetTopology.RequestsExchangeName,
                        RoutingKey: CacheFleetTopology.RequestsExchangeName,
                        MessageId: Guid.NewGuid().ToString("N"),
                        AppId: "n3-live",
                        CorrelationId: null,
                        ContentType: "text/plain",
                        RequestIdHeader: null,
                        ExpirationMilliseconds: "5000",
                        Persistent: false,
                        Mandatory: false,
                        Encoding.UTF8.GetBytes("after-delete")),
                    CancellationToken.None);
            }

            await Task.Delay(500);
            await WaitForQueueAsync(queue, present: false);
        }

        /// <summary>
        /// Asserts after owning-connection dispose (AutomaticRecoveryEnabled=false path) a new connection can redeclare/bind and consume again.
        /// </summary>
        [Fact]
        public async Task Recovery_RedeclareBindBeforeConsume_OnSameNodeConnectionReplacementPath()
        {
            StorageRabbitMqClusterLabOptions.SkipUnlessEnabled();
            EnsureLabClusterReady();
            var fqdn = NewFqdn("reattach");
            var queue = StorageCacheRequestsTopology.BuildQueueName(fqdn);

            // Production AutomaticRecoveryEnabled=false; RabbitMqService owns reconnection and the
            // consumer redeclares topology explicitly before restarting workers.
            await using var rabbit = await StartRabbitAsync(
                StorageRabbitMqClusterLabOptions.Node2,
                "n3-live-reattach");
            var consumer = CreateConsumer(rabbit, fqdn, StorageRabbitMqClusterLabOptions.Node2);
            await consumer.StartAsync(CancellationToken.None);
            await WaitForQueueAsync(queue, present: true);

            // Production AutomaticRecoveryEnabled=false; RabbitMqService owns reconnection and the
            // consumer redeclares topology explicitly before restarting workers. Prove reclaim after
            // owning connection dispose.
            await consumer.StopAsync(CancellationToken.None);
            await rabbit.DisposeAsync();
            await WaitForQueueAsync(queue, present: false);

            await using var rabbit2 = await StartRabbitAsync(
                StorageRabbitMqClusterLabOptions.Node3,
                "n3-live-reattach-2");
            var consumer2 = CreateConsumer(rabbit2, fqdn, StorageRabbitMqClusterLabOptions.Node3);
            await consumer2.StartAsync(CancellationToken.None);
            Assert.Equal(1, consumer2.WorkerCount);
            var info = await WaitForQueueAsync(queue, present: true);
            Assert.True(info.Exclusive);
            await consumer2.StopAsync(CancellationToken.None);
        }

        /// <summary>Builds a unique lab FQDN so exclusive queues do not collide across runs.</summary>
        /// <param name="label">Short scenario label embedded in the FQDN.</param>
        /// <returns>Unique <c>cache99…</c> FQDN for this test process.</returns>
        private static string NewFqdn(string label) =>
            "cache99.n3live." + label + "." + Guid.NewGuid().ToString("N")[..12] + ".lab";

        /// <summary>Starts all three colocated nodes and waits until node-1 Management answers.</summary>
        /// <exception cref="InvalidOperationException">Management on 127.0.0.1:15672 never becomes reachable.</exception>
        private static void EnsureLabClusterReady()
        {
            RunWsl("systemctl start rabbitmq-rmq1 rabbitmq-rmq2 rabbitmq-rmq3");
            for (var i = 1; i <= 3; i++)
            {
                AwaitNodeStartup(i);
            }

            var sw = Stopwatch.StartNew();
            Exception? last = null;
            while (sw.Elapsed < TimeSpan.FromSeconds(30))
            {
                try
                {
                    using var client = new HttpClient { Timeout = TimeSpan.FromSeconds(3) };
                    var options = StorageRabbitMqClusterLabOptions.CreateOptionsForNode(
                        StorageRabbitMqClusterLabOptions.Node1);
                    var token = Convert.ToBase64String(
                        Encoding.ASCII.GetBytes(options.Username + ":" + options.Password));
                    client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", token);
                    using var response = client.GetAsync("http://127.0.0.1:15672/api/overview").GetAwaiter().GetResult();
                    if (response.IsSuccessStatusCode)
                    {
                        return;
                    }
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    last = ex;
                }

                Thread.Sleep(250);
            }

            throw new InvalidOperationException(
                "Lab RabbitMQ cluster Management on 127.0.0.1:15672 is not reachable."
                + (last is null ? string.Empty : " " + last.Message));
        }

        /// <summary>Creates a production cache consumer bound to <paramref name="fqdn"/> on the given cluster node options.</summary>
        /// <param name="rabbit">Started RabbitMqService connected to <paramref name="node"/>.</param>
        /// <param name="fqdn">Exclusive queue identity.</param>
        /// <param name="node">Cluster node whose RabbitMQ options to inject.</param>
        /// <returns>Consumer ready for StartAsync.</returns>
        private static StorageCacheRequestsConsumerService CreateConsumer(
            RabbitMqService rabbit,
            string fqdn,
            StorageRabbitMqClusterLabOptions.ClusterNodeEndpoint node)
        {
            var baseOptions = StorageServerTestOptions.CreateValid();
            var runtime = StorageServerRuntimeOptionsFactory.Create(baseOptions) with { Fqdn = fqdn };
            return new StorageCacheRequestsConsumerService(
                rabbit,
                runtime,
                Options.Create(StorageRabbitMqClusterLabOptions.CreateOptionsForNode(node)),
                Options.Create(baseOptions),
                new StorageFleetRegistry(),
                NullLogger<StorageCacheRequestsConsumerService>.Instance);
        }

        /// <summary>Starts a RabbitMqService connected to a single lab cluster node.</summary>
        /// <param name="node">Cluster member to dial.</param>
        /// <param name="connectionName">Logical AMQP connection name.</param>
        /// <returns>Started RabbitMqService (caller disposes).</returns>
        private static async Task<RabbitMqService> StartRabbitAsync(
            StorageRabbitMqClusterLabOptions.ClusterNodeEndpoint node,
            string connectionName)
        {
            var options = StorageRabbitMqClusterLabOptions.CreateOptionsForNode(node);
            var factory = new RabbitMqClientConnectionFactory(
                NullLogger<RabbitMqClientConnectionFactory>.Instance);
            var service = new RabbitMqService(
                factory,
                Options.Create(options),
                new DelegateRabbitMqConnectionNameProvider(() => connectionName),
                NullLogger<RabbitMqService>.Instance);
            await service.StartAsync(CancellationToken.None);
            return service;
        }

        /// <summary>
        /// Waits for queue presence/absence via node-1 Management HTTP (reachable from Windows).
        /// Nodes 2/3 management ports are not reliably reachable via mirrored loopback from the host;
        /// AMQP to 127.0.0.2/3 still works and is used for cross-node ownership.
        /// </summary>
        /// <param name="queueName">Exclusive queue name.</param>
        /// <param name="present">Expected presence.</param>
        /// <param name="timeout">Optional wait bound.</param>
        /// <returns>Queue metadata when present; empty stub when absent.</returns>
        private static Task<QueueInfo> WaitForQueueAsync(
            string queueName,
            bool present,
            TimeSpan? timeout = null) =>
            WaitForQueueViaManagementAsync(
                StorageRabbitMqClusterLabOptions.Node1,
                queueName,
                present,
                timeout);

        /// <summary>Polls a node's Management API until the queue matches the expected presence.</summary>
        /// <param name="managementNode">Node whose HTTP management port is queried.</param>
        /// <param name="queueName">Queue name under observation.</param>
        /// <param name="present">Expected presence.</param>
        /// <param name="timeout">Optional wait bound.</param>
        /// <returns>Queue info when present; placeholder when absent.</returns>
        /// <exception cref="TimeoutException">Presence expectation not met in time.</exception>
        private static async Task<QueueInfo> WaitForQueueViaManagementAsync(
            StorageRabbitMqClusterLabOptions.ClusterNodeEndpoint managementNode,
            string queueName,
            bool present,
            TimeSpan? timeout = null)
        {
            var limit = timeout ?? TimeSpan.FromSeconds(20);
            var sw = Stopwatch.StartNew();
            Exception? last = null;
            while (sw.Elapsed < limit)
            {
                try
                {
                    var info = await TryGetQueueAsync(managementNode, queueName);
                    if (present && info is not null)
                    {
                        return info;
                    }

                    if (!present && info is null)
                    {
                        return new QueueInfo(
                            queueName,
                            Durable: false,
                            Exclusive: false,
                            AutoDelete: false,
                            Type: string.Empty,
                            Consumers: 0);
                    }
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    last = ex;
                }

                await Task.Delay(200);
            }

            throw new TimeoutException(
                "Timed out waiting for queue '"
                + queueName
                + "' present="
                + present
                + " via management "
                + managementNode.AmqpHost
                + ":"
                + managementNode.ManagementPort
                + (last is null ? string.Empty : ": " + last.Message));
        }

        /// <summary>Polls <c>rabbitmqctl list_queues</c> on a surviving Erlang node (used when Management on the owner is down).</summary>
        /// <param name="erlangNode">Colocated node index (1–3).</param>
        /// <param name="queueName">Queue name under observation.</param>
        /// <param name="present">Expected presence.</param>
        /// <exception cref="TimeoutException">Presence expectation not met in time.</exception>
        private static async Task WaitForQueueViaCtlAsync(int erlangNode, string queueName, bool present)
        {
            var limit = TimeSpan.FromSeconds(30);
            var sw = Stopwatch.StartNew();
            while (sw.Elapsed < limit)
            {
                var listed = ListQueuesViaCtl(erlangNode);
                var found = listed.Contains(queueName, StringComparer.Ordinal);
                if (present == found)
                {
                    return;
                }

                await Task.Delay(250);
            }

            throw new TimeoutException(
                "Timed out waiting via rabbitmqctl on rmq"
                + erlangNode
                + " for queue '"
                + queueName
                + "' present="
                + present);
        }

        /// <summary>Lists queue names in the lab vhost via rabbitmqctl on the given Erlang node.</summary>
        /// <param name="erlangNode">Colocated node index (1–3).</param>
        /// <returns>Set of queue names currently listed.</returns>
        private static HashSet<string> ListQueuesViaCtl(int erlangNode)
        {
            var name = $"rmq{erlangNode}@vectornntp-rmq{erlangNode}";
            var output = RunWslCapture(
                "rabbitmqctl -n "
                + name
                + " list_queues -p "
                + StorageRabbitMqClusterLabOptions.VirtualHost
                + " name --quiet");
            var set = new HashSet<string>(StringComparer.Ordinal);
            var outputLines = output.Split(['\r', '\n'], StringSplitOptions.RemoveEmptyEntries);
            for (var lineIndex = 0; lineIndex < outputLines.Length; lineIndex++)
            {
                var line = outputLines[lineIndex];
                var trimmed = line.Trim();
                if (trimmed.Length > 0 && !trimmed.StartsWith("Timeout", StringComparison.OrdinalIgnoreCase))
                {
                    set.Add(trimmed);
                }
            }

            return set;
        }

        /// <summary>Fetches queue metadata from Management, or null when HTTP 404.</summary>
        /// <param name="node">Management endpoint to query.</param>
        /// <param name="queueName">Queue name.</param>
        /// <returns>Parsed queue info, or null if absent.</returns>
        private static async Task<QueueInfo?> TryGetQueueAsync(
            StorageRabbitMqClusterLabOptions.ClusterNodeEndpoint node,
            string queueName)
        {
            var options = StorageRabbitMqClusterLabOptions.CreateOptionsForNode(node);
            var vhost = Uri.EscapeDataString(StorageRabbitMqClusterLabOptions.VirtualHost);
            var q = Uri.EscapeDataString(queueName);
            var url = $"http://{node.AmqpHost}:{node.ManagementPort}/api/queues/{vhost}/{q}";
            using var client = new HttpClient { Timeout = TimeSpan.FromSeconds(5) };
            var token = Convert.ToBase64String(
                Encoding.ASCII.GetBytes(options.Username + ":" + options.Password));
            client.DefaultRequestHeaders.Authorization = new AuthenticationHeaderValue("Basic", token);
            using var response = await client.GetAsync(url);
            if (response.StatusCode == System.Net.HttpStatusCode.NotFound)
            {
                return null;
            }

            response.EnsureSuccessStatusCode();
            await using var stream = await response.Content.ReadAsStreamAsync();
            using var doc = await JsonDocument.ParseAsync(stream);
            var root = doc.RootElement;
            return new QueueInfo(
                queueName,
                Durable: root.GetProperty("durable").GetBoolean(),
                Exclusive: root.GetProperty("exclusive").GetBoolean(),
                AutoDelete: root.GetProperty("auto_delete").GetBoolean(),
                Type: root.TryGetProperty("type", out var type) ? type.GetString() ?? string.Empty : string.Empty,
                Consumers: root.TryGetProperty("consumers", out var consumers) ? consumers.GetInt32() : 0);
        }

        /// <summary>Returns whether rabbitmq-diagnostics ping succeeds for the colocated node.</summary>
        /// <param name="index">Node index 1–3.</param>
        /// <returns><see langword="true"/> when the node answers ping.</returns>
        private static bool PingNode(int index)
        {
            var name = $"rmq{index}@vectornntp-rmq{index}";
            var psi = new ProcessStartInfo
            {
                FileName = "wsl",
                Arguments = $"-d VectorNNTP-RMQ1 -- rabbitmq-diagnostics -n {name} -q ping",
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };
            using var process = Process.Start(psi)
                ?? throw new InvalidOperationException("Failed to start wsl rabbitmq-diagnostics.");
            process.WaitForExit(30_000);
            return process.ExitCode == 0;
        }

        /// <summary>Stops the colocated systemd unit <c>rabbitmq-rmq{index}</c> via WSL.</summary>
        /// <param name="index">Node index 1–3.</param>
        private static void StopColocatedNode(int index)
        {
            RunWsl($"systemctl stop rabbitmq-rmq{index}");
        }

        /// <summary>Starts the colocated systemd unit <c>rabbitmq-rmq{index}</c> via WSL.</summary>
        /// <param name="index">Node index 1–3.</param>
        private static void StartColocatedNode(int index)
        {
            RunWsl($"systemctl start rabbitmq-rmq{index}");
        }

        /// <summary>Blocks until rabbitmqctl await_startup succeeds for the colocated node.</summary>
        /// <param name="index">Node index 1–3.</param>
        private static void AwaitNodeStartup(int index)
        {
            var name = $"rmq{index}@vectornntp-rmq{index}";
            RunWsl($"rabbitmqctl -n {name} await_startup");
        }

        /// <summary>Runs a bash command in the lab WSL distro and discards stdout.</summary>
        /// <param name="bashCommand">Command executed under <c>wsl -d VectorNNTP-RMQ1</c>.</param>
        private static void RunWsl(string bashCommand) => _ = RunWslCapture(bashCommand);

        /// <summary>Runs a bash command in the lab WSL distro and returns stdout.</summary>
        /// <param name="bashCommand">Command executed under <c>wsl -d VectorNNTP-RMQ1</c>.</param>
        /// <returns>Captured standard output.</returns>
        /// <exception cref="InvalidOperationException">Non-zero exit or process start failure.</exception>
        private static string RunWslCapture(string bashCommand)
        {
            var psi = new ProcessStartInfo
            {
                FileName = "wsl",
                Arguments = "-d VectorNNTP-RMQ1 -- " + bashCommand,
                RedirectStandardOutput = true,
                RedirectStandardError = true,
                UseShellExecute = false,
            };
            using var process = Process.Start(psi)
                ?? throw new InvalidOperationException("Failed to start wsl.");
            var stdout = process.StandardOutput.ReadToEnd();
            var stderr = process.StandardError.ReadToEnd();
            process.WaitForExit(120_000);
            if (process.ExitCode != 0)
            {
                throw new InvalidOperationException(
                    "WSL command failed (" + process.ExitCode + "): " + bashCommand + " :: " + stderr + stdout);
            }

            return stdout;
        }

        /// <summary>Queue metadata subset asserted from Management HTTP.</summary>
        /// <param name="Name">Queue name.</param>
        /// <param name="Durable">Whether the queue is durable.</param>
        /// <param name="Exclusive">Whether the queue is exclusive.</param>
        /// <param name="AutoDelete">Whether the queue is auto-delete.</param>
        /// <param name="Type">Broker queue type string (classic expected).</param>
        /// <param name="Consumers">Consumer count when present.</param>
        private sealed record QueueInfo(
            string Name,
            bool Durable,
            bool Exclusive,
            bool AutoDelete,
            string Type,
            int Consumers);
    }
}

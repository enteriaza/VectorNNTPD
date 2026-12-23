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
    /// H6: publisher-confirm waits honour <c>PublishConfirmTimeoutSeconds</c> with correct settlement.
    /// </summary>
    public sealed class StorageCacheRequestsPublishConfirmTimeoutTests
    {
        /// <summary>Safety bound for coordinated waits (not the pass condition).</summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(30);

        /// <summary>Confirm succeeds before the deadline; ACK behaviour unchanged.</summary>
        [Fact]
        public async Task ConfirmSucceedsBeforeDeadline_AcksAfterPublish()
        {
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            var (store, delivery, _) = CreateHit(deliveryTag: 1);

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                TimeSpan.FromSeconds(10),
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, settlement);
            Assert.Equal([1UL], consume.Acks);
            Assert.Empty(consume.Nacks);
            Assert.Single(publish.Publications);
        }

        /// <summary>
        /// Hung confirm is cancelled by the configured deadline; NACK-requeue; no ACK.
        /// </summary>
        [Fact]
        public async Task ConfirmNeverCompletes_Timeout_NacksWithRequeue()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "h6");
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            CancellationTokenSource? armed = null;
            StoragePublishConfirm.TestArmPublishConfirmTimeout = cts => armed = cts;
            connection.BeforePublish = async (_, token) =>
            {
                entered.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, token).ConfigureAwait(false);
            };

            try
            {
                var consume = new RecordingManualAckChannel(generation: 2);
                var publish = new RecordingPublishChannel(generation: 2, connection);
                var (store, delivery, _) = CreateHit(deliveryTag: 50);

                var process = StorageCacheRequestsProcessor.ProcessAsync(
                    delivery,
                    consume,
                    publish,
                    store,
                    CreateRuntime(),
                    static () => true,
                    NullLogger.Instance,
                    TimeSpan.FromSeconds(30),
                    CancellationToken.None);

                await entered.Task.WaitAsync(Safety);
                Assert.NotNull(armed);
                await armed!.CancelAsync();

                var settlement = await process.WaitAsync(Safety);
                Assert.Equal(StorageCacheRequestsProcessor.Settlement.NackRequeue, settlement);
                Assert.Empty(consume.Acks);
                Assert.Equal([(50UL, true)], consume.Nacks);
                Assert.Empty(publish.Publications);
            }
            finally
            {
                StoragePublishConfirm.TestArmPublishConfirmTimeout = null;
            }
        }

        /// <summary>The confirm timeout token is the token observed by the publisher operation.</summary>
        [Fact]
        public async Task PublishObservesLinkedConfirmTimeoutToken()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "h6");
            CancellationToken observed = default;
            CancellationTokenSource? armed = null;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            StoragePublishConfirm.TestArmPublishConfirmTimeout = cts => armed = cts;
            connection.BeforePublish = async (_, token) =>
            {
                observed = token;
                entered.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, token).ConfigureAwait(false);
            };

            try
            {
                var consume = new RecordingManualAckChannel(generation: 2);
                var publish = new RecordingPublishChannel(generation: 2, connection);
                var (store, delivery, _) = CreateHit(deliveryTag: 51);

                var process = StorageCacheRequestsProcessor.ProcessAsync(
                    delivery,
                    consume,
                    publish,
                    store,
                    CreateRuntime(),
                    static () => true,
                    NullLogger.Instance,
                    TimeSpan.FromSeconds(30),
                    CancellationToken.None);

                await entered.Task.WaitAsync(Safety);
                Assert.NotNull(armed);
                Assert.Equal(armed!.Token, observed);
                Assert.Equal(armed.Token, publish.LastPublishToken);
                await armed.CancelAsync();
                await process.WaitAsync(Safety);
            }
            finally
            {
                StoragePublishConfirm.TestArmPublishConfirmTimeout = null;
            }
        }

        /// <summary>Caller/shutdown cancellation remains Cancelled (unsettled), distinct from timeout NACK.</summary>
        [Fact]
        public async Task CallerCancellation_LeavesDeliveryUnsettled_NotTimeoutNack()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "h6");
            using var caller = new CancellationTokenSource();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            StoragePublishConfirm.TestArmPublishConfirmTimeout = static _ =>
            {
                // Do not arm a confirm deadline — only caller cancel should fire.
            };
            connection.BeforePublish = async (_, token) =>
            {
                entered.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, token).ConfigureAwait(false);
            };

            try
            {
                var consume = new RecordingManualAckChannel(generation: 2);
                var publish = new RecordingPublishChannel(generation: 2, connection);
                var (store, delivery, _) = CreateHit(deliveryTag: 52);

                var process = StorageCacheRequestsProcessor.ProcessAsync(
                    delivery,
                    consume,
                    publish,
                    store,
                    CreateRuntime(),
                    static () => true,
                    NullLogger.Instance,
                    TimeSpan.FromSeconds(30),
                    caller.Token);

                await entered.Task.WaitAsync(Safety);
                await caller.CancelAsync();

                var settlement = await process.WaitAsync(Safety);
                Assert.Equal(StorageCacheRequestsProcessor.Settlement.Cancelled, settlement);
                Assert.Empty(consume.Acks);
                Assert.Empty(consume.Nacks);
            }
            finally
            {
                StoragePublishConfirm.TestArmPublishConfirmTimeout = null;
            }
        }

        /// <summary>Publisher failure still NACK-requeues without ACK.</summary>
        [Fact]
        public async Task ConfirmFails_NacksWithRequeue_NoAck()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "h6");
            connection.BeforePublish = static (_, _) =>
                throw new InvalidOperationException("broker nack");
            var consume = new RecordingManualAckChannel(generation: 2);
            var publish = new RecordingPublishChannel(generation: 2, connection);
            var (store, delivery, _) = CreateHit(deliveryTag: 53);

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                TimeSpan.FromSeconds(10),
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.NackRequeue, settlement);
            Assert.Empty(consume.Acks);
            Assert.Equal([(53UL, true)], consume.Nacks);
        }

        /// <summary>Late unblock after timeout cannot ACK or double-settle.</summary>
        [Fact]
        public async Task LateConfirmAfterTimeout_CannotSecondSettle()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "h6");
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var publishReturned = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            CancellationTokenSource? armed = null;
            StoragePublishConfirm.TestArmPublishConfirmTimeout = cts => armed = cts;
            connection.BeforePublish = async (_, _) =>
            {
                entered.TrySetResult();
                // Ignore cancel: wait for an explicit late release after settlement completed.
                await release.Task.ConfigureAwait(false);
            };

            try
            {
                var consume = new RecordingManualAckChannel(generation: 2);
                var publish = new RecordingPublishChannel(generation: 2, connection);
                var (store, delivery, _) = CreateHit(deliveryTag: 54);

                var process = StorageCacheRequestsProcessor.ProcessAsync(
                    delivery,
                    consume,
                    publish,
                    store,
                    CreateRuntime(),
                    static () => true,
                    NullLogger.Instance,
                    TimeSpan.FromSeconds(30),
                    CancellationToken.None);

                await entered.Task.WaitAsync(Safety);
                // Timeout cancels the linked wait; RecordingPublishChannel still blocked in BeforePublish.
                await armed!.CancelAsync();

                // Unblock the in-flight publish body after timeout cancellation was observed.
                release.TrySetResult();
                var settlement = await process.WaitAsync(Safety);
                publishReturned.TrySetResult();

                Assert.Equal(StorageCacheRequestsProcessor.Settlement.NackRequeue, settlement);
                Assert.Equal([(54UL, true)], consume.Nacks);
                Assert.Empty(consume.Acks);
                // Token was cancelled before the post-BeforePublish check, so the publication is not recorded.
                Assert.Empty(publish.Publications);

                await publishReturned.Task.WaitAsync(Safety);
                Assert.Equal([(54UL, true)], consume.Nacks);
                Assert.Empty(consume.Acks);
            }
            finally
            {
                StoragePublishConfirm.TestArmPublishConfirmTimeout = null;
            }
        }

        /// <summary>After a timed-out publish, a subsequent delivery can acquire the settlement gate.</summary>
        [Fact]
        public async Task AfterTimeout_SettlementGateAllowsSubsequentDelivery()
        {
            var gate = new SemaphoreSlim(1, 1);
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "h6");
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            CancellationTokenSource? armed = null;
            StoragePublishConfirm.TestArmPublishConfirmTimeout = cts => armed = cts;
            connection.BeforePublish = async (_, token) =>
            {
                entered.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, token).ConfigureAwait(false);
            };

            try
            {
                var consume = new RecordingManualAckChannel(generation: 2);
                var publish = new RecordingPublishChannel(generation: 2, connection);
                var (store, firstDelivery, articleId) = CreateHit(deliveryTag: 60);

                await gate.WaitAsync();
                try
                {
                    var first = StorageCacheRequestsProcessor.ProcessAsync(
                        firstDelivery,
                        consume,
                        publish,
                        store,
                        CreateRuntime(),
                        static () => true,
                        NullLogger.Instance,
                        TimeSpan.FromSeconds(30),
                        CancellationToken.None);
                    await entered.Task.WaitAsync(Safety);
                    await armed!.CancelAsync();
                    Assert.Equal(
                        StorageCacheRequestsProcessor.Settlement.NackRequeue,
                        await first.WaitAsync(Safety));
                }
                finally
                {
                    gate.Release();
                }

                // Second delivery (miss) must acquire the gate and ACK without hanging.
                await gate.WaitAsync(Safety);
                try
                {
                    StoragePublishConfirm.TestArmPublishConfirmTimeout = null;
                    var miss = CreateDelivery(
                        61,
                        SerializeRequest(Guid.NewGuid(), articleId),
                        Guid.NewGuid().ToString("D"),
                        "reply");
                    var emptyStore = new PresenceHotArticleStore();
                    var second = await StorageCacheRequestsProcessor.ProcessAsync(
                        miss,
                        consume,
                        publish,
                        emptyStore,
                        CreateRuntime(),
                        static () => true,
                        NullLogger.Instance,
                        TimeSpan.FromSeconds(10),
                        CancellationToken.None);
                    Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, second);
                    Assert.Contains(61UL, consume.Acks);
                }
                finally
                {
                    gate.Release();
                }
            }
            finally
            {
                StoragePublishConfirm.TestArmPublishConfirmTimeout = null;
                VectorNNTPD.Common.Core.DisposalHelpers.Release(gate);
            }
        }

        /// <summary>
        /// Request path has a single required publication; timeout of that publication prevents ACK.
        /// </summary>
        [Fact]
        public async Task SingleRequiredPublication_TimeoutPreventsAck()
        {
            // cache.requests replies perform exactly one PublishConfirmedAsync before ACK.
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "h6");
            CancellationTokenSource? armed = null;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            StoragePublishConfirm.TestArmPublishConfirmTimeout = cts => armed = cts;
            connection.BeforePublish = async (_, token) =>
            {
                entered.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, token).ConfigureAwait(false);
            };

            try
            {
                var consume = new RecordingManualAckChannel(generation: 2);
                var publish = new RecordingPublishChannel(generation: 2, connection);
                var (store, delivery, _) = CreateHit(deliveryTag: 70);

                var process = StorageCacheRequestsProcessor.ProcessAsync(
                    delivery,
                    consume,
                    publish,
                    store,
                    CreateRuntime(),
                    static () => true,
                    NullLogger.Instance,
                    TimeSpan.FromSeconds(30),
                    CancellationToken.None);
                await entered.Task.WaitAsync(Safety);
                Assert.Equal(1, publish.PublishAttemptCount);
                await armed!.CancelAsync();
                Assert.Equal(
                    StorageCacheRequestsProcessor.Settlement.NackRequeue,
                    await process.WaitAsync(Safety));
                Assert.Empty(consume.Acks);
            }
            finally
            {
                StoragePublishConfirm.TestArmPublishConfirmTimeout = null;
            }
        }

        /// <summary>
        /// Broadcast consume path does not publish; request confirms are bounded. Advertisement
        /// publisher confirms use the same helper (covered below).
        /// </summary>
        [Fact]
        public async Task RequestPath_UsesBoundedConfirm_ViaDispatcher()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "h6");
            CancellationTokenSource? armed = null;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            StoragePublishConfirm.TestArmPublishConfirmTimeout = cts => armed = cts;
            connection.BeforePublish = async (_, token) =>
            {
                entered.TrySetResult();
                await Task.Delay(Timeout.InfiniteTimeSpan, token).ConfigureAwait(false);
            };

            try
            {
                var consume = new RecordingManualAckChannel(generation: 2);
                var publish = new RecordingPublishChannel(generation: 2, connection);
                var (store, delivery, _) = CreateHit(deliveryTag: 80);
                var registry = new StorageFleetRegistry();
                var runtime = CreateRuntime();

                var process = StorageCacheDeliveryDispatcher.DispatchAsync(
                    delivery,
                    consume,
                    publish,
                    store,
                    runtime,
                    static () => true,
                    registry,
                    runtime.Fqdn,
                    TimeProvider.System,
                    NullLogger.Instance,
                    TimeSpan.FromSeconds(30),
                    CancellationToken.None);

                await entered.Task.WaitAsync(Safety);
                await armed!.CancelAsync();
                Assert.Equal(
                    StorageCacheDeliveryDispatcher.Settlement.NackRequeue,
                    await process.WaitAsync(Safety));
                Assert.Empty(consume.Acks);
            }
            finally
            {
                StoragePublishConfirm.TestArmPublishConfirmTimeout = null;
            }
        }

        /// <summary>Advertisement publisher confirm waits are bounded by the same helper.</summary>
        [Fact]
        public async Task AdvertisementPublish_ConfirmTimeout_ReleasesPublishGate()
        {
            var factory = new RecordingStorageServerRabbitMqConnectionFactory();
            var options = new RabbitMqOptions
            {
                Hosts = ["127.0.0.1"],
                Port = 5672,
                VirtualHost = "/",
                EnableSsl = false,
                Username = "guest",
                Password = "guest",
                PoolReconnectBaseDelayMs = 50,
                PoolReconnectMaxDelayMs = 50,
                PublishConfirmTimeoutSeconds = 30,
            };
            var rabbit = new RabbitMqService(
                factory,
                Microsoft.Extensions.Options.Options.Create(options),
                new DelegateRabbitMqConnectionNameProvider(() => "h6-ad"),
                NullLogger<RabbitMqService>.Instance);
            await rabbit.StartAsync(CancellationToken.None);

            CancellationTokenSource? armed = null;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            StoragePublishConfirm.TestArmPublishConfirmTimeout = cts => armed = cts;

            // Block the first capacity publish confirm.
            foreach (var connection in factory.Connections)
            {
                connection.BeforePublish = async (_, token) =>
                {
                    entered.TrySetResult();
                    await Task.Delay(Timeout.InfiniteTimeSpan, token).ConfigureAwait(false);
                };
            }

            try
            {
                var runtime = CreateRuntime();
                var publisher = new StorageServerAdvertisementPublisherService(
                    rabbit,
                    runtime,
                    new AdHocCapacityReader(),
                    NullLogger<StorageServerAdvertisementPublisherService>.Instance,
                    timeProvider: TimeProvider.System,
                    publishConfirmTimeout: TimeSpan.FromSeconds(30));

                await publisher.StartAsync(CancellationToken.None);
                await entered.Task.WaitAsync(Safety);
                Assert.NotNull(armed);
                await armed!.CancelAsync();

                // Disarm so the loop / Draining stop path cannot hang on another confirm wait.
                StoragePublishConfirm.TestArmPublishConfirmTimeout = null;
                foreach (var connection in factory.Connections)
                {
                    connection.BeforePublish = null;
                }

                await publisher.StopAsync(CancellationToken.None);
            }
            finally
            {
                StoragePublishConfirm.TestArmPublishConfirmTimeout = null;
                await VectorNNTPD.Common.Core.DisposalHelpers.ReleaseAsync(rabbit);
            }
        }

        /// <summary>Non-positive configured timeout cancels the confirm wait immediately.</summary>
        [Fact]
        public async Task ZeroTimeout_CancelsConfirmImmediately_NacksRequeue()
        {
            var connection = new RecordingStorageServerRabbitMqConnection("127.0.0.1", 5672, "/", "h6");
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1, connection);
            var (store, delivery, _) = CreateHit(deliveryTag: 90);

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                store,
                CreateRuntime(),
                static () => true,
                NullLogger.Instance,
                TimeSpan.Zero,
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.NackRequeue, settlement);
            Assert.Empty(consume.Acks);
            Assert.Equal([(90UL, true)], consume.Nacks);
        }

        private static StorageServerRuntimeOptions CreateRuntime() =>
            StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());

        private static (PresenceHotArticleStore Store, RabbitMqManualAckDelivery Delivery, ArticleId ArticleId) CreateHit(
            ulong deliveryTag)
        {
            var articleId = ArticleId.ParseLowerHex(
                "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa10");
            var store = new PresenceHotArticleStore();
            store.Add(HashedMessageId.FromArticleId(articleId));
            var delivery = CreateDelivery(
                deliveryTag,
                SerializeRequest(Guid.NewGuid(), articleId),
                Guid.NewGuid().ToString("D"),
                "nntpd.01.abc.cache.lookup");
            return (store, delivery, articleId);
        }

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
            string? replyTo) =>
            new(
                deliveryTag,
                body.ToArray(),
                correlationId,
                replyTo,
                StorageArticleLookupWireProtocol.JsonContentType,
                RequestIdHeader: null,
                Redelivered: false,
                RoutingKey: string.Empty,
                Exchange: CacheFleetTopology.RequestsExchangeName,
                ConsumerTag: "test",
                Generation: 1);

        /// <summary>Minimal capacity reader for advertisement confirm-timeout coverage.</summary>
        private sealed class AdHocCapacityReader : IStorageCapacityReader
        {
            public StorageCapacitySnapshot Read() => new(100, 10, 90);
        }
    }
}

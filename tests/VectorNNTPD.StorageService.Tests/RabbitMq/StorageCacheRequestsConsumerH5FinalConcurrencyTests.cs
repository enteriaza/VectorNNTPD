using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.RabbitMq
{
    /// <summary>
    /// H5 final concurrency: concurrent <c>StopWorkersAsync</c> after quiesce abandon, and late
    /// topology completion that must not activate consumers/workers or mutate disposed state.
    /// </summary>
    public sealed class StorageCacheRequestsConsumerH5FinalConcurrencyTests
    {
        /// <summary>Safety bound for coordinated waits (not the pass condition).</summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(30);

        /// <summary>
        /// Abandoned reattach mid-worker-stop and <c>StopAsync</c> claim disjoint snapshots; the same
        /// workers are never stopped concurrently; stop remains idempotent; no restart.
        /// </summary>
        [Fact]
        public async Task AbandonedReattachStopWorkers_AndStopAsync_ClaimDisjointSnapshots()
        {
            await using var h = await Harness.CreateAsync();
            h.Consumer.TestReattachQuiesceBudgetOverride = TimeSpan.Zero;

            var nonEmptyClaimEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseNonEmptyClaim = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var emptyClaimSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var claims = new List<StorageCacheRequestsWorker[]>();
            var claimGate = new object();

            h.Consumer.TestAfterStopWorkersSnapshotAsync = async (snapshot, _) =>
            {
                lock (claimGate)
                {
                    claims.Add(snapshot);
                }

                if (snapshot.Length > 0)
                {
                    nonEmptyClaimEntered.TrySetResult();
                    await releaseNonEmptyClaim.Task.ConfigureAwait(false);
                    return;
                }

                emptyClaimSeen.TrySetResult();
            };

            var initialWorkers = h.Consumer.WorkerCount;
            Assert.Equal(1, initialWorkers);

            h.Consumer.NotifyConnectionReplacedForTests(2100);
            await nonEmptyClaimEntered.Task.WaitAsync(Safety);

            var stop1 = h.Consumer.StopAsync(CancellationToken.None);
            var stop2 = h.Consumer.StopAsync(CancellationToken.None);
            await emptyClaimSeen.Task.WaitAsync(Safety);
            await Task.WhenAll(stop1, stop2).WaitAsync(Safety);

            Assert.True(h.Consumer.TestReattachAbandoned);
            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestIsStarted);
            Assert.True(h.Consumer.TestStopWorkersEntryCount >= 2);

            StorageCacheRequestsWorker[][] snapshotCopy;
            lock (claimGate)
            {
                snapshotCopy = claims.ToArray();
            }

            var nonEmpty = snapshotCopy.Where(static s => s.Length > 0).ToArray();
            var empty = snapshotCopy.Where(static s => s.Length == 0).ToArray();
            Assert.Single(nonEmpty);
            Assert.True(empty.Length >= 1);
            Assert.Single(nonEmpty[0]);

            // Same instance must not appear in more than one claimed snapshot.
            var allClaimed = snapshotCopy.SelectMany(static s => s).ToArray();
            Assert.Equal(allClaimed.Length, allClaimed.Distinct().Count());

            releaseNonEmptyClaim.TrySetResult();
            await WaitForReattachAsync(h.Consumer);

            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestIsStarted);
            await h.Consumer.StopAsync(CancellationToken.None);
            Assert.Equal(0, h.Consumer.WorkerCount);
        }

        /// <summary>
        /// Workers started locally but not yet installed are disposed when stop begins; they never
        /// enter the published collection.
        /// </summary>
        [Fact]
        public async Task LateInstallAfterStop_DisposesUnpublishedWorkers_DoesNotPublish()
        {
            await using var h = await Harness.CreateAsync();
            h.Consumer.TestReattachQuiesceBudgetOverride = TimeSpan.Zero;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var consumeBefore = CountConsumes(h.Factory);

            h.Consumer.TestBeforeInstallWorkersAsync = async _ =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            };

            h.Consumer.NotifyConnectionReplacedForTests(2200);
            await entered.Task.WaitAsync(Safety);
            Assert.True(CountConsumes(h.Factory) > consumeBefore);

            await h.Consumer.StopAsync(CancellationToken.None);
            Assert.True(h.Consumer.TestReattachAbandoned);
            Assert.Equal(0, h.Consumer.WorkerCount);

            release.TrySetResult();
            await WaitForReattachAsync(h.Consumer);

            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestIsStarted);
        }

        /// <summary>Shutdown while queue declaration is blocked prevents workers after stop.</summary>
        [Fact]
        public async Task ShutdownWhileQueueDeclareBlocked_NoWorkersAfterStop()
        {
            await using var h = await Harness.CreateAsync();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Consumer.TestBeforeDeclareTopologyAsync = async ct =>
            {
                entered.TrySetResult();
                using (ct.Register(() => release.TrySetCanceled(ct)))
                {
                    await release.Task.ConfigureAwait(false);
                }
            };

            var declareBefore = CountDeclareChannels(h.Factory);
            h.Consumer.NotifyConnectionReplacedForTests(2300);
            await entered.Task.WaitAsync(Safety);

            await h.Consumer.StopAsync(CancellationToken.None);
            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestIsStarted);
            Assert.True(CountDeclareChannels(h.Factory) <= declareBefore + 1);
        }

        /// <summary>
        /// Queue declare that completes after shutdown began still cannot publish workers or leave
        /// an active consumer.
        /// </summary>
        [Fact]
        public async Task QueueDeclareCompletesAfterShutdown_CannotPublishWorkersOrConsumers()
        {
            await using var h = await Harness.CreateAsync();
            h.Consumer.TestReattachQuiesceBudgetOverride = TimeSpan.Zero;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var consumeBefore = CountConsumes(h.Factory);

            h.Consumer.TestBeforeDeclareTopologyAsync = async _ =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            };

            h.Consumer.NotifyConnectionReplacedForTests(2400);
            await entered.Task.WaitAsync(Safety);

            await h.Consumer.StopAsync(CancellationToken.None);
            Assert.True(h.Consumer.TestReattachAbandoned);
            Assert.Equal(0, h.Consumer.WorkerCount);

            // Model an already-issued declare RPC that still completes after shutdown cancellation.
            h.Factory.IgnoreAmqpCancellation = true;
            release.TrySetResult();
            await WaitForReattachAsync(h.Consumer);

            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestIsStarted);
            // Late declare may mutate broker-side topology recording, but must not register a consumer.
            Assert.Equal(consumeBefore, CountConsumes(h.Factory));
        }

        /// <summary>Shutdown while binding is blocked prevents worker publication.</summary>
        [Fact]
        public async Task ShutdownWhileBindBlocked_NoWorkersAfterStop()
        {
            await using var h = await Harness.CreateAsync();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            StorageCacheRequestsTopology.TestAfterQueueDeclareBeforeBindAsync = async ct =>
            {
                entered.TrySetResult();
                using (ct.Register(() => release.TrySetCanceled(ct)))
                {
                    await release.Task.ConfigureAwait(false);
                }
            };

            try
            {
                h.Consumer.NotifyConnectionReplacedForTests(2500);
                await entered.Task.WaitAsync(Safety);

                await h.Consumer.StopAsync(CancellationToken.None);
                Assert.Equal(0, h.Consumer.WorkerCount);
                Assert.False(h.Consumer.TestIsStarted);
            }
            finally
            {
                StorageCacheRequestsTopology.TestAfterQueueDeclareBeforeBindAsync = null;
            }
        }

        /// <summary>
        /// Late bind completion after abandon cannot install workers or leave active consumers.
        /// </summary>
        [Fact]
        public async Task BindCompletesAfterShutdown_CannotActivateWorkersOrConsumers()
        {
            await using var h = await Harness.CreateAsync();
            h.Consumer.TestReattachQuiesceBudgetOverride = TimeSpan.Zero;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var consumeBefore = CountConsumes(h.Factory);

            StorageCacheRequestsTopology.TestAfterQueueDeclareBeforeBindAsync = async _ =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            };

            try
            {
                h.Consumer.NotifyConnectionReplacedForTests(2600);
                await entered.Task.WaitAsync(Safety);

                await h.Consumer.StopAsync(CancellationToken.None);
                Assert.True(h.Consumer.TestReattachAbandoned);

                h.Factory.IgnoreAmqpCancellation = true;
                release.TrySetResult();
                await WaitForReattachAsync(h.Consumer);

                Assert.Equal(0, h.Consumer.WorkerCount);
                Assert.False(h.Consumer.TestIsStarted);
                Assert.Equal(consumeBefore, CountConsumes(h.Factory));
            }
            finally
            {
                StorageCacheRequestsTopology.TestAfterQueueDeclareBeforeBindAsync = null;
            }
        }

        /// <summary>Shutdown while consumer registration is blocked yields no published workers.</summary>
        [Fact]
        public async Task ShutdownWhileConsumerRegistrationBlocked_NoWorkersAfterStop()
        {
            await using var h = await Harness.CreateAsync();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Consumer.TestBeforeWorkerStartAsync = async ct =>
            {
                entered.TrySetResult();
                using (ct.Register(() => release.TrySetCanceled(ct)))
                {
                    await release.Task.ConfigureAwait(false);
                }
            };

            var consumeBefore = CountConsumes(h.Factory);
            h.Consumer.NotifyConnectionReplacedForTests(2700);
            await entered.Task.WaitAsync(Safety);

            await h.Consumer.StopAsync(CancellationToken.None);
            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestIsStarted);
            Assert.Equal(consumeBefore, CountConsumes(h.Factory));
        }

        /// <summary>
        /// Late consumer-registration attempt after abandon cannot leave an active consumer.
        /// </summary>
        [Fact]
        public async Task ConsumerRegistrationCompletesAfterShutdown_CannotLeaveActiveConsumer()
        {
            await using var h = await Harness.CreateAsync();
            h.Consumer.TestReattachQuiesceBudgetOverride = TimeSpan.Zero;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var consumeBefore = CountConsumes(h.Factory);

            h.Consumer.TestBeforeWorkerStartAsync = async _ =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            };

            h.Consumer.NotifyConnectionReplacedForTests(2800);
            await entered.Task.WaitAsync(Safety);

            await h.Consumer.StopAsync(CancellationToken.None);
            Assert.True(h.Consumer.TestReattachAbandoned);

            // Even if channel create would ignore cancel, live fence before StartAsync must refuse.
            h.Factory.IgnoreAmqpCancellation = true;
            release.TrySetResult();
            await WaitForReattachAsync(h.Consumer);

            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestIsStarted);
            Assert.Equal(consumeBefore, CountConsumes(h.Factory));
        }

        /// <summary>
        /// A stale generation blocked at install cannot overwrite workers published by a newer
        /// generation after it is released.
        /// </summary>
        [Fact]
        public async Task StaleGeneration_BlockedAtInstall_CannotOverwriteNewerWorkers()
        {
            await using var h = await Harness.CreateAsync();
            var staleEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseStale = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var installAttempts = 0;

            h.Consumer.TestBeforeInstallWorkersAsync = async ct =>
            {
                var attempt = Interlocked.Increment(ref installAttempts);
                if (attempt == 1)
                {
                    staleEntered.TrySetResult();
                    await releaseStale.Task.WaitAsync(ct).ConfigureAwait(false);
                }
            };

            h.Consumer.NotifyConnectionReplacedForTests(2901);
            await staleEntered.Task.WaitAsync(Safety);
            Assert.Equal(2901, h.Consumer.TestDesiredGeneration);

            h.Consumer.NotifyConnectionReplacedForTests(2902);
            Assert.Equal(2902, h.Consumer.TestDesiredGeneration);

            releaseStale.TrySetResult();
            await WaitForAsync(
                () => h.Consumer.TestAppliedGeneration == 2902 && h.Consumer.WorkerCount == 1,
                Safety);

            Assert.Equal(2902, h.Consumer.TestAppliedGeneration);
            Assert.Equal(1, h.Consumer.WorkerCount);
            Assert.True(h.Consumer.TestIsStarted);

            await h.Consumer.StopAsync(CancellationToken.None);
            Assert.Equal(0, h.Consumer.WorkerCount);
        }

        /// <summary>
        /// After topology declare completes post-stop, service stays stopped with no published workers.
        /// </summary>
        [Fact]
        public async Task LateTopologyAfterDeclare_CannotResurrectService()
        {
            await using var h = await Harness.CreateAsync();
            h.Consumer.TestReattachQuiesceBudgetOverride = TimeSpan.Zero;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            h.Consumer.TestAfterDeclareTopologyBeforeWorkersAsync = async _ =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            };

            h.Consumer.NotifyConnectionReplacedForTests(3000);
            await entered.Task.WaitAsync(Safety);

            await h.Consumer.StopAsync(CancellationToken.None);
            Assert.True(h.Consumer.TestReattachAbandoned);
            Assert.Equal(0, h.Consumer.WorkerCount);

            h.Factory.IgnoreAmqpCancellation = true;
            release.TrySetResult();
            await WaitForReattachAsync(h.Consumer);

            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestIsStarted);
            Assert.True(h.Consumer.TestIsStopping);
        }

        /// <summary>Counts topology declare channels across all recorded connections.</summary>
        private static int CountDeclareChannels(RecordingStorageServerRabbitMqConnectionFactory factory) =>
            factory.Connections.Sum(static c => c.ManualAckChannels.Count(static ch => ch.ConsumeCount == 0));

        /// <summary>Counts BasicConsume registrations across all recorded channels.</summary>
        private static int CountConsumes(RecordingStorageServerRabbitMqConnectionFactory factory) =>
            factory.Connections.Sum(static c => c.ManualAckChannels.Sum(static ch => ch.ConsumeCount));

        /// <summary>Awaits the outstanding reattach task if present.</summary>
        private static async Task WaitForReattachAsync(StorageCacheRequestsConsumerService consumer)
        {
            var reattach = consumer.TestReattachTask;
            if (reattach is null)
            {
                return;
            }

            try
            {
                await reattach.WaitAsync(Safety);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }
        }

        /// <summary>Polls until condition is true or timeout.</summary>
        private static async Task WaitForAsync(Func<bool> condition, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (DateTime.UtcNow < deadline)
            {
                if (condition())
                {
                    return;
                }

                await Task.Yield();
            }

            Assert.Fail("Condition not met within timeout.");
        }

        /// <summary>Started RabbitMQ + consumer harness.</summary>
        private sealed class Harness : IAsyncDisposable
        {
            /// <summary>Creates the harness.</summary>
            private Harness(
                RabbitMqService rabbit,
                StorageCacheRequestsConsumerService consumer,
                RecordingStorageServerRabbitMqConnectionFactory factory)
            {
                Rabbit = rabbit;
                Consumer = consumer;
                Factory = factory;
            }

            /// <summary>RabbitMQ service.</summary>
            public RabbitMqService Rabbit { get; }

            /// <summary>Consumer under test.</summary>
            public StorageCacheRequestsConsumerService Consumer { get; }

            /// <summary>Recording factory.</summary>
            public RecordingStorageServerRabbitMqConnectionFactory Factory { get; }

            /// <summary>Starts RabbitMQ and the consumer.</summary>
            public static async Task<Harness> CreateAsync()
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
                    ArticleWorkDeliveryLimit = 5,
                    ArticleWorkQueueMaxLength = 10000,
                    ArticleWorkQueueMessageTtlMilliseconds = 60000,
                };
                var rabbit = new RabbitMqService(
                    factory,
                    Options.Create(options),
                    new DelegateRabbitMqConnectionNameProvider(() => "VectorNNTPD.StorageService:h5-final"),
                    NullLogger<RabbitMqService>.Instance);
                var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
                var storage = StorageServerTestOptions.CreateValid();
                storage.CacheRequestsWorkerCount = 1;
                var consumer = new StorageCacheRequestsConsumerService(
                    rabbit,
                    runtime,
                    Options.Create(options),
                    Options.Create(storage),
                    new StorageFleetRegistry(),
                    NullLogger<StorageCacheRequestsConsumerService>.Instance);

                await rabbit.StartAsync(CancellationToken.None);
                await consumer.StartAsync(CancellationToken.None);
                return new Harness(rabbit, consumer, factory);
            }

            /// <inheritdoc />
            public async ValueTask DisposeAsync()
            {
                StorageCacheRequestsTopology.TestAfterQueueDeclareBeforeBindAsync = null;
                try
                {
                    await Consumer.StopAsync(CancellationToken.None);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }

                await Rabbit.DisposeAsync();
            }
        }
    }
}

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
    /// Deterministic coverage of H5: reattach must not revive a stopping consumer, and concurrent
    /// replacements converge on a single-flight latest generation.
    /// </summary>
    public sealed class StorageCacheRequestsConsumerReattachLifecycleTests
    {
        /// <summary>Safety bound for coordinated waits (not the pass condition).</summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(30);

        /// <summary>
        /// Reattach blocked after StopWorkers cannot recreate topology/workers once StopAsync begins.
        /// </summary>
        [Fact]
        public async Task ReattachInProgress_StopAsync_PreventsTopologyAndWorkersAfterStop()
        {
            await using var h = await Harness.CreateAsync();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Consumer.TestAfterReattachStopWorkersBeforeTopologyAsync = async ct =>
            {
                entered.TrySetResult();
                using (ct.Register(() => release.TrySetCanceled(ct)))
                {
                    await release.Task.ConfigureAwait(false);
                }
            };

            var declareBefore = CountDeclareChannels(h.Factory);
            var workersBefore = h.Consumer.WorkerCount;
            Assert.True(workersBefore > 0);

            h.Consumer.NotifyConnectionReplacedForTests(generation: 100);
            await entered.Task.WaitAsync(Safety);

            var stop = h.Consumer.StopAsync(CancellationToken.None);
            await WaitForAsync(() => h.Consumer.TestIsStopping, Safety);

            // Unblock the reattach body; cancellation or stop must prevent revive.
            release.TrySetResult();
            await stop.WaitAsync(Safety);

            Assert.False(h.Consumer.TestIsStarted);
            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.True(CountDeclareChannels(h.Factory) <= declareBefore + 1);
            // No live workers after stop — even if a declare raced, workers must be cleared.
            Assert.Equal(0, h.Consumer.WorkerCount);
        }

        /// <summary>
        /// Stop during StopWorkers on the reattach path still prevents subsequent topology revive.
        /// </summary>
        [Fact]
        public async Task StopDuringReattachStopWorkers_CannotProceedToTopology()
        {
            await using var h = await Harness.CreateAsync();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Consumer.TestBeforeReattachStopWorkersAsync = async ct =>
            {
                entered.TrySetResult();
                using (ct.Register(() => release.TrySetCanceled(ct)))
                {
                    await release.Task.ConfigureAwait(false);
                }
            };

            var declareBefore = CountDeclareChannels(h.Factory);
            h.Consumer.NotifyConnectionReplacedForTests(generation: 200);
            await entered.Task.WaitAsync(Safety);

            var stop = h.Consumer.StopAsync(CancellationToken.None);
            await WaitForAsync(() => h.Consumer.TestIsStopping, Safety);
            release.TrySetResult();
            await stop.WaitAsync(Safety);

            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.True(CountDeclareChannels(h.Factory) <= declareBefore);
        }

        /// <summary>
        /// Concurrent replacement notifications coalesce into one effective single-flight reattach.
        /// </summary>
        [Fact]
        public async Task ConcurrentReplacements_SingleFlight_LatestGenerationWins()
        {
            await using var h = await Harness.CreateAsync();
            var attempts = 0;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Consumer.TestBeforeReattachStopWorkersAsync = async ct =>
            {
                if (Interlocked.Increment(ref attempts) == 1)
                {
                    entered.TrySetResult();
                    await release.Task.WaitAsync(ct).ConfigureAwait(false);
                }
            };

            Parallel.For(0, 20, i => h.Consumer.NotifyConnectionReplacedForTests(generation: 300 + i));
            await entered.Task.WaitAsync(Safety);
            Assert.Equal(1, Volatile.Read(ref attempts));

            release.TrySetResult();
            await WaitForAsync(
                () => h.Consumer.TestAppliedGeneration >= 300
                    && h.Consumer.TestDesiredGeneration == h.Consumer.TestAppliedGeneration
                    && h.Consumer.WorkerCount > 0,
                Safety);

            Assert.Equal(h.Consumer.TestDesiredGeneration, h.Consumer.TestAppliedGeneration);
            Assert.True(h.Consumer.TestAppliedGeneration >= 319);
            Assert.Equal(1, h.Consumer.WorkerCount);

            await h.Consumer.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// An older reattach attempt cannot publish applied state after a newer desired generation arrives.
        /// </summary>
        [Fact]
        public async Task NewerGeneration_SupersedesOlderAttempt()
        {
            await using var h = await Harness.CreateAsync();
            var genSeen = new List<long>();
            var firstEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Consumer.TestAfterReattachStopWorkersBeforeTopologyAsync = async ct =>
            {
                long desired;
                lock (genSeen)
                {
                    desired = h.Consumer.TestDesiredGeneration;
                    genSeen.Add(desired);
                }

                if (desired == 401)
                {
                    firstEntered.TrySetResult();
                    await releaseFirst.Task.WaitAsync(ct).ConfigureAwait(false);
                }
            };

            h.Consumer.NotifyConnectionReplacedForTests(401);
            await firstEntered.Task.WaitAsync(Safety);
            h.Consumer.NotifyConnectionReplacedForTests(402);
            Assert.Equal(402, h.Consumer.TestDesiredGeneration);

            releaseFirst.TrySetResult();
            await WaitForAsync(
                () => h.Consumer.TestAppliedGeneration == 402 && h.Consumer.WorkerCount > 0,
                Safety);

            Assert.Equal(402, h.Consumer.TestAppliedGeneration);
            Assert.DoesNotContain(401L, new[] { h.Consumer.TestAppliedGeneration });
            await h.Consumer.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// A callback retained after unsubscription cannot recreate topology or workers once stopped.
        /// </summary>
        [Fact]
        public async Task DispatchedCallbackAfterStop_CannotRevive()
        {
            await using var h = await Harness.CreateAsync();
            await h.Consumer.StopAsync(CancellationToken.None);
            Assert.Equal(0, h.Consumer.WorkerCount);
            var declareBefore = CountDeclareChannels(h.Factory);

            h.Consumer.NotifyConnectionReplacedForTests(generation: 500);
            await Task.Yield();

            Assert.False(h.Consumer.TestIsStarted);
            Assert.True(h.Consumer.TestIsStopping);
            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.Equal(declareBefore, CountDeclareChannels(h.Factory));
        }

        /// <summary>
        /// Cancellation during topology setup (blocked before declare path completes) yields no workers after stop.
        /// </summary>
        [Fact]
        public async Task CancellationDuringTopologySetup_NoWorkersAfterStop()
        {
            await using var h = await Harness.CreateAsync();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Consumer.TestAfterReattachStopWorkersBeforeTopologyAsync = async ct =>
            {
                entered.TrySetResult();
                using (ct.Register(() => release.TrySetCanceled(ct)))
                {
                    await release.Task.ConfigureAwait(false);
                }
            };

            h.Consumer.NotifyConnectionReplacedForTests(600);
            await entered.Task.WaitAsync(Safety);

            var stop = h.Consumer.StopAsync(CancellationToken.None);
            await WaitForAsync(() => h.Consumer.TestIsStopping, Safety);
            // Do not complete release successfully — stop cancels the token.
            await stop.WaitAsync(Safety);

            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestIsStarted);
        }

        /// <summary>
        /// Repeated StopAsync is safe and leaves workers cleared.
        /// </summary>
        [Fact]
        public async Task RepeatedStop_IsIdempotent()
        {
            await using var h = await Harness.CreateAsync();
            await h.Consumer.StopAsync(CancellationToken.None);
            await h.Consumer.StopAsync(CancellationToken.None);
            await Task.WhenAll(
                h.Consumer.StopAsync(CancellationToken.None),
                h.Consumer.StopAsync(CancellationToken.None));
            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestIsStarted);
        }

        /// <summary>
        /// Normal replacement while started re-establishes workers.
        /// </summary>
        [Fact]
        public async Task NormalReplacement_WhileRunning_ReestablishesWorkers()
        {
            await using var h = await Harness.CreateAsync();
            var initialWorkers = h.Consumer.WorkerCount;
            Assert.Equal(1, initialWorkers);
            var appliedBefore = h.Consumer.TestAppliedGeneration;

            h.Consumer.NotifyConnectionReplacedForTests(appliedBefore + 10);
            await WaitForAsync(
                () => h.Consumer.TestAppliedGeneration == appliedBefore + 10
                    && h.Consumer.WorkerCount == 1,
                Safety);

            Assert.Equal(1, h.Consumer.WorkerCount);
            Assert.True(h.Consumer.TestIsStarted);
            await h.Consumer.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Cooperative reattach exits on shutdown cancellation; stop completes without abandoning.
        /// </summary>
        [Fact]
        public async Task CooperativeReattach_CancelsAndQuiesces_WithoutAbandon()
        {
            await using var h = await Harness.CreateAsync();
            h.Consumer.TestReattachQuiesceBudgetOverride = TimeSpan.FromSeconds(5);
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Consumer.TestAfterReattachStopWorkersBeforeTopologyAsync = async ct =>
            {
                entered.TrySetResult();
                using (ct.Register(() => release.TrySetCanceled(ct)))
                {
                    await release.Task.ConfigureAwait(false);
                }
            };

            h.Consumer.NotifyConnectionReplacedForTests(700);
            await entered.Task.WaitAsync(Safety);
            await h.Consumer.StopAsync(CancellationToken.None);

            Assert.False(h.Consumer.TestReattachAbandoned);
            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestIsStarted);
        }

        /// <summary>
        /// A cancellation-ignoring hook is bounded by the quiesce budget; late completion cannot publish workers.
        /// </summary>
        [Fact]
        public async Task CancellationIgnoringHook_BudgetExpires_LateCompletionCannotPublishWorkers()
        {
            await using var h = await Harness.CreateAsync();
            h.Consumer.TestReattachQuiesceBudgetOverride = TimeSpan.Zero;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Consumer.TestAfterReattachStopWorkersBeforeTopologyAsync = async _ =>
            {
                // Deliberately ignore cancellation — shutdown must not wait forever.
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            };

            h.Consumer.NotifyConnectionReplacedForTests(800);
            await entered.Task.WaitAsync(Safety);

            await h.Consumer.StopAsync(CancellationToken.None);
            Assert.True(h.Consumer.TestReattachAbandoned);
            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestIsStarted);
            var declareAfterStop = CountDeclareChannels(h.Factory);

            // Late completion after shutdown must not recreate topology or workers.
            release.TrySetResult();
            var reattach = h.Consumer.TestReattachTask;
            if (reattach is not null)
            {
                try
                {
                    await reattach.WaitAsync(Safety);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }

            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.Equal(declareAfterStop, CountDeclareChannels(h.Factory));
            Assert.False(h.Consumer.TestIsStarted);
        }

        /// <summary>
        /// Host stop token already cancelled still invalidates reattach and clears workers within the budget.
        /// </summary>
        [Fact]
        public async Task HostTokenAlreadyCancelled_StillInvalidatesAndStopsSafely()
        {
            await using var h = await Harness.CreateAsync();
            h.Consumer.TestReattachQuiesceBudgetOverride = TimeSpan.FromSeconds(5);
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Consumer.TestBeforeReattachStopWorkersAsync = async ct =>
            {
                entered.TrySetResult();
                using (ct.Register(() => release.TrySetCanceled(ct)))
                {
                    await release.Task.ConfigureAwait(false);
                }
            };

            h.Consumer.NotifyConnectionReplacedForTests(900);
            await entered.Task.WaitAsync(Safety);

            using var alreadyCancelled = new CancellationTokenSource();
            await alreadyCancelled.CancelAsync();
            await h.Consumer.StopAsync(alreadyCancelled.Token);

            Assert.True(h.Consumer.TestIsStopping);
            Assert.False(h.Consumer.TestIsStarted);
            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.False(h.Consumer.TestReattachAbandoned);
        }

        /// <summary>
        /// Concurrent StopAsync with an outstanding ignoring reattach still ends with zero workers.
        /// </summary>
        [Fact]
        public async Task ConcurrentStop_WithOutstandingIgnoringReattach_RemainsIdempotent()
        {
            await using var h = await Harness.CreateAsync();
            h.Consumer.TestReattachQuiesceBudgetOverride = TimeSpan.Zero;
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Consumer.TestBeforeReattachStopWorkersAsync = async _ =>
            {
                entered.TrySetResult();
                await release.Task.ConfigureAwait(false);
            };

            h.Consumer.NotifyConnectionReplacedForTests(1000);
            await entered.Task.WaitAsync(Safety);

            await Task.WhenAll(
                h.Consumer.StopAsync(CancellationToken.None),
                h.Consumer.StopAsync(CancellationToken.None));

            Assert.Equal(0, h.Consumer.WorkerCount);
            Assert.True(h.Consumer.TestReattachAbandoned);

            release.TrySetResult();
            var reattach = h.Consumer.TestReattachTask;
            if (reattach is not null)
            {
                try
                {
                    await reattach.WaitAsync(Safety);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }

            Assert.Equal(0, h.Consumer.WorkerCount);
        }

        /// <summary>Counts topology declare channels across all recorded connections.</summary>
        private static int CountDeclareChannels(RecordingStorageServerRabbitMqConnectionFactory factory) =>
            factory.Connections.Sum(static c => c.ManualAckChannels.Count(static ch => ch.ConsumeCount == 0));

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
                    new DelegateRabbitMqConnectionNameProvider(() => "VectorNNTPD.StorageService:h5-cache"),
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

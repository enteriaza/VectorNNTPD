using System.Runtime.ExceptionServices;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.RabbitMq;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.RabbitMq;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.Tests.ArticleWork
{
    /// <summary>
    /// Serializes coalescing tests that observe process-wide first-chance exceptions.
    /// </summary>
    [CollectionDefinition(nameof(ArticleWorkCoalescingReconcileM3Tests), DisableParallelization = true)]
    public sealed class ArticleWorkCoalescingReconcileM3TestsCollection
    {
    }

    /// <summary>
    /// M3: provider/capacity churn uses one versioned coalescing reconcile worker.
    /// </summary>
    [Collection(nameof(ArticleWorkCoalescingReconcileM3Tests))]
    public sealed class ArticleWorkCoalescingReconcileM3Tests
    {
        /// <summary>Capacity publish schedules coalesced reconciliation and starts sessions.</summary>
        [Fact]
        public async Task Capacity_change_schedules_coalesced_reconcile()
        {
            await using var context = await StartAsync(maxSessions: 2);
            Assert.Empty(context.Consumer.Sessions);

            context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 });
            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => context.Consumer.Sessions.Count == 2,
                TimeSpan.FromSeconds(2));

            Assert.True(context.Consumer.ReconcileObservedVersion >= 1);
            Assert.Equal(1, context.Consumer.CoalescingReconcileMaxConcurrent);
        }

        /// <summary>
        /// Primary coalescing regression: hold the first pass, publish many capacity changes, release;
        /// assert one concurrent worker, coalesced subsequent pass, latest version observed, no lost notify.
        /// </summary>
        [Fact]
        public async Task Burst_during_held_pass_coalesces_into_one_subsequent_pass()
        {
            await using var context = await StartAsync(maxSessions: 3);
            var entered = NewSource();
            var hold = NewSource();
            context.Consumer.CoalescingPassEntered = entered;
            context.Consumer.CoalescingPassHold = hold;

            var beforePasses = context.Consumer.CoalescingReconcilePassCount;
            var beforeObserved = context.Consumer.ReconcileObservedVersion;

            context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 });
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(1, context.Consumer.CoalescingReconcileMaxConcurrent);
            var versionAfterFirstRequest = context.Consumer.ReconcileRequestVersion;

            for (var i = 0; i < 50; i++)
            {
                context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 + (i % 2) });
            }

            var requestAfterBurst = context.Consumer.ReconcileRequestVersion;
            Assert.True(requestAfterBurst > versionAfterFirstRequest);
            Assert.Equal(beforePasses + 1, context.Consumer.CoalescingReconcilePassCount);
            Assert.Equal(1, context.Consumer.CoalescingReconcileMaxConcurrent);
            Assert.Equal(beforeObserved, context.Consumer.ReconcileObservedVersion);

            context.Consumer.CoalescingPassEntered = NewSource();
            var secondEntered = context.Consumer.CoalescingPassEntered;
            context.Consumer.CoalescingPassHold = null;
            hold.TrySetResult();

            await secondEntered!.Task.WaitAsync(TimeSpan.FromSeconds(2));
            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => context.Consumer.ReconcileObservedVersion >= requestAfterBurst
                      && context.Consumer.Sessions.Count == 3,
                TimeSpan.FromSeconds(2));

            Assert.Equal(1, context.Consumer.CoalescingReconcileMaxConcurrent);
            Assert.True(context.Consumer.CoalescingReconcilePassCount >= beforePasses + 2);
            Assert.True(context.Consumer.ReconcileObservedVersion >= requestAfterBurst);
            Assert.Same(context.Consumer.CoalescingReconcileWorker, context.Consumer.CoalescingReconcileWorker);
        }

        /// <summary>
        /// Capacity notifications that arrive while a coalescing wake is already queued must not throw
        /// <see cref="SemaphoreFullException"/>, including when shutdown later wakes the same worker.
        /// </summary>
        [Fact]
        public async Task Repeated_capacity_notifications_do_not_throw_semaphore_full()
        {
            await using var context = await StartAsync(maxSessions: 2);
            var entered = NewSource();
            var hold = NewSource();
            context.Consumer.CoalescingPassEntered = entered;
            context.Consumer.CoalescingPassHold = hold;

            var semaphoreFull = 0;
            void OnFirstChance(object? sender, FirstChanceExceptionEventArgs args)
            {
                if (args.Exception is SemaphoreFullException)
                {
                    var stack = Environment.StackTrace;
                    if (stack.Contains(nameof(ArticleWorkConsumerService), StringComparison.Ordinal))
                    {
                        Interlocked.Increment(ref semaphoreFull);
                    }
                }
            }

            AppDomain.CurrentDomain.FirstChanceException += OnFirstChance;
            try
            {
                context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 });
                await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));

                // The held pass has not consumed a later wake. These notifications are the startup sequence
                // that previously released an already-full coalescing semaphore.
                context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 2 });
                context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 });
                context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 2 });
                var requested = context.Consumer.ReconcileRequestVersion;
                Assert.True(requested >= 3);
                Assert.Equal(0, Volatile.Read(ref semaphoreFull));

                context.Consumer.CoalescingPassHold = null;
                hold.TrySetResult();
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => context.Consumer.ReconcileObservedVersion >= requested
                          && context.Consumer.Sessions.Count == 2,
                    TimeSpan.FromSeconds(2));

                context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 });
                context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 2 });
                await context.Consumer.DisposeAsync();
                Assert.Equal(0, Volatile.Read(ref semaphoreFull));
                Assert.Null(context.Consumer.CoalescingReconcileWorker);
            }
            finally
            {
                hold.TrySetResult();
                AppDomain.CurrentDomain.FirstChanceException -= OnFirstChance;
            }
        }

        /// <summary>Sustained churn creates a bounded worker and pass concurrency.</summary>
        [Fact]
        public async Task Sustained_churn_does_not_create_unbounded_concurrent_passes()
        {
            await using var context = await StartAsync(maxSessions: 1);
            for (var i = 0; i < 200; i++)
            {
                context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 });
            }

            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => context.Consumer.ReconcileObservedVersion >= context.Consumer.ReconcileRequestVersion
                      && context.Consumer.Sessions.Count == 1,
                TimeSpan.FromSeconds(3));

            Assert.Equal(1, context.Consumer.CoalescingReconcileMaxConcurrent);
            Assert.NotNull(context.Consumer.CoalescingReconcileWorker);
            Assert.True(context.Consumer.CoalescingReconcilePassCount < 200);
        }

        /// <summary>Notification after shutdown does not restart the worker.</summary>
        [Fact]
        public async Task Notification_after_shutdown_does_not_restart_worker()
        {
            await using var context = await StartAsync(maxSessions: 1);
            context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 });
            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => context.Consumer.Sessions.Count == 1,
                TimeSpan.FromSeconds(2));

            var passesBefore = context.Consumer.CoalescingReconcilePassCount;
            var versionBefore = context.Consumer.ReconcileRequestVersion;
            await context.Consumer.DisposeAsync();

            Assert.Null(context.Consumer.CoalescingReconcileWorker);
            context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 });
            await Task.Yield();
            Assert.Equal(versionBefore, context.Consumer.ReconcileRequestVersion);
            Assert.Equal(passesBefore, context.Consumer.CoalescingReconcilePassCount);
            Assert.Null(context.Consumer.CoalescingReconcileWorker);
        }

        /// <summary>Repeated DisposeAsync is idempotent.</summary>
        [Fact]
        public async Task Repeated_shutdown_is_idempotent()
        {
            await using var context = await StartAsync(maxSessions: 1);
            await context.Consumer.DisposeAsync();
            await context.Consumer.DisposeAsync();
            Assert.Null(context.Consumer.CoalescingReconcileWorker);
            Assert.Empty(context.Consumer.Sessions);
        }

        /// <summary>Explicit ReconcileAsync and capacity notify share the same worker.</summary>
        [Fact]
        public async Task Explicit_reconcile_and_capacity_share_one_worker()
        {
            await using var context = await StartAsync(maxSessions: 2);
            var worker = context.Consumer.CoalescingReconcileWorker;
            Assert.NotNull(worker);

            context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 });
            await context.Consumer.ReconcileAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Same(worker, context.Consumer.CoalescingReconcileWorker);
            Assert.Equal(1, context.Consumer.CoalescingReconcileMaxConcurrent);
            Assert.Equal(2, context.Consumer.Sessions.Count);
        }

        /// <summary>Empty capacity after active capacity retires consumers via the coalescing worker.</summary>
        [Fact]
        public async Task Capacity_loss_retires_consumers_through_coalescing_worker()
        {
            await using var context = await StartAsync(maxSessions: 2);
            context.Capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 });
            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => context.Consumer.Sessions.Count == 2,
                TimeSpan.FromSeconds(2));

            context.Capacity.PublishSnapshot(new Dictionary<string, int>());
            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => context.Consumer.Sessions.Count == 0,
                TimeSpan.FromSeconds(2));
        }

        private static TaskCompletionSource NewSource() =>
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        private static async Task<ConsumerContext> StartAsync(int maxSessions)
        {
            var factory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(factory);
            await connections.StartAsync(CancellationToken.None);
            var capacity = new BackboneUsableCapacityState();
            var catalog = new StaticBackFillerProviderCatalog(
            [
                new BackFillerProviderDefinition(
                    "Giganews",
                    "127.0.0.1",
                    119,
                    false,
                    "nntp-user",
                    "p",
                    0,
                    maxSessions),
            ]);
            var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                new DeferredArticleWorkHandler(),
                new RecordingArticleWorkResponsePublisher(),
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog: catalog,
                capacity: capacity);
            await consumer.StartAsync(CancellationToken.None);
            Assert.NotNull(consumer.CoalescingReconcileWorker);
            return new ConsumerContext(factory, connections, consumer, capacity);
        }

        private sealed class ConsumerContext(
            FakeBackFillerRabbitMqConnectionFactory factory,
            RabbitMqService connections,
            ArticleWorkConsumerService consumer,
            BackboneUsableCapacityState capacity) : IAsyncDisposable
        {
            public FakeBackFillerRabbitMqConnectionFactory Factory { get; } = factory;

            public RabbitMqService Connections { get; } = connections;

            public ArticleWorkConsumerService Consumer { get; } = consumer;

            public BackboneUsableCapacityState Capacity { get; } = capacity;

            public async ValueTask DisposeAsync()
            {
                await Consumer.DisposeAsync();
                await Connections.DisposeAsync();
            }
        }
    }
}

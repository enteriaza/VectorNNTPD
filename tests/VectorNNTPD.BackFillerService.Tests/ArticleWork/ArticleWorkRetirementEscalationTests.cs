using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.RabbitMq;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.RabbitMq;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.Tests.ArticleWork
{
    /// <summary>
    /// BF-REL-04: channel-fault retirement must observe later shutdown/recovery budgets; reconcile retires sessions concurrently.
    /// </summary>
    public sealed class ArticleWorkRetirementEscalationTests
    {
        /// <summary>
        /// Mandatory regression: channel fault while a handler is active, then a short shutdown grace escalates the
        /// shared retirement budget so the session reaches Stopped without waiting for the hung handler gate.
        /// </summary>
        [Fact]
        public async Task Channel_fault_retirement_escalates_when_shutdown_grace_cancels()
        {
            var handler = new ControllableArticleWorkHandler
            {
                Outcome = ArticleWorkOutcome.ArticleNotFound,
                Error = "held",
                Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
                Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            };
            await using var context = await SessionContext.StartAsync(handler);
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(context.Session.Channel);
            var processing = channel.DeliverAsync(ArticleWorkTestDeliveries.Canonical());
            await handler.Started!.Task.WaitAsync(TimeSpan.FromSeconds(2));

            channel.SimulateChannelShutdown();
            await WaitUntilAsync(() => context.Session.State == ArticleWorkConsumerState.Retiring);

            using var grace = new CancellationTokenSource();
            var shutdownRetire = context.Session.RetireAsync(grace.Token);
            Assert.Same(shutdownRetire, context.Session.RetireAsync(CancellationToken.None));

            Assert.Equal(ArticleWorkConsumerState.Retiring, context.Session.State);
            Assert.False(handler.Gate!.Task.IsCompleted);

            await grace.CancelAsync();
            await shutdownRetire.WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(ArticleWorkConsumerState.Stopped, context.Session.State);
            Assert.Equal(1, channel.DisposeCount);
            await processing.WaitAsync(TimeSpan.FromSeconds(2));
            // Faulted channel: settlement lease skips ACK/NACK; broker redelivers.
            Assert.Empty(channel.Settlements);
            Assert.False(handler.Gate!.Task.IsCompleted);
        }

        /// <summary>
        /// A later stall-recovery retire escalates an already-running channel-fault retirement and force-cancels the handler.
        /// </summary>
        [Fact]
        public async Task Stall_recovery_escalates_channel_fault_retirement()
        {
            var handler = new ControllableArticleWorkHandler
            {
                Outcome = ArticleWorkOutcome.ArticleNotFound,
                Error = "held",
                Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
                Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            };
            await using var context = await SessionContext.StartAsync(handler);
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(context.Session.Channel);
            var processing = channel.DeliverAsync(ArticleWorkTestDeliveries.Canonical());
            await handler.Started!.Task.WaitAsync(TimeSpan.FromSeconds(2));

            channel.SimulateChannelShutdown();
            await WaitUntilAsync(() => context.Session.State == ArticleWorkConsumerState.Retiring);

            using var recovery = new CancellationTokenSource();
            var retire = context.Session.RetireForRecoveryAsync(recovery.Token);
            await recovery.CancelAsync();
            await retire.WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(ArticleWorkConsumerState.Stopped, context.Session.State);
            Assert.Equal(1, channel.DisposeCount);
            await processing.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.False(handler.Gate!.Task.IsCompleted);
            Assert.Empty(channel.Settlements);
        }

        /// <summary>
        /// Concurrent RetireAsync callers share one retirement task and dispose the channel once.
        /// </summary>
        [Fact]
        public async Task Concurrent_retire_callers_share_one_operation_and_dispose_once()
        {
            await using var context = await SessionContext.StartAsync();
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(context.Session.Channel);

            var first = context.Session.RetireAsync(CancellationToken.None);
            using var secondCts = new CancellationTokenSource();
            var second = context.Session.RetireAsync(secondCts.Token);
            Assert.Same(first, second);
            await Task.WhenAll(first, second).WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(ArticleWorkConsumerState.Stopped, context.Session.State);
            Assert.Equal(1, channel.CancelCount);
            Assert.Equal(1, channel.DisposeCount);
        }

        /// <summary>
        /// An already-cancelled caller token at first retire cancels the budget immediately and still completes Stopped.
        /// </summary>
        [Fact]
        public async Task Already_cancelled_token_at_first_retire_completes_stopped()
        {
            var handler = new ControllableArticleWorkHandler
            {
                Outcome = ArticleWorkOutcome.ArticleNotFound,
                Error = "held",
                Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
                Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            };
            await using var context = await SessionContext.StartAsync(handler);
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(context.Session.Channel);
            var processing = channel.DeliverAsync(ArticleWorkTestDeliveries.Canonical());
            await handler.Started!.Task.WaitAsync(TimeSpan.FromSeconds(2));

            using var cts = new CancellationTokenSource();
            await cts.CancelAsync();
            await context.Session.RetireAsync(cts.Token).WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(ArticleWorkConsumerState.Stopped, context.Session.State);
            Assert.Equal(1, channel.DisposeCount);
            await processing.WaitAsync(TimeSpan.FromSeconds(2));
        }

        /// <summary>
        /// Ordinary retirement with FinishActiveArticles=true still waits for the active handler when no budget cancels.
        /// </summary>
        [Fact]
        public async Task Ordinary_retire_waits_for_active_handler_when_finish_active_is_true()
        {
            var handler = new ControllableArticleWorkHandler
            {
                Outcome = ArticleWorkOutcome.ArticleNotFound,
                Error = "held",
                Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
                Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            };
            await using var context = await SessionContext.StartAsync(handler);
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(context.Session.Channel);
            var processing = channel.DeliverAsync(ArticleWorkTestDeliveries.Canonical());
            await handler.Started!.Task.WaitAsync(TimeSpan.FromSeconds(2));

            var retire = context.Session.RetireAsync(CancellationToken.None);
            await Task.Yield();
            Assert.Equal(ArticleWorkConsumerState.Retiring, context.Session.State);
            Assert.False(retire.IsCompleted);

            handler.Gate!.TrySetResult();
            await processing.WaitAsync(TimeSpan.FromSeconds(2));
            await retire.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(ArticleWorkConsumerState.Stopped, context.Session.State);
            Assert.True(Assert.Single(channel.Settlements).Acknowledge);
        }

        /// <summary>
        /// <see cref="ArticleWorkConsumerSession.BeginRetire"/> publishes <see cref="ArticleWorkConsumerState.Retiring"/>
        /// without releasing RetireCore, so an idle peer cannot reach <see cref="ArticleWorkConsumerState.Stopped"/>
        /// until every batch release action runs.
        /// </summary>
        [Fact]
        public async Task BeginRetire_holds_core_gate_until_release_across_independent_sessions()
        {
            var blocked = new ControllableArticleWorkHandler
            {
                Outcome = ArticleWorkOutcome.ArticleNotFound,
                Error = "held",
                Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
                Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            };
            await using var blockedContext = await SessionContext.StartAsync(blocked);
            await using var idleContext = await SessionContext.StartAsync();

            var blockedChannel = Assert.IsType<FakeBackFillerRabbitMqChannel>(blockedContext.Session.Channel);
            var blockedDelivery = blockedChannel.DeliverAsync(ArticleWorkTestDeliveries.Canonical());
            await blocked.Started!.Task.WaitAsync(TimeSpan.FromSeconds(2));

            var (blockedRetire, releaseBlocked) = blockedContext.Session.BeginRetire(CancellationToken.None);
            var (idleRetire, releaseIdle) = idleContext.Session.BeginRetire(CancellationToken.None);

            Assert.Equal(ArticleWorkConsumerState.Retiring, blockedContext.Session.State);
            Assert.Equal(ArticleWorkConsumerState.Retiring, idleContext.Session.State);
            Assert.False(blockedRetire.IsCompleted);
            Assert.False(idleRetire.IsCompleted);

            // Yield so a wrongly synchronous RetireCore continuation would have reached Stopped already.
            await Task.Yield();
            Assert.Equal(ArticleWorkConsumerState.Retiring, idleContext.Session.State);
            Assert.False(idleRetire.IsCompleted);

            releaseIdle();
            await idleRetire.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(ArticleWorkConsumerState.Stopped, idleContext.Session.State);
            Assert.Equal(ArticleWorkConsumerState.Retiring, blockedContext.Session.State);
            Assert.False(blockedRetire.IsCompleted);

            releaseBlocked();
            blocked.Gate!.TrySetResult();
            await blockedDelivery.WaitAsync(TimeSpan.FromSeconds(2));
            await blockedRetire.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(ArticleWorkConsumerState.Stopped, blockedContext.Session.State);
        }

        /// <summary>
        /// Reconcile starts independent session retirements concurrently: a blocked session does not delay a sibling's stop.
        /// </summary>
        [Fact]
        public async Task Reconcile_retires_independent_sessions_concurrently()
        {
            var blocked = new ControllableArticleWorkHandler
            {
                Outcome = ArticleWorkOutcome.ArticleNotFound,
                Error = "held",
                Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
                Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            };

            var factory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(factory);
            await connections.StartAsync(CancellationToken.None);
            var capacity = new BackboneUsableCapacityState();
            capacity.PublishSnapshot(new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
            {
                ["Giganews"] = 1,
                ["Eweka"] = 1,
            });
            var catalog = new StaticBackFillerProviderCatalog(
            [
                Provider("Giganews"),
                Provider("Eweka"),
            ]);
            var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                blocked,
                new RecordingArticleWorkResponsePublisher(),
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity);
            await consumer.StartAsync(CancellationToken.None);

            var giganews = Assert.Single(consumer.Sessions, static s => s.Backbone == "Giganews");
            var eweka = Assert.Single(consumer.Sessions, static s => s.Backbone == "Eweka");
            var giganewsChannel = Assert.IsType<FakeBackFillerRabbitMqChannel>(giganews.Channel);
            var ewekaChannel = Assert.IsType<FakeBackFillerRabbitMqChannel>(eweka.Channel);

            var blockedDelivery = giganewsChannel.DeliverAsync(ArticleWorkTestDeliveries.Canonical());
            await blocked.Started!.Task.WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(ArticleWorkConsumerState.Running, giganews.State);
            Assert.Equal(ArticleWorkConsumerState.Running, eweka.State);

            capacity.PublishSnapshot(new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase));
            var reconcile = consumer.ReconcileAsync(CancellationToken.None);

            // Idle Eweka can reach Stopped as soon as its RetireCore start gate opens; by then every
            // concurrent-batch peer must already have left Running (two-phase BeginRetire / ReleaseCoreStart).
            await WaitUntilAsync(() => eweka.State == ArticleWorkConsumerState.Stopped);
            Assert.Equal(ArticleWorkConsumerState.Retiring, giganews.State);
            Assert.False(reconcile.IsCompleted);

            blocked.Gate!.TrySetResult();
            await blockedDelivery.WaitAsync(TimeSpan.FromSeconds(2));
            await reconcile.WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(ArticleWorkConsumerState.Stopped, giganews.State);
            Assert.Equal(1, giganewsChannel.DisposeCount);
            Assert.Equal(1, ewekaChannel.DisposeCount);
            Assert.Empty(consumer.Sessions);

            await consumer.DisposeAsync();
            await connections.DisposeAsync();
        }

        /// <summary>
        /// One session retire failure during teardown does not prevent a sibling from reaching Stopped.
        /// </summary>
        [Fact]
        public async Task Reconcile_continues_when_one_session_retire_path_faults()
        {
            var factory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(factory);
            await connections.StartAsync(CancellationToken.None);
            var capacity = new BackboneUsableCapacityState();
            capacity.PublishSnapshot(new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
            {
                ["Giganews"] = 1,
                ["Eweka"] = 1,
            });
            var catalog = new StaticBackFillerProviderCatalog(
            [
                Provider("Giganews"),
                Provider("Eweka"),
            ]);
            var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                new ControllableArticleWorkHandler { Outcome = ArticleWorkOutcome.Success },
                new RecordingArticleWorkResponsePublisher(),
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity);
            await consumer.StartAsync(CancellationToken.None);

            var giganews = Assert.Single(consumer.Sessions, static s => s.Backbone == "Giganews");
            var eweka = Assert.Single(consumer.Sessions, static s => s.Backbone == "Eweka");
            var giganewsChannel = Assert.IsType<FakeBackFillerRabbitMqChannel>(giganews.Channel);
            giganewsChannel.DisposeException = new InvalidOperationException("dispose boom");

            capacity.PublishSnapshot(new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase));
            await consumer.ReconcileAsync(CancellationToken.None).WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(ArticleWorkConsumerState.Stopped, eweka.State);
            Assert.Empty(consumer.Sessions);

            await consumer.DisposeAsync();
            await connections.DisposeAsync();
        }

        /// <summary>
        /// Host shutdown cancellation escalates tracked session retirement budgets.
        /// </summary>
        [Fact]
        public async Task Consumer_stop_propagates_shutdown_cancellation_into_session_retirement()
        {
            var handler = new ControllableArticleWorkHandler
            {
                Outcome = ArticleWorkOutcome.ArticleNotFound,
                Error = "held",
                Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
                Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            };
            var factory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(factory);
            await connections.StartAsync(CancellationToken.None);
            var capacity = new BackboneUsableCapacityState();
            capacity.PublishSnapshot(new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
            {
                ["Giganews"] = 1,
            });
            var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                handler,
                new RecordingArticleWorkResponsePublisher(),
                NullLogger<ArticleWorkConsumerService>.Instance,
                new StaticBackFillerProviderCatalog([Provider("Giganews")]),
                capacity);
            await consumer.StartAsync(CancellationToken.None);
            var session = Assert.Single(consumer.Sessions);
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(session.Channel);
            var processing = channel.DeliverAsync(ArticleWorkTestDeliveries.Canonical());
            await handler.Started!.Task.WaitAsync(TimeSpan.FromSeconds(2));

            using var stop = new CancellationTokenSource();
            var stopping = consumer.StopAsync(stop.Token);
            await WaitUntilAsync(() => session.State == ArticleWorkConsumerState.Retiring);
            await stop.CancelAsync();
            await stopping.WaitAsync(TimeSpan.FromSeconds(2));

            Assert.Equal(ArticleWorkConsumerState.Stopped, session.State);
            await processing.WaitAsync(TimeSpan.FromSeconds(2));
            await connections.DisposeAsync();
        }

        /// <summary>
        /// Cancelling the stop token after registrations are disposed must not call Cancel on a disposed source.
        /// A concurrent stop observes the same completion.
        /// </summary>
        [Fact]
        public async Task Stop_cancel_after_registration_disposal_does_not_fault_and_concurrent_stop_joins()
        {
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var factory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(factory);
            await connections.StartAsync(CancellationToken.None);
            var capacity = new BackboneUsableCapacityState();
            capacity.PublishSnapshot(new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
            {
                ["Giganews"] = 1,
            });
            var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                new ControllableArticleWorkHandler { Outcome = ArticleWorkOutcome.ArticleNotFound },
                new RecordingArticleWorkResponsePublisher(),
                NullLogger<ArticleWorkConsumerService>.Instance,
                new StaticBackFillerProviderCatalog([Provider("Giganews")]),
                capacity)
            {
                ShutdownRegistrationDisposedEntered = entered,
                ShutdownRegistrationDisposedHold = hold,
            };
            await consumer.StartAsync(CancellationToken.None);

            using var stop = new CancellationTokenSource();
            using var other = new CancellationTokenSource();
            var stopping = consumer.StopAsync(stop.Token);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));
            var joined = consumer.StopAsync(other.Token);
            await stop.CancelAsync();
            hold.TrySetResult();
            await stopping.WaitAsync(TimeSpan.FromSeconds(2));
            await joined.WaitAsync(TimeSpan.FromSeconds(2));
            await stop.CancelAsync();
            await consumer.StopAsync(CancellationToken.None);
            await consumer.DisposeAsync();
            Assert.Empty(consumer.Sessions);
            await connections.DisposeAsync();
        }

        /// <summary>
        /// A second stop token, cancelled while retirement is in progress, still escalates that retirement.
        /// </summary>
        [Fact]
        public async Task Concurrent_stop_cancellation_escalates_in_flight_retirement()
        {
            var handler = new ControllableArticleWorkHandler
            {
                Outcome = ArticleWorkOutcome.ArticleNotFound,
                Error = "held",
                Started = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
                Gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously),
            };
            var factory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(factory);
            await connections.StartAsync(CancellationToken.None);
            var capacity = new BackboneUsableCapacityState();
            capacity.PublishSnapshot(new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
            {
                ["Giganews"] = 1,
            });
            var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                handler,
                new RecordingArticleWorkResponsePublisher(),
                NullLogger<ArticleWorkConsumerService>.Instance,
                new StaticBackFillerProviderCatalog([Provider("Giganews")]),
                capacity);
            await consumer.StartAsync(CancellationToken.None);
            var session = Assert.Single(consumer.Sessions);
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(session.Channel);
            var processing = channel.DeliverAsync(ArticleWorkTestDeliveries.Canonical());
            await handler.Started!.Task.WaitAsync(TimeSpan.FromSeconds(2));

            using var first = new CancellationTokenSource();
            using var second = new CancellationTokenSource();
            var stopping = consumer.StopAsync(first.Token);
            await WaitUntilAsync(() => session.State == ArticleWorkConsumerState.Retiring);
            var joined = consumer.StopAsync(second.Token);
            await second.CancelAsync();
            await stopping.WaitAsync(TimeSpan.FromSeconds(2));
            await joined.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(ArticleWorkConsumerState.Stopped, session.State);
            await processing.WaitAsync(TimeSpan.FromSeconds(2));
            await consumer.DisposeAsync();
            await connections.DisposeAsync();
        }

        private static BackFillerProviderDefinition Provider(string backbone) =>
            new(backbone, "127.0.0.1", 119, false, "nntp-user", "p", 0, 1);

        private static async Task WaitUntilAsync(Func<bool> predicate)
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            while (!predicate())
            {
                cts.Token.ThrowIfCancellationRequested();
                await Task.Yield();
            }
        }

        /// <summary>Started single session with optional custom shutdown policy.</summary>
        private sealed class SessionContext : IAsyncDisposable
        {
            private SessionContext(
                FakeBackFillerRabbitMqConnectionFactory factory,
                RabbitMqService connections,
                ArticleWorkConsumerSession session)
            {
                Factory = factory;
                Connections = connections;
                Session = session;
            }

            public FakeBackFillerRabbitMqConnectionFactory Factory { get; }

            public RabbitMqService Connections { get; }

            public ArticleWorkConsumerSession Session { get; }

            internal static async Task<SessionContext> StartAsync(
                IArticleWorkHandler? handler = null,
                BackFillerShutdownRuntimeOptions? shutdown = null)
            {
                var factory = new FakeBackFillerRabbitMqConnectionFactory();
                var connections = RabbitMqServiceTests.CreateService(factory);
                await connections.StartAsync(CancellationToken.None);
                var session = new ArticleWorkConsumerSession(
                    "Giganews",
                    1,
                    new ArticleWorkDeliveryPipeline(
                        handler ?? new ControllableArticleWorkHandler { Outcome = ArticleWorkOutcome.Success },
                        new RecordingArticleWorkResponsePublisher(),
                        1024),
                    connections,
                    NullLogger.Instance,
                    shutdown ?? new BackFillerShutdownRuntimeOptions(
                        TimeSpan.FromSeconds(30),
                        DrainQueuedWork: true,
                        FinishActiveArticles: true),
                    connectionNumber: 1,
                    connectionLimit: 1);
                await session.StartAsync(CancellationToken.None);
                return new SessionContext(factory, connections, session);
            }

            public async ValueTask DisposeAsync()
            {
                await Session.DisposeAsync();
                await Connections.DisposeAsync();
            }
        }
    }
}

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
    /// M2: channel-fault retirement must be visible before reconcile notification, even when the channel stays open.
    /// </summary>
    public sealed class ArticleWorkConsumerSessionM2Tests
    {
        /// <summary>
        /// Primary ordering regression: ChannelFaulted with the channel left open must publish Retiring
        /// before UnexpectedChannelFault runs. Against the pre-M2 order (notify then RetireAsync), the
        /// callback would still observe Running while IsOpen remained true.
        /// </summary>
        [Fact]
        public async Task Channel_fault_with_open_channel_marks_retiring_before_reconcile_notification()
        {
            await using var context = await SessionContext.StartAsync();
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(context.Session.Channel);
            ArticleWorkConsumerState? stateAtNotify = null;
            var channelOpenAtNotify = false;
            var notifyCount = 0;
            var notifyOrder = new List<string>();

            context.Session.UnexpectedChannelFault = () =>
            {
                Interlocked.Increment(ref notifyCount);
                stateAtNotify = context.Session.State;
                channelOpenAtNotify = channel.IsOpen;
                notifyOrder.Add($"notify:{stateAtNotify}:open={channelOpenAtNotify}");
            };

            Assert.Equal(ArticleWorkConsumerState.Running, context.Session.State);
            Assert.True(channel.IsOpen);

            channel.SimulateChannelShutdown(closeChannel: false);

            // Assert ordering from the notify callback snapshot: Retiring while channel still open.
            // After Simulate returns, RetireCore may already have disposed the channel.
            Assert.Equal(1, Volatile.Read(ref notifyCount));
            Assert.Equal(ArticleWorkConsumerState.Retiring, stateAtNotify);
            Assert.True(channelOpenAtNotify);
            Assert.Contains(notifyOrder, static s => s.StartsWith("notify:Retiring:open=True", StringComparison.Ordinal));

            // Eligibility that depends on Running+Open must reject the session at notify time.
            Assert.False(stateAtNotify == ArticleWorkConsumerState.Running && channelOpenAtNotify);

            await context.Session.RetireAsync().WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(ArticleWorkConsumerState.Stopped, context.Session.State);
            Assert.Equal(1, channel.DisposeCount);
        }

        /// <summary>
        /// Reconcile after an open-channel fault replaces the session and never keeps the faulted session as healthy.
        /// </summary>
        [Fact]
        public async Task Reconcile_after_open_channel_fault_does_not_keep_old_session_as_active()
        {
            await using var context = await StartConsumerAsync();
            var first = Assert.Single(context.Consumer.Sessions);
            var firstChannel = Assert.IsType<FakeBackFillerRabbitMqChannel>(first.Channel);
            ArticleWorkConsumerState? stateAtNotify = null;
            var channelOpenAtNotify = false;
            var productionNotify = first.UnexpectedChannelFault;
            first.UnexpectedChannelFault = () =>
            {
                stateAtNotify = first.State;
                channelOpenAtNotify = firstChannel.IsOpen;
                productionNotify?.Invoke();
            };

            firstChannel.SimulateChannelShutdown(closeChannel: false);

            Assert.Equal(ArticleWorkConsumerState.Retiring, stateAtNotify);
            Assert.True(channelOpenAtNotify);

            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => context.Consumer.Sessions.Count == 1
                      && !ReferenceEquals(context.Consumer.Sessions[0], first)
                      && context.Consumer.Sessions[0].State == ArticleWorkConsumerState.Running
                      && context.Consumer.Sessions[0].Channel is { IsOpen: true },
                TimeSpan.FromSeconds(2));

            Assert.Equal(ArticleWorkConsumerState.Stopped, first.State);
            Assert.NotSame(first, Assert.Single(context.Consumer.Sessions));
            Assert.Equal(1, context.Factory.ConnectCount);
        }

        /// <summary>Repeated faults with an open channel notify once and dispose once.</summary>
        [Fact]
        public async Task Repeated_open_channel_faults_do_not_duplicate_retirement_or_notify()
        {
            await using var context = await SessionContext.StartAsync();
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(context.Session.Channel);
            var notifyCount = 0;
            context.Session.UnexpectedChannelFault = () => Interlocked.Increment(ref notifyCount);

            channel.SimulateChannelShutdown(closeChannel: false);
            channel.SimulateConsumerCancelled(closeChannel: false);
            channel.SimulateChannelShutdown("third", closeChannel: false);

            Assert.Equal(1, Volatile.Read(ref notifyCount));
            await context.Session.RetireAsync().WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(ArticleWorkConsumerState.Stopped, context.Session.State);
            Assert.Equal(1, channel.DisposeCount);
        }

        /// <summary>Concurrent RetireAsync calls remain a single retirement task.</summary>
        [Fact]
        public async Task Concurrent_retire_calls_remain_idempotent_after_open_channel_fault()
        {
            await using var context = await SessionContext.StartAsync();
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(context.Session.Channel);
            channel.SimulateChannelShutdown(closeChannel: false);

            var first = context.Session.RetireAsync();
            var second = context.Session.RetireAsync();
            Assert.Same(first, second);
            await first.WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(ArticleWorkConsumerState.Stopped, context.Session.State);
            Assert.Equal(1, channel.DisposeCount);
        }

        /// <summary>Fault after completed retirement is ignored.</summary>
        [Fact]
        public async Task Fault_after_completed_retirement_is_harmless()
        {
            await using var context = await SessionContext.StartAsync();
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(context.Session.Channel);
            var notifyCount = 0;
            context.Session.UnexpectedChannelFault = () => Interlocked.Increment(ref notifyCount);

            await context.Session.RetireAsync();
            Assert.Equal(ArticleWorkConsumerState.Stopped, context.Session.State);
            Assert.Equal(0, Volatile.Read(ref notifyCount));

            channel.SimulateChannelShutdown(closeChannel: false);
            Assert.Equal(0, Volatile.Read(ref notifyCount));
            Assert.Equal(1, channel.DisposeCount);
        }

        /// <summary>Host shutdown racing with an open-channel fault does not double-dispose.</summary>
        [Fact]
        public async Task Shutdown_racing_with_open_channel_fault_does_not_double_dispose()
        {
            await using var context = await StartConsumerAsync();
            var session = Assert.Single(context.Consumer.Sessions);
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(session.Channel);

            channel.SimulateChannelShutdown(closeChannel: false);
            await context.Consumer.DisposeAsync();

            Assert.Empty(context.Consumer.Sessions);
            Assert.Equal(ArticleWorkConsumerState.Stopped, session.State);
            Assert.Equal(1, channel.DisposeCount);
        }

        /// <summary>Default SimulateChannelShutdown still closes the channel for existing recovery tests.</summary>
        [Fact]
        public async Task Default_simulate_shutdown_still_closes_channel()
        {
            await using var context = await SessionContext.StartAsync();
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(context.Session.Channel);
            channel.SimulateChannelShutdown();
            Assert.False(channel.IsOpen);
            await context.Session.RetireAsync().WaitAsync(TimeSpan.FromSeconds(2));
            Assert.Equal(ArticleWorkConsumerState.Stopped, context.Session.State);
        }

        /// <summary>Normal closed-channel fault recovery still replaces without reconnect.</summary>
        [Fact]
        public async Task Closed_channel_fault_still_replaces_without_reconnect()
        {
            await using var context = await StartConsumerAsync();
            var first = Assert.Single(context.Consumer.Sessions);
            var firstChannel = Assert.IsType<FakeBackFillerRabbitMqChannel>(first.Channel);

            firstChannel.SimulateChannelShutdown();

            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => context.Consumer.Sessions.Count == 1
                      && !ReferenceEquals(context.Consumer.Sessions[0], first)
                      && context.Consumer.Sessions[0].State == ArticleWorkConsumerState.Running,
                TimeSpan.FromSeconds(2));

            Assert.Equal(1, context.Factory.ConnectCount);
            Assert.Equal(1, firstChannel.DisposeCount);
        }

        private static async Task<ConsumerHarness> StartConsumerAsync()
        {
            var factory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(factory);
            await connections.StartAsync(CancellationToken.None);
            var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                new DeferredArticleWorkHandler(),
                new RecordingArticleWorkResponsePublisher(),
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog: new StaticBackFillerProviderCatalog(
                [
                    new BackFillerProviderDefinition(
                        "Giganews",
                        "127.0.0.1",
                        119,
                        false,
                        "nntp-user",
                        "p",
                        0,
                        1),
                ]),
                capacity: CreateCapacity());
            await consumer.StartAsync(CancellationToken.None);
            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => consumer.Sessions.Count == 1
                      && consumer.Sessions[0].State == ArticleWorkConsumerState.Running,
                TimeSpan.FromSeconds(2));
            return new ConsumerHarness(factory, connections, consumer);
        }

        private static BackboneUsableCapacityState CreateCapacity()
        {
            var capacity = new BackboneUsableCapacityState();
            capacity.PublishSnapshot(new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase)
            {
                ["Giganews"] = 1,
            });
            return capacity;
        }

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

            internal static async Task<SessionContext> StartAsync()
            {
                var factory = new FakeBackFillerRabbitMqConnectionFactory();
                var connections = RabbitMqServiceTests.CreateService(factory);
                await connections.StartAsync(CancellationToken.None);
                var session = new ArticleWorkConsumerSession(
                    "Giganews",
                    1,
                    new ArticleWorkDeliveryPipeline(
                        new ControllableArticleWorkHandler { Outcome = ArticleWorkOutcome.Success },
                        new RecordingArticleWorkResponsePublisher(),
                        1024),
                    connections,
                    NullLogger.Instance,
                    new BackFillerShutdownRuntimeOptions(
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

        private sealed class ConsumerHarness(
            FakeBackFillerRabbitMqConnectionFactory factory,
            RabbitMqService connections,
            ArticleWorkConsumerService consumer) : IAsyncDisposable
        {
            public FakeBackFillerRabbitMqConnectionFactory Factory { get; } = factory;

            public RabbitMqService Connections { get; } = connections;

            public ArticleWorkConsumerService Consumer { get; } = consumer;

            public async ValueTask DisposeAsync()
            {
                await Consumer.DisposeAsync();
                await Connections.DisposeAsync();
            }
        }
    }
}

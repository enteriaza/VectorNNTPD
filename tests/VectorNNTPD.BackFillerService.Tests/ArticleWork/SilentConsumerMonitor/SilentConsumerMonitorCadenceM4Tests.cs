using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using Microsoft.Extensions.Time.Testing;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.ArticleWork.SilentConsumerMonitor;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.RabbitMq;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.RabbitMq;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.Tests.ArticleWork.SilentConsumerMonitor
{
    /// <summary>
    /// M4: local ObserveInstance cadence must not be starved by sequential Management HTTP
    /// (per-request timeout clamp up to 60s). Management is degree-limited and cycle-budgeted.
    /// </summary>
    public sealed class SilentConsumerMonitorCadenceM4Tests
    {
        /// <summary>
        /// Hung Management polls hit the cycle budget and emit Event 9124; a second local cycle still
        /// starts after one PollInterval of fake time (not N×60s).
        /// </summary>
        [Fact]
        public async Task Local_cadence_continues_when_management_hangs_past_cycle_budget()
        {
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-09T12:00:00Z"));
            var pollStarts = 0;
            var firstPollEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var management = new FakeManagementQueueClient(async (_, _, ct) =>
            {
                if (Interlocked.Increment(ref pollStarts) == 1)
                {
                    firstPollEntered.TrySetResult();
                }

                try
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    return Cancelled();
                }

                return Cancelled();
            });

            await using var context = await CreateContextAsync(
                providerCount: 4,
                management,
                clock);
            await context.Hosted.StartAsync(CancellationToken.None);
            try
            {
                await firstPollEntered.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(pollStarts >= 1);

                clock.Advance(
                    TimeSpan.FromSeconds(SilentConsumerMonitorDefaults.ManagementCycleBudgetSeconds));
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => context.HostedLogger.Entries.Count(e => e.EventId.Id == 9124) >= 1,
                    TimeSpan.FromSeconds(5));

                // A full budget consumes the local interval, so DelayUntilNext may return immediately and
                // the next cycle's polls can start before this read. Capture after 9124, then require a
                // further poll-start increase after one more PollInterval (not merely a second 9124).
                var startsAfterFirstDeadline = Volatile.Read(ref pollStarts);
                clock.Advance(TimeSpan.FromSeconds(SilentConsumerMonitorDefaults.PollIntervalSeconds));
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => Volatile.Read(ref pollStarts) > startsAfterFirstDeadline,
                    TimeSpan.FromSeconds(5));

                Assert.True(
                    context.HostedLogger.Entries.Count(e => e.EventId.Id == 9124) >= 2,
                    "A second Management cycle budget must emit Event 9124 after one PollInterval.");
                Assert.DoesNotContain(context.EngineLogger.Entries, e => e.EventId.Id == 9122);
            }
            finally
            {
                await context.Hosted.StopAsync(CancellationToken.None);
            }
        }

        /// <summary>
        /// Concurrent in-flight Management polls never exceed
        /// <see cref="SilentConsumerMonitorDefaults.ManagementPollDegreeOfParallelism"/>.
        /// </summary>
        [Fact]
        public async Task Management_polls_respect_degree_of_parallelism()
        {
            var degree = SilentConsumerMonitorDefaults.ManagementPollDegreeOfParallelism;
            var queueCount = degree * 2;
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-09T12:00:00Z"));
            var current = 0;
            var maxConcurrent = 0;
            var degreeReached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var completed = 0;

            var management = new FakeManagementQueueClient(async (_, _, ct) =>
            {
                var n = Interlocked.Increment(ref current);
                try
                {
                    int observed;
                    while (n > (observed = Volatile.Read(ref maxConcurrent))
                           && Interlocked.CompareExchange(ref maxConcurrent, n, observed) != observed)
                    {
                        Thread.SpinWait(1);
                    }

                    if (Volatile.Read(ref maxConcurrent) >= degree)
                    {
                        degreeReached.TrySetResult();
                    }

                    await release.Task.WaitAsync(ct).ConfigureAwait(false);
                    Interlocked.Increment(ref completed);
                    return SuccessSnapshot();
                }
                finally
                {
                    Interlocked.Decrement(ref current);
                }
            });

            await using var context = await CreateContextAsync(queueCount, management, clock);
            await context.Hosted.StartAsync(CancellationToken.None);
            try
            {
                await degreeReached.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(degree, Volatile.Read(ref maxConcurrent));
                Assert.Equal(degree, Volatile.Read(ref current));

                release.TrySetResult();
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => Volatile.Read(ref completed) == queueCount,
                    TimeSpan.FromSeconds(5));

                Assert.Equal(degree, Volatile.Read(ref maxConcurrent));
                Assert.DoesNotContain(context.HostedLogger.Entries, e => e.EventId.Id == 9124);
            }
            finally
            {
                await context.Hosted.StopAsync(CancellationToken.None);
            }
        }

        /// <summary>
        /// Fast Management completions are ingested; cycle delay uses remaining local interval only.
        /// </summary>
        [Fact]
        public async Task Fast_management_polls_ingest_and_local_delay_uses_remaining_interval()
        {
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-09T12:00:00Z"));
            var firstCyclePolls = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var firstCycleManagementSettled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var secondCycleStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var pollStarts = 0;

            var management = new FakeManagementQueueClient(async (_, _, ct) =>
            {
                var n = Interlocked.Increment(ref pollStarts);
                if (n == 1)
                {
                    firstCyclePolls.TrySetResult();
                    // Yield so PollManagementQueuesAsync can observe fan-out completion and enter the
                    // local remaining-interval Delay before the test advances FakeTimeProvider.
                    await Task.Yield();
                    firstCycleManagementSettled.TrySetResult();
                }
                else if (n == 2)
                {
                    secondCycleStarted.TrySetResult();
                }

                _ = ct;
                return SuccessSnapshot();
            });

            await using var context = await CreateContextAsync(providerCount: 1, management, clock);
            await context.Hosted.StartAsync(CancellationToken.None);
            try
            {
                await firstCyclePolls.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await firstCycleManagementSettled.Task.WaitAsync(TimeSpan.FromSeconds(5));
                // Allow the monitor thread to leave WhenAny and arm the remaining-interval Delay.
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => Volatile.Read(ref pollStarts) == 1
                        && !secondCycleStarted.Task.IsCompleted,
                    TimeSpan.FromSeconds(5));
                Assert.DoesNotContain(context.HostedLogger.Entries, e => e.EventId.Id == 9124);

                clock.Advance(TimeSpan.FromSeconds(SilentConsumerMonitorDefaults.PollIntervalSeconds));
                await secondCycleStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.True(Volatile.Read(ref pollStarts) >= 2);
                Assert.DoesNotContain(context.HostedLogger.Entries, e => e.EventId.Id == 9124);
            }
            finally
            {
                await context.Hosted.StopAsync(CancellationToken.None);
            }
        }

        private static async Task<MonitorContext> CreateContextAsync(
            int providerCount,
            IManagementQueueClient management,
            FakeTimeProvider clock)
        {
            var factory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(factory);
            await connections.StartAsync(CancellationToken.None);

            var providers = new BackFillerProviderDefinition[providerCount];
            var capacityMap = new Dictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            for (var i = 0; i < providerCount; i++)
            {
                var backbone = "Provider" + i;
                providers[i] = new BackFillerProviderDefinition(
                    backbone,
                    "127.0.0.1",
                    119,
                    false,
                    "u",
                    "p",
                    MinSessions: 0,
                    MaxSessions: 1);
                capacityMap[backbone] = 1;
            }

            var catalog = new StaticBackFillerProviderCatalog(providers);
            var capacity = new BackboneUsableCapacityState();
            capacity.PublishSnapshot(capacityMap);

            var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                new ControllableArticleWorkHandler
                {
                    Outcome = ArticleWorkOutcome.ArticleNotFound,
                    Error = "m4",
                },
                new RecordingArticleWorkResponsePublisher { CompletesSuccessPublication = true },
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity,
                clock,
                static async ct =>
                {
                    try
                    {
                        await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException)
                    {
                        // Cancellation is the expected outcome of this wait.
                    }
                });

            var engineLogger = new CollectingLogger<SilentConsumerMonitorEngine>();
            var hostedLogger = new CollectingLogger<SilentConsumerMonitorHostedService>();
            var engine = new SilentConsumerMonitorEngine(() => "m4-test.example", engineLogger, clock);
            var rabbit = Options.Create(
                new RabbitMqOptions
                {
                    VirtualHost = "/",
                    Username = "guest",
                    Password = "guest",
                    Management = new RabbitMqManagementOptions
                    {
                        BaseUrl = "http://127.0.0.1:15672",
                        RequestTimeoutSeconds = 60,
                    },
                });

            var hosted = new SilentConsumerMonitorHostedService(
                engine,
                management,
                consumer,
                capacity,
                catalog,
                Options.Create(new SilentConsumerMonitorOptions { Enabled = true }),
                rabbit,
                SilentConsumerLabHarness.CreateMonitorRuntime(),
                hostedLogger,
                clock);

            return new MonitorContext(connections, consumer, hosted, hostedLogger, engineLogger);
        }

        private static ManagementPollResult Cancelled() =>
            new()
            {
                Kind = ManagementPollKind.Cancelled,
                Reason = "cancelled",
            };

        private static ManagementPollResult SuccessSnapshot() =>
            new()
            {
                Kind = ManagementPollKind.Success,
                Reason = "ok",
                Snapshot = new ManagementQueueSnapshot
                {
                    VirtualHost = "/",
                    QueueName = "q",
                    SampledAtUtc = DateTimeOffset.Parse("2026-12-09T12:00:00Z"),
                    MessagesReady = 0,
                    MessagesUnacknowledged = 0,
                    Consumers = 1,
                    AckTotal = 0,
                    DeliverGetTotal = 0,
                    AckRate = 0,
                    DeliverGetRate = 0,
                },
            };

        private sealed class FakeManagementQueueClient(
            Func<string, string, CancellationToken, Task<ManagementPollResult>> handler) : IManagementQueueClient
        {
            public Task<ManagementPollResult> GetQueueAsync(
                string virtualHost,
                string queueName,
                CancellationToken cancellationToken) =>
                handler(virtualHost, queueName, cancellationToken);
        }

        private sealed class MonitorContext(
            RabbitMqService connections,
            ArticleWorkConsumerService consumer,
            SilentConsumerMonitorHostedService hosted,
            CollectingLogger<SilentConsumerMonitorHostedService> hostedLogger,
            CollectingLogger<SilentConsumerMonitorEngine> engineLogger) : IAsyncDisposable
        {
            public SilentConsumerMonitorHostedService Hosted { get; } = hosted;

            public CollectingLogger<SilentConsumerMonitorHostedService> HostedLogger { get; } = hostedLogger;

            public CollectingLogger<SilentConsumerMonitorEngine> EngineLogger { get; } = engineLogger;

            public async ValueTask DisposeAsync()
            {
                await consumer.DisposeAsync().ConfigureAwait(false);
                await connections.DisposeAsync().ConfigureAwait(false);
            }
        }
    }
}

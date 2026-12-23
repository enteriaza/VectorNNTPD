using System.Collections.Concurrent;
using System.Diagnostics;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.RabbitMq;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.BackFillerService.Tests.Nntp
{
    /// <summary>Cross-provider NNTP establishment fairness and session accounting.</summary>
    [Collection(nameof(ProgressiveBackFillerStartupTests))]
    public sealed class CrossProviderStartupTests
    {
        private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

        private static readonly string ValidArticleResponse =
            ArticleWorkTestArticles.ArticleResponse(ArticleWorkTestArticles.Valid());

        /// <summary>Provider B begins establishing while Provider A's attempts remain blocked.</summary>
        [Fact]
        public async Task Smaller_provider_begins_while_large_provider_attempts_are_blocked()
        {
            await AssertOtherProviderBeginsAsync(blockedBackbone: "Giganews", openBackbone: "Eweka");
        }

        /// <summary>Provider A continues establishing while Provider B's attempts remain blocked.</summary>
        [Fact]
        public async Task Large_provider_continues_while_smaller_provider_attempts_are_blocked()
        {
            await AssertOtherProviderBeginsAsync(blockedBackbone: "Eweka", openBackbone: "Giganews");
        }

        /// <summary>A large provider cannot monopolise the global establishment gate.</summary>
        [Fact]
        public async Task Large_provider_cannot_monopolise_the_global_establishment_gate()
        {
            using var gate = new ProviderSessionEstablishmentGate(2);
            await gate.WaitAsync("Giganews", CancellationToken.None);
            await gate.WaitAsync("Giganews", CancellationToken.None);

            var giganewsWaiters = new[]
            {
                gate.WaitAsync("Giganews", CancellationToken.None),
                gate.WaitAsync("Giganews", CancellationToken.None),
                gate.WaitAsync("Giganews", CancellationToken.None),
                gate.WaitAsync("Giganews", CancellationToken.None),
            };
            var ewekaWaiter = gate.WaitAsync("Eweka", CancellationToken.None);
            Assert.Equal(4, gate.PendingWaiters("Giganews"));
            Assert.Equal(1, gate.PendingWaiters("Eweka"));

            gate.Release("Giganews");
            await ewekaWaiter.WaitAsync(Wait);
            Assert.All(giganewsWaiters, static waiter => Assert.False(waiter.IsCompleted));

            gate.Release("Eweka");
            await giganewsWaiters[0].WaitAsync(Wait);
            gate.Release("Giganews");
            await giganewsWaiters[1].WaitAsync(Wait);
            gate.Release("Giganews");
            await giganewsWaiters[2].WaitAsync(Wait);
            gate.Release("Giganews");
            await giganewsWaiters[3].WaitAsync(Wait);
            gate.Release("Giganews");
            gate.Release("Giganews");
        }

        /// <summary>An anonymous release returns only the anonymous permit and leaves another backbone's permit held.</summary>
        [Fact]
        public async Task Anonymous_release_does_not_steal_another_backbones_permit()
        {
            using var gate = new ProviderSessionEstablishmentGate(2);
            await gate.WaitAsync(CancellationToken.None);
            await gate.WaitAsync("Giganews", CancellationToken.None);
            gate.Release();
            gate.Release("Giganews");
            Assert.Throws<SemaphoreFullException>(() => gate.Release("Giganews"));
            Assert.Throws<SemaphoreFullException>(gate.Release);

            await gate.WaitAsync("Eweka", CancellationToken.None);
            await gate.WaitAsync("Eweka", CancellationToken.None);
            var blocked = gate.WaitAsync("Abavia", CancellationToken.None);
            Assert.False(blocked.IsCompleted);
            gate.Release("Eweka");
            await blocked.WaitAsync(Wait);
            gate.Release("Eweka");
            gate.Release("Abavia");
        }

        /// <summary>Cancelled and failed establishment waits do not release a permit they never acquired.</summary>
        [Fact]
        public async Task Failed_or_cancelled_establishment_wait_does_not_release_a_permit()
        {
            using var gate = new ProviderSessionEstablishmentGate(1);
            using var cancelled = new CancellationTokenSource();
            await cancelled.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => gate.WaitAsync("Giganews", cancelled.Token));

            await gate.WaitAsync("Giganews", CancellationToken.None);
            using var waiting = new CancellationTokenSource();
            var pending = gate.WaitAsync("Eweka", waiting.Token);
            Assert.False(pending.IsCompleted);
            await waiting.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);

            gate.Release("Giganews");
            var reused = gate.WaitAsync("Abavia", CancellationToken.None);
            Assert.True(reused.IsCompletedSuccessfully);
            gate.Release("Abavia");
            Assert.Throws<SemaphoreFullException>(() => gate.Release("Abavia"));
        }

        /// <summary>Failed and cancelled pool establishments return their permits exactly once.</summary>
        [Fact]
        public async Task Failed_and_cancelled_pool_establishments_return_permits_once()
        {
            var transport = new ScriptedNntpTransportFactory
            {
                ConnectException = new IOException("unreachable"),
            };
            EnqueueArticleServers(transport, 4);
            var catalog = new ProviderConfigurationCatalog();
            var providers = new[] { Provider("Giganews", 2), Provider("Eweka", 1) };
            catalog.Publish(providers);
            using var gate = new ProviderSessionEstablishmentGate(1);
            await using var registry = CreateRegistry(catalog, transport, new BackboneUsableCapacityState(), gate);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(providers, CancellationToken.None);
            Assert.True(registry.TryGetPool("Giganews", out var giganews));
            Assert.True(registry.TryGetPool("Eweka", out var eweka));
            await giganews.StartupFill.WaitAsync(Wait);
            await eweka.StartupFill.WaitAsync(Wait);

            var afterFailure = gate.WaitAsync("Giganews", CancellationToken.None);
            Assert.True(afterFailure.IsCompletedSuccessfully);
            gate.Release("Giganews");

            using var cancelled = new CancellationTokenSource();
            await cancelled.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => gate.WaitAsync("Eweka", cancelled.Token));
            var afterCancel = gate.WaitAsync("Eweka", CancellationToken.None);
            Assert.True(afterCancel.IsCompletedSuccessfully);
            gate.Release("Eweka");
        }

        /// <summary>Shutting down while establishments are in flight returns every acquired permit.</summary>
        [Fact]
        public async Task Shutdown_while_establishments_are_in_flight_returns_permits()
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 6);
            var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.ConnectBackboneGate = (_, token) => hold.Task.WaitAsync(token);
            var catalog = new ProviderConfigurationCatalog();
            var providers = new[] { Provider("Giganews", 3), Provider("Eweka", 2) };
            catalog.Publish(providers);
            using var gate = new ProviderSessionEstablishmentGate(2);
            var registry = CreateRegistry(catalog, transport, new BackboneUsableCapacityState(), gate);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(providers, CancellationToken.None);
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => transport.CurrentConcurrentConnects == 2, Wait);

            var disposing = registry.DisposeAsync().AsTask();
            hold.TrySetResult();
            await disposing.WaitAsync(Wait);

            await gate.WaitAsync("Giganews", CancellationToken.None);
            await gate.WaitAsync("Eweka", CancellationToken.None);
            var third = gate.WaitAsync("Abavia", CancellationToken.None);
            Assert.False(third.IsCompleted);
            gate.Release("Giganews");
            await third.WaitAsync(Wait);
            gate.Release("Eweka");
            gate.Release("Abavia");
            Assert.True(transport.MaxObservedConcurrentConnects <= 2);
        }

        /// <summary>A reserved handoff transfers one permit and a later duplicate release is rejected.</summary>
        [Fact]
        public async Task Reserved_handoff_keeps_each_permit_owned_once()
        {
            using var gate = new ProviderSessionEstablishmentGate(2);
            gate.Expect("Giganews", 2);
            gate.Expect("Eweka", 1);
            await gate.WaitAsync("Giganews", CancellationToken.None, announced: true);
            var giganewsSecond = gate.WaitAsync("Giganews", CancellationToken.None, announced: true);
            Assert.False(giganewsSecond.IsCompleted);

            await gate.WaitAsync("Eweka", CancellationToken.None, announced: true);
            gate.Release("Giganews");
            await giganewsSecond.WaitAsync(Wait);
            gate.Release("Eweka");
            gate.Release("Giganews");
            Assert.Throws<SemaphoreFullException>(() => gate.Release("Giganews"));
            Assert.Throws<SemaphoreFullException>(() => gate.Release("Eweka"));
        }

        /// <summary>An announced smaller provider keeps one establishment slot before the large provider queues.</summary>
        [Fact]
        public async Task Announced_provider_reserves_an_establishment_slot_before_it_queues()
        {
            using var gate = new ProviderSessionEstablishmentGate(2);
            gate.Expect("Giganews", 4);
            gate.Expect("Eweka", 2);

            await gate.WaitAsync("Giganews", CancellationToken.None, announced: true);
            var secondGiganews = gate.WaitAsync("Giganews", CancellationToken.None, announced: true);
            Assert.False(secondGiganews.IsCompleted);
            Assert.Equal(1, gate.PendingWaiters("Giganews"));

            var eweka = gate.WaitAsync("Eweka", CancellationToken.None, announced: true);
            Assert.True(eweka.IsCompletedSuccessfully);
            Assert.False(secondGiganews.IsCompleted);

            gate.Forget("Eweka", 1);
            gate.Release("Eweka");
            await secondGiganews.WaitAsync(Wait);
            gate.Release("Giganews");
            gate.Release("Giganews");
        }

        /// <summary>Every provider with outstanding demand receives establishment opportunities.</summary>
        [Fact]
        public async Task All_providers_receive_establishment_opportunities_within_the_global_limit()
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 12);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var active = new ConcurrentDictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            var peak = 0;
            var current = 0;
            transport.ConnectBackboneGate = async (backbone, token) =>
            {
                active.AddOrUpdate(backbone, 1, static (_, count) => count + 1);
                var now = Interlocked.Increment(ref current);
                InterlockedMax(ref peak, now);
                try
                {
                    await release.Task.WaitAsync(token).ConfigureAwait(false);
                }
                finally
                {
                    Interlocked.Decrement(ref current);
                }
            };

            var catalog = new ProviderConfigurationCatalog();
            var providers = new[]
            {
                Provider("Giganews", 6),
                Provider("Eweka", 2),
                Provider("Abavia", 2),
            };
            catalog.Publish(providers);
            var gate = new ProviderSessionEstablishmentGate(3);
            await using var registry = CreateRegistry(catalog, transport, new BackboneUsableCapacityState(), gate);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(providers, CancellationToken.None);

            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => active.GetValueOrDefault("Giganews") >= 1
                    && active.GetValueOrDefault("Eweka") >= 1
                    && active.GetValueOrDefault("Abavia") >= 1,
                Wait);
            Assert.True(Volatile.Read(ref peak) <= 3);
            Assert.Equal(3, transport.CurrentConcurrentConnects);

            release.TrySetResult();
            foreach (var provider in providers)
            {
                Assert.True(registry.TryGetPool(provider.Backbone, out var pool));
                await pool.StartupFill.WaitAsync(Wait);
                Assert.Equal(provider.MaxSessions, pool.ActiveSessionCount);
            }

            Assert.True(transport.MaxObservedConcurrentConnects <= 3);
        }

        /// <summary>Global and per-provider NNTP counts come from pool state.</summary>
        [Fact]
        public async Task Session_accounting_reports_exact_global_and_per_provider_counts()
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 5);
            var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var allowFirst = new ConcurrentDictionary<string, int>(StringComparer.OrdinalIgnoreCase);
            transport.ConnectBackboneGate = (backbone, token) =>
            {
                if (allowFirst.AddOrUpdate(backbone, 1, static (_, count) => count + 1) == 1)
                {
                    return Task.CompletedTask;
                }

                return hold.Task.WaitAsync(token);
            };

            var catalog = new ProviderConfigurationCatalog();
            var providers = new[] { Provider("Giganews", 3), Provider("Eweka", 2) };
            catalog.Publish(providers);
            var logger = new CollectingLogger<NntpProviderRegistry>();
            var capacity = new BackboneUsableCapacityState();
            await using var registry = CreateRegistry(catalog, transport, capacity, new ProviderSessionEstablishmentGate(5), logger);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(providers, CancellationToken.None);

            Assert.True(registry.TryGetPool("Giganews", out var giganews));
            Assert.True(registry.TryGetPool("Eweka", out var eweka));
            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => giganews.ActiveSessionCount == 1
                    && eweka.ActiveSessionCount == 1
                    && giganews.ConnectingSessionCount == 2
                    && eweka.ConnectingSessionCount == 1,
                Wait);

            var giganewsAccounting = registry.CaptureAccounting("Giganews");
            Assert.Equal(new NntpSessionAccounting(Desired: 3, Connecting: 2, Ready: 1, Idle: 1, Busy: 0, Failed: 0, Remaining: 2), giganewsAccounting);
            var ewekaAccounting = registry.CaptureAccounting("Eweka");
            Assert.Equal(new NntpSessionAccounting(Desired: 2, Connecting: 1, Ready: 1, Idle: 1, Busy: 0, Failed: 0, Remaining: 1), ewekaAccounting);
            var global = registry.CaptureAccounting();
            Assert.Equal(new NntpSessionAccounting(Desired: 5, Connecting: 3, Ready: 2, Idle: 2, Busy: 0, Failed: 0, Remaining: 3), global);
            Assert.Equal(global.Ready, global.Idle + global.Busy);

            await using (var lease = await giganews.AcquireAsync(CancellationToken.None))
            {
                var leased = registry.CaptureAccounting("Giganews");
                Assert.Equal(1, leased.Ready);
                Assert.Equal(0, leased.Idle);
                Assert.Equal(1, leased.Busy);
                Assert.Equal(leased.Ready, leased.Idle + leased.Busy);
                Assert.Equal(0, lease.Session.State == NntpSessionState.Busy || lease.Session.State == NntpSessionState.Ready ? 0 : 1);
            }

            hold.TrySetResult();
            await giganews.StartupFill.WaitAsync(Wait);
            await eweka.StartupFill.WaitAsync(Wait);
            global = registry.CaptureAccounting();
            Assert.Equal(5, global.Ready);
            Assert.Equal(5, global.Idle);
            Assert.Equal(0, global.Busy);
            Assert.Equal(0, global.Connecting);
            Assert.Equal(0, global.Remaining);

            Assert.Contains(logger.Messages, static message => message.Contains("usableBackbones=", StringComparison.Ordinal));
            Assert.Contains(logger.Messages, static message => message.Contains("backbone=Giganews desiredSessions=3", StringComparison.Ordinal));
            Assert.Contains(logger.Messages, static message => message.Contains("backbone=Eweka desiredSessions=2", StringComparison.Ordinal));
            Assert.DoesNotContain(logger.Messages, static message => message.Contains("backboneCount=", StringComparison.Ordinal));
        }

        /// <summary>Consumer-channel accounting is separate from NNTP session accounting.</summary>
        [Fact]
        public async Task Consumer_accounting_is_reported_separately_from_nntp_sessions()
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 3);
            var catalog = new ProviderConfigurationCatalog();
            var providers = new[] { Provider("Giganews", 2), Provider("Eweka", 1) };
            catalog.Publish(providers);
            var capacity = new BackboneUsableCapacityState();
            await using var registry = CreateRegistry(catalog, transport, capacity, new ProviderSessionEstablishmentGate(3));
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(providers, CancellationToken.None);
            Assert.True(registry.TryGetPool("Giganews", out var giganews));
            Assert.True(registry.TryGetPool("Eweka", out var eweka));
            await giganews.StartupFill.WaitAsync(Wait);
            await eweka.StartupFill.WaitAsync(Wait);

            var rabbitFactory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(rabbitFactory);
            await connections.StartAsync(CancellationToken.None);
            var consumerLogger = new CollectingLogger<ArticleWorkConsumerService>();
            await using var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                new DeferredArticleWorkHandler(),
                new RecordingArticleWorkResponsePublisher(),
                consumerLogger,
                catalog,
                capacity);
            await consumer.StartAsync(CancellationToken.None);

            Assert.Equal(new ArticleWorkConsumerAccounting(Desired: 2, Starting: 0, Running: 2, Failed: 0), consumer.CaptureConsumerAccounting("Giganews"));
            Assert.Equal(new ArticleWorkConsumerAccounting(Desired: 1, Starting: 0, Running: 1, Failed: 0), consumer.CaptureConsumerAccounting("Eweka"));
            Assert.Equal(3, consumer.CaptureConsumerAccounting().Running);
            Assert.Equal(3, registry.CaptureAccounting().Ready);
            Assert.Contains(consumerLogger.Messages, static message => message.Contains("runningConsumers=3", StringComparison.Ordinal));
            Assert.DoesNotContain(consumerLogger.Messages, static message => message.Contains("reconcile completed sessions=", StringComparison.Ordinal));
            await connections.DisposeAsync();
        }

        /// <summary>One provider processes Article Work while another provider is still establishing.</summary>
        [Fact]
        public async Task First_provider_processes_work_while_another_provider_is_establishing()
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 4);
            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.ConnectBackboneGate = (backbone, token) =>
                backbone == "Eweka" ? blocked.Task.WaitAsync(token) : Task.CompletedTask;

            var catalog = new ProviderConfigurationCatalog();
            var providers = new[] { Provider("Giganews", 2), Provider("Eweka", 2) };
            catalog.Publish(providers);
            var capacity = new BackboneUsableCapacityState();
            await using var registry = CreateRegistry(catalog, transport, capacity, new ProviderSessionEstablishmentGate(4));
            var rabbitFactory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(rabbitFactory);
            await connections.StartAsync(CancellationToken.None);
            rabbitFactory.LastConnection!.DefaultPublishConfirmBehavior = FakePublishConfirmBehavior.Confirm;
            var runtime = RabbitMqServiceTests.CreateFastRuntime();
            var publisher = new ArticleWorkResponsePublisher(connections, runtime, NullLogger<ArticleWorkResponsePublisher>.Instance);
            await publisher.StartAsync(CancellationToken.None);
            await using var consumer = new ArticleWorkConsumerService(
                connections,
                runtime,
                new ProviderArticleWorkHandler(new NntpArticleRetriever(registry), CreateRetention()),
                publisher,
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity);
            await consumer.StartAsync(CancellationToken.None);

            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(providers, CancellationToken.None);
            Assert.True(registry.TryGetPool("Giganews", out var giganews));
            Assert.True(registry.TryGetPool("Eweka", out var eweka));
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => giganews.ActiveSessionCount == 2 && consumer.CaptureConsumerAccounting("Giganews").Running == 2, Wait);
            Assert.Equal(0, eweka.ActiveSessionCount);

            var giganewsConsumer = consumer.Sessions.First(static session => session.Backbone == "Giganews");
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(giganewsConsumer.Channel);
            await channel.DeliverAsync(ArticleWorkTestDeliveries.Canonical()).WaitAsync(Wait);
            Assert.Contains(channel.Settlements, static settlement => settlement.Acknowledge);
            Assert.Equal(0, eweka.ActiveSessionCount);

            blocked.TrySetResult();
            await eweka.StartupFill.WaitAsync(Wait);
            Assert.Equal(2, eweka.ActiveSessionCount);
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => consumer.CaptureConsumerAccounting("Eweka").Running == 2, Wait);
            await publisher.DisposeAsync();
            await connections.DisposeAsync();
        }

        /// <summary>Blocked consumer-channel initialization does not stop other providers from establishing NNTP sessions.</summary>
        [Fact]
        public async Task Consumer_reconciliation_does_not_block_other_providers()
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 4);
            var catalog = new ProviderConfigurationCatalog();
            var providers = new[] { Provider("Giganews", 2), Provider("Eweka", 2) };
            catalog.Publish(providers);
            var capacity = new BackboneUsableCapacityState();
            capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 });

            var rabbitFactory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(rabbitFactory);
            await connections.StartAsync(CancellationToken.None);
            var rabbit = rabbitFactory.LastConnection!;
            var consumerHold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            rabbit.ManualAckChannelGate = (attempt, token) =>
                attempt == 1 ? Task.CompletedTask : consumerHold.Task.WaitAsync(token);

            await using var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                new DeferredArticleWorkHandler(),
                new RecordingArticleWorkResponsePublisher(),
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity);
            var consumerStart = consumer.StartAsync(CancellationToken.None);
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => rabbit.ManualAckChannelCreateAttempts >= 2, Wait);

            await using var registry = CreateRegistry(catalog, transport, capacity, new ProviderSessionEstablishmentGate(4));
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(providers, CancellationToken.None);
            Assert.True(registry.TryGetPool("Eweka", out var eweka));
            await eweka.StartupFill.WaitAsync(Wait);
            Assert.Equal(2, eweka.ActiveSessionCount);
            Assert.False(consumerStart.IsCompleted);

            consumerHold.TrySetResult();
            await consumerStart.WaitAsync(Wait);
            await connections.DisposeAsync();
        }

        /// <summary>Multiple providers overlap establishment and the second provider starts before the first pool finishes.</summary>
        [Fact]
        public async Task Startup_harness_overlaps_provider_establishment()
        {
            var delay = TimeSpan.FromMilliseconds(40);
            var transport = new ScriptedNntpTransportFactory { ConnectDelay = delay };
            EnqueueArticleServers(transport, 8);
            var slowGiganews = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var firstAttempt = new ConcurrentDictionary<string, long>(StringComparer.OrdinalIgnoreCase);
            var started = Stopwatch.GetTimestamp();
            transport.ConnectBackboneGate = (backbone, token) =>
            {
                firstAttempt.TryAdd(backbone, Stopwatch.GetTimestamp());
                return backbone == "Giganews" ? slowGiganews.Task.WaitAsync(token) : Task.CompletedTask;
            };

            var catalog = new ProviderConfigurationCatalog();
            var providers = new[] { Provider("Giganews", 6), Provider("Eweka", 2) };
            catalog.Publish(providers);
            var capacity = new BackboneUsableCapacityState();
            await using var registry = CreateRegistry(catalog, transport, capacity, new ProviderSessionEstablishmentGate(4));
            var rabbitFactory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(rabbitFactory);
            await connections.StartAsync(CancellationToken.None);
            rabbitFactory.LastConnection!.DefaultPublishConfirmBehavior = FakePublishConfirmBehavior.Confirm;
            var runtime = RabbitMqServiceTests.CreateFastRuntime();
            var publisher = new ArticleWorkResponsePublisher(connections, runtime, NullLogger<ArticleWorkResponsePublisher>.Instance);
            await publisher.StartAsync(CancellationToken.None);
            await using var consumer = new ArticleWorkConsumerService(
                connections,
                runtime,
                new ProviderArticleWorkHandler(new NntpArticleRetriever(registry), CreateRetention()),
                publisher,
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity);
            await consumer.StartAsync(CancellationToken.None);

            started = Stopwatch.GetTimestamp();
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(providers, CancellationToken.None);

            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => firstAttempt.ContainsKey("Giganews") && firstAttempt.ContainsKey("Eweka"),
                Wait);
            Assert.True(registry.TryGetPool("Giganews", out var giganews));
            Assert.True(registry.TryGetPool("Eweka", out var eweka));
            Assert.True(giganews.ActiveSessionCount < 6);

            await ArticleWorkTestDeliveries.WaitUntilAsync(() => eweka.ActiveSessionCount >= 1, Wait);
            var ewekaFirstReady = Stopwatch.GetElapsedTime(started);
            await eweka.StartupFill.WaitAsync(Wait);
            var ewekaReady = Stopwatch.GetElapsedTime(started);
            Assert.Equal(2, eweka.ActiveSessionCount);
            Assert.True(giganews.ActiveSessionCount < 6);
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => consumer.CaptureConsumerAccounting("Eweka").Running >= 1, Wait);
            var ewekaChannel = Assert.IsType<FakeBackFillerRabbitMqChannel>(
                consumer.Sessions.First(static session => session.Backbone == "Eweka").Channel);
            await ewekaChannel.DeliverAsync(ArticleWorkTestDeliveries.Create(
                ArticleWorkTestDeliveries.ProtocolValidExampleJson,
                requestIdHeader: "d0648b54-b1b8-4717-95e1-7b31bf7fd1bd")).WaitAsync(Wait);
            var ewekaArticle = Stopwatch.GetElapsedTime(started);
            Assert.Contains(ewekaChannel.Settlements, static settlement => settlement.Acknowledge);
            Assert.True(giganews.ActiveSessionCount < 6);

            slowGiganews.TrySetResult();
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => giganews.ActiveSessionCount >= 1, Wait);
            var giganewsFirstReady = Stopwatch.GetElapsedTime(started);
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => consumer.CaptureConsumerAccounting("Giganews").Running >= 1, Wait);
            var giganewsChannel = Assert.IsType<FakeBackFillerRabbitMqChannel>(
                consumer.Sessions.First(static session => session.Backbone == "Giganews").Channel);
            await giganewsChannel.DeliverAsync(ArticleWorkTestDeliveries.Canonical(deliveryTag: 8)).WaitAsync(Wait);
            var giganewsArticle = Stopwatch.GetElapsedTime(started);
            Assert.Contains(giganewsChannel.Settlements, static settlement => settlement.Acknowledge);

            await giganews.StartupFill.WaitAsync(Wait);
            var giganewsDesired = Stopwatch.GetElapsedTime(started);
            var allReady = giganewsDesired >= ewekaReady ? giganewsDesired : ewekaReady;

            var report = new StringBuilder();
            report.AppendLine("BackFiller cross-provider startup harness");
            report.AppendLine(FormattableString.Invariant($"giganews first-attempt-ms={Stopwatch.GetElapsedTime(started, firstAttempt["Giganews"]).TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"eweka first-attempt-ms={Stopwatch.GetElapsedTime(started, firstAttempt["Eweka"]).TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"eweka first-ready-ms={ewekaFirstReady.TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"eweka desired-ready-ms={ewekaReady.TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"eweka first-article-ms={ewekaArticle.TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"giganews first-ready-ms={giganewsFirstReady.TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"giganews desired-ready-ms={giganewsDesired.TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"giganews first-article-ms={giganewsArticle.TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"all-ready-ms={allReady.TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"peak-concurrent-establishments={transport.MaxObservedConcurrentConnects}"));
            var directory = Path.Combine(FindRepositoryRoot(), ".artifacts", "startup-benchmark");
            Directory.CreateDirectory(directory);
            await File.WriteAllTextAsync(Path.Combine(directory, "cross-provider-startup-timing.txt"), report.ToString());
            Assert.True(transport.MaxObservedConcurrentConnects <= 4);
            Assert.Equal(6, giganews.ActiveSessionCount);
            await publisher.DisposeAsync();
            await connections.DisposeAsync();
        }

        private static async Task AssertOtherProviderBeginsAsync(string blockedBackbone, string openBackbone)
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 8);
            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var openStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.ConnectBackboneGate = (backbone, token) =>
            {
                if (string.Equals(backbone, blockedBackbone, StringComparison.OrdinalIgnoreCase))
                {
                    return blocked.Task.WaitAsync(token);
                }

                openStarted.TrySetResult();
                return Task.CompletedTask;
            };

            var catalog = new ProviderConfigurationCatalog();
            var providers = new[] { Provider("Giganews", 6), Provider("Eweka", 2) };
            catalog.Publish(providers);
            await using var registry = CreateRegistry(catalog, transport, new BackboneUsableCapacityState(), new ProviderSessionEstablishmentGate(4));
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(providers, CancellationToken.None);

            await openStarted.Task.WaitAsync(Wait);
            Assert.True(registry.TryGetPool(openBackbone, out var open));
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => open.ActiveSessionCount >= 1, Wait);
            Assert.False(blocked.Task.IsCompleted);
            Assert.True(transport.MaxObservedConcurrentConnects <= 4);

            blocked.TrySetResult();
            Assert.True(registry.TryGetPool(blockedBackbone, out var held));
            await held.StartupFill.WaitAsync(Wait);
            await open.StartupFill.WaitAsync(Wait);
            Assert.Equal(6, registry.CaptureAccounting("Giganews").Ready);
            Assert.Equal(2, registry.CaptureAccounting("Eweka").Ready);
        }

        private static BackFillerProviderDefinition Provider(string backbone, int maxSessions) =>
            new(backbone, "news.example.test", 119, false, null, null, 0, maxSessions);

        private static NntpProviderRegistry CreateRegistry(
            ProviderConfigurationCatalog catalog,
            ScriptedNntpTransportFactory transport,
            BackboneUsableCapacityState capacity,
            ProviderSessionEstablishmentGate establishment,
            Microsoft.Extensions.Logging.ILogger<NntpProviderRegistry>? logger = null) =>
            new(
                catalog,
                transport,
                NntpSessionOptions.Default with
                {
                    ConnectTimeout = TimeSpan.FromSeconds(5),
                    CommandTimeout = TimeSpan.FromSeconds(5),
                    ReceiveTimeout = TimeSpan.FromSeconds(5),
                },
                TimeSpan.FromSeconds(2),
                logger ?? NullLogger<NntpProviderRegistry>.Instance,
                capacity,
                establishment: establishment);

        private static void EnqueueArticleServers(ScriptedNntpTransportFactory transport, int count)
        {
            for (var i = 0; i < count; i++)
            {
                var server = new ScriptedNntpServer();
                server.Respond(command =>
                    command.StartsWith("AUTHINFO", StringComparison.OrdinalIgnoreCase)
                        ? "281 authentication accepted\r\n"
                        : ValidArticleResponse);
                transport.Enqueue(server);
            }
        }

        private static ArticleRetentionAuthority CreateRetention() =>
            new(
                new VectorNNTPD.BackFillerService.Configuration.BackFillerArticleRetentionRuntimeOptions(
                    1024 * 1024,
                    TimeSpan.FromMinutes(1),
                    TimeSpan.FromSeconds(1),
                    MaxOpenableRequestIdsPerArticle: 16,
                    PublicationPendingBudget: TimeSpan.FromMinutes(1)),
                "backfiller.test",
                1190,
                TimeProvider.System,
                NullLogger.Instance);

        private static void InterlockedMax(ref int target, int value)
        {
            while (true)
            {
                var observed = Volatile.Read(ref target);
                if (value <= observed || Interlocked.CompareExchange(ref target, value, observed) == observed)
                {
                    return;
                }
            }
        }

        private static string FindRepositoryRoot()
        {
            var directory = new DirectoryInfo(AppContext.BaseDirectory);
            while (directory is not null)
            {
                if (File.Exists(Path.Combine(directory.FullName, "VectorNNTPD.slnx")))
                {
                    return directory.FullName;
                }

                directory = directory.Parent;
            }

            return AppContext.BaseDirectory;
        }
    }
}

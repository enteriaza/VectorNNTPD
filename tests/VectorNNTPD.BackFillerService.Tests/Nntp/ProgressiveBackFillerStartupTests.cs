using System.Diagnostics;
using System.Net.Sockets;
using System.Security.Authentication;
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
    /// <summary>
    /// Concurrent, progressive BackFiller startup: bounded NNTP establishment, independent consumer channels,
    /// and article processing before every configured connection is ready.
    /// </summary>
    [CollectionDefinition(nameof(ProgressiveBackFillerStartupTests), DisableParallelization = true)]
    public sealed class ProgressiveBackFillerStartupCollection;

    /// <summary>Startup orchestration tests.</summary>
    [Collection(nameof(ProgressiveBackFillerStartupTests))]
    public sealed class ProgressiveBackFillerStartupTests
    {
        private static readonly TimeSpan Wait = TimeSpan.FromSeconds(5);

        private static readonly string ValidArticleResponse =
            ArticleWorkTestArticles.ArticleResponse(ArticleWorkTestArticles.Valid());

        /// <summary>Multiple NNTP connection attempts begin without waiting for earlier attempts.</summary>
        [Fact]
        public async Task Multiple_nntp_attempts_begin_concurrently()
        {
            var transport = new ScriptedNntpTransportFactory();
            NntpSessionPoolTests.EnqueueReadyServers(transport, count: 4);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.ConnectAttemptGate = async (_, token) =>
            {
                if (transport.CurrentConcurrentConnects >= 4)
                {
                    entered.TrySetResult();
                }

                await release.Task.WaitAsync(token).ConfigureAwait(false);
            };

            var catalog = Catalog("Giganews", 4);
            await using var registry = CreateRegistry(catalog, transport, new BackboneUsableCapacityState(), concurrency: 4);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(catalog.Providers, CancellationToken.None);

            await entered.Task.WaitAsync(Wait);
            Assert.Equal(4, transport.CurrentConcurrentConnects);
            Assert.True(registry.TryGetPool("Giganews", out var pool));
            Assert.Equal(0, pool.ActiveSessionCount);

            release.TrySetResult();
            await pool.StartupFill.WaitAsync(Wait);
            Assert.Equal(4, pool.ActiveSessionCount);
        }

        /// <summary>The establishment gate bounds simultaneous NNTP connection attempts.</summary>
        [Fact]
        public async Task Establishment_concurrency_bound_is_respected()
        {
            var transport = new ScriptedNntpTransportFactory();
            NntpSessionPoolTests.EnqueueReadyServers(transport, count: 6);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.ConnectAttemptGate = (_, token) => release.Task.WaitAsync(token);

            var catalog = Catalog("Giganews", 6);
            await using var registry = CreateRegistry(catalog, transport, new BackboneUsableCapacityState(), concurrency: 2);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(catalog.Providers, CancellationToken.None);

            await ArticleWorkTestDeliveries.WaitUntilAsync(() => transport.CurrentConcurrentConnects == 2, Wait);
            Assert.Equal(2, transport.MaxObservedConcurrentConnects);
            Assert.Equal(2, transport.ConnectAttempts.Count);

            release.TrySetResult();
            Assert.True(registry.TryGetPool("Giganews", out var pool));
            await pool.StartupFill.WaitAsync(Wait);
            Assert.Equal(2, transport.MaxObservedConcurrentConnects);
            Assert.Equal(6, pool.ActiveSessionCount);
        }

        /// <summary>One completed connection is usable while the others remain blocked.</summary>
        [Fact]
        public async Task Completing_one_connection_does_not_require_other_attempts()
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 3);
            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.ConnectAttemptGate = (attempt, token) =>
                attempt == 1 ? Task.CompletedTask : blocked.Task.WaitAsync(token);

            var catalog = Catalog("Giganews", 3);
            var capacity = new BackboneUsableCapacityState();
            await using var registry = CreateRegistry(catalog, transport, capacity, concurrency: 3);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(catalog.Providers, CancellationToken.None);

            Assert.True(registry.TryGetPool("Giganews", out var pool));
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => pool.ActiveSessionCount == 1, Wait);
            Assert.False(pool.StartupFill.IsCompleted);
            Assert.True(capacity.HasUsableCapacityForBackbone("Giganews"));
            Assert.Equal(1, pool.IdleSessionCount);

            blocked.TrySetResult();
            await pool.StartupFill.WaitAsync(Wait);
            Assert.Equal(3, pool.ActiveSessionCount);
        }

        /// <summary>A failed connection attempt does not block remaining attempts.</summary>
        [Fact]
        public async Task Failed_connection_attempt_does_not_block_remaining_attempts()
        {
            await AssertIsolatedFailureAsync(static () => new SocketException((int)SocketError.HostNotFound));
        }

        /// <summary>DNS failure on one attempt leaves the other connections able to become ready.</summary>
        [Fact]
        public async Task Dns_failure_does_not_block_other_connections()
        {
            await AssertIsolatedFailureAsync(static () => new SocketException((int)SocketError.HostNotFound));
        }

        /// <summary>TLS failure on one attempt leaves the other connections able to become ready.</summary>
        [Fact]
        public async Task Tls_failure_does_not_block_other_connections()
        {
            await AssertIsolatedFailureAsync(static () => new AuthenticationException("tls handshake failed"));
        }

        /// <summary>Authentication failure on one attempt leaves the other connections able to become ready.</summary>
        [Fact]
        public async Task Authentication_failure_does_not_block_other_connections()
        {
            var transport = new ScriptedNntpTransportFactory();
            var failed = new ScriptedNntpServer();
            failed.Respond(static _ => "481 rejected\r\n");
            transport.Enqueue(failed);
            EnqueueArticleServers(transport, 2);
            var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.ConnectAttemptGate = (_, token) => hold.Task.WaitAsync(token);

            var catalog = new ProviderConfigurationCatalog();
            var provider = Provider("Giganews", 3, user: "user", password: "secret");
            await using var registry = CreateRegistry(catalog, transport, new BackboneUsableCapacityState(), concurrency: 3);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync([provider], CancellationToken.None);
            Assert.True(registry.TryGetPool("Giganews", out var pool));
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => transport.CurrentConcurrentConnects == 3, Wait);
            hold.TrySetResult();
            await pool.StartupFill.WaitAsync(Wait);

            Assert.Equal(2, pool.ActiveSessionCount);
            Assert.True(transport.ConnectAttempts.Count >= 3);
        }

        /// <summary>
        /// Connection 1 becomes ready and processes article work while connection 20 remains blocked.
        /// Connection 20 later joins the pool.
        /// </summary>
        [Fact]
        public async Task First_ready_connection_processes_article_work_while_later_connections_remain_blocked()
        {
            BackFillerStartupProgress.ResetForTests();
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 20);
            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.ConnectAttemptGate = (attempt, token) =>
                attempt == 1 ? Task.CompletedTask : blocked.Task.WaitAsync(token);

            var catalog = Catalog("Giganews", 20);
            var capacity = new BackboneUsableCapacityState();
            await using var registry = CreateRegistry(catalog, transport, capacity, concurrency: 20);
            var rabbitFactory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(rabbitFactory);
            await connections.StartAsync(CancellationToken.None);
            var runtime = RabbitMqServiceTests.CreateFastRuntime();
            var retention = CreateRetention();
            var handler = new ProviderArticleWorkHandler(new NntpArticleRetriever(registry), retention);
            rabbitFactory.LastConnection!.DefaultPublishConfirmBehavior = FakePublishConfirmBehavior.Confirm;
            var publisher = new ArticleWorkResponsePublisher(
                connections,
                runtime,
                NullLogger<ArticleWorkResponsePublisher>.Instance);
            await publisher.StartAsync(CancellationToken.None);
            await using var consumer = new ArticleWorkConsumerService(
                connections,
                runtime,
                handler,
                publisher,
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity);

            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(catalog.Providers, CancellationToken.None);
            Assert.True(registry.TryGetPool("Giganews", out var pool));
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => pool.ActiveSessionCount == 1, Wait);
            Assert.False(pool.StartupFill.IsCompleted);

            await consumer.StartAsync(CancellationToken.None);
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => consumer.Sessions.Count == 20, Wait);
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(consumer.Sessions[0].Channel);
            await channel.DeliverAsync(ArticleWorkTestDeliveries.Canonical()).WaitAsync(Wait);

            Assert.Equal(1, pool.ActiveSessionCount);
            Assert.False(pool.StartupFill.IsCompleted);
            Assert.Contains(channel.Settlements, static settlement => settlement.Acknowledge);
            Assert.NotNull(BackFillerStartupProgress.TimeToFirstUsableSession);
            Assert.NotNull(BackFillerStartupProgress.TimeToFirstCompletedArticle);

            blocked.TrySetResult();
            await pool.StartupFill.WaitAsync(Wait);
            Assert.Equal(20, pool.ActiveSessionCount);
            Assert.NotNull(BackFillerStartupProgress.TimeToAllConnectionsInitialized);

            await connections.DisposeAsync();
        }

        /// <summary>RabbitMQ consumer channels for one backbone are initialized concurrently.</summary>
        [Fact]
        public async Task Consumer_channels_initialize_independently()
        {
            var catalog = Catalog("Giganews", 3);
            var capacity = new BackboneUsableCapacityState();
            capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 1 });
            var rabbitFactory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(rabbitFactory);
            await connections.StartAsync(CancellationToken.None);
            var rabbit = rabbitFactory.LastConnection!;
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var concurrent = 0;
            var maxConcurrent = 0;
            rabbit.ManualAckChannelGate = async (attempt, token) =>
            {
                if (attempt == 1)
                {
                    return;
                }

                var now = Interlocked.Increment(ref concurrent);
                InterlockedMax(ref maxConcurrent, now);
                await release.Task.WaitAsync(token).ConfigureAwait(false);
            };

            await using var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                new DeferredArticleWorkHandler(),
                new RecordingArticleWorkResponsePublisher(),
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity);

            var starting = consumer.StartAsync(CancellationToken.None);
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => Volatile.Read(ref concurrent) >= 2, Wait);
            Assert.Empty(consumer.Sessions);
            Assert.True(Volatile.Read(ref maxConcurrent) >= 2);
            Assert.False(starting.IsCompleted);

            release.TrySetResult();
            await starting.WaitAsync(Wait);
            Assert.Equal(3, consumer.Sessions.Count);
            Assert.All(consumer.Sessions, static session => Assert.Equal(ArticleWorkConsumerState.Running, session.State));
            await connections.DisposeAsync();
        }

        /// <summary>A consumer is not exposed before its RabbitMQ channel is ready.</summary>
        [Fact]
        public async Task Consumer_is_not_exposed_before_its_channel_is_ready()
        {
            var catalog = Catalog("Giganews", 2);
            var capacity = new BackboneUsableCapacityState();
            capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 2 });
            var rabbitFactory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(rabbitFactory);
            await connections.StartAsync(CancellationToken.None);
            var rabbit = rabbitFactory.LastConnection!;
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            rabbit.ManualAckChannelGate = (attempt, token) =>
                attempt == 1 ? Task.CompletedTask : release.Task.WaitAsync(token);

            await using var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                new DeferredArticleWorkHandler(),
                new RecordingArticleWorkResponsePublisher(),
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity);

            var starting = consumer.StartAsync(CancellationToken.None);
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => rabbit.ManualAckChannelCreateAttempts >= 2, Wait);
            Assert.Empty(consumer.Sessions);
            release.TrySetResult();
            await starting.WaitAsync(Wait);
            Assert.Equal(2, consumer.Sessions.Count);
            await connections.DisposeAsync();
        }

        /// <summary>A failed consumer channel does not retire unrelated consumer sessions.</summary>
        [Fact]
        public async Task Rabbitmq_channel_failure_does_not_affect_unrelated_sessions()
        {
            var catalog = Catalog("Giganews", 3);
            var capacity = new BackboneUsableCapacityState();
            capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 3 });
            var rabbitFactory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(rabbitFactory);
            await connections.StartAsync(CancellationToken.None);
            var rabbit = rabbitFactory.LastConnection!;
            rabbit.ManualAckChannelCreateException = static attempt =>
                attempt == 3 ? new InvalidOperationException("channel refused") : null;

            await using var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                new DeferredArticleWorkHandler(),
                new RecordingArticleWorkResponsePublisher(),
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity);

            await consumer.StartAsync(CancellationToken.None);
            Assert.Equal(2, consumer.Sessions.Count);
            Assert.All(consumer.Sessions, static session => Assert.Equal(ArticleWorkConsumerState.Running, session.State));
            await connections.DisposeAsync();
        }

        /// <summary>Registry startup starts Article Work consumers before later hosted services.</summary>
        [Fact]
        public async Task Registry_start_brings_article_work_consumers_online()
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 2);
            var catalog = Catalog("Giganews", 2);
            var capacity = new BackboneUsableCapacityState();
            var rabbitFactory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(rabbitFactory);
            await connections.StartAsync(CancellationToken.None);
            var runtime = RabbitMqServiceTests.CreateFastRuntime();
            var publisher = new ArticleWorkResponsePublisher(
                connections,
                runtime,
                NullLogger<ArticleWorkResponsePublisher>.Instance);
            ArticleWorkConsumerService? consumer = null;
            await using var registry = new NntpProviderRegistry(
                catalog,
                transport,
                NntpSessionOptions.Default with
                {
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                    CommandTimeout = TimeSpan.FromSeconds(2),
                    ReceiveTimeout = TimeSpan.FromSeconds(2),
                },
                TimeSpan.FromSeconds(2),
                NullLogger<NntpProviderRegistry>.Instance,
                capacity,
                consumers: null,
                services: new LazyServices(() => consumer!, publisher),
                establishment: new ProviderSessionEstablishmentGate(2));
            consumer = new ArticleWorkConsumerService(
                connections,
                runtime,
                new ProviderArticleWorkHandler(new NntpArticleRetriever(registry), CreateRetention()),
                publisher,
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity);
            await registry.StartAsync(CancellationToken.None);
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => consumer.Sessions.Count == 2, Wait);
            Assert.True(consumer.IsRunning);
            await connections.DisposeAsync();
        }

        /// <summary>Shutdown during concurrent initialization disposes partial sessions.</summary>
        [Fact]
        public async Task Shutdown_during_concurrent_initialization_disposes_partial_sessions()
        {
            var transport = new ScriptedNntpTransportFactory();
            NntpSessionPoolTests.EnqueueReadyServers(transport, count: 4);
            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.ConnectAttemptGate = (_, token) => blocked.Task.WaitAsync(token);
            var catalog = Catalog("Giganews", 4);
            var registry = CreateRegistry(catalog, transport, new BackboneUsableCapacityState(), concurrency: 4);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(catalog.Providers, CancellationToken.None);
            Assert.True(registry.TryGetPool("Giganews", out var pool));
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => transport.CurrentConcurrentConnects == 4, Wait);

            await registry.DisposeAsync();
            Assert.True(pool.StartupFill.IsCompleted);
            Assert.Equal(0, pool.ActiveSessionCount);
            Assert.Equal(0, transport.CurrentConcurrentConnects);
            blocked.TrySetResult();
            Assert.Equal(0, pool.ActiveSessionCount);
        }

        /// <summary>Shutdown while some sessions are ready and others are connecting retires both.</summary>
        [Fact]
        public async Task Shutdown_with_ready_and_connecting_sessions_leaves_no_ready_session()
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 3);
            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.ConnectAttemptGate = (attempt, token) =>
                attempt == 1 ? Task.CompletedTask : blocked.Task.WaitAsync(token);
            var catalog = Catalog("Giganews", 3);
            var registry = CreateRegistry(catalog, transport, new BackboneUsableCapacityState(), concurrency: 3);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(catalog.Providers, CancellationToken.None);
            Assert.True(registry.TryGetPool("Giganews", out var pool));
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => pool.ActiveSessionCount == 1, Wait);

            await registry.DisposeAsync();
            blocked.TrySetResult();
            Assert.True(pool.StartupFill.IsCompleted);
            Assert.Equal(0, pool.ActiveSessionCount);
            Assert.Equal(0, pool.LiveSessionCount);
        }

        /// <summary>A late connection completion cannot register a session after shutdown begins.</summary>
        [Fact]
        public async Task Late_completion_after_shutdown_does_not_register_a_session()
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 2);
            var blocked = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.ConnectAttemptGate = async (_, _) => await blocked.Task.ConfigureAwait(false);
            var catalog = Catalog("Giganews", 2);
            var registry = CreateRegistry(catalog, transport, new BackboneUsableCapacityState(), concurrency: 2);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(catalog.Providers, CancellationToken.None);
            Assert.True(registry.TryGetPool("Giganews", out var pool));
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => transport.CurrentConcurrentConnects == 2, Wait);

            var disposing = registry.DisposeAsync().AsTask();
            blocked.TrySetResult();
            await disposing.WaitAsync(Wait);
            Assert.Equal(0, pool.ActiveSessionCount);
            Assert.True(pool.IsDisposed);
        }

        /// <summary>Shutdown while consumer channels are initializing leaves no running consumer.</summary>
        [Fact]
        public async Task Shutdown_during_consumer_channel_initialization_disposes_consumers()
        {
            var catalog = Catalog("Giganews", 3);
            var capacity = new BackboneUsableCapacityState();
            capacity.PublishSnapshot(new Dictionary<string, int> { ["Giganews"] = 3 });
            var rabbitFactory = new FakeBackFillerRabbitMqConnectionFactory();
            var connections = RabbitMqServiceTests.CreateService(rabbitFactory);
            await connections.StartAsync(CancellationToken.None);
            var rabbit = rabbitFactory.LastConnection!;
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            rabbit.ManualAckChannelGate = (attempt, token) =>
                attempt == 1 ? Task.CompletedTask : release.Task.WaitAsync(token);

            var consumer = new ArticleWorkConsumerService(
                connections,
                RabbitMqServiceTests.CreateFastRuntime(),
                new DeferredArticleWorkHandler(),
                new RecordingArticleWorkResponsePublisher(),
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity);

            var starting = consumer.StartAsync(CancellationToken.None);
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => rabbit.ManualAckChannelCreateAttempts >= 2, Wait);
            var stopping = consumer.DisposeAsync().AsTask();
            release.TrySetResult();
            try
            {
                await starting.WaitAsync(Wait);
            }
            catch (OperationCanceledException)
            {
            }

            await stopping.WaitAsync(Wait);
            Assert.Empty(consumer.Sessions);
            lock (rabbit.Channels)
            {
                Assert.All(rabbit.Channels, static channel => Assert.False(channel.IsOpen));
            }

            await connections.DisposeAsync();
        }

        /// <summary>Reconnection restores an individual session without rebuilding the pool.</summary>
        [Fact]
        public async Task Reconnection_restores_one_session_without_rebuilding_the_pool()
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 3);
            var catalog = Catalog("Giganews", 2);
            await using var registry = CreateRegistry(catalog, transport, new BackboneUsableCapacityState(), concurrency: 2);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(catalog.Providers, CancellationToken.None);
            Assert.True(registry.TryGetPool("Giganews", out var pool));
            await pool.StartupFill.WaitAsync(Wait);
            Assert.Equal(2, pool.ActiveSessionCount);

            await using (var lease = await pool.AcquireAsync(CancellationToken.None))
            {
                lease.Retire();
            }

            await ArticleWorkTestDeliveries.WaitUntilAsync(
                () => pool.ActiveSessionCount == 2 && transport.ConnectAttempts.Count >= 3,
                Wait);
            Assert.True(registry.TryGetPool("Giganews", out var again));
            Assert.Same(pool, again);
            Assert.Equal(2, pool.ActiveSessionCount);
        }

        /// <summary>
        /// Compares sequential and bounded concurrent startup with controlled connection delays.
        /// </summary>
        [Fact]
        public async Task Startup_timing_harness_shows_processing_before_the_slowest_connection()
        {
            var sequential = await MeasureAsync(concurrency: 1, progressive: false);
            var concurrent = await MeasureAsync(concurrency: 8, progressive: true);

            var report = new StringBuilder();
            report.AppendLine("BackFiller startup timing harness");
            report.AppendLine(FormattableString.Invariant($"sequential time-to-first-usable-session-ms={sequential.FirstUsable.TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"sequential time-to-first-completed-article-ms={sequential.FirstArticle.TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"sequential time-to-all-ready-ms={sequential.AllReady.TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"concurrent time-to-first-usable-session-ms={concurrent.FirstUsable.TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"concurrent time-to-first-completed-article-ms={concurrent.FirstArticle.TotalMilliseconds:F1}"));
            report.AppendLine(FormattableString.Invariant($"concurrent time-to-all-ready-ms={concurrent.AllReady.TotalMilliseconds:F1}"));
            var directory = Path.Combine(FindRepositoryRoot(), ".artifacts", "startup-benchmark");
            Directory.CreateDirectory(directory);
            await File.WriteAllTextAsync(Path.Combine(directory, "startup-timing.txt"), report.ToString());

            Assert.True(concurrent.ProcessedBeforeSlowest);
            Assert.True(concurrent.AllReady < sequential.AllReady);
        }

        private static async Task<StartupSample> MeasureAsync(int concurrency, bool progressive)
        {
            const int connections = 6;
            var delay = TimeSpan.FromMilliseconds(60);
            var transport = new ScriptedNntpTransportFactory { ConnectDelay = delay };
            var slowest = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            if (progressive)
            {
                transport.ConnectAttemptGate = (attempt, token) =>
                    attempt == connections ? slowest.Task.WaitAsync(token) : Task.CompletedTask;
            }
            else
            {
                slowest.TrySetResult();
            }
            EnqueueArticleServers(transport, connections);
            var catalog = Catalog("Giganews", connections);
            var capacity = new BackboneUsableCapacityState();
            await using var registry = CreateRegistry(catalog, transport, capacity, concurrency);
            var rabbitFactory = new FakeBackFillerRabbitMqConnectionFactory();
            var rabbit = RabbitMqServiceTests.CreateService(rabbitFactory);
            await rabbit.StartAsync(CancellationToken.None);
            var runtime = RabbitMqServiceTests.CreateFastRuntime();
            rabbitFactory.LastConnection!.DefaultPublishConfirmBehavior = FakePublishConfirmBehavior.Confirm;
            var publisher = new ArticleWorkResponsePublisher(
                rabbit,
                runtime,
                NullLogger<ArticleWorkResponsePublisher>.Instance);
            await publisher.StartAsync(CancellationToken.None);
            await using var consumer = new ArticleWorkConsumerService(
                rabbit,
                runtime,
                new ProviderArticleWorkHandler(new NntpArticleRetriever(registry), CreateRetention()),
                publisher,
                NullLogger<ArticleWorkConsumerService>.Instance,
                catalog,
                capacity);

            var started = Stopwatch.GetTimestamp();
            if (progressive)
            {
                registry.EnableProgressiveStartup();
                await registry.ApplySnapshotAsync(catalog.Providers, CancellationToken.None);
            }
            else
            {
                await registry.ApplySnapshotAsync(catalog.Providers, CancellationToken.None);
            }

            Assert.True(registry.TryGetPool("Giganews", out var pool));
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => pool.ActiveSessionCount >= 1, Wait);
            var firstUsable = Stopwatch.GetElapsedTime(started);
            await consumer.StartAsync(CancellationToken.None);
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => consumer.Sessions.Count >= 1, Wait);
            var channel = Assert.IsType<FakeBackFillerRabbitMqChannel>(consumer.Sessions[0].Channel);
            var processedBeforeSlowest = pool.ActiveSessionCount < connections && !slowest.Task.IsCompleted;
            await channel.DeliverAsync(ArticleWorkTestDeliveries.Canonical()).WaitAsync(Wait);
            var firstArticle = Stopwatch.GetElapsedTime(started);
            processedBeforeSlowest = processedBeforeSlowest && pool.ActiveSessionCount < connections;
            Assert.Contains(channel.Settlements, static settlement => settlement.Acknowledge);
            slowest.TrySetResult();
            if (progressive)
            {
                await pool.StartupFill.WaitAsync(Wait);
            }

            await ArticleWorkTestDeliveries.WaitUntilAsync(() => pool.ActiveSessionCount == connections, Wait);
            var allReady = Stopwatch.GetElapsedTime(started);
            await rabbit.DisposeAsync();
            return new StartupSample(firstUsable, firstArticle, allReady, processedBeforeSlowest);
        }

        private static async Task AssertIsolatedFailureAsync(Func<Exception> failure)
        {
            var transport = new ScriptedNntpTransportFactory();
            EnqueueArticleServers(transport, 3);
            var hold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            transport.ConnectAttemptGate = async (attempt, token) =>
            {
                await hold.Task.WaitAsync(token).ConfigureAwait(false);
                if (attempt == 1)
                {
                    throw failure();
                }
            };

            var catalog = Catalog("Giganews", 3);
            await using var registry = CreateRegistry(catalog, transport, new BackboneUsableCapacityState(), concurrency: 3);
            registry.EnableProgressiveStartup();
            await registry.ApplySnapshotAsync(catalog.Providers, CancellationToken.None);
            Assert.True(registry.TryGetPool("Giganews", out var pool));
            await ArticleWorkTestDeliveries.WaitUntilAsync(() => transport.CurrentConcurrentConnects == 3, Wait);
            hold.TrySetResult();
            await pool.StartupFill.WaitAsync(Wait);
            Assert.Equal(2, pool.ActiveSessionCount);
        }

        private static ProviderConfigurationCatalog Catalog(string backbone, int maxSessions)
        {
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish([Provider(backbone, maxSessions)]);
            return catalog;
        }

        private static BackFillerProviderDefinition Provider(
            string backbone,
            int maxSessions,
            string? user = null,
            string? password = null) =>
            new(backbone, "news.example.test", 119, false, user, password, 0, maxSessions);

        private static NntpProviderRegistry CreateRegistry(
            ProviderConfigurationCatalog catalog,
            ScriptedNntpTransportFactory transport,
            BackboneUsableCapacityState capacity,
            int concurrency) =>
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
                NullLogger<NntpProviderRegistry>.Instance,
                capacity,
                establishment: new ProviderSessionEstablishmentGate(concurrency));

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

        private sealed record StartupSample(
            TimeSpan FirstUsable,
            TimeSpan FirstArticle,
            TimeSpan AllReady,
            bool ProcessedBeforeSlowest);

        private sealed class LazyServices(Func<ArticleWorkConsumerService> consumer, ArticleWorkResponsePublisher publisher) : IServiceProvider
        {
            public object? GetService(Type serviceType)
            {
                if (serviceType == typeof(ArticleWorkResponsePublisher))
                {
                    return publisher;
                }

                if (serviceType == typeof(ArticleWorkConsumerService))
                {
                    return consumer();
                }

                return null;
            }
        }
    }
}

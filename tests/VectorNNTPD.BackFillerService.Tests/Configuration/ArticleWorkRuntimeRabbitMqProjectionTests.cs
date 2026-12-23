using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.RabbitMq;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.Nntp;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Tests.Configuration
{
    /// <summary>
    /// C1 regression: Article Work runtime knobs must follow MySQL shared-config publish, not stay frozen at Placeholder.
    /// </summary>
    public sealed class ArticleWorkRuntimeRabbitMqProjectionTests
    {
        /// <summary>
        /// Exclusive DI seed may start as Placeholder/classic; required publish must replace runtime and declare args.
        /// </summary>
        [Fact]
        public async Task Required_mysql_publish_replaces_placeholder_runtime_with_quorum_workload()
        {
            await using var harness = CreateHarness(
                CreateExclusivePlaceholderOptions(),
                CreateSharedConfiguration(
                    hostsCsv: "rmq-a.example,rmq-b.example",
                    deliveryLimit: 9,
                    prefetch: 17,
                    workRequestMaxPayloadBytes: 4096,
                    publishConfirmTimeoutSeconds: 12,
                    queueMaxLength: 4242,
                    queueMessageTtlMilliseconds: 45000));

            Assert.Equal(ArticleWorkQueueKind.Classic, harness.Runtime.RabbitMq.QueueTopology.Kind);
            Assert.Equal(1, harness.Runtime.RabbitMq.QueueTopology.ConfiguredHostCount);
            Assert.Equal(5, harness.Runtime.RabbitMq.DeliveryLimit);
            Assert.Null(harness.Runtime.RabbitMq.ConsumerPrefetchCount);
            Assert.Equal(["Placeholder"], harness.Rabbit.Value.Hosts!);

            await harness.Service.StartAsync(CancellationToken.None);

            Assert.Equal(["rmq-a.example", "rmq-b.example"], harness.Rabbit.Value.Hosts!);
            Assert.Equal(9, harness.Rabbit.Value.ArticleWorkDeliveryLimit);
            Assert.Equal((ushort)17, harness.Rabbit.Value.ConsumerPrefetchCount);
            Assert.Equal(4096, harness.Rabbit.Value.WorkRequestMaxPayloadBytes);

            Assert.Equal(ArticleWorkQueueKind.Quorum, harness.Runtime.RabbitMq.QueueTopology.Kind);
            Assert.Equal(2, harness.Runtime.RabbitMq.QueueTopology.ConfiguredHostCount);
            Assert.Equal(2, harness.Runtime.RabbitMq.QueueTopology.QuorumInitialGroupSize);
            Assert.True(harness.Runtime.RabbitMq.QueueTopology.RequiresQuorumHealth);
            Assert.Equal(9, harness.Runtime.RabbitMq.DeliveryLimit);
            Assert.Equal((ushort)17, harness.Runtime.RabbitMq.ConsumerPrefetchCount);
            Assert.Equal(4096, harness.Runtime.RabbitMq.WorkRequestMaxPayloadBytes);
            Assert.Equal(12, harness.Runtime.RabbitMq.PublishConfirmTimeoutSeconds);
            Assert.Equal(4242, harness.Runtime.RabbitMq.QueueMaxLength);
            Assert.Equal(45000, harness.Runtime.RabbitMq.QueueMessageTtlMilliseconds);
            Assert.DoesNotContain("Placeholder", harness.Rabbit.Value.Hosts!, StringComparer.OrdinalIgnoreCase);

            var declare = BackFillerArticleWorkTopology.BuildQueueArguments(harness.Runtime.RabbitMq);
            Assert.Equal(BackFillerArticleWorkTopology.QuorumQueueType, declare[BackFillerArticleWorkTopology.QueueTypeArgumentName]);
            Assert.Equal(2L, declare[BackFillerArticleWorkTopology.QuorumInitialGroupSizeArgumentName]);
            Assert.Equal(9L, declare[BackFillerArticleWorkTopology.DeliveryLimitArgumentName]);
            Assert.Equal(4242L, declare[BackFillerArticleWorkTopology.MaxLengthArgumentName]);
            Assert.Equal(45000L, declare[BackFillerArticleWorkTopology.MessageTtlArgumentName]);
        }

        /// <summary>
        /// Single MySQL broker host retains classic topology and classic declare arguments.
        /// </summary>
        [Fact]
        public async Task Required_mysql_publish_single_host_keeps_classic_topology_and_declare_args()
        {
            await using var harness = CreateHarness(
                CreateExclusivePlaceholderOptions(),
                CreateSharedConfiguration(
                    hostsCsv: "rmq-solo.example",
                    deliveryLimit: 11,
                    prefetch: 4,
                    workRequestMaxPayloadBytes: 2048,
                    publishConfirmTimeoutSeconds: 8,
                    queueMaxLength: 2222,
                    queueMessageTtlMilliseconds: 33333));

            await harness.Service.StartAsync(CancellationToken.None);

            Assert.Equal(["rmq-solo.example"], harness.Rabbit.Value.Hosts!);
            Assert.Equal(ArticleWorkQueueKind.Classic, harness.Runtime.RabbitMq.QueueTopology.Kind);
            Assert.Equal(1, harness.Runtime.RabbitMq.QueueTopology.ConfiguredHostCount);
            Assert.Null(harness.Runtime.RabbitMq.QueueTopology.QuorumInitialGroupSize);
            Assert.False(harness.Runtime.RabbitMq.QueueTopology.RequiresQuorumHealth);
            Assert.Equal(11, harness.Runtime.RabbitMq.DeliveryLimit);
            Assert.Equal((ushort)4, harness.Runtime.RabbitMq.ConsumerPrefetchCount);
            Assert.Equal(2048, harness.Runtime.RabbitMq.WorkRequestMaxPayloadBytes);

            var declare = BackFillerArticleWorkTopology.BuildQueueArguments(harness.Runtime.RabbitMq);
            Assert.Equal(BackFillerArticleWorkTopology.ClassicQueueType, declare[BackFillerArticleWorkTopology.QueueTypeArgumentName]);
            Assert.False(declare.ContainsKey(BackFillerArticleWorkTopology.QuorumInitialGroupSizeArgumentName));
            Assert.False(declare.ContainsKey(BackFillerArticleWorkTopology.DeliveryLimitArgumentName));
            Assert.Equal(2222L, declare[BackFillerArticleWorkTopology.MaxLengthArgumentName]);
            Assert.Equal(33333L, declare[BackFillerArticleWorkTopology.MessageTtlArgumentName]);
        }

        /// <summary>
        /// Failed required shared-config publish leaves Placeholder runtime unchanged and does not start consumers.
        /// </summary>
        [Fact]
        public async Task Failed_required_publish_leaves_placeholder_runtime_unchanged()
        {
            await using var harness = CreateHarness(
                CreateExclusivePlaceholderOptions(),
                CreateSharedConfiguration(
                    hostsCsv: "rmq-a.example,rmq-b.example",
                    deliveryLimit: 9,
                    prefetch: 17,
                    workRequestMaxPayloadBytes: 4096,
                    publishConfirmTimeoutSeconds: 12,
                    queueMaxLength: 4242,
                    queueMessageTtlMilliseconds: 45000));
            harness.Shared.Failure = new InvalidOperationException("nntpsharedconfig has no row.");

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(
                () => harness.Service.StartAsync(CancellationToken.None));
            Assert.Equal("nntpsharedconfig has no row.", ex.Message);

            Assert.Equal(["Placeholder"], harness.Rabbit.Value.Hosts!);
            Assert.Equal(ArticleWorkQueueKind.Classic, harness.Runtime.RabbitMq.QueueTopology.Kind);
            Assert.Equal(5, harness.Runtime.RabbitMq.DeliveryLimit);
            Assert.Null(harness.Runtime.RabbitMq.ConsumerPrefetchCount);
            Assert.Equal(1024, harness.Runtime.RabbitMq.WorkRequestMaxPayloadBytes);
        }

        /// <summary>
        /// Credential-only shared snapshots must not clobber Article Work runtime with empty Hosts.
        /// </summary>
        [Fact]
        public async Task Credential_only_shared_snapshot_does_not_replace_article_work_runtime()
        {
            var seed = CreateExclusivePlaceholderOptions();
            await using var harness = CreateHarness(
                seed,
                new NntpSharedConfiguration(
                    1024,
                    "news.usenet.ninja",
                    null,
                    "https://acme-v02.api.letsencrypt.org/directory",
                    14,
                    "0123456789abcdef0123456789abcdef",
                    "usenet.ninja",
                    XTraceKey: SuccessfulNntpDbConnectionFactory.TestXTraceKey,
                    AccountCacheEncryptionKey: SuccessfulNntpDbConnectionFactory.TestAccountCacheEncryptionKey));

            await harness.Service.StartAsync(CancellationToken.None);

            Assert.Equal(NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername, harness.Rabbit.Value.Username);
            Assert.Equal(["Placeholder"], harness.Rabbit.Value.Hosts!);
            Assert.Equal(ArticleWorkQueueKind.Classic, harness.Runtime.RabbitMq.QueueTopology.Kind);
            Assert.Equal(5, harness.Runtime.RabbitMq.DeliveryLimit);
        }

        /// <summary>
        /// Mutable Article Work box is shared across record <c>with</c> copies, matching DNS identity.
        /// </summary>
        [Fact]
        public void Runtime_options_share_mutable_article_work_rabbitmq_across_with_copies()
        {
            var seed = CreateExclusivePlaceholderOptions();
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb(),
                BackFillerTestOptions.CreateValidAcme(),
                seed);
            var withInterval = runtime with { AccountRefreshInterval = TimeSpan.FromSeconds(12) };
            Assert.Same(runtime.ArticleWorkRabbitMq, withInterval.ArticleWorkRabbitMq);

            var live = new RabbitMqOptions();
            CreateSharedConfiguration(
                    hostsCsv: "rmq-a.example,rmq-b.example",
                    deliveryLimit: 9,
                    prefetch: 17,
                    workRequestMaxPayloadBytes: 4096,
                    publishConfirmTimeoutSeconds: 12,
                    queueMaxLength: 4242,
                    queueMessageTtlMilliseconds: 45000)
                .CopyRabbitMqCredentialsTo(live);
            runtime.ApplySharedArticleWorkRabbitMq(live);

            Assert.Equal(ArticleWorkQueueKind.Quorum, runtime.RabbitMq.QueueTopology.Kind);
            Assert.Equal(ArticleWorkQueueKind.Quorum, withInterval.RabbitMq.QueueTopology.Kind);
            Assert.Equal(9, withInterval.RabbitMq.DeliveryLimit);
        }

        private static RabbitMqOptions CreateExclusivePlaceholderOptions()
        {
            var options = new RabbitMqOptions();
            NntpSharedRabbitMqConnectivity.Placeholder.CopyTo(
                options,
                NntpSharedConfigurationColumns.PlaceholderRabbitMqUsername,
                NntpSharedConfigurationColumns.PlaceholderRabbitMqPassword);
            NntpSharedRabbitMqWorkload.Placeholder.CopyTo(options);
            return options;
        }

        private static NntpSharedConfiguration CreateSharedConfiguration(
            string hostsCsv,
            int deliveryLimit,
            ushort prefetch,
            int workRequestMaxPayloadBytes,
            int publishConfirmTimeoutSeconds,
            int queueMaxLength,
            int queueMessageTtlMilliseconds) =>
            new(
                1024,
                "news.usenet.ninja",
                null,
                "https://acme-v02.api.letsencrypt.org/directory",
                14,
                "0123456789abcdef0123456789abcdef",
                "usenet.ninja",
                RabbitMqConnectivity: NntpSharedRabbitMqConnectivity.Placeholder with
                {
                    HostsCsv = hostsCsv,
                    VirtualHost = "/articles",
                },
                RabbitMqWorkload: NntpSharedRabbitMqWorkload.Placeholder with
                {
                    ArticleWorkDeliveryLimit = deliveryLimit,
                    ConsumerPrefetchCount = prefetch,
                    WorkRequestMaxPayloadBytes = workRequestMaxPayloadBytes,
                    PublishConfirmTimeoutSeconds = publishConfirmTimeoutSeconds,
                    ArticleWorkQueueMaxLength = queueMaxLength,
                    ArticleWorkQueueMessageTtlMilliseconds = queueMessageTtlMilliseconds,
                },
                XTraceKey: SuccessfulNntpDbConnectionFactory.TestXTraceKey,
                AccountCacheEncryptionKey: SuccessfulNntpDbConnectionFactory.TestAccountCacheEncryptionKey);

        private static ProjectionHarness CreateHarness(RabbitMqOptions seedRabbit, NntpSharedConfiguration shared)
        {
            var options = BackFillerTestOptions.CreateValid();
            options.BackFillerAccountRefreshIntervalSeconds = 3600;
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                options,
                BackFillerTestOptions.CreateValidNntpDb(),
                BackFillerTestOptions.CreateValidAcme(),
                seedRabbit);

            var catalog = new ProviderConfigurationCatalog();
            var transport = new ScriptedNntpTransportFactory();
            var logger = new CollectingLogger<ProviderAccountConfigurationService>();
            var registry = new NntpProviderRegistry(
                catalog,
                transport,
                NntpSessionOptions.Default with
                {
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                    CommandTimeout = TimeSpan.FromSeconds(2),
                    ReceiveTimeout = TimeSpan.FromSeconds(2),
                },
                TimeSpan.FromSeconds(2),
                NullLogger<NntpProviderRegistry>.Instance);
            var sharedSource = new FixedSharedConfigurationSource { Value = shared };
            // Production DI path: atomic RabbitMqSharedOptionsStore (not Options.Create mutation).
            var rabbit = new RabbitMqSharedOptionsStore(seedRabbit);
            var service = new ProviderAccountConfigurationService(
                ProviderConfigurationRefreshTestRegistration.Compose(
                    new FakeProviderAccountSource(),
                    sharedSource),
                registry,
                runtime,
                Options.Create(new BackFillerOptions()),
                Options.Create(new AcmeCloudflareOptions()),
                logger,
                rabbit,
                Options.Create(new LabUpstreamIsolationOptions()));
            return new ProjectionHarness(service, runtime, rabbit, sharedSource, registry);
        }

        private sealed class ProjectionHarness : IAsyncDisposable
        {
            internal ProjectionHarness(
                ProviderAccountConfigurationService service,
                BackFillerRuntimeOptions runtime,
                IOptions<RabbitMqOptions> rabbit,
                FixedSharedConfigurationSource shared,
                NntpProviderRegistry registry)
            {
                Service = service;
                Runtime = runtime;
                Rabbit = rabbit;
                Shared = shared;
                Registry = registry;
            }

            public ProviderAccountConfigurationService Service { get; }

            public BackFillerRuntimeOptions Runtime { get; }

            public IOptions<RabbitMqOptions> Rabbit { get; }

            public FixedSharedConfigurationSource Shared { get; }

            private NntpProviderRegistry Registry { get; }

            public async ValueTask DisposeAsync()
            {
                await Service.DisposeAsync().ConfigureAwait(false);
                await Registry.DisposeAsync().ConfigureAwait(false);
            }
        }

        private sealed class FixedSharedConfigurationSource : IBackFillerSharedConfigurationSource
        {
            public NntpSharedConfiguration Value { get; set; }

            public Exception? Failure { get; set; }

            public ValueTask<NntpSharedConfiguration> ReadAsync(CancellationToken cancellationToken)
            {
                cancellationToken.ThrowIfCancellationRequested();
                if (Failure is not null)
                {
                    throw Failure;
                }

                return ValueTask.FromResult(Value);
            }
        }
    }
}

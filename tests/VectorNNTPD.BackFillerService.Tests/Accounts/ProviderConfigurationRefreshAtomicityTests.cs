using System.Data;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.Nntp;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Tests.Accounts
{
    /// <summary>
    /// M14: refresh publishes one coherent generation; production MySQL path uses Repeatable Read.
    /// </summary>
    public sealed class ProviderConfigurationRefreshAtomicityTests
    {
        /// <summary>Production refresh source uses InnoDB Repeatable Read for the dual-query snapshot.</summary>
        [Fact]
        public void MySql_refresh_source_uses_repeatable_read_isolation()
        {
            Assert.Equal(IsolationLevel.RepeatableRead, MySqlProviderConfigurationRefreshSource.RefreshIsolationLevel);
        }

        /// <summary>
        /// While the refresh source has not returned, published providers and shared catalogue stay at the prior generation.
        /// </summary>
        [Fact]
        public async Task Terminal_publication_waits_until_atomic_read_completes()
        {
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var accounts = new FakeProviderAccountSource
            {
                Rows = [ProviderAccountTestRows.Create()],
            };
            var shared = new FixedSharedSource(CreateShared("before.example.test"));
            var refresh = new GatedRefreshSource(
                ProviderConfigurationRefreshTestRegistration.Compose(accounts, shared),
                entered,
                release);

            await using var harness = CreateHarness(refresh);
            await harness.Service.StartAsync(CancellationToken.None);
            Assert.Equal("before.example.test", harness.Service.Current.DnsSuffix);

            accounts.Rows =
            [
                ProviderAccountTestRows.Create(hostname: "changed.example.test"),
            ];
            shared.Value = CreateShared("after.example.test");
            var refreshing = Task.Run(() => harness.Service.RefreshOnceAsync(CancellationToken.None));
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));

            Assert.Equal("news.example.test", Assert.Single(harness.Service.PublishedProviders).Host);
            Assert.Equal("before.example.test", harness.Service.Current.DnsSuffix);

            release.SetResult();
            Assert.True(await refreshing.WaitAsync(TimeSpan.FromSeconds(10)));
            Assert.Equal("changed.example.test", Assert.Single(harness.Service.PublishedProviders).Host);
            Assert.Equal("after.example.test", harness.Service.Current.DnsSuffix);
        }

        /// <summary>Account-side failure leaves the prior published generation intact.</summary>
        [Fact]
        public async Task First_dataset_failure_preserves_previous_generation()
        {
            var accounts = new FakeProviderAccountSource
            {
                Rows = [ProviderAccountTestRows.Create()],
            };
            var shared = new FixedSharedSource(CreateShared("stable.example.test"));
            await using var harness = CreateHarness(
                ProviderConfigurationRefreshTestRegistration.Compose(accounts, shared));
            await harness.Service.StartAsync(CancellationToken.None);

            accounts.QueryException = new InvalidOperationException("account query failed");
            Assert.False(await harness.Service.RefreshOnceAsync(CancellationToken.None));
            Assert.Equal("news.example.test", Assert.Single(harness.Service.PublishedProviders).Host);
            Assert.Equal("stable.example.test", harness.Service.Current.DnsSuffix);
        }

        /// <summary>Shared-configuration failure after accounts would have loaded still preserves the prior generation.</summary>
        [Fact]
        public async Task Second_dataset_failure_preserves_previous_generation()
        {
            var accounts = new FakeProviderAccountSource
            {
                Rows = [ProviderAccountTestRows.Create()],
            };
            var shared = new FixedSharedSource(CreateShared("stable.example.test"));
            await using var harness = CreateHarness(
                ProviderConfigurationRefreshTestRegistration.Compose(accounts, shared));
            await harness.Service.StartAsync(CancellationToken.None);

            accounts.Rows = [ProviderAccountTestRows.Create(hostname: "should-not-publish.example.test")];
            shared.Failure = new InvalidOperationException("shared config query failed");
            Assert.False(await harness.Service.RefreshOnceAsync(CancellationToken.None));
            Assert.Equal("news.example.test", Assert.Single(harness.Service.PublishedProviders).Host);
            Assert.Equal("stable.example.test", harness.Service.Current.DnsSuffix);
        }

        /// <summary>Validation failure after a successful atomic read does not publish the candidate shared snapshot.</summary>
        [Fact]
        public async Task Validation_failure_preserves_previous_generation()
        {
            var accounts = new FakeProviderAccountSource
            {
                Rows = [ProviderAccountTestRows.Create()],
            };
            var shared = new FixedSharedSource(CreateShared("stable.example.test"));
            await using var harness = CreateHarness(
                ProviderConfigurationRefreshTestRegistration.Compose(accounts, shared));
            await harness.Service.StartAsync(CancellationToken.None);

            // Wildcard DNS suffix fails DnsZoneCoverage during refresh validation.
            shared.Value = CreateShared("bad*.example.test");
            Assert.False(await harness.Service.RefreshOnceAsync(CancellationToken.None));
            Assert.Equal("stable.example.test", harness.Service.Current.DnsSuffix);
            Assert.Equal("news.example.test", Assert.Single(harness.Service.PublishedProviders).Host);
        }

        /// <summary>Successful refresh publishes accounts and shared configuration as one generation.</summary>
        [Fact]
        public async Task Successful_refresh_publishes_accounts_and_shared_together()
        {
            var accounts = new FakeProviderAccountSource
            {
                Rows = [ProviderAccountTestRows.Create()],
            };
            var shared = new FixedSharedSource(CreateShared("gen1.example.test"));
            await using var harness = CreateHarness(
                ProviderConfigurationRefreshTestRegistration.Compose(accounts, shared));
            await harness.Service.StartAsync(CancellationToken.None);

            accounts.Rows = [ProviderAccountTestRows.Create(hostname: "gen2-host.example.test")];
            shared.Value = CreateShared("gen2.example.test");
            Assert.True(await harness.Service.RefreshOnceAsync(CancellationToken.None));
            Assert.Equal("gen2-host.example.test", Assert.Single(harness.Service.PublishedProviders).Host);
            Assert.Equal("gen2.example.test", harness.Service.Current.DnsSuffix);
        }

        /// <summary>Overlapping RefreshOnceAsync calls are serialized; the loser returns false without publishing.</summary>
        [Fact]
        public async Task Concurrent_refresh_calls_are_serialized()
        {
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var release = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var accounts = new FakeProviderAccountSource
            {
                Rows = [ProviderAccountTestRows.Create()],
            };
            var shared = new FixedSharedSource(CreateShared("stable.example.test"));
            var refresh = new GatedRefreshSource(
                ProviderConfigurationRefreshTestRegistration.Compose(accounts, shared),
                entered,
                release);
            await using var harness = CreateHarness(refresh);
            await harness.Service.StartAsync(CancellationToken.None);

            var first = Task.Run(() => harness.Service.RefreshOnceAsync(CancellationToken.None));
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.False(await harness.Service.RefreshOnceAsync(CancellationToken.None));
            release.SetResult();
            Assert.True(await first.WaitAsync(TimeSpan.FromSeconds(10)));
        }

        private static ServiceHarness CreateHarness(IProviderConfigurationRefreshSource refresh)
        {
            var options = BackFillerTestOptions.CreateValid();
            options.BackFillerAccountRefreshIntervalSeconds = 3600;
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                options,
                BackFillerTestOptions.CreateValidNntpDb());
            var catalog = new ProviderConfigurationCatalog();
            var transport = new ScriptedNntpTransportFactory();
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
            var logger = new CollectingLogger<ProviderAccountConfigurationService>();
            var service = new ProviderAccountConfigurationService(
                refresh,
                registry,
                runtime,
                Options.Create(new BackFillerOptions()),
                Options.Create(new AcmeCloudflareOptions
                {
                    AcmeEmail = "from-env@example.test",
                    AcmeCertificatePassword = "from-env-pfx",
                    CloudFlareApiKey = "from-env-key",
                }),
                logger,
                Options.Create(new RabbitMqOptions
                {
                    Username = "from-env-user",
                    Password = "from-env-pass",
                    VirtualHost = "/articles",
                }));
            return new ServiceHarness(service, registry);
        }

        private static NntpSharedConfiguration CreateShared(string dnsSuffix) =>
            new(
                1024,
                "news.usenet.ninja",
                null,
                "https://acme-v02.api.letsencrypt.org/directory",
                14,
                "0123456789abcdef0123456789abcdef",
                dnsSuffix,
                XTraceKey: SuccessfulNntpDbConnectionFactory.TestXTraceKey,
                AccountCacheEncryptionKey: SuccessfulNntpDbConnectionFactory.TestAccountCacheEncryptionKey);

        private sealed class ServiceHarness : IAsyncDisposable
        {
            internal ServiceHarness(ProviderAccountConfigurationService service, NntpProviderRegistry registry)
            {
                Service = service;
                Registry = registry;
            }

            public ProviderAccountConfigurationService Service { get; }

            private NntpProviderRegistry Registry { get; }

            public async ValueTask DisposeAsync()
            {
                await Service.DisposeAsync().ConfigureAwait(false);
                await Registry.DisposeAsync().ConfigureAwait(false);
            }
        }

        private sealed class FixedSharedSource : IBackFillerSharedConfigurationSource
        {
            internal FixedSharedSource(NntpSharedConfiguration value) => Value = value;

            internal NntpSharedConfiguration Value { get; set; }

            internal Exception? Failure { get; set; }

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

        private sealed class GatedRefreshSource : IProviderConfigurationRefreshSource
        {
            private readonly IProviderConfigurationRefreshSource _inner;
            private readonly TaskCompletionSource _entered;
            private readonly TaskCompletionSource _release;
            private int _reads;

            internal GatedRefreshSource(
                IProviderConfigurationRefreshSource inner,
                TaskCompletionSource entered,
                TaskCompletionSource release)
            {
                _inner = inner;
                _entered = entered;
                _release = release;
            }

            public async Task<ProviderConfigurationRefreshSnapshot> ReadAsync(CancellationToken cancellationToken)
            {
                // First read (StartAsync) is ungated so harness setup can complete.
                if (Interlocked.Increment(ref _reads) == 1)
                {
                    return await _inner.ReadAsync(cancellationToken).ConfigureAwait(false);
                }

                _entered.TrySetResult();
                await _release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                return await _inner.ReadAsync(cancellationToken).ConfigureAwait(false);
            }
        }
    }
}

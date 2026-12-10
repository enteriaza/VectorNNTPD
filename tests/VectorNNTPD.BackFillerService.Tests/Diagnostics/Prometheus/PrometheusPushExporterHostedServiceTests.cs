using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>Exporter lifecycle gated by MySQL prometheusurl.</summary>
    public sealed class PrometheusPushExporterHostedServiceTests
    {
        [Fact]
        public async Task Missing_url_leaves_exporter_disabled()
        {
            await using var context = await CreateContextAsync(prometheusUrl: null);
            await context.Exporter.StartAsync(CancellationToken.None);
            try
            {
                context.Exporter.ReconcileExporter();
                Assert.Null(context.Exporter.ActiveEndpoint);
            }
            finally
            {
                await context.Exporter.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public async Task Valid_url_enables_export_without_throwing_on_unreachable_pushgateway()
        {
            await using var context = await CreateContextAsync(prometheusUrl: "http://127.0.0.1:1/metrics");
            await context.Exporter.StartAsync(CancellationToken.None);
            try
            {
                context.Exporter.ReconcileExporter();
                Assert.Equal("http://127.0.0.1:1/metrics", context.Exporter.ActiveEndpoint);
            }
            finally
            {
                await context.Exporter.StopAsync(CancellationToken.None);
            }

            Assert.Null(context.Exporter.ActiveEndpoint);
        }

        [Fact]
        public async Task Reconfigure_to_empty_disables_without_duplicate_pusher()
        {
            await using var context = await CreateContextAsync(prometheusUrl: "http://127.0.0.1:1/metrics");
            await context.Exporter.StartAsync(CancellationToken.None);
            try
            {
                context.Exporter.ReconcileExporter();
                Assert.NotNull(context.Exporter.ActiveEndpoint);
                context.Shared.Set(null);
                context.Exporter.ReconcileExporter();
                Assert.Null(context.Exporter.ActiveEndpoint);
            }
            finally
            {
                await context.Exporter.StopAsync(CancellationToken.None);
            }
        }

        private static async Task<ExporterContext> CreateContextAsync(string? prometheusUrl)
        {
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());
            var metrics = new BackFillerPrometheusMetrics(runtime.Fqdn);
            var shared = new FakeSharedCatalogue(prometheusUrl);
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish([]);
            var capacity = new BackboneUsableCapacityState();
            var registry = new NntpProviderRegistry(
                catalog,
                new ScriptedNntpTransportFactory(),
                NntpSessionOptions.Default with
                {
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                    CommandTimeout = TimeSpan.FromSeconds(2),
                    ReceiveTimeout = TimeSpan.FromSeconds(2),
                },
                TimeSpan.FromSeconds(2),
                NullLogger<NntpProviderRegistry>.Instance,
                capacity);
            var retention = new ArticleRetentionAuthority(
                runtime,
                TimeProvider.System,
                NullLogger<ArticleRetentionAuthority>.Instance);
            var exporter = new PrometheusPushExporterHostedService(
                shared,
                metrics,
                retention,
                registry,
                catalog,
                capacity,
                NullLogger<PrometheusPushExporterHostedService>.Instance,
                TimeProvider.System,
                pushInterval: TimeSpan.FromHours(1));
            await Task.CompletedTask;
            return new ExporterContext(exporter, shared, metrics, registry, retention);
        }

        private sealed class ExporterContext : IAsyncDisposable
        {
            public ExporterContext(
                PrometheusPushExporterHostedService exporter,
                FakeSharedCatalogue shared,
                BackFillerPrometheusMetrics metrics,
                NntpProviderRegistry registry,
                ArticleRetentionAuthority retention)
            {
                Exporter = exporter;
                Shared = shared;
                Metrics = metrics;
                Registry = registry;
                Retention = retention;
            }

            public PrometheusPushExporterHostedService Exporter { get; }

            public FakeSharedCatalogue Shared { get; }

            public BackFillerPrometheusMetrics Metrics { get; }

            public NntpProviderRegistry Registry { get; }

            public ArticleRetentionAuthority Retention { get; }

            public async ValueTask DisposeAsync()
            {
                await Exporter.DisposeAsync().ConfigureAwait(false);
                await Registry.DisposeAsync().ConfigureAwait(false);
                await Retention.DisposeAsync().ConfigureAwait(false);
                Metrics.Dispose();
            }
        }

        private sealed class FakeSharedCatalogue : INntpSharedConfigurationCatalogue
        {
            private NntpSharedConfiguration _current;

            public FakeSharedCatalogue(string? prometheusUrl)
            {
                _current = Create(prometheusUrl);
            }

            public NntpSharedConfiguration Current => _current;

            public void Set(string? prometheusUrl) => _current = Create(prometheusUrl);

            private static NntpSharedConfiguration Create(string? prometheusUrl) =>
                new(
                    MaxArticleBytes: 1024 * 1024,
                    SiteName: "news.example",
                    PrometheusUrl: prometheusUrl,
                    AcmeDirectoryUrl: "https://acme.example/directory",
                    AcmeRenewalThresholdDays: 30,
                    CloudFlareZoneId: "zone",
                    DnsSuffix: "example.test");
        }
    }
}

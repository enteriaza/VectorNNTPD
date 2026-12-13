using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Prometheus;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.RabbitMq;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>All twelve canonical backbones export zero connection gauges even when the catalog is empty or partial.</summary>
    public sealed class BackFillerCanonicalBackboneSeriesTests
    {
        [Fact]
        public async Task Metrics_ctor_exports_all_twelve_backbones_with_zero_session_gauges()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-canon-01.test");
            var text = await CollectAsync(metrics.Registry);

            Assert.Equal(12, BackFillerRabbitMqTopology.ProviderBackbones.Count);
            foreach (var backbone in BackFillerRabbitMqTopology.ProviderBackbones)
            {
                Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_established", backbone));
                Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_busy", backbone));
                Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_idle", backbone));
                Assert.Equal(0, GaugeValue(text, "backfiller_icmp_probe_success", backbone));
                Assert.DoesNotContain(
                    $"backfiller_icmp_rtt_milliseconds{{instance=\"backfiller-canon-01.test\",backbone=\"{backbone}\"}}",
                    text,
                    StringComparison.Ordinal);
                Assert.Contains(
                    $"backfiller_nntp_tx_bytes_total{{instance=\"backfiller-canon-01.test\",backbone=\"{backbone}\"}} 0",
                    text,
                    StringComparison.Ordinal);
                Assert.Contains(
                    $"backfiller_nntp_rx_bytes_total{{instance=\"backfiller-canon-01.test\",backbone=\"{backbone}\"}} 0",
                    text,
                    StringComparison.Ordinal);
                Assert.Contains(
                    $"backfiller_nntp_article_download_seconds_count{{instance=\"backfiller-canon-01.test\",backbone=\"{backbone}\"}} 0",
                    text,
                    StringComparison.Ordinal);
            }
        }

        [Fact]
        public async Task SampleLocalState_with_empty_catalog_keeps_all_twelve_zero()
        {
            await using var context = await CreateExporterContextAsync(catalogProviders: []);
            context.Exporter.SampleLocalState();
            var text = await CollectAsync(context.Metrics.Registry);

            foreach (var backbone in BackFillerRabbitMqTopology.ProviderBackbones)
            {
                Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_established", backbone));
                Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_busy", backbone));
                Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_idle", backbone));
            }
        }

        [Fact]
        public async Task SampleLocalState_with_subset_catalog_zeros_missing_backbones()
        {
            var giganews = new BackFillerProviderDefinition(
                "Giganews",
                "127.0.0.1",
                119,
                false,
                null,
                null,
                0,
                MaxSessions: 4);
            await using var context = await CreateExporterContextAsync([giganews]);
            context.Exporter.SampleLocalState();
            var text = await CollectAsync(context.Metrics.Registry);

            Assert.Equal(4, GaugeValue(text, "backfiller_nntp_session_max", "Giganews"));
            Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_established", "Giganews"));
            foreach (var backbone in BackFillerRabbitMqTopology.ProviderBackbones)
            {
                if (backbone is "Giganews")
                {
                    continue;
                }

                Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_established", backbone));
                Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_max", backbone));
                Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_busy", backbone));
                Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_idle", backbone));
            }
        }

        private static async Task<ExporterContext> CreateExporterContextAsync(
            IReadOnlyList<BackFillerProviderDefinition> catalogProviders)
        {
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T12:00:00Z"));
            var runtime = BackFillerRuntimeOptionsFactory.Create(
                BackFillerTestOptions.CreateValid(),
                BackFillerTestOptions.CreateValidNntpDb());
            var metrics = new BackFillerPrometheusMetrics(runtime.Fqdn);
            var shared = new FakeSharedCatalogue(prometheusUrl: null);
            var catalog = new ProviderConfigurationCatalog();
            catalog.Publish(catalogProviders);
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
                clock,
                NullLogger<ArticleRetentionAuthority>.Instance);
            var exporter = new PrometheusPushExporterHostedService(
                shared,
                metrics,
                retention,
                registry,
                catalog,
                capacity,
                NullLogger<PrometheusPushExporterHostedService>.Instance,
                clock,
                pushInterval: TimeSpan.FromHours(1));
            await Task.CompletedTask;
            return new ExporterContext(exporter, metrics, registry, retention);
        }

        private sealed class ExporterContext(
            PrometheusPushExporterHostedService exporter,
            BackFillerPrometheusMetrics metrics,
            NntpProviderRegistry registry,
            ArticleRetentionAuthority retention) : IAsyncDisposable
        {
            public PrometheusPushExporterHostedService Exporter { get; } = exporter;

            public BackFillerPrometheusMetrics Metrics { get; } = metrics;

            public async ValueTask DisposeAsync()
            {
                await Exporter.DisposeAsync();
                await registry.DisposeAsync();
                await retention.DisposeAsync();
                Metrics.Dispose();
            }
        }

        private sealed class FakeSharedCatalogue(string? prometheusUrl) : INntpSharedConfigurationCatalogue
        {
            public NntpSharedConfiguration Current { get; } = new(
                1024 * 1024,
                "site",
                prometheusUrl,
                "https://acme.example.test/directory",
                14,
                "zone",
                "example.test");
        }

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }

        private static double GaugeValue(string text, string metricName, string backbone)
        {
            var pattern = new Regex(
                $@"^{Regex.Escape(metricName)}\{{[^}}]*backbone=""{Regex.Escape(backbone)}""[^}}]*\}} (?<v>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)\s*$",
                RegexOptions.Multiline | RegexOptions.CultureInvariant);
            var match = pattern.Match(text);
            Assert.True(match.Success, $"Missing series {metricName} backbone={backbone}");
            return double.Parse(match.Groups["v"].Value, CultureInfo.InvariantCulture);
        }
    }
}

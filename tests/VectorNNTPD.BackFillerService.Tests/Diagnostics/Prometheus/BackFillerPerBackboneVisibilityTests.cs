using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Prometheus;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.RabbitMq;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// Exported Prometheus text retains independent <c>backbone</c> children; cross-backbone updates do not collide.
    /// </summary>
    public sealed class BackFillerPerBackboneVisibilityTests
    {
        [Fact]
        public async Task Updating_giganews_does_not_alter_eweka_children()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-visibility-01.test");
            metrics.RecordNntpTxBytes("Giganews", 1000);
            metrics.RecordNntpRxBytes("Giganews", 2000);
            metrics.RecordArticleWorkReceived("Giganews");
            metrics.RecordArticleWorkOutcome("Giganews", BackFillerPrometheusOutcomes.Found);
            metrics.RecordArticleWorkOutcome("Giganews", BackFillerPrometheusOutcomes.NotFound);
            metrics.ObserveArticleDownloadSeconds("Giganews", 0.25);
            metrics.SetSessionCapacity("Giganews", maxSessions: 4, established: 3, usable: 3, busy: 1, idle: 2);
            metrics.SetIcmpRttMilliseconds("Giganews", 42);
            metrics.SetIcmpProbeSuccess("Giganews", success: true);

            var text = await CollectAsync(metrics.Registry);

            Assert.Equal(1000, CounterValue(text, "backfiller_nntp_tx_bytes_total", "Giganews"));
            Assert.Equal(0, CounterValue(text, "backfiller_nntp_tx_bytes_total", "Eweka"));
            Assert.Equal(2000, CounterValue(text, "backfiller_nntp_rx_bytes_total", "Giganews"));
            Assert.Equal(0, CounterValue(text, "backfiller_nntp_rx_bytes_total", "Eweka"));
            Assert.Equal(1, CounterValue(text, "backfiller_article_work_received_total", "Giganews"));
            Assert.Equal(0, CounterValue(text, "backfiller_article_work_received_total", "Eweka"));
            Assert.Equal(
                1,
                CounterValue(text, "backfiller_article_work_outcomes_total", "Giganews", "outcome=\"found\""));
            Assert.Equal(
                0,
                CounterValue(text, "backfiller_article_work_outcomes_total", "Eweka", "outcome=\"found\""));
            Assert.Equal(1, HistogramCount(text, "backfiller_nntp_article_download_seconds", "Giganews"));
            Assert.Equal(0, HistogramCount(text, "backfiller_nntp_article_download_seconds", "Eweka"));
            Assert.Equal(3, GaugeValue(text, "backfiller_nntp_session_established", "Giganews"));
            Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_established", "Eweka"));
            Assert.Equal(1, GaugeValue(text, "backfiller_nntp_session_busy", "Giganews"));
            Assert.Equal(2, GaugeValue(text, "backfiller_nntp_session_idle", "Giganews"));
            Assert.Equal(0, GaugeValue(text, "backfiller_nntp_session_busy", "Eweka"));
            Assert.Equal(42, GaugeValue(text, "backfiller_icmp_rtt_milliseconds", "Giganews"));
            Assert.DoesNotContain(
                "backfiller_icmp_rtt_milliseconds{instance=\"backfiller-visibility-01.test\",backbone=\"Eweka\"}",
                text,
                StringComparison.Ordinal);
            Assert.Equal(1, GaugeValue(text, "backfiller_icmp_probe_success", "Giganews"));
            Assert.Equal(0, GaugeValue(text, "backfiller_icmp_probe_success", "Eweka"));
        }

        [Fact]
        public async Task All_twelve_canonical_backbone_labels_appear_in_export_text()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-visibility-02.test");
            var text = await CollectAsync(metrics.Registry);

            Assert.Equal(12, BackFillerRabbitMqTopology.ProviderBackbones.Count);
            foreach (var backbone in BackFillerRabbitMqTopology.ProviderBackbones)
            {
                Assert.Contains($"backbone=\"{backbone}\"", text, StringComparison.Ordinal);
                Assert.Contains(
                    $"backfiller_nntp_session_established{{instance=\"backfiller-visibility-02.test\",backbone=\"{backbone}\"}} 0",
                    text,
                    StringComparison.Ordinal);
                Assert.Contains(
                    $"backfiller_icmp_probe_success{{instance=\"backfiller-visibility-02.test\",backbone=\"{backbone}\"}} 0",
                    text,
                    StringComparison.Ordinal);
                Assert.Contains(
                    $"backfiller_nntp_tx_bytes_total{{instance=\"backfiller-visibility-02.test\",backbone=\"{backbone}\"}} 0",
                    text,
                    StringComparison.Ordinal);
            }
        }

        [Fact]
        public async Task Canon_maps_case_variants_onto_provider_backbone_spelling()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-visibility-03.test");
            metrics.RecordNntpTxBytes("giganews", 7);
            metrics.RecordNntpTxBytes("EWEKA", 9);
            var text = await CollectAsync(metrics.Registry);

            Assert.Equal(7, CounterValue(text, "backfiller_nntp_tx_bytes_total", "Giganews"));
            Assert.Equal(9, CounterValue(text, "backfiller_nntp_tx_bytes_total", "Eweka"));
            Assert.DoesNotContain("backbone=\"giganews\"", text, StringComparison.Ordinal);
            Assert.DoesNotContain("backbone=\"EWEKA\"", text, StringComparison.Ordinal);
        }

        [Fact]
        public async Task Cross_instance_series_keep_distinct_backbone_children()
        {
            using var a = new BackFillerPrometheusMetrics("backfiller-a.test");
            using var b = new BackFillerPrometheusMetrics("backfiller-b.test");
            a.RecordNntpTxBytes("Giganews", 10);
            a.RecordNntpTxBytes("Eweka", 20);
            b.RecordNntpTxBytes("Giganews", 30);
            b.RecordNntpTxBytes("Eweka", 40);

            var textA = await CollectAsync(a.Registry);
            var textB = await CollectAsync(b.Registry);
            var combined = textA + textB;

            // Aggregation across instances that preserves backbone equals 10+30 and 20+40.
            Assert.Equal(10, CounterValue(textA, "backfiller_nntp_tx_bytes_total", "Giganews"));
            Assert.Equal(30, CounterValue(textB, "backfiller_nntp_tx_bytes_total", "Giganews"));
            Assert.Equal(20, CounterValue(textA, "backfiller_nntp_tx_bytes_total", "Eweka"));
            Assert.Equal(40, CounterValue(textB, "backfiller_nntp_tx_bytes_total", "Eweka"));
            Assert.Equal(
                40,
                CounterValue(textA, "backfiller_nntp_tx_bytes_total", "Giganews")
                + CounterValue(textB, "backfiller_nntp_tx_bytes_total", "Giganews"));
            Assert.Equal(
                60,
                CounterValue(textA, "backfiller_nntp_tx_bytes_total", "Eweka")
                + CounterValue(textB, "backfiller_nntp_tx_bytes_total", "Eweka"));
            Assert.Contains("instance=\"backfiller-a.test\",backbone=\"Giganews\"", combined, StringComparison.Ordinal);
            Assert.Contains("instance=\"backfiller-b.test\",backbone=\"Eweka\"", combined, StringComparison.Ordinal);
        }

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }

        private static double GaugeValue(string text, string metricName, string backbone) =>
            MetricValue(text, metricName, backbone);

        private static double CounterValue(
            string text,
            string metricName,
            string backbone,
            string? extraLabel = null) =>
            MetricValue(text, metricName, backbone, extraLabel);

        private static double HistogramCount(string text, string metricBase, string backbone) =>
            MetricValue(text, metricBase + "_count", backbone);

        private static double MetricValue(
            string text,
            string metricName,
            string backbone,
            string? extraLabel = null)
        {
            var extra = extraLabel is null ? string.Empty : $"[^}}]*{Regex.Escape(extraLabel)}";
            var pattern = new Regex(
                $@"^{Regex.Escape(metricName)}\{{[^}}]*backbone=""{Regex.Escape(backbone)}""{extra}[^}}]*\}} (?<v>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)\s*$",
                RegexOptions.Multiline | RegexOptions.CultureInvariant);
            var match = pattern.Match(text);
            Assert.True(match.Success, $"Missing {metricName} backbone={backbone} extra={extraLabel}");
            return double.Parse(match.Groups["v"].Value, CultureInfo.InvariantCulture);
        }
    }
}

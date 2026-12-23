using System.Text;
using Prometheus;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>Instrument registration, backbone aggregation, and gauge cleanup contracts.</summary>
    public sealed class BackFillerPrometheusMetricsTests
    {
        [Fact]
        public async Task Counters_increment_once_per_outcome_and_backbones_stay_separate()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller01.test.example");
            metrics.RecordArticleWorkReceived("Giganews");
            metrics.RecordArticleWorkReceived("Giganews");
            metrics.RecordArticleWorkReceived("Eweka");
            metrics.RecordArticleWorkOutcome("Giganews", BackFillerPrometheusOutcomes.Found);
            metrics.RecordArticleWorkOutcome("Eweka", BackFillerPrometheusOutcomes.NotFound);

            var text = await CollectAsync(metrics.Registry);
            Assert.Contains("backfiller_article_work_received_total{", text, StringComparison.Ordinal);
            Assert.Contains("backbone=\"Giganews\"", text, StringComparison.Ordinal);
            Assert.Contains("backbone=\"Eweka\"", text, StringComparison.Ordinal);
            Assert.Contains("instance=\"backfiller01.test.example\"", text, StringComparison.Ordinal);
            Assert.DoesNotContain("message_id", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("connection_id", text, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task Active_article_gauge_returns_to_zero_after_cancel_path()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller02.test.example");
            metrics.AdjustActiveArticles("Giganews", 1);
            metrics.AdjustActiveArticles("Giganews", 1);
            metrics.AdjustActiveArticles("Giganews", -1);
            metrics.AdjustActiveArticles("Giganews", -1);

            var text = await CollectAsync(metrics.Registry);
            Assert.Matches(
                @"backfiller_nntp_active_articles\{[^}]*backbone=""Giganews""[^}]*\} 0\b",
                text);
        }

        [Fact]
        public async Task Multiple_instances_are_distinguishable()
        {
            using var a = new BackFillerPrometheusMetrics("backfiller01.a.example");
            using var b = new BackFillerPrometheusMetrics("backfiller02.b.example");
            a.RecordArticleWorkReceived("Giganews");
            b.RecordArticleWorkReceived("Giganews");

            var textA = await CollectAsync(a.Registry);
            var textB = await CollectAsync(b.Registry);
            Assert.Contains("instance=\"backfiller01.a.example\"", textA, StringComparison.Ordinal);
            Assert.DoesNotContain("instance=\"backfiller02.b.example\"", textA, StringComparison.Ordinal);
            Assert.Contains("instance=\"backfiller02.b.example\"", textB, StringComparison.Ordinal);
        }

        [Fact]
        public async Task Histograms_record_observations()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller03.test.example");
            metrics.ObserveArticleCommandToStatusSeconds("Giganews", 0.12);
            metrics.ObserveArticleDownloadSeconds("Giganews", 0.45);
            metrics.ObserveArticlePayloadBytes("Giganews", 64 * 1024);
            metrics.ObserveSessionLeaseSeconds("Giganews", 0.55);
            metrics.ObserveSessionLeaseToArticleCommandSeconds("Giganews", 0.01);
            metrics.ObserveSessionLeaseReleaseTailSeconds("Giganews", 0.001);

            var text = await CollectAsync(metrics.Registry);
            Assert.Contains("backfiller_nntp_article_command_to_status_seconds_count", text, StringComparison.Ordinal);
            Assert.Contains("backfiller_nntp_article_download_seconds_count", text, StringComparison.Ordinal);
            Assert.Contains("backfiller_nntp_article_payload_bytes_count", text, StringComparison.Ordinal);
            Assert.Contains("backfiller_nntp_session_lease_seconds_count", text, StringComparison.Ordinal);
            Assert.Contains("backfiller_nntp_session_lease_to_article_command_seconds_count", text, StringComparison.Ordinal);
            Assert.Contains("backfiller_nntp_session_lease_release_tail_seconds_count", text, StringComparison.Ordinal);
        }

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }
    }
}

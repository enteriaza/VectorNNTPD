using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Prometheus;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Tests.Nntp;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// Exactly-once lease-hold / lease→ARTICLE / release-tail observations for pool-issued leases.
    /// </summary>
    [Collection(nameof(BackFillerPrometheusInstrumentationTests))]
    public sealed class BackFillerSessionLeaseTimingTests
    {
        [Fact]
        public async Task Successful_article_observes_lease_lease_to_command_and_release_tail_once()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-lease-ok.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var factory = new ScriptedNntpTransportFactory();
                var server = new ScriptedNntpServer();
                server.Respond(static _ => "220 0 <id@example.invalid> article follows\r\nFrom: a@b\r\n\r\nbody\r\n.\r\n");
                factory.Enqueue(server);
                await using var pool = NntpSessionPoolTests.CreatePool(factory, max: 1);
                await pool.EnsureDesiredSessionsAsync(CancellationToken.None);

                await using (var lease = await pool.AcquireAsync(CancellationToken.None))
                {
                    using var result = await lease.Session.DownloadArticleAsync(
                        "<id@example.invalid>",
                        CancellationToken.None);
                    Assert.Equal(ArticleRetrievalKind.ArticleRetrieved, result.Kind);
                    lease.MarkDownloadCompleted();
                }

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_session_lease_seconds_count", "Giganews"));
                Assert.Equal(
                    1,
                    CounterValue(text, "backfiller_nntp_session_lease_to_article_command_seconds_count", "Giganews"));
                Assert.Equal(
                    1,
                    CounterValue(text, "backfiller_nntp_session_lease_release_tail_seconds_count", "Giganews"));
                Assert.True(
                    HistogramSum(text, "backfiller_nntp_session_lease_seconds", "Giganews") > 0);
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Provider_430_still_observes_lease_and_lease_to_command()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-lease-430.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var factory = new ScriptedNntpTransportFactory();
                var server = new ScriptedNntpServer();
                server.Respond(static _ => "430 No such article\r\n");
                factory.Enqueue(server);
                await using var pool = NntpSessionPoolTests.CreatePool(factory, max: 1);
                await pool.EnsureDesiredSessionsAsync(CancellationToken.None);

                await using (var lease = await pool.AcquireAsync(CancellationToken.None))
                {
                    using var result = await lease.Session.DownloadArticleAsync(
                        "<id@example.invalid>",
                        CancellationToken.None);
                    Assert.Equal(ArticleRetrievalKind.ArticleNotFound, result.Kind);
                    lease.MarkDownloadCompleted();
                }

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_session_lease_seconds_count", "Giganews"));
                Assert.Equal(
                    1,
                    CounterValue(text, "backfiller_nntp_session_lease_to_article_command_seconds_count", "Giganews"));
                Assert.Equal(
                    1,
                    CounterValue(text, "backfiller_nntp_session_lease_release_tail_seconds_count", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Lease_without_article_command_observes_lease_only()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-lease-nocmd.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var factory = new ScriptedNntpTransportFactory();
                NntpSessionPoolTests.EnqueueReadyServers(factory, count: 1);
                await using var pool = NntpSessionPoolTests.CreatePool(factory, max: 1);
                await pool.EnsureDesiredSessionsAsync(CancellationToken.None);

                await using (var lease = await pool.AcquireAsync(CancellationToken.None))
                {
                    // No DownloadArticleAsync — command never starts.
                }

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_session_lease_seconds_count", "Giganews"));
                Assert.Equal(
                    0,
                    CounterValue(text, "backfiller_nntp_session_lease_to_article_command_seconds_count", "Giganews"));
                Assert.Equal(
                    0,
                    CounterValue(text, "backfiller_nntp_session_lease_release_tail_seconds_count", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Double_dispose_does_not_double_count_lease()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-lease-dbl.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var factory = new ScriptedNntpTransportFactory();
                NntpSessionPoolTests.EnqueueReadyServers(factory, count: 1);
                await using var pool = NntpSessionPoolTests.CreatePool(factory, max: 1);
                await pool.EnsureDesiredSessionsAsync(CancellationToken.None);

                var lease = await pool.AcquireAsync(CancellationToken.None);
                await lease.DisposeAsync();
                await lease.DisposeAsync();

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_session_lease_seconds_count", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Cancelled_download_after_command_still_observes_lease_metrics_via_retriever()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-lease-cancel.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var factory = new ScriptedNntpTransportFactory();
                var articleStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var blockArticle = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var server = new ScriptedNntpServer
                {
                    ArticleStarted = articleStarted,
                    BlockArticle = blockArticle,
                };
                factory.Enqueue(server);
                await using var pool = NntpSessionPoolTests.CreatePool(factory, max: 1);
                await pool.EnsureDesiredSessionsAsync(CancellationToken.None);

                await using (var lease = await pool.AcquireAsync(CancellationToken.None))
                {
                    using var cts = new CancellationTokenSource();
                    var download = lease.Session.DownloadArticleAsync("<id@example.invalid>", cts.Token);
                    await articleStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    cts.Cancel();
                    blockArticle.TrySetResult();
                    using var result = await download.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.True(
                        result.Kind is ArticleRetrievalKind.Cancelled or ArticleRetrievalKind.ProviderFailure,
                        $"unexpected kind {result.Kind}");
                    lease.MarkDownloadCompleted();
                }

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_session_lease_seconds_count", "Giganews"));
                Assert.Equal(
                    1,
                    CounterValue(text, "backfiller_nntp_session_lease_to_article_command_seconds_count", "Giganews"));
                Assert.Equal(
                    1,
                    CounterValue(text, "backfiller_nntp_session_lease_release_tail_seconds_count", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Payload_receive_histogram_uses_monotonic_start_not_zero()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-lease-payload.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var factory = new ScriptedNntpTransportFactory();
                var server = new ScriptedNntpServer();
                server.Respond(static _ => "220 0 <id@example.invalid> article follows\r\nFrom: a@b\r\n\r\nbody\r\n.\r\n");
                factory.Enqueue(server);
                await using var pool = NntpSessionPoolTests.CreatePool(factory, max: 1);
                await pool.EnsureDesiredSessionsAsync(CancellationToken.None);

                await using (var lease = await pool.AcquireAsync(CancellationToken.None))
                {
                    using var result = await lease.Session.DownloadArticleAsync(
                        "<id@example.invalid>",
                        CancellationToken.None);
                    Assert.Equal(ArticleRetrievalKind.ArticleRetrieved, result.Kind);
                    lease.MarkDownloadCompleted();
                }

                var text = await CollectAsync(metrics.Registry);
                var payloadSum = HistogramSum(text, "backfiller_nntp_article_payload_receive_seconds", "Giganews");
                Assert.True(payloadSum >= 0);
                Assert.True(payloadSum < 60, $"payload_receive sum {payloadSum} looks like a zero-timestamp bug");
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }

        private static double CounterValue(string text, string metricName, string backbone)
        {
            var pattern = new Regex(
                $@"^{Regex.Escape(metricName)}\{{[^}}]*backbone=""{Regex.Escape(backbone)}""[^}}]*\}} (?<v>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)\s*$",
                RegexOptions.Multiline | RegexOptions.CultureInvariant);
            var match = pattern.Match(text);
            return match.Success
                ? double.Parse(match.Groups["v"].Value, CultureInfo.InvariantCulture)
                : 0;
        }

        private static double HistogramSum(string text, string metricBaseName, string backbone)
        {
            return CounterValue(text, metricBaseName + "_sum", backbone);
        }
    }
}

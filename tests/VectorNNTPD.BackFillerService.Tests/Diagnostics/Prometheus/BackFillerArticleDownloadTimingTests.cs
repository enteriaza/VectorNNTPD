using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging.Abstractions;
using Prometheus;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// Exactly-once <c>backfiller_nntp_article_download_seconds</c> observation for every ARTICLE that starts a command.
    /// </summary>
    [Collection(nameof(BackFillerPrometheusInstrumentationTests))]
    public sealed class BackFillerArticleDownloadTimingTests
    {
        [Fact]
        public async Task Successful_220_observes_download_once()
        {
            await AssertDownloadCountAsync(
                "220 0 <id@example.invalid> article follows\r\nFrom: a@b\r\n\r\nbody\r\n.\r\n",
                ArticleRetrievalKind.ArticleRetrieved,
                expectedDownloadCount: 1,
                expectedCompletedCount: 1);
        }

        [Fact]
        public async Task Status_430_observes_download_once()
        {
            await AssertDownloadCountAsync(
                "430 No such article\r\n",
                ArticleRetrievalKind.ArticleNotFound,
                expectedDownloadCount: 1,
                expectedCompletedCount: 1);
        }

        [Fact]
        public async Task Status_451_observes_download_once()
        {
            await AssertDownloadCountAsync(
                "451 article unavailable\r\n",
                ArticleRetrievalKind.ArticleNotFound,
                expectedDownloadCount: 1,
                expectedCompletedCount: 1);
        }

        [Fact]
        public async Task Negative_other_status_observes_download_once()
        {
            await AssertDownloadCountAsync(
                "500 Command not recognized\r\n",
                ArticleRetrievalKind.ProviderFailure,
                expectedDownloadCount: 1,
                expectedCompletedCount: 0);
        }

        [Fact]
        public async Task Empty_status_observes_download_once()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-dl-empty.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var server = new ScriptedNntpServer
                {
                    CompleteAfterResponse = true,
                };
                server.Respond(static _ => string.Empty);
                await using var session = await ConnectArticleSessionAsync(server);
                using var result = await session.DownloadArticleAsync("<id@example.invalid>", CancellationToken.None);
                Assert.Equal(ArticleRetrievalKind.ProviderFailure, result.Kind);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_article_download_seconds_count", "Giganews"));
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_article_completed_total", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Timeout_after_command_observes_download_once()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-dl-timeout.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var server = new ScriptedNntpServer();
                server.Respond(static _ => "220 follows\r\nFrom: a@b\r\n\r\nbody\r\n.\r\n");
                await using var session = await ConnectArticleSessionAsync(
                    server,
                    commandTimeout: TimeSpan.FromMilliseconds(200));
                var statusHold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var statusCopied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                server.HoldStatusLineReturn = statusHold;
                server.StatusLineCopied = statusCopied;
                server.ObserveCommandHoldCancellation = true;
                try
                {
                    var download = session.DownloadArticleAsync("<id@example.invalid>", CancellationToken.None);
                    await statusCopied.Task.WaitAsync(TimeSpan.FromSeconds(5));
                    using var result = await download.WaitAsync(TimeSpan.FromSeconds(5));
                    Assert.Equal(ArticleRetrievalKind.ProviderFailure, result.Kind);
                }
                finally
                {
                    statusHold.TrySetResult();
                }

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_article_download_seconds_count", "Giganews"));
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_article_completed_total", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Connection_loss_after_command_observes_download_once()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-dl-loss.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var articleStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var blockArticle = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var server = new ScriptedNntpServer
                {
                    ArticleStarted = articleStarted,
                    BlockArticle = blockArticle,
                };
                await using var session = await ConnectArticleSessionAsync(server);
                var download = session.DownloadArticleAsync("<id@example.invalid>", CancellationToken.None);
                await articleStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
                await session.DisposeAsync();
                using var result = await download.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(ArticleRetrievalKind.ProviderFailure, result.Kind);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_article_download_seconds_count", "Giganews"));
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_article_completed_total", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Command_never_started_does_not_observe_download()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-dl-nostart.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var factory = new ScriptedNntpTransportFactory();
                var session = new NntpProviderSession(
                    new BackFillerProviderDefinition("Giganews", "127.0.0.1", 119, false, null, null, 0, 1),
                    NntpSessionOptions.Default with
                    {
                        CommandTimeout = TimeSpan.FromSeconds(2),
                        ReceiveTimeout = TimeSpan.FromSeconds(2),
                        ConnectTimeout = TimeSpan.FromSeconds(2),
                    },
                    NullLogger.Instance);
                await using (session)
                {
                    // Never connected → not reusable → ARTICLE command never prepared.
                    using var result = await session.DownloadArticleAsync("<id@example.invalid>", CancellationToken.None);
                    Assert.Equal(ArticleRetrievalKind.ProviderFailure, result.Kind);
                }

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_article_download_seconds_count", "Giganews"));
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_article_completed_total", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        private static async Task AssertDownloadCountAsync(
            string response,
            ArticleRetrievalKind expectedKind,
            int expectedDownloadCount,
            int expectedCompletedCount)
        {
            using var metrics = new BackFillerPrometheusMetrics($"backfiller-dl-{expectedKind}.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var server = new ScriptedNntpServer();
                server.Respond(_ => response);
                await using var session = await ConnectArticleSessionAsync(server);
                using var result = await session.DownloadArticleAsync("<id@example.invalid>", CancellationToken.None);
                Assert.Equal(expectedKind, result.Kind);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(
                    expectedDownloadCount,
                    CounterValue(text, "backfiller_nntp_article_download_seconds_count", "Giganews"));
                Assert.Equal(
                    expectedCompletedCount,
                    CounterValue(text, "backfiller_nntp_article_completed_total", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        private static async Task<NntpProviderSession> ConnectArticleSessionAsync(
            ScriptedNntpServer server,
            TimeSpan? commandTimeout = null)
        {
            var factory = new ScriptedNntpTransportFactory();
            factory.Enqueue(server);
            var session = new NntpProviderSession(
                new BackFillerProviderDefinition("Giganews", "127.0.0.1", 119, false, null, null, 0, 1),
                NntpSessionOptions.Default with
                {
                    CommandTimeout = commandTimeout ?? TimeSpan.FromSeconds(2),
                    ReceiveTimeout = TimeSpan.FromSeconds(2),
                    ConnectTimeout = TimeSpan.FromSeconds(2),
                },
                NullLogger.Instance);
            Assert.Null(await session.ConnectAsync(factory, CancellationToken.None));
            return session;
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
    }
}

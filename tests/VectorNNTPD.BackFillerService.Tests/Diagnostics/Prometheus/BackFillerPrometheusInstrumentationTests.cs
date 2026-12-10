using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging.Abstractions;
using Prometheus;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.Nntp;
using VectorNNTPD.BackFillerService.Tests.Retention;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// Serializes ambient <see cref="BackFillerPrometheusMetrics.Install"/> tests so parallel cases cannot clear each other.
    /// </summary>
    [CollectionDefinition(nameof(BackFillerPrometheusInstrumentationTests), DisableParallelization = true)]
    public sealed class BackFillerPrometheusInstrumentationTestsCollection
    {
    }

    /// <summary>Verifies previously unwired Prometheus counters/histograms observe real production events.</summary>
    [Collection(nameof(BackFillerPrometheusInstrumentationTests))]
    public sealed class BackFillerPrometheusInstrumentationTests
    {
        private static readonly DateTimeOffset Start = new(2026, 12, 10, 12, 0, 0, TimeSpan.Zero);

        [Fact]
        public async Task Session_connect_success_reconnect_and_retirement_are_recorded()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-instr-01.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var factory = new ScriptedNntpTransportFactory();
                NntpSessionPoolTests.EnqueueReadyServers(factory, count: 2);
                await using var pool = NntpSessionPoolTests.CreatePool(factory, max: 1, keepAliveSeconds: 0);
                await pool.EnsureDesiredSessionsAsync(CancellationToken.None);

                var afterFill = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(afterFill, "backfiller_nntp_session_connect_seconds_count", "Giganews"));
                Assert.Equal(0, CounterValue(afterFill, "backfiller_nntp_session_reconnects_total", "Giganews"));

                await using (var lease = await pool.AcquireAsync(CancellationToken.None))
                {
                    lease.Retire();
                }

                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => pool.ActiveSessionCount >= 1 && factory.ConnectAttempts.Count >= 2,
                    TimeSpan.FromSeconds(5));

                var text = await CollectAsync(metrics.Registry);
                Assert.True(CounterValue(text, "backfiller_nntp_session_connect_seconds_count", "Giganews") >= 2);
                Assert.True(CounterValue(text, "backfiller_nntp_session_reconnects_total", "Giganews") >= 1);
                Assert.True(CounterValue(text, "backfiller_nntp_session_retirements_total", "Giganews") >= 1);
                Assert.Contains("instance=\"backfiller-instr-01.test\"", text, StringComparison.Ordinal);
                Assert.DoesNotContain("connection_id", text, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Session_connect_failure_increments_failure_counter()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-instr-02.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var factory = new ScriptedNntpTransportFactory();
                await using var pool = NntpSessionPoolTests.CreatePool(factory, max: 1, keepAliveSeconds: 0);
                await pool.EnsureDesiredSessionsAsync(CancellationToken.None);

                var text = await CollectAsync(metrics.Registry);
                Assert.True(CounterValue(text, "backfiller_nntp_session_connect_failures_total", "Giganews") >= 1);
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_session_connect_seconds_count", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Retention_expiry_observes_lifetime_and_does_not_count_eviction()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-instr-03.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var clock = new ManualTimeProvider(Start);
                await using var authority = ArticleRetentionAuthorityTests.Create(
                    clock,
                    maxBytes: 1024 * 1024,
                    ttl: TimeSpan.FromSeconds(5));

                var first = RetentionTestArticles.Create("<expiry@example.test>");
                Assert.Equal(
                    ArticleRetentionKind.Retained,
                    authority.RetainCanonical(
                        first.MessageId,
                        first.RequestId,
                        first.Record,
                        first.SelectedDateHeaderName,
                        backbone: "Giganews").Kind);

                clock.Advance(TimeSpan.FromSeconds(6));
                Assert.True(authority.SweepExpired() > 0);

                var text = await CollectAsync(metrics.Registry);
                Assert.True(ProcessCounterValue(text, "backfiller_retention_expiries_total") >= 1);
                Assert.Equal(0, ProcessCounterValue(text, "backfiller_retention_evictions_total"));
                Assert.Equal(1, CounterValue(text, "backfiller_article_work_retention_seconds_count", "Giganews"));
                Assert.DoesNotContain("message_id", text, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Retention_fifo_eviction_increments_eviction_not_expiry()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-instr-04.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var one = RetentionTestArticles.Create("<one@example.test>", "11111\r\n");
                var two = RetentionTestArticles.Create("<two@example.test>", "22222\r\n");
                var three = RetentionTestArticles.Create("<three@example.test>", "333\r\n");
                var maxBytes = one.Record.ArtSize + two.Record.ArtSize;
                var clock = new ManualTimeProvider(Start);
                await using var authority = ArticleRetentionAuthorityTests.Create(
                    clock,
                    maxBytes: maxBytes,
                    ttl: TimeSpan.FromSeconds(60));

                Assert.Equal(
                    ArticleRetentionKind.Retained,
                    authority.RetainCanonical(
                        one.MessageId,
                        one.RequestId,
                        one.Record,
                        one.SelectedDateHeaderName,
                        backbone: "Eweka").Kind);
                Assert.Equal(
                    ArticleRetentionKind.Retained,
                    authority.RetainCanonical(
                        two.MessageId,
                        two.RequestId,
                        two.Record,
                        two.SelectedDateHeaderName,
                        backbone: "Eweka").Kind);
                Assert.True(authority.TryCancelPendingRequest(one.RequestId));

                Assert.Equal(
                    ArticleRetentionKind.Retained,
                    authority.RetainCanonical(
                        three.MessageId,
                        three.RequestId,
                        three.Record,
                        three.SelectedDateHeaderName,
                        backbone: "Eweka").Kind);

                var text = await CollectAsync(metrics.Registry);
                Assert.True(ProcessCounterValue(text, "backfiller_retention_evictions_total") >= 1);
                Assert.Equal(0, ProcessCounterValue(text, "backfiller_retention_expiries_total"));
                Assert.True(CounterValue(text, "backfiller_article_work_retention_seconds_count", "Eweka") >= 1);
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Handler_duration_is_observed_exactly_once_on_cancel_and_success()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-instr-05.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var cancelledRetriever = new RecordingRetriever(
                    (_, _, _, _) => Task.FromResult(
                        ArticleRetrievalResult.Failed(
                            ArticleRetrievalKind.Cancelled,
                            statusCode: null,
                            "cancelled",
                            sessionReusable: false)));
                var retention = new RecordingRetention();
                var cancelledHandler = new ProviderArticleWorkHandler(cancelledRetriever, retention);

                using var cts = new CancellationTokenSource();
                cts.Cancel();
                var cancelled = await cancelledHandler.HandleAsync(Item("Giganews"), cts.Token);
                Assert.Equal(ArticleWorkOutcome.Cancelled, cancelled.Outcome);

                var afterCancel = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(afterCancel, "backfiller_article_work_handler_seconds_count", "Giganews"));

                var successRetriever = new RecordingRetriever(
                    (item, _, consumePayload, _) =>
                    {
                        var payload = ArticleWorkTestArticles.Valid(item.Request.MessageId);
                        _ = consumePayload(payload);
                        return Task.FromResult(ArticleRetrievalResult.Retrieved(220, "follows"));
                    });
                var successRetention = new RecordingRetention { ResultKind = ArticleRetentionKind.Retained };
                var successHandler = new ProviderArticleWorkHandler(successRetriever, successRetention);
                var success = await successHandler.HandleAsync(Item("Giganews"), CancellationToken.None);
                Assert.Equal(ArticleWorkOutcome.Success, success.Outcome);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(2, CounterValue(text, "backfiller_article_work_handler_seconds_count", "Giganews"));
                Assert.DoesNotContain("request_id", text, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Metrics_remain_inert_when_prometheus_is_uninstalled()
        {
            BackFillerPrometheusMetrics.Install(null);
            var clock = new ManualTimeProvider(Start);
            await using var authority = ArticleRetentionAuthorityTests.Create(clock, maxBytes: 1024);
            var prepared = RetentionTestArticles.Create("<inert@example.test>");
            Assert.Equal(
                ArticleRetentionKind.Retained,
                authority.RetainCanonical(
                    prepared.MessageId,
                    prepared.RequestId,
                    prepared.Record,
                    prepared.SelectedDateHeaderName,
                    backbone: "Giganews").Kind);
            clock.Advance(TimeSpan.FromSeconds(30));
            _ = authority.SweepExpired();

            var handler = new ProviderArticleWorkHandler(
                new RecordingRetriever(
                    (_, _, _, _) => Task.FromResult(
                        ArticleRetrievalResult.Failed(
                            ArticleRetrievalKind.Cancelled,
                            statusCode: null,
                            "cancelled",
                            sessionReusable: false))),
                new RecordingRetention());
            using var cts = new CancellationTokenSource();
            cts.Cancel();
            _ = await handler.HandleAsync(Item("Giganews"), cts.Token);
        }

        private static ArticleWorkItem Item(string backbone)
        {
            var channel = new FakeBackFillerRabbitMqChannel(1);
            return new ArticleWorkItem(
                new ArticleWorkRequest(1, Guid.NewGuid(), "<instr@test>", backbone),
                "corr",
                "reply",
                new ArticleWorkSettlementLease(channel, 1, 1));
        }

        private static double CounterValue(string text, string metricName, string backbone)
        {
            var pattern = new Regex(
                $@"^{Regex.Escape(metricName)}\{{[^}}]*backbone=""{Regex.Escape(backbone)}""[^}}]*\}} (?<v>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)\s*$",
                RegexOptions.Multiline | RegexOptions.CultureInvariant);
            var match = pattern.Match(text);
            if (!match.Success)
            {
                return 0;
            }

            return double.Parse(match.Groups["v"].Value, CultureInfo.InvariantCulture);
        }

        private static double ProcessCounterValue(string text, string metricName)
        {
            var pattern = new Regex(
                $@"^{Regex.Escape(metricName)}\{{[^}}]*\}} (?<v>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)\s*$",
                RegexOptions.Multiline | RegexOptions.CultureInvariant);
            var match = pattern.Match(text);
            if (!match.Success)
            {
                return 0;
            }

            return double.Parse(match.Groups["v"].Value, CultureInfo.InvariantCulture);
        }

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }

        private sealed class RecordingRetriever : INntpArticleRetriever
        {
            private readonly Func<
                ArticleWorkItem,
                int,
                Func<ReadOnlyMemory<byte>, ArticleRecordCreateResult>,
                CancellationToken,
                Task<ArticleRetrievalResult>> _handler;

            public RecordingRetriever(
                Func<
                    ArticleWorkItem,
                    int,
                    Func<ReadOnlyMemory<byte>, ArticleRecordCreateResult>,
                    CancellationToken,
                    Task<ArticleRetrievalResult>> handler)
            {
                _handler = handler;
            }

            public Task<ArticleRetrievalResult> RetrieveAsync(
                ArticleWorkItem item,
                int maxArticleBytes,
                Func<ReadOnlyMemory<byte>, ArticleRecordCreateResult> consumePayload,
                CancellationToken cancellationToken) =>
                _handler(item, maxArticleBytes, consumePayload, cancellationToken);
        }

        private sealed class RecordingRetention : IArticleRetentionAuthority
        {
            public ArticleRetentionKind ResultKind { get; init; } = ArticleRetentionKind.ShuttingDown;

            public TimeSpan SweepInterval => TimeSpan.FromSeconds(1);

            public long RetainedPayloadBytes => 0;

            public long ClaimHeldPayloadBytes => 0;

            public int RetainedCount => 0;

            public ArticleRetentionResult RetainCanonical(
                string messageId,
                Guid requestId,
                ArticleRecord record,
                NntpArticleHeaderName selectedDateHeaderName,
                string? endpointFqdn = null,
                string? backbone = null) =>
                new(
                    ResultKind,
                    null,
                    ResultKind == ArticleRetentionKind.Retained ? endpointFqdn ?? "backfiller.test" : null,
                    ResultKind == ArticleRetentionKind.Retained ? 563 : null,
                    0,
                    0);

            public ArticleDeliveryClaimResult TryClaimForDelivery(ReadOnlySpan<byte> messageIdOctets) =>
                ArticleDeliveryClaimResult.NotFound();

            public bool TryCancelPendingRequest(Guid requestId) => false;

            public bool TryActivateClientAvailability(Guid requestId) => false;

            public long SweepExpired() => 0;

            public void BeginShutdown()
            {
            }
        }
    }
}

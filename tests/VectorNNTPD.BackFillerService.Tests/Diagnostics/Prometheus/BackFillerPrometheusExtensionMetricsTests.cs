using System.Globalization;
using System.Net;
using System.Text;
using System.Text.RegularExpressions;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Prometheus;
using RabbitMQ.Client;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.BackFillerService.ArticleWork;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;
using VectorNNTPD.BackFillerService.Nntp;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.Nntp;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>Focused coverage for delivery/recovery/queueing/exporter extension metrics.</summary>
    [Collection(nameof(BackFillerPrometheusInstrumentationTests))]
    public sealed class BackFillerPrometheusExtensionMetricsTests
    {
        [Fact]
        public async Task Redelivery_queue_wait_and_processing_failure_are_recorded_once()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-01.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var published = DateTimeOffset.UtcNow.AddSeconds(-12);
                var delivery = ArticleWorkTestDeliveries.Create(
                    ArticleWorkTestDeliveries.CanonicalRequestJson,
                    deliveryCount: 1) with
                {
                    Redelivered = true,
                    Timestamp = published,
                };

                var handler = new ControllableArticleWorkHandler
                {
                    Outcome = ArticleWorkOutcome.ProviderFailure,
                    Error = "upstream",
                };
                var publisher = new RecordingArticleWorkResponsePublisher { CompletesSuccessPublication = true };
                var pipeline = new ArticleWorkDeliveryPipeline(
                    handler,
                    publisher,
                    maxPayloadBytes: 64 * 1024,
                    deliveryLimit: 10,
                    treatMissingRedeliveryCountAsExhausted: true,
                    logger: NullLogger.Instance);

                var channel = new FakeBackFillerRabbitMqChannel(1);
                var outcome = await pipeline.ProcessAsync(
                    delivery,
                    "Giganews",
                    channel,
                    static () => true,
                    CancellationToken.None);

                Assert.Equal(ArticleWorkOutcome.ProviderFailure, outcome);
                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_rabbitmq_redeliveries_total", "Giganews"));
                Assert.Equal(1, CounterValue(text, "backfiller_article_work_queue_wait_seconds_count", "Giganews"));
                Assert.Equal(1, CounterValue(text, "backfiller_article_work_processing_failures_total", "Giganews"));
                Assert.Equal(1, CounterValue(text, "backfiller_article_work_outcomes_total", "Giganews", "outcome=\"failed\""));
                Assert.DoesNotContain("message_id", text, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Missing_timestamp_skips_queue_wait_observation()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-02.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var delivery = ArticleWorkTestDeliveries.Canonical() with { Timestamp = null, Redelivered = false };
                var handler = new ControllableArticleWorkHandler
                {
                    Outcome = ArticleWorkOutcome.ArticleNotFound,
                    Error = "missing",
                };
                var pipeline = new ArticleWorkDeliveryPipeline(
                    handler,
                    new RecordingArticleWorkResponsePublisher { CompletesSuccessPublication = true },
                    maxPayloadBytes: 64 * 1024,
                    deliveryLimit: 10,
                    treatMissingRedeliveryCountAsExhausted: true,
                    logger: NullLogger.Instance);

                var outcome = await pipeline.ProcessAsync(
                    delivery,
                    "Giganews",
                    new FakeBackFillerRabbitMqChannel(1),
                    static () => true,
                    CancellationToken.None);
                Assert.Equal(ArticleWorkOutcome.ArticleNotFound, outcome);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(0, CounterValue(text, "backfiller_article_work_queue_wait_seconds_count", "Giganews"));
                Assert.Equal(0, CounterValue(text, "backfiller_article_work_processing_failures_total", "Giganews"));
                Assert.Contains("outcome=\"not_found\"", text, StringComparison.Ordinal);
                Assert.Equal(1, CounterValue(text, "backfiller_article_work_outcomes_total", "Giganews", "outcome=\"not_found\""));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Negative_queue_wait_from_clock_skew_is_clamped_to_zero()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-03.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var delivery = ArticleWorkTestDeliveries.Canonical() with
                {
                    Timestamp = DateTimeOffset.UtcNow.AddMinutes(5),
                };
                var pipeline = new ArticleWorkDeliveryPipeline(
                    new ControllableArticleWorkHandler
                    {
                        Outcome = ArticleWorkOutcome.Cancelled,
                        Error = null,
                    },
                    new RecordingArticleWorkResponsePublisher { CompletesSuccessPublication = true },
                    maxPayloadBytes: 64 * 1024,
                    deliveryLimit: 10,
                    treatMissingRedeliveryCountAsExhausted: true,
                    logger: NullLogger.Instance);

                using var cts = new CancellationTokenSource();
                cts.Cancel();
                _ = await pipeline.ProcessAsync(
                    delivery,
                    "Giganews",
                    new FakeBackFillerRabbitMqChannel(1),
                    static () => true,
                    cts.Token);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_article_work_queue_wait_seconds_count", "Giganews"));
                Assert.Contains("backfiller_article_work_queue_wait_seconds_sum{", text, StringComparison.Ordinal);
                // Sum should be ~0 after clamp (allow tiny float noise).
                Assert.True(HistogramSum(text, "backfiller_article_work_queue_wait_seconds", "Giganews") < 0.001);
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Immediate_acquire_does_not_increment_wait_counter()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-04.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var factory = new ScriptedNntpTransportFactory();
                NntpSessionPoolTests.EnqueueReadyServers(factory, count: 1);
                await using var pool = NntpSessionPoolTests.CreatePool(factory, max: 1, keepAliveSeconds: 0);
                await pool.EnsureDesiredSessionsAsync(CancellationToken.None);

                await using (var lease = await pool.AcquireAsync(CancellationToken.None))
                {
                    Assert.Equal(NntpSessionState.Ready, lease.Session.State);
                }

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_session_acquire_waits_total", "Giganews"));
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_session_acquire_seconds_count", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Acquire_wait_increments_once_when_permit_is_contended()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-05.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var factory = new ScriptedNntpTransportFactory();
                NntpSessionPoolTests.EnqueueReadyServers(factory, count: 1);
                await using var pool = NntpSessionPoolTests.CreatePool(factory, max: 1, keepAliveSeconds: 0);
                await pool.EnsureDesiredSessionsAsync(CancellationToken.None);

                var first = await pool.AcquireAsync(CancellationToken.None);
                var pending = pool.AcquireAsync(CancellationToken.None);
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => pool.PermitWaiterCount >= 1,
                    TimeSpan.FromSeconds(5));

                await first.DisposeAsync();
                await using var second = await pending;

                var text = await CollectAsync(metrics.Registry);
                Assert.True(CounterValue(text, "backfiller_nntp_session_acquire_waits_total", "Giganews") >= 1);
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Exporter_records_push_success_and_updates_last_success_timestamp()
        {
            var handler = new StubPushHandler(HttpStatusCode.OK);
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-10T18:00:00Z"));
            await using var context = await CreateExporterContextAsync(
                prometheusUrl: "http://127.0.0.1:9091/metrics",
                clock,
                handler);
            await context.Exporter.StartAsync(CancellationToken.None);
            try
            {
                context.Exporter.ReconcileExporter();
                Assert.NotNull(context.Exporter.ActiveEndpoint);
                Assert.Equal(0, ProcessGaugeValue(await CollectAsync(context.Metrics.Registry), "backfiller_prometheus_last_success_timestamp_seconds"));

                await context.Exporter.PushOnceForTestsAsync();

                var text = await CollectAsync(context.Metrics.Registry);
                Assert.Equal(1, ProcessCounterValue(text, "backfiller_prometheus_push_successes_total"));
                Assert.Equal(0, ProcessCounterValue(text, "backfiller_prometheus_push_failures_total"));
                Assert.Equal(
                    clock.GetUtcNow().ToUnixTimeSeconds(),
                    ProcessGaugeValue(text, "backfiller_prometheus_last_success_timestamp_seconds"));
                Assert.True(handler.RequestCount >= 1);
            }
            finally
            {
                await context.Exporter.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public async Task Exporter_records_push_failure_without_updating_last_success()
        {
            var handler = new StubPushHandler(HttpStatusCode.BadGateway);
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-10T18:00:00Z"));
            await using var context = await CreateExporterContextAsync(
                prometheusUrl: "http://127.0.0.1:9091/metrics",
                clock,
                handler);
            await context.Exporter.StartAsync(CancellationToken.None);
            try
            {
                context.Exporter.ReconcileExporter();
                await context.Exporter.PushOnceForTestsAsync();

                var text = await CollectAsync(context.Metrics.Registry);
                Assert.Equal(0, ProcessCounterValue(text, "backfiller_prometheus_push_successes_total"));
                Assert.Equal(1, ProcessCounterValue(text, "backfiller_prometheus_push_failures_total"));
                Assert.Equal(0, ProcessGaugeValue(text, "backfiller_prometheus_last_success_timestamp_seconds"));
            }
            finally
            {
                await context.Exporter.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public async Task Exporter_disabled_leaves_push_counters_at_zero()
        {
            await using var context = await CreateExporterContextAsync(prometheusUrl: null, TimeProvider.System);
            await context.Exporter.StartAsync(CancellationToken.None);
            try
            {
                context.Exporter.ReconcileExporter();
                Assert.Null(context.Exporter.ActiveEndpoint);
                var text = await CollectAsync(context.Metrics.Registry);
                Assert.Equal(0, ProcessCounterValue(text, "backfiller_prometheus_push_successes_total"));
                Assert.Equal(0, ProcessCounterValue(text, "backfiller_prometheus_push_failures_total"));
                Assert.Equal(0, ProcessGaugeValue(text, "backfiller_prometheus_last_success_timestamp_seconds"));
            }
            finally
            {
                await context.Exporter.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public void Article_status_classes_are_bounded()
        {
            Assert.Equal("follows", BackFillerPrometheusArticleStatusClasses.Follows);
            Assert.Equal("not_found", BackFillerPrometheusArticleStatusClasses.NotFound);
            Assert.Equal("other", BackFillerPrometheusArticleStatusClasses.Other);
        }

        [Fact]
        public async Task First_delivery_does_not_count_redelivery()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-06.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var delivery = ArticleWorkTestDeliveries.Canonical() with { Redelivered = false };
                var pipeline = new ArticleWorkDeliveryPipeline(
                    new ControllableArticleWorkHandler
                    {
                        Outcome = ArticleWorkOutcome.Success,
                        Error = null,
                    },
                    new RecordingArticleWorkResponsePublisher { CompletesSuccessPublication = true },
                    maxPayloadBytes: 64 * 1024,
                    deliveryLimit: 10,
                    treatMissingRedeliveryCountAsExhausted: true,
                    logger: NullLogger.Instance);

                _ = await pipeline.ProcessAsync(
                    delivery,
                    "Giganews",
                    new FakeBackFillerRabbitMqChannel(1),
                    static () => true,
                    CancellationToken.None);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(0, CounterValue(text, "backfiller_rabbitmq_redeliveries_total", "Giganews"));
                Assert.Equal(1, CounterValue(text, "backfiller_rabbitmq_local_deliveries_total", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Settlement_ack_failure_increments_once()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-07.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var channel = new FakeBackFillerRabbitMqChannel(1)
                {
                    AckException = new InvalidOperationException("ack boom"),
                };
                var pipeline = new ArticleWorkDeliveryPipeline(
                    new ControllableArticleWorkHandler { Outcome = ArticleWorkOutcome.Success, Error = null },
                    new RecordingArticleWorkResponsePublisher { CompletesSuccessPublication = true },
                    maxPayloadBytes: 64 * 1024,
                    deliveryLimit: 10,
                    treatMissingRedeliveryCountAsExhausted: true,
                    logger: NullLogger.Instance);

                _ = await pipeline.ProcessAsync(
                    ArticleWorkTestDeliveries.Canonical(),
                    "Giganews",
                    channel,
                    static () => true,
                    CancellationToken.None);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_rabbitmq_settlement_failures_total", "Giganews"));
                Assert.Equal(0, CounterValue(text, "backfiller_rabbitmq_local_acks_total", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Settlement_nack_failure_increments_once()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-08.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var channel = new FakeBackFillerRabbitMqChannel(1)
                {
                    NackException = new InvalidOperationException("nack boom"),
                };
                var pipeline = new ArticleWorkDeliveryPipeline(
                    new ControllableArticleWorkHandler
                    {
                        Outcome = ArticleWorkOutcome.Cancelled,
                        Error = null,
                    },
                    new RecordingArticleWorkResponsePublisher { CompletesSuccessPublication = true },
                    maxPayloadBytes: 64 * 1024,
                    deliveryLimit: 10,
                    treatMissingRedeliveryCountAsExhausted: true,
                    logger: NullLogger.Instance);

                using var cts = new CancellationTokenSource();
                cts.Cancel();
                _ = await pipeline.ProcessAsync(
                    ArticleWorkTestDeliveries.Create(
                        ArticleWorkTestDeliveries.CanonicalRequestJson,
                        deliveryCount: 1),
                    "Giganews",
                    channel,
                    static () => true,
                    cts.Token);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_rabbitmq_settlement_failures_total", "Giganews"));
                Assert.Equal(0, CounterValue(text, "backfiller_rabbitmq_local_requeues_total", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Rabbitmq_recovery_counters_are_exactly_once_and_scoped()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-09.test");
            metrics.RecordRabbitMqChannelRecovery("Giganews");
            metrics.RecordRabbitMqChannelRecovery("Giganews");
            metrics.RecordRabbitMqChannelRecovery("Eweka");
            metrics.RecordRabbitMqConnectionRecovery();
            metrics.RecordRabbitMqConnectionRecovery();

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(2, CounterValue(text, "backfiller_rabbitmq_channel_recoveries_total", "Giganews"));
            Assert.Equal(1, CounterValue(text, "backfiller_rabbitmq_channel_recoveries_total", "Eweka"));
            Assert.Equal(2, ProcessCounterValue(text, "backfiller_rabbitmq_connection_recoveries_total"));
            Assert.Contains("instance=\"backfiller-ext-09.test\"", text, StringComparison.Ordinal);
            Assert.DoesNotMatch(
                @"backfiller_rabbitmq_connection_recoveries_total\{[^}]*backbone=",
                text);
        }

        [Fact]
        public async Task Article_430_increments_not_found_once_and_status_not_found()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-10a.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var missing = new ScriptedNntpServer();
                missing.Respond(static _ => "430 No such article\r\n");
                await using var session = await ConnectArticleSessionAsync(missing);
                using var result = await session.DownloadArticleAsync("<id@example.invalid>", CancellationToken.None);
                Assert.Equal(ArticleRetrievalKind.ArticleNotFound, result.Kind);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_article_not_found_total", "Giganews"));
                Assert.Equal(
                    1,
                    CounterValue(text, "backfiller_nntp_article_status_total", "Giganews", "status_class=\"not_found\""));
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_errors_total", "Giganews", "error_category=\"protocol\""));
                // ARTICLE metrics only; no Article Work pipeline outcome for a bare session download.
                Assert.Equal(0, CounterValue(text, "backfiller_article_work_outcomes_total", "Giganews", "outcome=\"not_found\""));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Article_451_is_protocol_other_not_not_found_metric()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-10b.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var unavailable = new ScriptedNntpServer();
                unavailable.Respond(static _ => "451 article unavailable\r\n");
                await using var session = await ConnectArticleSessionAsync(unavailable);
                using var result = await session.DownloadArticleAsync("<id@example.invalid>", CancellationToken.None);
                Assert.Equal(ArticleRetrievalKind.ArticleNotFound, result.Kind);
                Assert.Equal(NntpStatusCode.ArticleUnavailable, result.StatusCode);

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_article_not_found_total", "Giganews"));
                Assert.Equal(
                    0,
                    CounterValue(text, "backfiller_nntp_article_status_total", "Giganews", "status_class=\"not_found\""));
                Assert.Equal(
                    1,
                    CounterValue(text, "backfiller_nntp_article_status_total", "Giganews", "status_class=\"other\""));
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_errors_total", "Giganews", "error_category=\"protocol\""));
                Assert.Equal(0, CounterValue(text, "backfiller_article_work_outcomes_total", "Giganews", "outcome=\"not_found\""));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Article_follows_and_other_status_classes_remain_bounded()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-10c.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var follows = new ScriptedNntpServer();
                follows.Respond(static _ => "220 0 <id@example.invalid> article follows\r\nFrom: a@b\r\n\r\nbody\r\n.\r\n");
                await using (var session = await ConnectArticleSessionAsync(follows))
                {
                    using var result = await session.DownloadArticleAsync("<id@example.invalid>", CancellationToken.None);
                    Assert.Equal(ArticleRetrievalKind.ArticleRetrieved, result.Kind);
                }

                var other = new ScriptedNntpServer();
                other.Respond(static _ => "500 Command not recognized\r\n");
                await using (var session = await ConnectArticleSessionAsync(other))
                {
                    using var result = await session.DownloadArticleAsync("<id@example.invalid>", CancellationToken.None);
                    Assert.Equal(ArticleRetrievalKind.ProviderFailure, result.Kind);
                }

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(0, CounterValue(text, "backfiller_nntp_article_not_found_total", "Giganews"));
                Assert.Equal(
                    1,
                    CounterValue(text, "backfiller_nntp_article_status_total", "Giganews", "status_class=\"follows\""));
                Assert.Equal(
                    1,
                    CounterValue(text, "backfiller_nntp_article_status_total", "Giganews", "status_class=\"other\""));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Article_timeout_increments_once_and_caller_cancel_does_not()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-11.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var timeoutServer = new ScriptedNntpServer();
                timeoutServer.Respond(static _ => "220 follows\r\nFrom: a@b\r\n\r\nbody\r\n.\r\n");
                await using (var session = await ConnectArticleSessionAsync(
                                 timeoutServer,
                                 commandTimeout: TimeSpan.FromMilliseconds(200)))
                {
                    var statusHold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var statusCopied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    timeoutServer.HoldStatusLineReturn = statusHold;
                    timeoutServer.StatusLineCopied = statusCopied;
                    timeoutServer.ObserveCommandHoldCancellation = true;
                    try
                    {
                        var download = session.DownloadArticleAsync("<id@example.invalid>", CancellationToken.None);
                        await statusCopied.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        using var result = await download.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Equal(ArticleRetrievalKind.ProviderFailure, result.Kind);
                        Assert.Equal("ARTICLE timed out.", result.Reason);
                    }
                    finally
                    {
                        statusHold.TrySetResult();
                    }
                }

                var cancelServer = new ScriptedNntpServer();
                cancelServer.Respond(static _ => "430 No such article\r\n");
                await using (var session = await ConnectArticleSessionAsync(cancelServer))
                {
                    var statusHold = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    var statusCopied = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                    cancelServer.HoldStatusLineReturn = statusHold;
                    cancelServer.StatusLineCopied = statusCopied;
                    cancelServer.ObserveCommandHoldCancellation = true;
                    using var caller = new CancellationTokenSource();
                    try
                    {
                        var download = session.DownloadArticleAsync("<id@example.invalid>", caller.Token);
                        await statusCopied.Task.WaitAsync(TimeSpan.FromSeconds(5));
                        caller.Cancel();
                        using var result = await download.WaitAsync(TimeSpan.FromSeconds(5));
                        Assert.Equal(ArticleRetrievalKind.Cancelled, result.Kind);
                    }
                    finally
                    {
                        statusHold.TrySetResult();
                    }
                }

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_article_timeouts_total", "Giganews"));
                Assert.True(CounterValue(text, "backfiller_nntp_errors_total", "Giganews", "error_category=\"timeout\"") >= 1);
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Acquire_cancel_during_wait_increments_wait_once()
        {
            using var metrics = new BackFillerPrometheusMetrics("backfiller-ext-12.test");
            BackFillerPrometheusMetrics.Install(metrics);
            try
            {
                var factory = new ScriptedNntpTransportFactory();
                NntpSessionPoolTests.EnqueueReadyServers(factory, count: 1);
                await using var pool = NntpSessionPoolTests.CreatePool(factory, max: 1, keepAliveSeconds: 0);
                await pool.EnsureDesiredSessionsAsync(CancellationToken.None);

                await using var held = await pool.AcquireAsync(CancellationToken.None);
                using var caller = new CancellationTokenSource();
                var waiting = pool.AcquireAsync(caller.Token);
                await ArticleWorkTestDeliveries.WaitUntilAsync(
                    () => pool.PermitWaiterCount >= 1,
                    TimeSpan.FromSeconds(5));
                caller.Cancel();
                await Assert.ThrowsAnyAsync<OperationCanceledException>(() => waiting.WaitAsync(TimeSpan.FromSeconds(5)));

                var text = await CollectAsync(metrics.Registry);
                Assert.Equal(1, CounterValue(text, "backfiller_nntp_session_acquire_waits_total", "Giganews"));
            }
            finally
            {
                BackFillerPrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Exporter_recovers_after_failed_push()
        {
            var handler = new SequencePushHandler(HttpStatusCode.BadGateway, HttpStatusCode.OK);
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-10T18:00:00Z"));
            await using var context = await CreateExporterContextAsync(
                prometheusUrl: "http://127.0.0.1:9091/metrics",
                clock,
                handler);
            await context.Exporter.StartAsync(CancellationToken.None);
            try
            {
                context.Exporter.ReconcileExporter();
                await context.Exporter.PushOnceForTestsAsync();
                var afterFail = await CollectAsync(context.Metrics.Registry);
                Assert.Equal(1, ProcessCounterValue(afterFail, "backfiller_prometheus_push_failures_total"));
                Assert.Equal(0, ProcessGaugeValue(afterFail, "backfiller_prometheus_last_success_timestamp_seconds"));

                clock.Advance(TimeSpan.FromSeconds(30));
                await context.Exporter.PushOnceForTestsAsync();
                var afterOk = await CollectAsync(context.Metrics.Registry);
                Assert.Equal(1, ProcessCounterValue(afterOk, "backfiller_prometheus_push_successes_total"));
                Assert.Equal(1, ProcessCounterValue(afterOk, "backfiller_prometheus_push_failures_total"));
                Assert.Equal(
                    clock.GetUtcNow().ToUnixTimeSeconds(),
                    ProcessGaugeValue(afterOk, "backfiller_prometheus_last_success_timestamp_seconds"));
            }
            finally
            {
                await context.Exporter.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public void ReadTimestamp_rejects_absent_and_zero()
        {
            Assert.Null(RabbitMqClientManualAckChannel.ReadTimestamp(null));
            Assert.Null(RabbitMqClientManualAckChannel.ReadTimestamp(new BasicProperties()));
            Assert.Null(RabbitMqClientManualAckChannel.ReadTimestamp(
                new BasicProperties { Timestamp = new AmqpTimestamp(0) }));
            Assert.Equal(
                DateTimeOffset.FromUnixTimeSeconds(1_700_000_000),
                RabbitMqClientManualAckChannel.ReadTimestamp(
                    new BasicProperties { Timestamp = new AmqpTimestamp(1_700_000_000) }));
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

        private static async Task<ExporterContext> CreateExporterContextAsync(
            string? prometheusUrl,
            TimeProvider time,
            HttpMessageHandler? httpHandler = null)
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
                time,
                NullLogger<ArticleRetentionAuthority>.Instance);
            var exporter = new PrometheusPushExporterHostedService(
                shared,
                metrics,
                retention,
                registry,
                catalog,
                capacity,
                NullLogger<PrometheusPushExporterHostedService>.Instance,
                time,
                pushInterval: TimeSpan.FromHours(1),
                httpHandler: httpHandler);
            await Task.CompletedTask;
            return new ExporterContext(exporter, metrics, shared, registry, retention);
        }

        private sealed class StubPushHandler : HttpMessageHandler
        {
            private readonly HttpStatusCode _status;

            public StubPushHandler(HttpStatusCode status) => _status = status;

            public int RequestCount { get; private set; }

            protected override Task<HttpResponseMessage> SendAsync(
                HttpRequestMessage request,
                CancellationToken cancellationToken)
            {
                RequestCount++;
                return Task.FromResult(new HttpResponseMessage(_status));
            }
        }

        private sealed class SequencePushHandler : HttpMessageHandler
        {
            private readonly HttpStatusCode[] _statuses;
            private int _index;

            public SequencePushHandler(params HttpStatusCode[] statuses) => _statuses = statuses;

            protected override Task<HttpResponseMessage> SendAsync(
                HttpRequestMessage request,
                CancellationToken cancellationToken)
            {
                var status = _statuses[Math.Min(Interlocked.Increment(ref _index) - 1, _statuses.Length - 1)];
                return Task.FromResult(new HttpResponseMessage(status));
            }
        }

        private static double CounterValue(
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
            return match.Success
                ? double.Parse(match.Groups["v"].Value, CultureInfo.InvariantCulture)
                : 0;
        }

        private static double HistogramSum(string text, string metricBase, string backbone)
        {
            var pattern = new Regex(
                $@"^{Regex.Escape(metricBase)}_sum\{{[^}}]*backbone=""{Regex.Escape(backbone)}""[^}}]*\}} (?<v>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)\s*$",
                RegexOptions.Multiline | RegexOptions.CultureInvariant);
            var match = pattern.Match(text);
            return match.Success
                ? double.Parse(match.Groups["v"].Value, CultureInfo.InvariantCulture)
                : 0;
        }

        private static double ProcessCounterValue(string text, string metricName)
        {
            var pattern = new Regex(
                $@"^{Regex.Escape(metricName)}\{{[^}}]*\}} (?<v>[-+]?\d*\.?\d+(?:[eE][-+]?\d+)?)\s*$",
                RegexOptions.Multiline | RegexOptions.CultureInvariant);
            var match = pattern.Match(text);
            return match.Success
                ? double.Parse(match.Groups["v"].Value, CultureInfo.InvariantCulture)
                : 0;
        }

        private static double ProcessGaugeValue(string text, string metricName) =>
            ProcessCounterValue(text, metricName);

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }

        private sealed class FakeSharedCatalogue : INntpSharedConfigurationCatalogue
        {
            private NntpSharedConfiguration? _current;

            public FakeSharedCatalogue(string? prometheusUrl) => Set(prometheusUrl);

            public NntpSharedConfiguration Current =>
                _current ?? throw new InvalidOperationException("not published");

            public void Set(string? prometheusUrl)
            {
                _current = new NntpSharedConfiguration(
                    1024 * 1024,
                    "site",
                    prometheusUrl,
                    "https://acme.example.test/directory",
                    14,
                    "zone",
                    "example.test");
            }
        }

        private sealed class ExporterContext : IAsyncDisposable
        {
            public ExporterContext(
                PrometheusPushExporterHostedService exporter,
                BackFillerPrometheusMetrics metrics,
                FakeSharedCatalogue shared,
                NntpProviderRegistry registry,
                ArticleRetentionAuthority retention)
            {
                Exporter = exporter;
                Metrics = metrics;
                Shared = shared;
                Registry = registry;
                Retention = retention;
            }

            public PrometheusPushExporterHostedService Exporter { get; }

            public BackFillerPrometheusMetrics Metrics { get; }

            public FakeSharedCatalogue Shared { get; }

            private NntpProviderRegistry Registry { get; }

            private ArticleRetentionAuthority Retention { get; }

            public async ValueTask DisposeAsync()
            {
                await Exporter.DisposeAsync();
                await Registry.DisposeAsync();
                await Retention.DisposeAsync();
                Metrics.Dispose();
            }
        }
    }
}

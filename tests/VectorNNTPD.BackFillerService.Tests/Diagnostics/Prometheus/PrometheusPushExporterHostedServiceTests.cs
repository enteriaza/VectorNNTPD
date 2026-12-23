using System.Globalization;
using System.Net;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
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
        public void DefaultPushInterval_is_five_seconds()
        {
            Assert.Equal(TimeSpan.FromSeconds(5), PrometheusPushExporterHostedService.DefaultPushInterval);
        }

        [Fact]
        public void Default_push_handler_retires_idle_connections_after_ten_seconds()
        {
            using var handler = PrometheusPushExporterHostedService.CreateDefaultPushHttpHandler();
            Assert.Equal(
                PrometheusPushExporterHostedService.DefaultPooledConnectionIdleTimeout,
                handler.PooledConnectionIdleTimeout);
            Assert.Equal(TimeSpan.FromSeconds(10), handler.PooledConnectionIdleTimeout);
            Assert.Equal(Timeout.InfiniteTimeSpan, handler.PooledConnectionLifetime);
            Assert.Equal(Timeout.InfiniteTimeSpan, handler.ConnectTimeout);
            Assert.False(handler.AllowAutoRedirect);
            Assert.Null(handler.SslOptions.RemoteCertificateValidationCallback);
        }

        [Fact]
        public void BuildPushUrl_appends_job_and_instance_without_duplicating_metrics_segment()
        {
            var url = PrometheusPushExporterHostedService.BuildPushUrl(
                "https://admin.example/pushgateway/metrics",
                PrometheusPushExporterHostedService.JobName,
                "backfiller01.example.test");

            Assert.Equal(
                "https://admin.example/pushgateway/metrics/job/vectornntpd_backfiller/instance/backfiller01.example.test",
                url);
        }

        [Fact]
        public async Task StartAsync_pushes_immediately_without_waiting_for_interval()
        {
            using var handler = new SignalingHandler(HttpStatusCode.OK);
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                pushInterval: TimeSpan.FromHours(1));

            await context.Exporter.StartAsync(CancellationToken.None);
            try
            {
                await AwaitRequestCountAsync(handler, expected: 1);
                var request = Assert.Single(handler.Requests);
                Assert.Equal(HttpMethod.Post, request.Method);
                Assert.Contains(
                    "/metrics/job/vectornntpd_backfiller/instance/",
                    request.Uri.AbsolutePath,
                    StringComparison.Ordinal);
                Assert.Contains("text/plain", request.ContentType, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                await context.Exporter.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public async Task Periodic_push_runs_after_default_interval_with_FakeTimeProvider()
        {
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T12:00:00Z"));
            using var handler = new SignalingHandler(HttpStatusCode.OK);
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                pushInterval: PrometheusPushExporterHostedService.DefaultPushInterval,
                time: clock);

            await context.Exporter.StartAsync(CancellationToken.None);
            try
            {
                await AwaitRequestCountAsync(handler, expected: 1);
                Assert.Single(handler.Requests);

                clock.Advance(PrometheusPushExporterHostedService.DefaultPushInterval);
                await AwaitRequestCountAsync(handler, expected: 2);
                Assert.Equal(2, handler.Requests.Count);
            }
            finally
            {
                await context.Exporter.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public async Task Reenable_after_disable_pushes_on_next_cycle_without_extra_interval()
        {
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T12:00:00Z"));
            using var handler = new SignalingHandler(HttpStatusCode.OK);
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                pushInterval: PrometheusPushExporterHostedService.DefaultPushInterval,
                time: clock);

            await context.Exporter.StartAsync(CancellationToken.None);
            try
            {
                await AwaitRequestCountAsync(handler, expected: 1);

                context.Shared.Set(null);
                clock.Advance(PrometheusPushExporterHostedService.DefaultPushInterval);
                await AwaitRequestCountAsync(handler, expected: 1, settle: true);
                Assert.Null(context.Exporter.ActiveEndpoint);
                Assert.Single(handler.Requests);

                context.Shared.Set("http://pushgateway.test:9091/metrics");
                clock.Advance(PrometheusPushExporterHostedService.DefaultPushInterval);
                await AwaitRequestCountAsync(handler, expected: 2);
                Assert.NotNull(context.Exporter.ActiveEndpoint);
            }
            finally
            {
                await context.Exporter.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public async Task Slow_push_does_not_overlap_another_push()
        {
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T12:00:00Z"));
            using var handler = new BlockingHandler(HttpStatusCode.OK);
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                pushInterval: PrometheusPushExporterHostedService.DefaultPushInterval,
                time: clock);

            await context.Exporter.StartAsync(CancellationToken.None);
            try
            {
                // Immediate push runs before PeriodicTimer is created; a slow push holds the loop there.
                await handler.Entered.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(1, handler.InFlight);
                Assert.Equal(1, handler.Started);

                clock.Advance(PrometheusPushExporterHostedService.DefaultPushInterval);
                clock.Advance(PrometheusPushExporterHostedService.DefaultPushInterval);
                await Task.Yield();
                Assert.Equal(1, handler.InFlight);
                Assert.Equal(1, handler.Started);

                handler.Release();
                await AwaitConditionAsync(() => handler.InFlight == 0, TimeSpan.FromSeconds(5));

                // Advance until the loop has entered WaitForNextTickAsync and consumed a period.
                var tickStart = TimeProvider.System.GetTimestamp();
                while (handler.Started < 2)
                {
                    if (TimeProvider.System.GetElapsedTime(tickStart) >= TimeSpan.FromSeconds(5))
                    {
                        Assert.Fail($"Timed out waiting for second push; started={handler.Started}.");
                    }

                    clock.Advance(PrometheusPushExporterHostedService.DefaultPushInterval);
                    await Task.Delay(10);
                }

                Assert.True(handler.MaxInFlight == 1, $"Overlapping pushes observed: maxInFlight={handler.MaxInFlight}");
            }
            finally
            {
                handler.Release();
                await context.Exporter.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public async Task StopAsync_cancels_timer_wait_without_premature_cts_dispose()
        {
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T12:00:00Z"));
            using var handler = new SignalingHandler(HttpStatusCode.OK);
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                pushInterval: TimeSpan.FromHours(1),
                time: clock);

            await context.Exporter.StartAsync(CancellationToken.None);
            await AwaitRequestCountAsync(handler, expected: 1);

            var stop = context.Exporter.StopAsync(CancellationToken.None);
            await stop.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.True(stop.IsCompletedSuccessfully);
            Assert.Null(context.Exporter.ActiveEndpoint);
        }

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

        [Fact]
        public async Task Successful_push_includes_last_push_timestamp_and_exporter_up_in_payload()
        {
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T12:00:00Z"));
            using var handler = new SignalingHandler(HttpStatusCode.OK);
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                time: clock);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();

            var request = Assert.Single(handler.Requests);
            Assert.Contains("backfiller_last_push_timestamp_seconds{", request.Body, StringComparison.Ordinal);
            Assert.Contains(
                $" {clock.GetUtcNow().ToUnixTimeSeconds()}",
                request.Body.Split('\n').First(l => l.StartsWith("backfiller_last_push_timestamp_seconds{", StringComparison.Ordinal)),
                StringComparison.Ordinal);
            Assert.Contains("backfiller_prometheus_exporter_up{", request.Body, StringComparison.Ordinal);

            var text = await CollectRegistryAsync(context.Metrics.Registry);
            Assert.Equal(1, GaugeValue(text, "backfiller_prometheus_exporter_up"));
            Assert.Equal(clock.GetUtcNow().ToUnixTimeSeconds(), GaugeValue(text, "backfiller_last_push_timestamp_seconds"));
        }

        [Fact]
        public async Task Last_push_timestamp_advances_between_successful_pushes_only()
        {
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T12:00:00Z"));
            using var handler = new SignalingHandler(HttpStatusCode.OK);
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                time: clock);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();
            var first = clock.GetUtcNow().ToUnixTimeSeconds();

            clock.Advance(TimeSpan.FromSeconds(5));
            await context.Exporter.PushOnceForTestsAsync();
            var second = clock.GetUtcNow().ToUnixTimeSeconds();

            Assert.Equal(2, handler.Requests.Count);
            Assert.True(second > first);
            Assert.Contains($" {second}", handler.Requests[1].Body, StringComparison.Ordinal);

            handler.SetStatus(HttpStatusCode.BadGateway);
            clock.Advance(TimeSpan.FromSeconds(5));
            await context.Exporter.PushOnceForTestsAsync();

            var text = await CollectRegistryAsync(context.Metrics.Registry);
            Assert.Equal(second, GaugeValue(text, "backfiller_last_push_timestamp_seconds"));
            Assert.Equal(0, GaugeValue(text, "backfiller_prometheus_exporter_up"));
        }

        [Fact]
        public async Task Graceful_stop_deletes_only_this_job_instance_grouping()
        {
            using var handler = new SignalingHandler(HttpStatusCode.OK);
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();
            Assert.Single(handler.Requests);

            await context.Exporter.StopAsync(CancellationToken.None);

            Assert.Equal(2, handler.Requests.Count);
            var delete = handler.Requests[1];
            Assert.Equal(HttpMethod.Delete, delete.Method);
            Assert.Contains("/job/vectornntpd_backfiller/instance/", delete.Uri.AbsolutePath, StringComparison.Ordinal);
            Assert.DoesNotContain("vectornntpd_storage", delete.Uri.AbsolutePath, StringComparison.Ordinal);
        }

        [Fact]
        public async Task Grouping_delete_failure_does_not_prevent_shutdown()
        {
            using var handler = new SignalingHandler(HttpStatusCode.OK);
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();
            handler.SetStatus(HttpStatusCode.InternalServerError);

            var stop = context.Exporter.StopAsync(CancellationToken.None);
            await stop;
            Assert.True(stop.IsCompletedSuccessfully);
            Assert.Null(context.Exporter.ActiveEndpoint);
        }

        [Fact]
        public async Task Http_status_failure_logs_status_code_elapsed_and_http_status_kind()
        {
            using var handler = new SignalingHandler(HttpStatusCode.BadGateway);
            var logger = new CollectingLogger<PrometheusPushExporterHostedService>();
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                logger: logger);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();

            var text = await CollectRegistryAsync(context.Metrics.Registry);
            Assert.Equal(1, GaugeValue(text, "backfiller_prometheus_push_failures_total"));
            Assert.Equal(0, GaugeValue(text, "backfiller_prometheus_push_successes_total"));
            Assert.Equal(0, GaugeValue(text, "backfiller_prometheus_exporter_up"));

            var failed = AssertPushFailed(logger);
            Assert.Equal("HttpRequestException", StructuredString(failed, "ErrorType"));
            Assert.Equal("Unknown", StructuredString(failed, "HttpRequestError"));
            Assert.Equal("502", StructuredString(failed, "StatusCode"));
            Assert.Equal("http_status", StructuredString(failed, "FailureKind"));
            Assert.Equal("True", StructuredBool(failed, "ResponseReceived"));
            Assert.Equal("False", StructuredBool(failed, "CancellationRequested"));
            Assert.True(StructuredDouble(failed, "ElapsedMs") >= 0d);
            Assert.Contains("Pushgateway returned 502", failed.Exception!.Message, StringComparison.Ordinal);
            Assert.Equal(HttpStatusCode.BadGateway, Assert.IsType<HttpRequestException>(failed.Exception).StatusCode);
            Assert.DoesNotContain("Authorization", failed.Message, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("password", failed.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task Transport_HttpRequestException_preserves_inner_exception_and_request_error()
        {
            var inner = new IOException("Unable to read data from the transport connection: Connection reset.");
            using var handler = new ThrowingHandler(_ =>
                new HttpRequestException(
                    HttpRequestError.ConnectionError,
                    "An error occurred while sending the request.",
                    inner));
            var logger = new CollectingLogger<PrometheusPushExporterHostedService>();
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                logger: logger);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();

            var failed = AssertPushFailed(logger);
            Assert.Equal("HttpRequestException", StructuredString(failed, "ErrorType"));
            Assert.Equal("ConnectionError", StructuredString(failed, "HttpRequestError"));
            Assert.Equal("-", StructuredString(failed, "StatusCode"));
            Assert.Equal("IOException", StructuredString(failed, "InnerType"));
            Assert.Contains("Connection reset", StructuredString(failed, "InnerMessage"), StringComparison.Ordinal);
            Assert.Equal("transport", StructuredString(failed, "FailureKind"));
            Assert.Equal("False", StructuredBool(failed, "ResponseReceived"));
            Assert.Same(inner, failed.Exception!.InnerException);
            Assert.True(StructuredDouble(failed, "ElapsedMs") >= 0d);
        }

        [Fact]
        public async Task Timeout_cancellation_is_logged_as_timeout_not_transport()
        {
            using var handler = new ThrowingHandler(_ =>
                new TaskCanceledException(
                    "The request was canceled due to the configured HttpClient.Timeout.",
                    new TimeoutException("The operation was canceled.")));
            var logger = new CollectingLogger<PrometheusPushExporterHostedService>();
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                logger: logger);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();

            var failed = AssertPushFailed(logger);
            Assert.Equal("TaskCanceledException", StructuredString(failed, "ErrorType"));
            Assert.Equal("timeout", StructuredString(failed, "FailureKind"));
            Assert.Equal("TimeoutException", StructuredString(failed, "InnerType"));
            Assert.Equal("False", StructuredBool(failed, "CancellationRequested"));
            Assert.Equal("False", StructuredBool(failed, "ResponseReceived"));
            Assert.Equal("-", StructuredString(failed, "HttpRequestError"));
        }

        [Fact]
        public async Task Host_shutdown_cancellation_does_not_record_push_failure()
        {
            using var handler = new BlockingHandler(HttpStatusCode.OK);
            var logger = new CollectingLogger<PrometheusPushExporterHostedService>();
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                logger: logger);

            context.Exporter.ReconcileExporter();
            using var cts = new CancellationTokenSource();
            var pushing = context.Exporter.PushOnceForTestsAsync(cts.Token);
            await handler.Entered.WaitAsync(TimeSpan.FromSeconds(5));
            await cts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pushing.WaitAsync(TimeSpan.FromSeconds(5)));
            handler.Release();

            var text = await CollectRegistryAsync(context.Metrics.Registry);
            Assert.Equal(0, GaugeValue(text, "backfiller_prometheus_push_failures_total"));
            Assert.DoesNotContain(logger.Entries, static e => e.EventId.Id == 9602);
        }

        [Fact]
        public async Task Successful_push_after_failure_logs_recovery_and_keeps_failure_counter()
        {
            using var handler = new SignalingHandler(HttpStatusCode.OK);
            var logger = new CollectingLogger<PrometheusPushExporterHostedService>();
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                logger: logger);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();
            handler.SetStatus(HttpStatusCode.BadGateway);
            await context.Exporter.PushOnceForTestsAsync();
            handler.SetStatus(HttpStatusCode.OK);
            await context.Exporter.PushOnceForTestsAsync();

            var text = await CollectRegistryAsync(context.Metrics.Registry);
            Assert.Equal(1, GaugeValue(text, "backfiller_prometheus_push_failures_total"));
            Assert.Equal(2, GaugeValue(text, "backfiller_prometheus_push_successes_total"));
            Assert.Equal(1, GaugeValue(text, "backfiller_prometheus_exporter_up"));
            Assert.Contains(logger.Entries, static e => e.EventId.Id == 9603 && e.State is not null);
            Assert.Contains(logger.Entries, static e => e.EventId.Id == 9607 && e.State is not null);
        }

        [Fact]
        public void ClassifyPushFailure_distinguishes_timeout_canceled_transport_and_other()
        {
            Assert.Equal(
                "timeout",
                PrometheusPushExporterHostedService.ClassifyPushFailure(
                    new TaskCanceledException("timeout", new TimeoutException())));
            Assert.Equal(
                "canceled",
                PrometheusPushExporterHostedService.ClassifyPushFailure(new OperationCanceledException()));
            Assert.Equal(
                "transport",
                PrometheusPushExporterHostedService.ClassifyPushFailure(
                    new HttpRequestException(HttpRequestError.ResponseEnded, "ended", inner: null)));
            Assert.Equal(
                "other",
                PrometheusPushExporterHostedService.ClassifyPushFailure(new InvalidOperationException("x")));
        }

        [Fact]
        public async Task Stale_last_push_age_is_observable_after_publishing_stops()
        {
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-12-13T12:00:00Z"));
            using var handler = new SignalingHandler(HttpStatusCode.OK);
            await using var context = await CreateContextAsync(
                prometheusUrl: "http://pushgateway.test:9091/metrics",
                httpHandler: handler,
                time: clock);

            context.Exporter.ReconcileExporter();
            await context.Exporter.PushOnceForTestsAsync();
            var pushedAt = clock.GetUtcNow().ToUnixTimeSeconds();

            // Simulate crash/forced stop without DELETE: leave Pushgateway payload as-is locally.
            clock.Advance(TimeSpan.FromSeconds(20));
            var age = clock.GetUtcNow().ToUnixTimeSeconds() - pushedAt;
            Assert.True(age > 15);

            var text = await CollectRegistryAsync(context.Metrics.Registry);
            Assert.Equal(pushedAt, GaugeValue(text, "backfiller_last_push_timestamp_seconds"));
        }

        private static async Task<string> CollectRegistryAsync(global::Prometheus.CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return System.Text.Encoding.UTF8.GetString(stream.ToArray());
        }

        private static double GaugeValue(string text, string metricName)
        {
            foreach (var line in text.Split('\n'))
            {
                if (line.StartsWith('#') || string.IsNullOrWhiteSpace(line))
                {
                    continue;
                }

                var space = line.LastIndexOf(' ');
                if (space <= 0)
                {
                    continue;
                }

                var name = line[..space];
                var brace = name.IndexOf('{');
                if (brace >= 0)
                {
                    name = name[..brace];
                }

                if (string.Equals(name, metricName, StringComparison.Ordinal)
                    && double.TryParse(line[(space + 1)..], out var value))
                {
                    return value;
                }
            }

            return 0;
        }

        private static async Task AwaitRequestCountAsync(
            SignalingHandler handler,
            int expected,
            bool settle = false)
        {
            var start = TimeProvider.System.GetTimestamp();
            while (handler.Requests.Count < expected)
            {
                if (TimeProvider.System.GetElapsedTime(start) >= TimeSpan.FromSeconds(5))
                {
                    Assert.Fail($"Timed out waiting for {expected} push(es); saw {handler.Requests.Count}.");
                }

                await Task.Delay(10).ConfigureAwait(false);
            }

            if (settle)
            {
                // Brief settle so a racing cycle cannot inflate the count after disable.
                await Task.Yield();
                await Task.Delay(20).ConfigureAwait(false);
            }
        }

        private static async Task AwaitConditionAsync(Func<bool> condition, TimeSpan timeout)
        {
            var start = TimeProvider.System.GetTimestamp();
            while (!condition())
            {
                if (TimeProvider.System.GetElapsedTime(start) >= timeout)
                {
                    Assert.Fail("Timed out waiting for condition.");
                }

                await Task.Delay(10).ConfigureAwait(false);
            }
        }

        private static CollectedLog AssertPushFailed(CollectingLogger<PrometheusPushExporterHostedService> logger)
        {
            var failed = Assert.Single(logger.Entries, static e => e.EventId.Id == 9602 && e.State is not null);
            Assert.Equal(LogLevel.Warning, failed.Level);
            Assert.NotNull(failed.Exception);
            return failed;
        }

        private static string StructuredString(CollectedLog entry, string name)
        {
            foreach (var item in Assert.IsAssignableFrom<System.Collections.IEnumerable>(entry.State))
            {
                if (item is KeyValuePair<string, object?> nullable && nullable.Key == name)
                {
                    return Convert.ToString(nullable.Value, CultureInfo.InvariantCulture)
                        ?? throw new Xunit.Sdk.XunitException($"Property {name} was null.");
                }

                if (item is KeyValuePair<string, object> pair && pair.Key == name)
                {
                    return Convert.ToString(pair.Value, CultureInfo.InvariantCulture)
                        ?? throw new Xunit.Sdk.XunitException($"Property {name} was null.");
                }
            }

            throw new Xunit.Sdk.XunitException($"Logger state has no {name} property.");
        }

        private static string StructuredBool(CollectedLog entry, string name) =>
            StructuredString(entry, name);

        private static double StructuredDouble(CollectedLog entry, string name)
        {
            foreach (var item in Assert.IsAssignableFrom<System.Collections.IEnumerable>(entry.State))
            {
                if (item is KeyValuePair<string, object?> nullable && nullable.Key == name)
                {
                    return Convert.ToDouble(nullable.Value, CultureInfo.InvariantCulture);
                }

                if (item is KeyValuePair<string, object> pair && pair.Key == name)
                {
                    return Convert.ToDouble(pair.Value, CultureInfo.InvariantCulture);
                }
            }

            throw new Xunit.Sdk.XunitException($"Logger state has no numeric {name} property.");
        }

        private static async Task<ExporterContext> CreateContextAsync(
            string? prometheusUrl,
            HttpMessageHandler? httpHandler = null,
            TimeSpan? pushInterval = null,
            TimeProvider? time = null,
            ILogger<PrometheusPushExporterHostedService>? logger = null)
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
            var clock = time ?? TimeProvider.System;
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
                logger ?? NullLogger<PrometheusPushExporterHostedService>.Instance,
                clock,
                pushInterval: pushInterval ?? TimeSpan.FromHours(1),
                httpHandler: httpHandler,
                runtime: runtime);
            await Task.CompletedTask;
            return new ExporterContext(exporter, shared, metrics, registry, retention);
        }

        private sealed class SignalingHandler : HttpMessageHandler
        {
            private HttpStatusCode _status;
            private readonly List<RecordedRequest> _requests = [];
            private readonly object _gate = new();

            public SignalingHandler(HttpStatusCode status) => _status = status;

            public void SetStatus(HttpStatusCode status)
            {
                lock (_gate)
                {
                    _status = status;
                }
            }

            public IReadOnlyList<RecordedRequest> Requests
            {
                get
                {
                    lock (_gate)
                    {
                        return _requests.ToArray();
                    }
                }
            }

            protected override async Task<HttpResponseMessage> SendAsync(
                HttpRequestMessage request,
                CancellationToken cancellationToken)
            {
                var body = request.Content is null
                    ? string.Empty
                    : await request.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
                HttpStatusCode status;
                lock (_gate)
                {
                    _requests.Add(new RecordedRequest(
                        request.Method,
                        request.RequestUri!,
                        request.Content?.Headers.ContentType?.ToString() ?? string.Empty,
                        body));
                    status = _status;
                }

                return new HttpResponseMessage(status);
            }
        }

        /// <summary>Holds the first (and any concurrent) SendAsync until <see cref="Release"/>.</summary>
        private sealed class BlockingHandler : HttpMessageHandler
        {
            private readonly HttpStatusCode _status;
            private readonly TaskCompletionSource _entered = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private readonly TaskCompletionSource _release = new(TaskCreationOptions.RunContinuationsAsynchronously);
            private int _inFlight;
            private int _started;
            private int _maxInFlight;

            public BlockingHandler(HttpStatusCode status) => _status = status;

            public Task Entered => _entered.Task;

            public int InFlight => Volatile.Read(ref _inFlight);

            public int Started => Volatile.Read(ref _started);

            public int MaxInFlight => Volatile.Read(ref _maxInFlight);

            public void Release() => _release.TrySetResult();

            protected override async Task<HttpResponseMessage> SendAsync(
                HttpRequestMessage request,
                CancellationToken cancellationToken)
            {
                var started = Interlocked.Increment(ref _started);
                var inflight = Interlocked.Increment(ref _inFlight);
                UpdateMax(inflight);
                if (started == 1)
                {
                    _entered.TrySetResult();
                }

                try
                {
                    await _release.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
                    return new HttpResponseMessage(_status);
                }
                finally
                {
                    Interlocked.Decrement(ref _inFlight);
                }
            }

            private void UpdateMax(int inflight)
            {
                while (true)
                {
                    var current = Volatile.Read(ref _maxInFlight);
                    if (inflight <= current)
                    {
                        return;
                    }

                    if (Interlocked.CompareExchange(ref _maxInFlight, inflight, current) == current)
                    {
                        return;
                    }
                }
            }
        }

        /// <summary>Throws a caller-supplied exception from <see cref="HttpMessageHandler.SendAsync"/>.</summary>
        private sealed class ThrowingHandler : HttpMessageHandler
        {
            private readonly Func<CancellationToken, Exception> _create;

            public ThrowingHandler(Func<CancellationToken, Exception> create) => _create = create;

            protected override Task<HttpResponseMessage> SendAsync(
                HttpRequestMessage request,
                CancellationToken cancellationToken)
            {
                cancellationToken.ThrowIfCancellationRequested();
                throw _create(cancellationToken);
            }
        }

        private sealed record RecordedRequest(HttpMethod Method, Uri Uri, string ContentType, string Body);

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
                    DnsSuffix: "example.test",
                    XTraceKey: SuccessfulNntpDbConnectionFactory.TestXTraceKey,
                    AccountCacheEncryptionKey: SuccessfulNntpDbConnectionFactory.TestAccountCacheEncryptionKey);
        }
    }
}

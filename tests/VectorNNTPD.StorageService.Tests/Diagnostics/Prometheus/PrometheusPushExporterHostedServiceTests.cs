using System.Net;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Time.Testing;
using Prometheus;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// Exporter lifecycle gated by MySQL <c>prometheusurl</c>. Every export failure mode must leave the host running:
    /// these tests assert that the exporter never throws and reports failures only through counters.
    /// </summary>
    [Collection(StoragePrometheusAmbientCollection.Name)]
    public sealed class PrometheusPushExporterHostedServiceTests
    {
        private const string Instance = "cache01.test.example";

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData("   ")]
        public async Task Missing_or_blank_url_leaves_exporter_disabled(string? prometheusUrl)
        {
            await using var context = CreateContext(prometheusUrl);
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

        [Theory]
        [InlineData("not a uri")]
        [InlineData("ftp://pushgateway.example/")]
        public async Task Invalid_url_leaves_exporter_disabled_without_throwing(string prometheusUrl)
        {
            await using var context = CreateContext(prometheusUrl);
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
        public async Task Unpublished_catalogue_keeps_exporter_disabled()
        {
            // No StartAsync: the background loop's own initial reconcile would race this test's catalogue mutation.
            await using var context = CreateContext(prometheusUrl: null, published: false);
            context.Exporter.ReconcileExporter();
            Assert.Null(context.Exporter.ActiveEndpoint);

            context.Shared.Set("http://pushgateway.test:9091");
            context.Exporter.ReconcileExporter();
            Assert.Equal("http://pushgateway.test:9091", context.Exporter.ActiveEndpoint);
        }

        [Fact]
        public async Task Valid_url_enables_export_and_stop_clears_it()
        {
            await using var context = CreateContext("http://pushgateway.test:9091");
            await context.Exporter.StartAsync(CancellationToken.None);
            try
            {
                context.Exporter.ReconcileExporter();
                Assert.Equal("http://pushgateway.test:9091", context.Exporter.ActiveEndpoint);
            }
            finally
            {
                await context.Exporter.StopAsync(CancellationToken.None);
            }

            Assert.Null(context.Exporter.ActiveEndpoint);
        }

        [Fact]
        public async Task Reconfigure_to_empty_disables_export()
        {
            // No StartAsync: the background loop's own initial reconcile would race this test's catalogue mutation.
            await using var context = CreateContext("http://pushgateway.test:9091");
            context.Exporter.ReconcileExporter();
            Assert.NotNull(context.Exporter.ActiveEndpoint);

            context.Shared.Set(null);
            context.Exporter.ReconcileExporter();
            Assert.Null(context.Exporter.ActiveEndpoint);

            context.Shared.Set("http://pushgateway.test:9091");
            context.Exporter.ReconcileExporter();
            Assert.Equal("http://pushgateway.test:9091", context.Exporter.ActiveEndpoint);
        }

        [Fact]
        public async Task Reconfigure_to_a_different_url_switches_endpoint_without_stacking_pushers()
        {
            using var handler = new RecordingHandler(HttpStatusCode.OK);
            await using var context = CreateContext("http://first.test:9091", handler);
            context.Exporter.ReconcileExporter();
            context.Shared.Set("http://second.test:9091");
            context.Exporter.ReconcileExporter();
            Assert.Equal("http://second.test:9091", context.Exporter.ActiveEndpoint);

            await context.Exporter.PushOnceForTestsAsync();

            var request = Assert.Single(handler.Requests);
            Assert.Equal("second.test", request.Uri.Host);
        }

        [Fact]
        public async Task Unreachable_gateway_does_not_throw_from_start_or_stop()
        {
            await using var context = CreateContext("http://127.0.0.1:1/metrics");

            var start = context.Exporter.StartAsync(CancellationToken.None);
            await start;
            Assert.True(start.IsCompletedSuccessfully);
            try
            {
                context.Exporter.ReconcileExporter();
                Assert.Equal("http://127.0.0.1:1/metrics", context.Exporter.ActiveEndpoint);
            }
            finally
            {
                await context.Exporter.StopAsync(CancellationToken.None);
            }
        }

        [Fact]
        public async Task Unreachable_gateway_push_is_swallowed_and_counted_as_failure()
        {
            await using var context = CreateContext("http://127.0.0.1:1/metrics");
            context.Exporter.ReconcileExporter();

            await context.Exporter.PushOnceForTestsAsync();

            var text = await CollectAsync(context.Metrics.Registry);
            Assert.Contains($"storage_prometheus_push_attempts_total{{instance=\"{Instance}\"}} 1", text, StringComparison.Ordinal);
            Assert.Contains($"storage_prometheus_push_failures_total{{instance=\"{Instance}\"}} 1", text, StringComparison.Ordinal);
            Assert.DoesNotContain("storage_prometheus_push_successes_total{", text, StringComparison.Ordinal);
            Assert.Contains($"storage_prometheus_last_success_timestamp_seconds{{instance=\"{Instance}\"}} 0", text, StringComparison.Ordinal);
            Assert.NotNull(context.Exporter.ActiveEndpoint);
        }

        [Fact]
        public async Task Successful_push_posts_registry_text_to_job_and_instance_path_and_records_success()
        {
            using var handler = new RecordingHandler(HttpStatusCode.OK);
            var time = new FakeTimeProvider(new DateTimeOffset(2026, 12, 13, 0, 0, 0, TimeSpan.Zero));
            await using var context = CreateContext("http://pushgateway.test:9091/", handler, time);
            context.Metrics.RecordTakeThisReceived();
            context.Exporter.ReconcileExporter();

            await context.Exporter.PushOnceForTestsAsync();

            var request = Assert.Single(handler.Requests);
            Assert.Equal(HttpMethod.Post, request.Method);
            Assert.Equal(
                $"http://pushgateway.test:9091/job/{PrometheusPushExporterHostedService.JobName}/instance/{Instance}",
                request.Uri.AbsoluteUri);
            Assert.Equal("vectornntpd_storage", PrometheusPushExporterHostedService.JobName);
            Assert.StartsWith("text/plain", request.ContentType, StringComparison.Ordinal);
            Assert.Contains($"storage_takethis_received_total{{instance=\"{Instance}\"}} 1", request.Body, StringComparison.Ordinal);

            var text = await CollectAsync(context.Metrics.Registry);
            Assert.Contains($"storage_prometheus_push_successes_total{{instance=\"{Instance}\"}} 1", text, StringComparison.Ordinal);
            Assert.DoesNotContain("storage_prometheus_push_failures_total{", text, StringComparison.Ordinal);
            var expected = new DateTimeOffset(2026, 12, 13, 0, 0, 0, TimeSpan.Zero).ToUnixTimeSeconds();
            Assert.Contains(
                $"storage_prometheus_last_success_timestamp_seconds{{instance=\"{Instance}\"}} {expected}",
                text,
                StringComparison.Ordinal);
        }

        [Fact]
        public async Task Gateway_error_status_is_counted_as_failure_not_success()
        {
            using var handler = new RecordingHandler(HttpStatusCode.InternalServerError);
            await using var context = CreateContext("http://pushgateway.test:9091", handler);
            context.Exporter.ReconcileExporter();

            await context.Exporter.PushOnceForTestsAsync();

            Assert.Single(handler.Requests);
            var text = await CollectAsync(context.Metrics.Registry);
            Assert.Contains($"storage_prometheus_push_failures_total{{instance=\"{Instance}\"}} 1", text, StringComparison.Ordinal);
            Assert.DoesNotContain("storage_prometheus_push_successes_total{", text, StringComparison.Ordinal);
        }

        [Fact]
        public async Task Disabled_exporter_never_contacts_the_gateway()
        {
            using var handler = new RecordingHandler(HttpStatusCode.OK);
            await using var context = CreateContext(prometheusUrl: null, handler);
            context.Exporter.ReconcileExporter();

            await context.Exporter.PushOnceForTestsAsync();

            Assert.Empty(handler.Requests);
        }

        [Fact]
        public async Task Start_with_installAmbientMetrics_false_does_not_install_ambient()
        {
            await using var context = CreateContext(prometheusUrl: null, installAmbientMetrics: false);
            StoragePrometheusMetrics.Install(null);
            try
            {
                await context.Exporter.StartAsync(CancellationToken.None);
                Assert.NotSame(context.Metrics, StoragePrometheusMetrics.Current);

                await context.Exporter.StopAsync(CancellationToken.None);
                Assert.NotSame(context.Metrics, StoragePrometheusMetrics.Current);
            }
            finally
            {
                StoragePrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task Start_with_installAmbientMetrics_true_installs_and_stop_clears()
        {
            // Keep the ambient Install window as short as possible: do not Collect while installed, and
            // always clear in finally so parallel suite tests are not left with a live ambient registry.
            await using var context = CreateContext(prometheusUrl: null, installAmbientMetrics: true);
            StoragePrometheusMetrics.Install(null);
            try
            {
                await context.Exporter.StartAsync(CancellationToken.None);
                Assert.Same(context.Metrics, StoragePrometheusMetrics.Current);
                await context.Exporter.StopAsync(CancellationToken.None);
                Assert.NotSame(context.Metrics, StoragePrometheusMetrics.Current);
            }
            finally
            {
                StoragePrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public async Task SampleLocalState_publishes_volume_migration_and_capacity_gauges_without_a_store()
        {
            await using var context = CreateContext(prometheusUrl: null);
            context.Volumes.SetStatuses(
                new JbodSpoolCapacityStatus("/mnt/a", true, 1000, 300, 700, "key-a", true, null),
                new JbodSpoolCapacityStatus("/mnt/b", false, 0, 0, 0, "key-b", false, "missing"));
            context.Migration.OnStart(100);
            context.Capacity.Publish(new StorageCapacityMonitorSnapshot(
                new StorageCapacitySnapshot(TotalBytes: 1000, UsedBytes: 300, AvailableBytes: 700),
                new HotSpoolCapacityStatus(string.Empty, 0, false, 0, 0, 0, "not measured"),
                Array.Empty<JbodSpoolCapacityStatus>(),
                DateTimeOffset.UtcNow));

            context.Exporter.SampleLocalState();

            var text = await CollectAsync(context.Metrics.Registry);
            Assert.Contains($"storage_migration_active{{instance=\"{Instance}\"}} 1", text, StringComparison.Ordinal);
            Assert.Contains($"storage_migration_bytes_in_flight{{instance=\"{Instance}\"}} 100", text, StringComparison.Ordinal);
            Assert.Contains($"storage_volumes_configured{{instance=\"{Instance}\"}} 2", text, StringComparison.Ordinal);
            Assert.Contains($"storage_volumes_healthy{{instance=\"{Instance}\"}} 1", text, StringComparison.Ordinal);
            Assert.Contains($"storage_volumes_unavailable{{instance=\"{Instance}\"}} 1", text, StringComparison.Ordinal);
            Assert.Contains($"storage_rocache_available_bytes{{instance=\"{Instance}\"}} 700", text, StringComparison.Ordinal);
            Assert.Contains($"storage_rocache_total_bytes{{instance=\"{Instance}\"}} 1000", text, StringComparison.Ordinal);
            Assert.Contains("storage_process_working_set_bytes{", text, StringComparison.Ordinal);
            Assert.Contains("storage_process_cpu_ratio{", text, StringComparison.Ordinal);
            Assert.Contains("storage_process_uptime_seconds{", text, StringComparison.Ordinal);
            Assert.Contains("storage_threadpool_workers{", text, StringComparison.Ordinal);
            Assert.Contains($"storage_up{{instance=\"{Instance}\"}} 1", text, StringComparison.Ordinal);

            // Sampling is absolute: a repeat with the same state must not double count.
            context.Exporter.SampleLocalState();
            var again = await CollectAsync(context.Metrics.Registry);
            Assert.Contains($"storage_migration_active{{instance=\"{Instance}\"}} 1", again, StringComparison.Ordinal);
            Assert.Contains($"storage_migration_bytes_in_flight{{instance=\"{Instance}\"}} 100", again, StringComparison.Ordinal);
        }

        [Fact]
        public async Task SampleLocalState_skips_ROCache_capacity_until_first_measurement()
        {
            await using var context = CreateContext(prometheusUrl: null);

            context.Exporter.SampleLocalState();

            var text = await CollectAsync(context.Metrics.Registry);
            Assert.DoesNotContain("storage_rocache_total_bytes{", text, StringComparison.Ordinal);
        }

        /// <summary>
        /// Builds an exporter over fakes. The push interval is one hour so the background loop performs only its initial
        /// reconcile; tests drive reconcile, sampling, and pushes explicitly.
        /// </summary>
        private static ExporterContext CreateContext(
            string? prometheusUrl,
            HttpMessageHandler? handler = null,
            TimeProvider? time = null,
            bool published = true,
            bool installAmbientMetrics = false)
        {
            var metrics = new StoragePrometheusMetrics(Instance);
            var shared = new FakeSharedCatalogue(prometheusUrl, published);
            var volumes = new ScriptedStorageVolumeRegistry();
            var migration = new HotSegmentMigrationMetrics();
            var capacity = new StorageCapacitySnapshotState();
            var exporter = new PrometheusPushExporterHostedService(
                shared,
                metrics,
                store: null,
                migration,
                volumes,
                capacity,
                NullLogger<PrometheusPushExporterHostedService>.Instance,
                time ?? TimeProvider.System,
                pushInterval: TimeSpan.FromHours(1),
                httpHandler: handler,
                installAmbientMetrics: installAmbientMetrics);
            return new ExporterContext(exporter, shared, metrics, volumes, migration, capacity);
        }

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }

        private sealed class ExporterContext : IAsyncDisposable
        {
            public ExporterContext(
                PrometheusPushExporterHostedService exporter,
                FakeSharedCatalogue shared,
                StoragePrometheusMetrics metrics,
                ScriptedStorageVolumeRegistry volumes,
                HotSegmentMigrationMetrics migration,
                StorageCapacitySnapshotState capacity)
            {
                Exporter = exporter;
                Shared = shared;
                Metrics = metrics;
                Volumes = volumes;
                Migration = migration;
                Capacity = capacity;
            }

            public PrometheusPushExporterHostedService Exporter { get; }

            public FakeSharedCatalogue Shared { get; }

            public StoragePrometheusMetrics Metrics { get; }

            public ScriptedStorageVolumeRegistry Volumes { get; }

            public HotSegmentMigrationMetrics Migration { get; }

            public StorageCapacitySnapshotState Capacity { get; }

            public async ValueTask DisposeAsync()
            {
                await Exporter.DisposeAsync().ConfigureAwait(false);
                Metrics.Dispose();
            }
        }

        /// <summary>
        /// Catalogue double. When not published it throws <see cref="InvalidOperationException"/> from
        /// <see cref="Current"/> exactly as the production catalogue does before its first publish.
        /// </summary>
        private sealed class FakeSharedCatalogue : INntpSharedConfigurationCatalogue
        {
            private NntpSharedConfiguration? _current;

            public FakeSharedCatalogue(string? prometheusUrl, bool published)
            {
                if (published)
                {
                    _current = Create(prometheusUrl);
                }
            }

            public NntpSharedConfiguration Current =>
                _current ?? throw new InvalidOperationException("No snapshot has been published.");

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

        /// <summary>Records each request and replies with a fixed status; never touches the network.</summary>
        private sealed class RecordingHandler : HttpMessageHandler
        {
            private readonly HttpStatusCode _status;
            private readonly List<RecordedRequest> _requests = [];

            public RecordingHandler(HttpStatusCode status)
            {
                _status = status;
            }

            public IReadOnlyList<RecordedRequest> Requests => _requests;

            protected override async Task<HttpResponseMessage> SendAsync(
                HttpRequestMessage request,
                CancellationToken cancellationToken)
            {
                var body = request.Content is null
                    ? string.Empty
                    : await request.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
                _requests.Add(new RecordedRequest(
                    request.Method,
                    request.RequestUri!,
                    request.Content?.Headers.ContentType?.ToString() ?? string.Empty,
                    body));
                return new HttpResponseMessage(_status);
            }
        }

        private sealed record RecordedRequest(HttpMethod Method, Uri Uri, string ContentType, string Body);
    }
}

using System.Text;
using Prometheus;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;

namespace VectorNNTPD.StorageService.Tests.Diagnostics.Prometheus
{
    /// <summary>Phase 2 metric families: RAM backlog, I/O, leases, liveness, CPU/thread-pool, recovery.</summary>
    [Collection(StoragePrometheusAmbientCollection.Name)]
    public sealed class StoragePrometheusPhase2MetricsTests
    {
        private const string Instance = "cache01.phase2.example";

        [Fact]
        public async Task Active_buffer_and_ram_not_sqlite_gauges_are_absolute()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.SetActiveBuffer(bytes: 4096, capacityBytes: 65536, articles: 3, activeSegments: 1);
            metrics.SetRamNotSqliteCommitted(articles: 10, bytes: 8192);
            metrics.SetOldestSealedAwaitingDumpAgeSeconds(12.5);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(4096, Value(text, "storage_active_buffer_bytes", ("instance", Instance)));
            Assert.Equal(65536, Value(text, "storage_active_buffer_capacity_bytes", ("instance", Instance)));
            Assert.Equal(3, Value(text, "storage_active_buffer_articles", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_active_segments", ("instance", Instance)));
            Assert.Equal(10, Value(text, "storage_ram_not_sqlite_committed_articles", ("instance", Instance)));
            Assert.Equal(8192, Value(text, "storage_ram_not_sqlite_committed_bytes", ("instance", Instance)));
            Assert.Equal(12.5, Value(text, "storage_oldest_sealed_awaiting_dump_age_seconds", ("instance", Instance)));

            metrics.SetActiveBuffer(0, 65536, 0, 0);
            metrics.SetRamNotSqliteCommitted(0, 0);
            metrics.SetOldestSealedAwaitingDumpAgeSeconds(0);
            var cleared = await CollectAsync(metrics.Registry);
            Assert.Equal(0, Value(cleared, "storage_active_buffer_bytes", ("instance", Instance)));
            Assert.Equal(0, Value(cleared, "storage_ram_not_sqlite_committed_articles", ("instance", Instance)));
            Assert.Equal(0, Value(cleared, "storage_oldest_sealed_awaiting_dump_age_seconds", ("instance", Instance)));
        }

        [Fact]
        public async Task Storage_io_counts_bytes_and_failures_with_bounded_labels()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.RecordStorageIo(StoragePrometheusTiers.RwCache, StoragePrometheusIoOps.Write, 1024, 0.01);
            metrics.RecordStorageIo(StoragePrometheusTiers.RoCache, StoragePrometheusIoOps.Read, 2048, 0.02);
            metrics.RecordStorageIoFailure(StoragePrometheusTiers.RwCache, StoragePrometheusIoOps.Delete);
            metrics.RecordStorageIo("unbounded-tier", "unbounded-op", 1, 0.001);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(1, Value(text, "storage_io_operations_total", ("instance", Instance), ("storage_tier", "rwcache"), ("op", "write")));
            Assert.Equal(1024, Value(text, "storage_io_bytes_total", ("instance", Instance), ("storage_tier", "rwcache"), ("op", "write")));
            Assert.Equal(1, Value(text, "storage_io_operations_total", ("instance", Instance), ("storage_tier", "rocache"), ("op", "read")));
            Assert.Equal(1, Value(text, "storage_io_failures_total", ("instance", Instance), ("storage_tier", "rwcache"), ("op", "delete")));
            Assert.Equal(1, Value(text, "storage_io_operations_total", ("instance", Instance), ("storage_tier", "other"), ("op", "other")));
            Assert.DoesNotContain("unbounded-tier", text, StringComparison.Ordinal);
        }

        [Fact]
        public async Task Lease_gauges_and_drain_outcomes_are_balanced()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.RecordLeaseAcquire(StoragePrometheusOutcomes.Lease.Success);
            metrics.RecordLeaseAcquire(StoragePrometheusOutcomes.Lease.Tombstoned);
            metrics.AdjustLeasesActive(2);
            metrics.AdjustLeaseDrainWaiting(1);
            metrics.ObserveLeaseDrainSeconds(0.05);
            metrics.RecordLeaseDrain(StoragePrometheusOutcomes.LeaseDrain.Success);
            metrics.AdjustLeaseDrainWaiting(-1);
            metrics.AdjustLeasesActive(-2);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(1, Value(text, "storage_lease_acquires_total", ("instance", Instance), ("result", "success")));
            Assert.Equal(1, Value(text, "storage_lease_acquires_total", ("instance", Instance), ("result", "tombstoned")));
            Assert.Equal(0, Value(text, "storage_leases_active", ("instance", Instance)));
            Assert.Equal(0, Value(text, "storage_lease_drain_waiting", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_lease_drain_outcomes_total", ("instance", Instance), ("result", "success")));
        }

        [Fact]
        public async Task Exporter_liveness_and_push_attempts_are_recorded()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.SetUp(true);
            metrics.SetStartTimeSeconds(1_700_000_000);
            metrics.SetExporterEnabled(true);
            metrics.RecordPrometheusPushAttempt();
            metrics.RecordPrometheusPushAttempt();
            metrics.RecordPrometheusPushSuccess();
            metrics.SetLastPushTimestampSeconds(1_700_000_100);
            metrics.SetPrometheusExporterUp(true);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(1, Value(text, "storage_up", ("instance", Instance)));
            Assert.Equal(1_700_000_000, Value(text, "storage_start_time_seconds", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_exporter_enabled", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_prometheus_exporter_up", ("instance", Instance)));
            Assert.Equal(1_700_000_100, Value(text, "storage_last_push_timestamp_seconds", ("instance", Instance)));
            Assert.Equal(2, Value(text, "storage_prometheus_push_attempts_total", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_prometheus_push_successes_total", ("instance", Instance)));

            metrics.SetUp(false);
            metrics.SetExporterEnabled(false);
            metrics.SetPrometheusExporterUp(false);
            var stopped = await CollectAsync(metrics.Registry);
            Assert.Equal(0, Value(stopped, "storage_up", ("instance", Instance)));
            Assert.Equal(0, Value(stopped, "storage_exporter_enabled", ("instance", Instance)));
            Assert.Equal(0, Value(stopped, "storage_prometheus_exporter_up", ("instance", Instance)));
        }

        [Fact]
        public async Task Process_runtime_cpu_ratio_and_threadpool_gauges_publish()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.SetProcessRuntimeGauges(
                cpuRatio: 1.25,
                uptimeSeconds: 42,
                threadPoolWorkers: 4,
                threadPoolWorkersAvailable: 100,
                threadPoolCompletionPort: 2,
                threadPoolQueueLength: 7);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(1.25, Value(text, "storage_process_cpu_ratio", ("instance", Instance)));
            Assert.Equal(42, Value(text, "storage_process_uptime_seconds", ("instance", Instance)));
            Assert.Equal(4, Value(text, "storage_threadpool_workers", ("instance", Instance)));
            Assert.Equal(100, Value(text, "storage_threadpool_workers_available", ("instance", Instance)));
            Assert.Equal(2, Value(text, "storage_threadpool_completion_port", ("instance", Instance)));
            Assert.Equal(7, Value(text, "storage_threadpool_queue_length", ("instance", Instance)));
        }

        [Fact]
        public async Task Session_peak_tls_inflight_and_connection_failures_are_bounded()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.ObserveSessionSeconds(1.5);
            metrics.SetConnectionsPeak(12);
            metrics.AdjustTlsHandshakesInFlight(1);
            metrics.AdjustTlsHandshakesInFlight(-1);
            metrics.RecordConnectionFailure(StoragePrometheusOutcomes.ConnectionFailure.Capacity);
            metrics.RecordConnectionFailure("ip:1.2.3.4");

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(12, Value(text, "storage_connections_peak", ("instance", Instance)));
            Assert.Equal(0, Value(text, "storage_tls_handshakes_in_flight", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_connection_failures_total", ("instance", Instance), ("reason", "capacity")));
            Assert.Equal(1, Value(text, "storage_connection_failures_total", ("instance", Instance), ("reason", "other")));
            Assert.DoesNotContain("1.2.3.4", text, StringComparison.Ordinal);
        }

        [Fact]
        public async Task Worker_recovery_and_hot_deleted_bytes_increment_once()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.RecordWorkerRecovery(StoragePrometheusWorkers.VolumeHealthMonitor);
            metrics.RecordHotDeletedBytes(4096);
            metrics.RecordHotDeletedBytes(0);
            metrics.RecordHotDeletedBytes(-1);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(1, Value(text, "storage_worker_recoveries_total", ("instance", Instance), ("worker", "volume_health_monitor")));
            Assert.Equal(4096, Value(text, "storage_hot_deleted_bytes_total", ("instance", Instance)));
        }

        [Fact]
        public async Task Sqlite_committed_is_not_named_durable()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.RecordArticlesSqliteCommitted(5);
            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(5, Value(text, "storage_articles_sqlite_committed_total", ("instance", Instance)));
            Assert.DoesNotContain("storage_articles_durable_published_total", text, StringComparison.Ordinal);
        }

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }

        private static double? Value(string exposition, string name, params (string Label, string Value)[] labels)
        {
            var needle = name + "{";
            foreach (var line in exposition.Split('\n'))
            {
                if (!line.StartsWith(needle, StringComparison.Ordinal))
                {
                    continue;
                }

                var ok = true;
                foreach (var (label, value) in labels)
                {
                    if (!line.Contains($"{label}=\"{value}\"", StringComparison.Ordinal))
                    {
                        ok = false;
                        break;
                    }
                }

                if (!ok)
                {
                    continue;
                }

                var space = line.LastIndexOf(' ');
                if (space < 0)
                {
                    return null;
                }

                return double.Parse(line[(space + 1)..], System.Globalization.CultureInfo.InvariantCulture);
            }

            return null;
        }
    }
}

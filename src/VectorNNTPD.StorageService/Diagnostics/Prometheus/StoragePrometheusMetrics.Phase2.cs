using System.Collections.Frozen;
using Prometheus;

namespace VectorNNTPD.StorageService.Diagnostics.Prometheus
{
    /// <summary>Phase 2 instruments: RAM durability backlog, tier I/O, leases, liveness, CPU/thread-pool, recovery.</summary>
    internal sealed partial class StoragePrometheusMetrics
    {
        private static readonly string[] IoLabels = ["instance", "storage_tier", "op"];
        private static readonly string[] ReasonOnlyLabels = ["instance", "reason"];

        private static readonly FrozenSet<string> IoOps = Closed(
            StoragePrometheusIoOps.Read,
            StoragePrometheusIoOps.Write,
            StoragePrometheusIoOps.Flush,
            StoragePrometheusIoOps.Rename,
            StoragePrometheusIoOps.Delete);

        private static readonly FrozenSet<string> LeaseResults = Closed(
            StoragePrometheusOutcomes.Lease.Success,
            StoragePrometheusOutcomes.Lease.Tombstoned);

        private static readonly FrozenSet<string> LeaseDrainResults = Closed(
            StoragePrometheusOutcomes.LeaseDrain.Success,
            StoragePrometheusOutcomes.LeaseDrain.Timeout,
            StoragePrometheusOutcomes.LeaseDrain.Cancelled);

        private static readonly FrozenSet<string> ConnectionFailureReasons = Closed(
            StoragePrometheusOutcomes.ConnectionFailure.Capacity,
            StoragePrometheusOutcomes.ConnectionFailure.Handshake,
            StoragePrometheusOutcomes.ConnectionFailure.Other);

        // Active buffer / durability backlog
        private Gauge _activeBufferBytes = null!;
        private Gauge _activeBufferCapacityBytes = null!;
        private Gauge _activeBufferArticles = null!;
        private Gauge _activeSegments = null!;
        private Gauge _ramNotSqliteArticles = null!;
        private Gauge _ramNotSqliteBytes = null!;
        private Gauge _oldestSealedAwaitingDumpAgeSeconds = null!;

        // Storage I/O
        private Counter _storageIoOperations = null!;
        private Counter _storageIoBytes = null!;
        private Histogram _storageIoSeconds = null!;
        private Counter _storageIoFailures = null!;
        private Counter _hotDeletedBytes = null!;

        // Leases
        private Gauge _leasesActive = null!;
        private Counter _leaseAcquires = null!;
        private Histogram _leaseDrainSeconds = null!;
        private Gauge _leaseDrainWaiting = null!;
        private Counter _leaseDrainOutcomes = null!;

        // Liveness / exporter
        private Gauge _up = null!;
        private Gauge _startTimeSeconds = null!;
        private Gauge _exporterEnabled = null!;
        private Counter _prometheusPushAttempts = null!;

        // Process runtime
        private Gauge _processCpuRatio = null!;
        private Gauge _processUptimeSeconds = null!;
        private Gauge _threadPoolWorkers = null!;
        private Gauge _threadPoolWorkersAvailable = null!;
        private Gauge _threadPoolCompletionPort = null!;
        private Gauge _threadPoolQueueLength = null!;

        // Sessions
        private Histogram _sessionSeconds = null!;
        private Gauge _connectionsPeak = null!;
        private Gauge _tlsHandshakesInFlight = null!;
        private Counter _connectionFailures = null!;

        // Recovery
        private Counter _workerRecoveries = null!;

        /// <summary>Creates Phase 2 collectors on the shared factory.</summary>
        private void InitPhase2(IMetricFactory factory)
        {
            _activeBufferBytes = NewGauge(factory, "storage_active_buffer_bytes", "Active writable RAM segment used bytes (sampled).", InstanceLabel);
            _activeBufferCapacityBytes = NewGauge(factory, "storage_active_buffer_capacity_bytes", "Active writable RAM segment capacity bytes (sampled).", InstanceLabel);
            _activeBufferArticles = NewGauge(factory, "storage_active_buffer_articles", "Articles in the active writable RAM segment (sampled).", InstanceLabel);
            _activeSegments = NewGauge(factory, "storage_active_segments", "Active writable RAM segments (0 or 1; sampled).", InstanceLabel);
            _ramNotSqliteArticles = NewGauge(factory, "storage_ram_not_sqlite_committed_articles", "Articles in RAM active+sealed-undumped paths not yet SQLite-committed (sampled).", InstanceLabel);
            _ramNotSqliteBytes = NewGauge(factory, "storage_ram_not_sqlite_committed_bytes", "Bytes in RAM active+sealed-undumped paths not yet SQLite-committed (sampled).", InstanceLabel);
            _oldestSealedAwaitingDumpAgeSeconds = NewGauge(factory, "storage_oldest_sealed_awaiting_dump_age_seconds", "Age of the oldest sealed segment awaiting dump (0 when none; sampled).", InstanceLabel);

            _storageIoOperations = NewCounter(factory, "storage_io_operations_total", "Storage filesystem operations by tier and op.", IoLabels);
            _storageIoBytes = NewCounter(factory, "storage_io_bytes_total", "Storage filesystem bytes by tier and op.", IoLabels);
            _storageIoSeconds = NewHistogram(factory, "storage_io_seconds", "Storage filesystem operation duration by tier and op.", IoLabels, LatencyBuckets);
            _storageIoFailures = NewCounter(factory, "storage_io_failures_total", "Storage filesystem operation failures by tier and op.", IoLabels);
            _hotDeletedBytes = NewCounter(factory, "storage_hot_deleted_bytes_total", "Hot segment bytes deleted after successful physical removal.", InstanceLabel);

            _leasesActive = NewGauge(factory, "storage_leases_active", "Outstanding disk segment reader leases (aggregate).", InstanceLabel);
            _leaseAcquires = NewCounter(factory, "storage_lease_acquires_total", "Disk segment lease acquisition attempts.", ResultLabels);
            _leaseDrainSeconds = NewHistogram(factory, "storage_lease_drain_seconds", "Lease drain wait duration.", InstanceLabel, LatencyBuckets);
            _leaseDrainWaiting = NewGauge(factory, "storage_lease_drain_waiting", "Operations currently waiting for lease drain.", InstanceLabel);
            _leaseDrainOutcomes = NewCounter(factory, "storage_lease_drain_outcomes_total", "Lease drain terminal outcomes.", ResultLabels);

            _up = NewGauge(factory, "storage_up", "1 while the Storage Prometheus exporter loop is running.", InstanceLabel);
            _startTimeSeconds = NewGauge(factory, "storage_start_time_seconds", "Unix timestamp when this Storage process started.", InstanceLabel);
            _exporterEnabled = NewGauge(factory, "storage_exporter_enabled", "1 when Pushgateway export is enabled for a valid prometheusurl.", InstanceLabel);
            _prometheusPushAttempts = NewCounter(factory, "storage_prometheus_push_attempts_total", "Pushgateway push attempts (success and failure).", InstanceLabel);

            _processCpuRatio = NewGauge(factory, "storage_process_cpu_ratio", "Process CPU time delta / wall time over the sample interval (1.0 = one full core).", InstanceLabel);
            _processUptimeSeconds = NewGauge(factory, "storage_process_uptime_seconds", "Process uptime in seconds.", InstanceLabel);
            _threadPoolWorkers = NewGauge(factory, "storage_threadpool_workers", "Busy ThreadPool worker threads (max − available).", InstanceLabel);
            _threadPoolWorkersAvailable = NewGauge(factory, "storage_threadpool_workers_available", "Available ThreadPool worker threads.", InstanceLabel);
            _threadPoolCompletionPort = NewGauge(factory, "storage_threadpool_completion_port", "Busy ThreadPool completion-port threads (max − available).", InstanceLabel);
            _threadPoolQueueLength = NewGauge(factory, "storage_threadpool_queue_length", "Pending ThreadPool work items when reported by the runtime; else 0.", InstanceLabel);

            _sessionSeconds = NewHistogram(factory, "storage_session_seconds", "NNTP feed session duration (accept through close).", InstanceLabel, LatencyBuckets);
            _connectionsPeak = NewGauge(factory, "storage_connections_peak", "High-water mark of concurrent admitted connections this process.", InstanceLabel);
            _tlsHandshakesInFlight = NewGauge(factory, "storage_tls_handshakes_in_flight", "Connections currently in TLS handshake.", InstanceLabel);
            _connectionFailures = NewCounter(factory, "storage_connection_failures_total", "Connection establishment failures by bounded reason.", ReasonOnlyLabels);

            _workerRecoveries = NewCounter(factory, "storage_worker_recoveries_total", "Worker recoveries after a prior failure (successful healthy work).", WorkerLabels);
        }

        /// <inheritdoc />
        public void SetActiveBuffer(long bytes, long capacityBytes, long articles, long activeSegments)
        {
            _activeBufferBytes.WithLabels(_instance).Set(Math.Max(0, bytes));
            _activeBufferCapacityBytes.WithLabels(_instance).Set(Math.Max(0, capacityBytes));
            _activeBufferArticles.WithLabels(_instance).Set(Math.Max(0, articles));
            _activeSegments.WithLabels(_instance).Set(Math.Max(0, activeSegments));
        }

        /// <inheritdoc />
        public void SetRamNotSqliteCommitted(long articles, long bytes)
        {
            _ramNotSqliteArticles.WithLabels(_instance).Set(Math.Max(0, articles));
            _ramNotSqliteBytes.WithLabels(_instance).Set(Math.Max(0, bytes));
        }

        /// <inheritdoc />
        public void SetOldestSealedAwaitingDumpAgeSeconds(double seconds) =>
            _oldestSealedAwaitingDumpAgeSeconds.WithLabels(_instance).Set(seconds < 0 ? 0 : seconds);

        /// <inheritdoc />
        public void RecordStorageIo(string storageTier, string op, long bytes, double seconds)
        {
            var tier = Bound(storageTier, Tiers);
            var operation = Bound(op, IoOps);
            _storageIoOperations.WithLabels(_instance, tier, operation).Inc();
            if (bytes > 0)
            {
                _storageIoBytes.WithLabels(_instance, tier, operation).Inc(bytes);
            }

            if (seconds >= 0)
            {
                _storageIoSeconds.WithLabels(_instance, tier, operation).Observe(seconds);
            }
        }

        /// <inheritdoc />
        public void RecordStorageIoFailure(string storageTier, string op) =>
            _storageIoFailures.WithLabels(_instance, Bound(storageTier, Tiers), Bound(op, IoOps)).Inc();

        /// <inheritdoc />
        public void AdjustLeasesActive(int delta) =>
            AdjustGauge(_leasesActive.WithLabels(_instance), delta);

        /// <inheritdoc />
        public void RecordLeaseAcquire(string result) =>
            _leaseAcquires.WithLabels(_instance, Bound(result, LeaseResults)).Inc();

        /// <inheritdoc />
        public void ObserveLeaseDrainSeconds(double seconds)
        {
            if (seconds >= 0)
            {
                _leaseDrainSeconds.WithLabels(_instance).Observe(seconds);
            }
        }

        /// <inheritdoc />
        public void AdjustLeaseDrainWaiting(int delta) =>
            AdjustGauge(_leaseDrainWaiting.WithLabels(_instance), delta);

        /// <inheritdoc />
        public void RecordLeaseDrain(string result) =>
            _leaseDrainOutcomes.WithLabels(_instance, Bound(result, LeaseDrainResults)).Inc();

        /// <inheritdoc />
        public void SetUp(bool up) =>
            _up.WithLabels(_instance).Set(up ? 1 : 0);

        /// <inheritdoc />
        public void SetStartTimeSeconds(double unixSeconds) =>
            _startTimeSeconds.WithLabels(_instance).Set(unixSeconds);

        /// <inheritdoc />
        public void SetExporterEnabled(bool enabled) =>
            _exporterEnabled.WithLabels(_instance).Set(enabled ? 1 : 0);

        /// <inheritdoc />
        public void RecordPrometheusPushAttempt() =>
            _prometheusPushAttempts.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void SetProcessRuntimeGauges(
            double cpuRatio,
            double uptimeSeconds,
            long threadPoolWorkers,
            long threadPoolWorkersAvailable,
            long threadPoolCompletionPort,
            long threadPoolQueueLength)
        {
            _processCpuRatio.WithLabels(_instance).Set(cpuRatio < 0 ? 0 : cpuRatio);
            _processUptimeSeconds.WithLabels(_instance).Set(uptimeSeconds < 0 ? 0 : uptimeSeconds);
            _threadPoolWorkers.WithLabels(_instance).Set(Math.Max(0, threadPoolWorkers));
            _threadPoolWorkersAvailable.WithLabels(_instance).Set(Math.Max(0, threadPoolWorkersAvailable));
            _threadPoolCompletionPort.WithLabels(_instance).Set(Math.Max(0, threadPoolCompletionPort));
            _threadPoolQueueLength.WithLabels(_instance).Set(Math.Max(0, threadPoolQueueLength));
        }

        /// <inheritdoc />
        public void ObserveSessionSeconds(double seconds)
        {
            if (seconds >= 0)
            {
                _sessionSeconds.WithLabels(_instance).Observe(seconds);
            }
        }

        /// <inheritdoc />
        public void SetConnectionsPeak(long peak) =>
            _connectionsPeak.WithLabels(_instance).Set(Math.Max(0, peak));

        /// <inheritdoc />
        public void AdjustTlsHandshakesInFlight(int delta) =>
            AdjustGauge(_tlsHandshakesInFlight.WithLabels(_instance), delta);

        /// <inheritdoc />
        public void RecordConnectionFailure(string reason) =>
            _connectionFailures.WithLabels(_instance, Bound(reason, ConnectionFailureReasons)).Inc();

        /// <inheritdoc />
        public void RecordWorkerRecovery(string worker) =>
            _workerRecoveries.WithLabels(_instance, Bound(worker, Workers)).Inc();

        /// <inheritdoc />
        public void RecordHotDeletedBytes(long bytes) =>
            IncPositive(_hotDeletedBytes.WithLabels(_instance), bytes);
    }
}

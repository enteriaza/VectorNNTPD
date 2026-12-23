using System.Collections.Frozen;
using Prometheus;

namespace VectorNNTPD.StorageService.Diagnostics.Prometheus
{
    /// <summary>
    /// Prometheus instruments for StorageService, labeled by instance FQDN and bounded dimensions only.
    /// </summary>
    /// <remarks>
    /// Uses a dedicated <see cref="CollectorRegistry"/> so tests and the push exporter do not share process-wide
    /// default collectors. All metric names carry the <c>storage_</c> prefix. Label cardinality is bounded:
    /// every non-instance label value is checked against a closed set and mapped to
    /// <see cref="StoragePrometheusOutcomes.Other"/> when it is not a member. Article IDs, segment IDs, paths, IP
    /// addresses, and volume IDs are never labels.
    /// </remarks>
    internal sealed partial class StoragePrometheusMetrics : IStoragePrometheusMetrics, IDisposable
    {
        /// <summary>Ambient install for hot-path sites that cannot take a constructor dependency.</summary>
        private static IStoragePrometheusMetrics? _installed;

        /// <summary>No-op used when nothing is installed.</summary>
        private static readonly IStoragePrometheusMetrics Null = new NullStoragePrometheusMetrics();

        /// <summary>Seconds buckets spanning sub-millisecond local work through slow disk and broker operations.</summary>
        private static readonly double[] LatencyBuckets =
        [
            0.0001, 0.00025, 0.0005, 0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120,
        ];

        /// <summary>Payload size buckets in bytes (1 KiB through 10 MiB).</summary>
        private static readonly double[] PayloadBuckets =
        [
            1024, 4 * 1024, 16 * 1024, 64 * 1024, 256 * 1024, 1024 * 1024, 2 * 1024 * 1024, 5 * 1024 * 1024, 10 * 1024 * 1024,
        ];

        /// <summary>Segment size buckets in bytes (64 KiB through 256 MiB).</summary>
        private static readonly double[] SegmentSizeBuckets =
        [
            64d * 1024, 256d * 1024, 1024d * 1024, 4d * 1024 * 1024, 16d * 1024 * 1024, 64d * 1024 * 1024, 256d * 1024 * 1024,
        ];

        /// <summary>Articles-per-segment buckets (single article through one million).</summary>
        private static readonly double[] ArticlesPerSegmentBuckets =
        [
            1, 10, 100, 1_000, 5_000, 10_000, 50_000, 100_000, 500_000, 1_000_000,
        ];

        /// <summary>Seconds buckets for multi-second migration work (50 ms through 10 minutes).</summary>
        private static readonly double[] MigrationBuckets =
        [
            0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600,
        ];

        private static readonly string[] InstanceLabel = ["instance"];
        private static readonly string[] ResultLabels = ["instance", "result"];
        private static readonly string[] ReasonLabels = ["instance", "reason"];
        private static readonly string[] PhaseLabels = ["instance", "phase"];
        private static readonly string[] TierLabels = ["instance", "storage_tier"];
        private static readonly string[] CommandLabels = ["instance", "command"];
        private static readonly string[] WorkerLabels = ["instance", "worker"];
        private static readonly string[] GenerationLabels = ["instance", "generation"];
        private static readonly string[] SqliteBusyLabels = ["instance", "database"];
        private static readonly string[] SqliteTransactionLabels = ["instance", "database", "operation", "result"];
        private static readonly string[] SqliteDurationLabels = ["instance", "database", "operation"];
        private static readonly string[] SqliteRowLabels = ["instance", "database", "operation", "op_type"];

        private static readonly FrozenSet<string> TakeThisResults = Closed(
            StoragePrometheusOutcomes.TakeThis.Accepted,
            StoragePrometheusOutcomes.TakeThis.Duplicate,
            StoragePrometheusOutcomes.TakeThis.Rejected,
            StoragePrometheusOutcomes.TakeThis.Failed);

        private static readonly FrozenSet<string> ArticleResults = Closed(
            StoragePrometheusOutcomes.Article.Found,
            StoragePrometheusOutcomes.Article.NotFound,
            StoragePrometheusOutcomes.Article.Unavailable,
            StoragePrometheusOutcomes.Article.Error);

        private static readonly FrozenSet<string> CacheRequestResults = Closed(
            StoragePrometheusOutcomes.CacheRequest.Hit,
            StoragePrometheusOutcomes.CacheRequest.MissSilent,
            StoragePrometheusOutcomes.CacheRequest.NackRequeue,
            StoragePrometheusOutcomes.CacheRequest.NackDrop,
            StoragePrometheusOutcomes.CacheRequest.Error);

        private static readonly FrozenSet<string> SqliteResults = Closed(
            StoragePrometheusOutcomes.Sqlite.Commit,
            StoragePrometheusOutcomes.Sqlite.Rollback,
            StoragePrometheusOutcomes.Sqlite.Error);

        private static readonly FrozenSet<string> TlsHandshakeResults = Closed(
            StoragePrometheusOutcomes.TlsHandshake.Success,
            StoragePrometheusOutcomes.TlsHandshake.Failure,
            StoragePrometheusOutcomes.TlsHandshake.Timeout);

        private static readonly FrozenSet<string> DeferredFlushResults = Closed(
            StoragePrometheusOutcomes.DeferredFlush.Success,
            StoragePrometheusOutcomes.DeferredFlush.Failure);

        private static readonly FrozenSet<string> MigrationDeferralReasons = Closed(
            StoragePrometheusOutcomes.MigrationDeferral.Health,
            StoragePrometheusOutcomes.MigrationDeferral.Capacity);

        private static readonly FrozenSet<string> MigrationPhases = Closed(
            StoragePrometheusOutcomes.MigrationPhase.Copy,
            StoragePrometheusOutcomes.MigrationPhase.Flush,
            StoragePrometheusOutcomes.MigrationPhase.Sqlite,
            StoragePrometheusOutcomes.MigrationPhase.LeaseDrain,
            StoragePrometheusOutcomes.MigrationPhase.Delete);

        private static readonly FrozenSet<string> Tiers = Closed(
            StoragePrometheusTiers.Ram,
            StoragePrometheusTiers.RwCache,
            StoragePrometheusTiers.RoCache);

        private static readonly FrozenSet<string> Databases = Closed(
            StoragePrometheusDatabases.Articles,
            StoragePrometheusDatabases.Metadata);

        private static readonly FrozenSet<string> Operations = Closed(
            StoragePrometheusOperations.IndexPublish,
            StoragePrometheusOperations.IndexDelete,
            StoragePrometheusOperations.LocationUpdate,
            StoragePrometheusOperations.StartupLoad,
            StoragePrometheusOperations.VolumeInventory,
            StoragePrometheusOperations.SmartObservation);

        private static readonly FrozenSet<string> SqliteOpTypes = Closed(
            StoragePrometheusSqliteOpTypes.Insert,
            StoragePrometheusSqliteOpTypes.Update,
            StoragePrometheusSqliteOpTypes.Delete,
            StoragePrometheusSqliteOpTypes.Ignore);

        private static readonly FrozenSet<string> Commands = Closed(
            StoragePrometheusCommands.Article,
            StoragePrometheusCommands.TakeThis,
            StoragePrometheusCommands.Quit,
            StoragePrometheusCommands.Other);

        private static readonly FrozenSet<string> Workers = Closed(
            StoragePrometheusWorkers.Listener,
            StoragePrometheusWorkers.CacheConsumer,
            StoragePrometheusWorkers.AdvertisementPublisher,
            StoragePrometheusWorkers.VolumeHealthMonitor,
            StoragePrometheusWorkers.SmartMonitoring,
            StoragePrometheusWorkers.CapacityMonitor,
            StoragePrometheusWorkers.SegmentDump,
            StoragePrometheusWorkers.Migration,
            StoragePrometheusWorkers.Retention,
            StoragePrometheusWorkers.Acme,
            StoragePrometheusWorkers.PrometheusPush,
            StoragePrometheusWorkers.Sampler);

        private readonly CollectorRegistry _registry;
        private readonly string _instance;

        // Ingestion
        private readonly Counter _takeThisReceived;
        private readonly Counter _takeThisOutcomes;
        private readonly Gauge _takeThisInFlight;
        private readonly Counter _takeThisPayloadBytesTotal;
        private readonly Histogram _takeThisPayloadBytes;
        private readonly Histogram _takeThisDuration;
        private readonly Counter _articlesRamAccepted;
        private readonly Counter _articlesSqliteCommitted;

        // Index
        private readonly Gauge _indexedArticles;
        private readonly Gauge _indexedArticlesEstimated;

        // Segments
        private readonly Counter _segmentsDumped;
        private readonly Counter _segmentDumpFailures;
        private readonly Counter _dumpBytes;
        private readonly Gauge _sealedAwaitingDump;
        private readonly Gauge _sealedAwaitingDumpBytes;
        private readonly Gauge _dumpInProgress;
        private readonly Gauge _dumpInProgressBytes;
        private readonly Histogram _dumpDuration;
        private readonly Histogram _segmentSizeBytes;
        private readonly Histogram _articlesPerSegment;
        private readonly Counter _backpressureEvents;
        private readonly Counter _rotations;
        private readonly Counter _deferredFlush;
        private readonly Gauge _rwCacheRetainedBytes;
        private readonly Gauge _rwCacheCapacityBytes;
        private readonly Gauge _rwCacheRetainedSegments;
        private readonly Gauge _coldSegments;
        private readonly Gauge _dumpQueueDepth;

        // Migration
        private readonly Counter _migrationStarted;
        private readonly Counter _migrationCompleted;
        private readonly Counter _migrationFailed;
        private readonly Counter _migrationRetries;
        private readonly Gauge _migrationActive;
        private readonly Counter _migrationBytes;
        private readonly Gauge _migrationBytesInFlight;
        private readonly Counter _migrationDeferred;
        private readonly Counter _migrationColdEvictions;
        private readonly Histogram _migrationDuration;
        private readonly Histogram _migrationPhase;

        // Retention
        private readonly Counter _retentionEvictions;
        private readonly Counter _retentionBytesReclaimed;
        private readonly Gauge _retentionPendingDelete;
        private readonly Gauge _retentionOverTarget;

        // SQLite
        private readonly Counter _sqliteTransactions;
        private readonly Histogram _sqliteTransactionDuration;
        private readonly Counter _sqliteRows;
        private readonly Counter _sqliteBusy;

        // ARTICLE / reads
        private readonly Counter _articleRequests;
        private readonly Counter _articleOutcomes;
        private readonly Counter _articleTier;
        private readonly Histogram _articleRead;
        private readonly Counter _articleBytes;
        private readonly Gauge _articleReadsInFlight;

        // Network
        private readonly Counter _connectionsAccepted;
        private readonly Gauge _connectionsActive;
        private readonly Counter _connectionsClosed;
        private readonly Counter _tlsHandshakes;
        private readonly Histogram _tlsHandshakeDuration;
        private readonly Counter _protocolCommands;
        private readonly Counter _protocolErrors;

        // RabbitMQ cache requests
        private readonly Counter _cacheRequestsReceived;
        private readonly Counter _cacheRequestOutcomes;
        private readonly Histogram _cacheRequestDuration;
        private readonly Gauge _cacheRequestsInFlight;
        private readonly Counter _rabbitMqChannelRecoveries;
        private readonly Counter _rabbitMqConnectionRecoveries;

        // Workers
        private readonly Gauge _workerRunning;
        private readonly Gauge _workerLastSuccess;
        private readonly Counter _workerFailures;

        // Process
        private readonly Gauge _processWorkingSet;
        private readonly Gauge _processPrivateBytes;
        private readonly Gauge _processManagedHeap;
        private readonly Gauge _processGcCollections;

        // Volumes
        private readonly Gauge _volumesConfigured;
        private readonly Gauge _volumesHealthy;
        private readonly Gauge _volumesDegraded;
        private readonly Gauge _volumesUnavailable;
        private readonly Gauge _volumesIoOutstanding;
        private readonly Counter _volumesIoRejected;

        // Capacity
        private readonly Gauge _roCacheAvailableBytes;
        private readonly Gauge _roCacheUsedBytes;
        private readonly Gauge _roCacheTotalBytes;

        // Push health
        private readonly Counter _prometheusPushSuccesses;
        private readonly Counter _prometheusPushFailures;
        private readonly Gauge _prometheusLastSuccessTimestamp;
        private readonly Gauge _prometheusExporterUp;

        private int _disposed;

        /// <summary>
        /// Creates instruments on a dedicated registry labeled with <paramref name="instanceFqdn"/>.
        /// </summary>
        /// <param name="instanceFqdn">Stable Storage FQDN used as the <c>instance</c> label.</param>
        /// <param name="registry">Optional registry; when null a new private registry is created.</param>
        internal StoragePrometheusMetrics(string instanceFqdn, CollectorRegistry? registry = null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(instanceFqdn);
            _instance = instanceFqdn.Trim();
            _registry = registry ?? Metrics.NewCustomRegistry();

            var factory = Metrics.WithCustomRegistry(_registry);

            // Ingestion
            _takeThisReceived = NewCounter(factory, "storage_takethis_received_total", "TAKETHIS commands received.", InstanceLabel);
            _takeThisOutcomes = NewCounter(factory, "storage_takethis_outcomes_total", "Terminal TAKETHIS outcomes (exactly one per received command).", ResultLabels);
            _takeThisInFlight = NewGauge(factory, "storage_takethis_in_flight", "TAKETHIS commands currently being handled.", InstanceLabel);
            _takeThisPayloadBytesTotal = NewCounter(factory, "storage_takethis_payload_bytes_total", "Cumulative TAKETHIS payload bytes received.", InstanceLabel);
            _takeThisPayloadBytes = NewHistogram(factory, "storage_takethis_payload_bytes", "TAKETHIS payload size distribution.", InstanceLabel, PayloadBuckets);
            _takeThisDuration = NewHistogram(factory, "storage_takethis_duration_seconds", "TAKETHIS handling duration (command through status written).", InstanceLabel, LatencyBuckets);
            _articlesRamAccepted = NewCounter(factory, "storage_articles_ram_accepted_total", "Articles accepted into RAM (queue admission, not durability).", InstanceLabel);
            // SQLite commit of indexed articles after hot segment publish. WAL + synchronous=NORMAL is not
            // power-loss durable; the series name must not imply physical durability.
            _articlesSqliteCommitted = NewCounter(factory, "storage_articles_sqlite_committed_total", "Articles committed to ArticlesDB after hot segment publish (SQLite commit; not power-loss durability).", InstanceLabel);

            // Index
            _indexedArticles = NewGauge(factory, "storage_indexed_articles", "Articles in the published index (sampled).", InstanceLabel);
            _indexedArticlesEstimated = NewGauge(factory, "storage_indexed_articles_estimated", "Estimated article count when the index supplies one (sampled).", InstanceLabel);

            // Segments
            _segmentsDumped = NewCounter(factory, "storage_segments_dumped_total", "Segments dumped to disk.", InstanceLabel);
            _segmentDumpFailures = NewCounter(factory, "storage_segments_dump_failures_total", "Segment dump failures.", InstanceLabel);
            _dumpBytes = NewCounter(factory, "storage_dump_bytes_total", "Cumulative segment bytes dumped to disk.", InstanceLabel);
            _sealedAwaitingDump = NewGauge(factory, "storage_sealed_awaiting_dump", "Sealed segments awaiting dump.", InstanceLabel);
            _sealedAwaitingDumpBytes = NewGauge(factory, "storage_sealed_awaiting_dump_bytes", "Bytes held by sealed segments awaiting dump.", InstanceLabel);
            _dumpInProgress = NewGauge(factory, "storage_dump_in_progress", "Segments currently being dumped.", InstanceLabel);
            _dumpInProgressBytes = NewGauge(factory, "storage_dump_in_progress_bytes", "Bytes of segments currently being dumped.", InstanceLabel);
            _dumpDuration = NewHistogram(factory, "storage_dump_duration_seconds", "Segment dump duration.", InstanceLabel, LatencyBuckets);
            _segmentSizeBytes = NewHistogram(factory, "storage_segment_size_bytes", "Sealed segment size distribution.", InstanceLabel, SegmentSizeBuckets);
            _articlesPerSegment = NewHistogram(factory, "storage_articles_per_segment", "Articles per sealed segment.", InstanceLabel, ArticlesPerSegmentBuckets);
            _backpressureEvents = NewCounter(factory, "storage_backpressure_events_total", "Ingest backpressure events.", InstanceLabel);
            _rotations = NewCounter(factory, "storage_rotations_total", "Active segment rotations.", InstanceLabel);
            _deferredFlush = NewCounter(factory, "storage_deferred_flush_total", "Deferred flush outcomes.", ResultLabels);
            _rwCacheRetainedBytes = NewGauge(factory, "storage_rwcache_retained_bytes", "Bytes retained in the RWCache.", InstanceLabel);
            _rwCacheCapacityBytes = NewGauge(factory, "storage_rwcache_capacity_bytes", "Configured RWCache capacity in bytes.", InstanceLabel);
            _rwCacheRetainedSegments = NewGauge(factory, "storage_rwcache_retained_segments", "Segments retained in the RWCache.", InstanceLabel);
            _coldSegments = NewGauge(factory, "storage_cold_segments", "Segments on cold volumes.", InstanceLabel);
            _dumpQueueDepth = NewGauge(factory, "storage_dump_queue_depth", "Dump queue indicator (0 or 1).", InstanceLabel);

            // Migration
            _migrationStarted = NewCounter(factory, "storage_migration_started_total", "Segment migrations started.", InstanceLabel);
            _migrationCompleted = NewCounter(factory, "storage_migration_completed_total", "Segment migrations completed.", InstanceLabel);
            _migrationFailed = NewCounter(factory, "storage_migration_failed_total", "Segment migrations failed.", InstanceLabel);
            _migrationRetries = NewCounter(factory, "storage_migration_retries_total", "Segment migration retries.", InstanceLabel);
            _migrationActive = NewGauge(factory, "storage_migration_active", "Segment migrations currently running.", InstanceLabel);
            _migrationBytes = NewCounter(factory, "storage_migration_bytes_total", "Cumulative bytes migrated.", InstanceLabel);
            _migrationBytesInFlight = NewGauge(factory, "storage_migration_bytes_in_flight", "Bytes of segments currently being migrated.", InstanceLabel);
            _migrationDeferred = NewCounter(factory, "storage_migration_deferred_total", "Migrations deferred by reason.", ReasonLabels);
            _migrationColdEvictions = NewCounter(factory, "storage_migration_cold_evictions_total", "Cold segments evicted to make room for migration.", InstanceLabel);
            _migrationDuration = NewHistogram(factory, "storage_migration_duration_seconds", "Total segment migration duration.", InstanceLabel, MigrationBuckets);
            _migrationPhase = NewHistogram(factory, "storage_migration_phase_seconds", "Segment migration duration by phase.", PhaseLabels, MigrationBuckets);

            // Retention
            _retentionEvictions = NewCounter(factory, "storage_retention_evictions_total", "Segments evicted by retention.", InstanceLabel);
            _retentionBytesReclaimed = NewCounter(factory, "storage_retention_bytes_reclaimed_total", "Bytes reclaimed by retention.", InstanceLabel);
            _retentionPendingDelete = NewGauge(factory, "storage_retention_pending_delete", "Segments awaiting deletion.", InstanceLabel);
            _retentionOverTarget = NewGauge(factory, "storage_retention_over_target", "1 when retained data exceeds the retention target, else 0.", InstanceLabel);

            // SQLite
            _sqliteTransactions = NewCounter(factory, "storage_sqlite_transactions_total", "SQLite transactions by terminal result.", SqliteTransactionLabels);
            _sqliteTransactionDuration = NewHistogram(factory, "storage_sqlite_transaction_seconds", "SQLite transaction duration.", SqliteDurationLabels, LatencyBuckets);
            _sqliteRows = NewCounter(factory, "storage_sqlite_rows_total", "SQLite rows affected by operation type.", SqliteRowLabels);
            _sqliteBusy = NewCounter(factory, "storage_sqlite_busy_total", "SQLite busy/locked events.", SqliteBusyLabels);

            // ARTICLE / reads
            _articleRequests = NewCounter(factory, "storage_article_requests_total", "ARTICLE requests received.", InstanceLabel);
            _articleOutcomes = NewCounter(factory, "storage_article_outcomes_total", "Terminal ARTICLE outcomes (exactly one per request).", ResultLabels);
            _articleTier = NewCounter(factory, "storage_article_tier_total", "ARTICLE responses by serving storage tier.", TierLabels);
            _articleRead = NewHistogram(factory, "storage_article_read_seconds", "ARTICLE read duration (index lookup through payload materialised).", InstanceLabel, LatencyBuckets);
            _articleBytes = NewCounter(factory, "storage_article_bytes_total", "Cumulative ARTICLE payload bytes served.", InstanceLabel);
            _articleReadsInFlight = NewGauge(factory, "storage_article_reads_in_flight", "ARTICLE reads currently in progress.", InstanceLabel);

            // Network
            _connectionsAccepted = NewCounter(factory, "storage_connections_accepted_total", "Connections accepted.", InstanceLabel);
            _connectionsActive = NewGauge(factory, "storage_connections_active", "Connections currently open.", InstanceLabel);
            _connectionsClosed = NewCounter(factory, "storage_connections_closed_total", "Connections closed.", InstanceLabel);
            _tlsHandshakes = NewCounter(factory, "storage_tls_handshake_total", "TLS handshakes by result.", ResultLabels);
            _tlsHandshakeDuration = NewHistogram(factory, "storage_tls_handshake_seconds", "TLS handshake duration.", InstanceLabel, LatencyBuckets);
            _protocolCommands = NewCounter(factory, "storage_protocol_commands_total", "NNTP commands received by bounded verb.", CommandLabels);
            _protocolErrors = NewCounter(factory, "storage_protocol_errors_total", "NNTP protocol errors.", InstanceLabel);

            // RabbitMQ cache requests
            _cacheRequestsReceived = NewCounter(factory, "storage_cache_requests_received_total", "cache.requests deliveries received.", InstanceLabel);
            _cacheRequestOutcomes = NewCounter(factory, "storage_cache_requests_outcomes_total", "Terminal cache request outcomes (exactly one per received request).", ResultLabels);
            _cacheRequestDuration = NewHistogram(factory, "storage_cache_requests_duration_seconds", "Cache request handling duration (delivery through settlement).", InstanceLabel, LatencyBuckets);
            _cacheRequestsInFlight = NewGauge(factory, "storage_cache_requests_in_flight", "Cache requests currently being handled.", InstanceLabel);
            _rabbitMqChannelRecoveries = NewCounter(factory, "storage_rabbitmq_channel_recoveries_total", "Successful RabbitMQ channel recoveries.", InstanceLabel);
            _rabbitMqConnectionRecoveries = NewCounter(factory, "storage_rabbitmq_connection_recoveries_total", "Successful RabbitMQ connection recoveries.", InstanceLabel);

            // Workers
            _workerRunning = NewGauge(factory, "storage_worker_running", "1 when the worker is running, else 0.", WorkerLabels);
            _workerLastSuccess = NewGauge(factory, "storage_worker_last_success_timestamp_seconds", "Unix timestamp of the worker's last successful iteration (0 = never).", WorkerLabels);
            _workerFailures = NewCounter(factory, "storage_worker_failures_total", "Worker iteration failures.", WorkerLabels);

            // Process
            _processWorkingSet = NewGauge(factory, "storage_process_working_set_bytes", "Process working set.", InstanceLabel);
            _processPrivateBytes = NewGauge(factory, "storage_process_private_bytes", "Process private memory bytes.", InstanceLabel);
            _processManagedHeap = NewGauge(factory, "storage_process_managed_heap_bytes", "GC total memory.", InstanceLabel);
            _processGcCollections = NewGauge(factory, "storage_process_gc_collection_count", "GC collection count by generation.", GenerationLabels);

            // Volumes
            _volumesConfigured = NewGauge(factory, "storage_volumes_configured", "Volumes configured.", InstanceLabel);
            _volumesHealthy = NewGauge(factory, "storage_volumes_healthy", "Volumes in the Healthy state.", InstanceLabel);
            _volumesDegraded = NewGauge(factory, "storage_volumes_degraded", "Volumes in the Degraded state.", InstanceLabel);
            _volumesUnavailable = NewGauge(factory, "storage_volumes_unavailable", "Volumes Failed or otherwise unavailable.", InstanceLabel);
            _volumesIoOutstanding = NewGauge(factory, "storage_volumes_io_outstanding", "Volume I/O operations currently admitted (aggregate).", InstanceLabel);
            _volumesIoRejected = NewCounter(factory, "storage_volumes_io_rejected_total", "Volume I/O admissions rejected by the I/O gates (aggregate).", InstanceLabel);

            // Capacity
            _roCacheAvailableBytes = NewGauge(factory, "storage_rocache_available_bytes", "ROCache available bytes from the capacity snapshot.", InstanceLabel);
            _roCacheUsedBytes = NewGauge(factory, "storage_rocache_used_bytes", "ROCache used bytes from the capacity snapshot.", InstanceLabel);
            _roCacheTotalBytes = NewGauge(factory, "storage_rocache_total_bytes", "ROCache total bytes from the capacity snapshot.", InstanceLabel);

            // Push health
            _prometheusPushSuccesses = NewCounter(factory, "storage_prometheus_push_successes_total", "Successful Pushgateway push operations.", InstanceLabel);
            _prometheusPushFailures = NewCounter(factory, "storage_prometheus_push_failures_total", "Failed Pushgateway push operations.", InstanceLabel);
            _prometheusLastSuccessTimestamp = NewGauge(factory, "storage_last_push_timestamp_seconds", "Unix timestamp of the last successful Pushgateway publishing cycle (0 = never). Authoritative application heartbeat for stale detection.", InstanceLabel);
            _prometheusLastSuccessTimestamp.WithLabels(_instance).Set(0);
            _prometheusExporterUp = NewGauge(factory, "storage_prometheus_exporter_up", "1 when Pushgateway export is armed and the latest push succeeded (or has not failed since arming); 0 when disabled or after push failure. Not proof of current liveness — use storage_last_push_timestamp_seconds.", InstanceLabel);
            _prometheusExporterUp.WithLabels(_instance).Set(0);

            InitPhase2(factory);
        }

        /// <inheritdoc />
        public CollectorRegistry Registry => _registry;

        /// <inheritdoc />
        public string Instance => _instance;

        /// <summary>Currently installed ambient metrics, or a no-op when unset.</summary>
        internal static IStoragePrometheusMetrics Current => Volatile.Read(ref _installed) ?? Null;

        /// <summary>Publishes <paramref name="metrics"/> for ambient hot-path hooks.</summary>
        /// <param name="metrics">Metrics instance, or null to clear.</param>
        internal static void Install(IStoragePrometheusMetrics? metrics) =>
            Volatile.Write(ref _installed, metrics);

        // ---- Ingestion --------------------------------------------------------------------------------------

        /// <inheritdoc />
        public void RecordTakeThisReceived() =>
            _takeThisReceived.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordTakeThisOutcome(string result) =>
            _takeThisOutcomes.WithLabels(_instance, Bound(result, TakeThisResults)).Inc();

        /// <inheritdoc />
        public void AdjustTakeThisInFlight(int delta) =>
            AdjustGauge(_takeThisInFlight.WithLabels(_instance), delta);

        /// <inheritdoc />
        public void ObserveTakeThisPayloadBytes(long bytes)
        {
            if (bytes < 0)
            {
                return;
            }

            _takeThisPayloadBytes.WithLabels(_instance).Observe(bytes);
            if (bytes > 0)
            {
                _takeThisPayloadBytesTotal.WithLabels(_instance).Inc(bytes);
            }
        }

        /// <inheritdoc />
        public void ObserveTakeThisDurationSeconds(double seconds) =>
            _takeThisDuration.WithLabels(_instance).Observe(seconds);

        /// <inheritdoc />
        public void RecordArticleRamAccepted() =>
            _articlesRamAccepted.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordArticlesSqliteCommitted(long count) =>
            IncPositive(_articlesSqliteCommitted.WithLabels(_instance), count);

        // ---- Index ------------------------------------------------------------------------------------------

        /// <inheritdoc />
        public void SetIndexedArticles(long indexedArticles, long? estimatedArticles)
        {
            _indexedArticles.WithLabels(_instance).Set(indexedArticles);
            if (estimatedArticles is { } estimate)
            {
                _indexedArticlesEstimated.WithLabels(_instance).Set(estimate);
            }
        }

        // ---- Segments ---------------------------------------------------------------------------------------

        /// <inheritdoc />
        public void RecordSegmentDumped(long bytes)
        {
            _segmentsDumped.WithLabels(_instance).Inc();
            IncPositive(_dumpBytes.WithLabels(_instance), bytes);
        }

        /// <inheritdoc />
        public void RecordSegmentDumpFailure() =>
            _segmentDumpFailures.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void ObserveSegmentDumpSeconds(double seconds) =>
            _dumpDuration.WithLabels(_instance).Observe(seconds);

        /// <inheritdoc />
        public void ObserveSegmentSizeBytes(long bytes) =>
            _segmentSizeBytes.WithLabels(_instance).Observe(bytes);

        /// <inheritdoc />
        public void ObserveArticlesPerSegment(long articles) =>
            _articlesPerSegment.WithLabels(_instance).Observe(articles);

        /// <inheritdoc />
        public void SetSealedAwaitingDump(long segments, long bytes)
        {
            _sealedAwaitingDump.WithLabels(_instance).Set(segments);
            _sealedAwaitingDumpBytes.WithLabels(_instance).Set(bytes);
        }

        /// <inheritdoc />
        public void SetDumpInProgress(long segments, long bytes)
        {
            _dumpInProgress.WithLabels(_instance).Set(segments);
            _dumpInProgressBytes.WithLabels(_instance).Set(bytes);
        }

        /// <inheritdoc />
        public void SetDumpQueueDepth(bool queued) =>
            _dumpQueueDepth.WithLabels(_instance).Set(queued ? 1 : 0);

        /// <inheritdoc />
        public void RecordBackpressureEvent() =>
            _backpressureEvents.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordSegmentRotation() =>
            _rotations.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordDeferredFlush(string result) =>
            _deferredFlush.WithLabels(_instance, Bound(result, DeferredFlushResults)).Inc();

        /// <inheritdoc />
        public void SetRwCacheGauges(long retainedBytes, long capacityBytes, long retainedSegments)
        {
            _rwCacheRetainedBytes.WithLabels(_instance).Set(retainedBytes);
            _rwCacheCapacityBytes.WithLabels(_instance).Set(capacityBytes);
            _rwCacheRetainedSegments.WithLabels(_instance).Set(retainedSegments);
        }

        /// <inheritdoc />
        public void SetColdSegments(long segments) =>
            _coldSegments.WithLabels(_instance).Set(segments);

        // ---- Migration --------------------------------------------------------------------------------------

        /// <inheritdoc />
        public void RecordMigrationStarted() =>
            _migrationStarted.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordMigrationCompleted() =>
            _migrationCompleted.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordMigrationFailed() =>
            _migrationFailed.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordMigrationRetry() =>
            _migrationRetries.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void AdjustMigrationActive(int delta) =>
            AdjustGauge(_migrationActive.WithLabels(_instance), delta);

        /// <inheritdoc />
        public void SetMigrationGauges(int active, long bytesInFlight)
        {
            _migrationActive.WithLabels(_instance).Set(active);
            _migrationBytesInFlight.WithLabels(_instance).Set(bytesInFlight);
        }

        /// <inheritdoc />
        public void RecordMigrationBytes(long bytes) =>
            IncPositive(_migrationBytes.WithLabels(_instance), bytes);

        /// <inheritdoc />
        public void AdjustMigrationBytesInFlight(long deltaBytes) =>
            AdjustGauge(_migrationBytesInFlight.WithLabels(_instance), deltaBytes);

        /// <inheritdoc />
        public void RecordMigrationDeferred(string reason) =>
            _migrationDeferred.WithLabels(_instance, Bound(reason, MigrationDeferralReasons)).Inc();

        /// <inheritdoc />
        public void RecordMigrationColdEvictions(long count) =>
            IncPositive(_migrationColdEvictions.WithLabels(_instance), count);

        /// <inheritdoc />
        public void ObserveMigrationSeconds(double seconds) =>
            _migrationDuration.WithLabels(_instance).Observe(seconds);

        /// <inheritdoc />
        public void ObserveMigrationPhaseSeconds(string phase, double seconds) =>
            _migrationPhase.WithLabels(_instance, Bound(phase, MigrationPhases)).Observe(seconds);

        // ---- Retention --------------------------------------------------------------------------------------

        /// <inheritdoc />
        public void RecordRetentionEvictions(long evictions, long bytesReclaimed)
        {
            IncPositive(_retentionEvictions.WithLabels(_instance), evictions);
            IncPositive(_retentionBytesReclaimed.WithLabels(_instance), bytesReclaimed);
        }

        /// <inheritdoc />
        public void SetRetentionState(long pendingDelete, bool overTarget)
        {
            _retentionPendingDelete.WithLabels(_instance).Set(pendingDelete);
            _retentionOverTarget.WithLabels(_instance).Set(overTarget ? 1 : 0);
        }

        // ---- SQLite -----------------------------------------------------------------------------------------

        /// <inheritdoc />
        public void RecordSqliteTransaction(string database, string operation, string result) =>
            _sqliteTransactions
                .WithLabels(_instance, Bound(database, Databases), Bound(operation, Operations), Bound(result, SqliteResults))
                .Inc();

        /// <inheritdoc />
        public void ObserveSqliteTransactionSeconds(string database, string operation, double seconds) =>
            _sqliteTransactionDuration
                .WithLabels(_instance, Bound(database, Databases), Bound(operation, Operations))
                .Observe(seconds);

        /// <inheritdoc />
        public void RecordSqliteRows(string database, string operation, string opType, long rows) =>
            IncPositive(
                _sqliteRows.WithLabels(
                    _instance,
                    Bound(database, Databases),
                    Bound(operation, Operations),
                    Bound(opType, SqliteOpTypes)),
                rows);

        /// <inheritdoc />
        public void RecordSqliteBusy(string database) =>
            _sqliteBusy.WithLabels(_instance, Bound(database, Databases)).Inc();

        // ---- ARTICLE / reads --------------------------------------------------------------------------------

        /// <inheritdoc />
        public void RecordArticleRequest() =>
            _articleRequests.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordArticleOutcome(string result) =>
            _articleOutcomes.WithLabels(_instance, Bound(result, ArticleResults)).Inc();

        /// <inheritdoc />
        public void RecordArticleTier(string storageTier) =>
            _articleTier.WithLabels(_instance, Bound(storageTier, Tiers)).Inc();

        /// <inheritdoc />
        public void ObserveArticleReadSeconds(double seconds) =>
            _articleRead.WithLabels(_instance).Observe(seconds);

        /// <inheritdoc />
        public void RecordArticleBytes(long bytes) =>
            IncPositive(_articleBytes.WithLabels(_instance), bytes);

        /// <inheritdoc />
        public void AdjustArticleReadsInFlight(int delta) =>
            AdjustGauge(_articleReadsInFlight.WithLabels(_instance), delta);

        // ---- Network ----------------------------------------------------------------------------------------

        /// <inheritdoc />
        public void RecordConnectionAccepted() =>
            _connectionsAccepted.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void AdjustConnectionsActive(int delta) =>
            AdjustGauge(_connectionsActive.WithLabels(_instance), delta);

        /// <inheritdoc />
        public void RecordConnectionClosed() =>
            _connectionsClosed.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordTlsHandshake(string result) =>
            _tlsHandshakes.WithLabels(_instance, Bound(result, TlsHandshakeResults)).Inc();

        /// <inheritdoc />
        public void ObserveTlsHandshakeSeconds(double seconds) =>
            _tlsHandshakeDuration.WithLabels(_instance).Observe(seconds);

        /// <inheritdoc />
        public void RecordProtocolCommand(string command) =>
            _protocolCommands.WithLabels(_instance, Bound(command, Commands)).Inc();

        /// <inheritdoc />
        public void RecordProtocolError() =>
            _protocolErrors.WithLabels(_instance).Inc();

        // ---- RabbitMQ cache requests ------------------------------------------------------------------------

        /// <inheritdoc />
        public void RecordCacheRequestReceived() =>
            _cacheRequestsReceived.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordCacheRequestOutcome(string result) =>
            _cacheRequestOutcomes.WithLabels(_instance, Bound(result, CacheRequestResults)).Inc();

        /// <inheritdoc />
        public void ObserveCacheRequestSeconds(double seconds) =>
            _cacheRequestDuration.WithLabels(_instance).Observe(seconds);

        /// <inheritdoc />
        public void AdjustCacheRequestsInFlight(int delta) =>
            AdjustGauge(_cacheRequestsInFlight.WithLabels(_instance), delta);

        /// <inheritdoc />
        public void RecordRabbitMqChannelRecovery() =>
            _rabbitMqChannelRecoveries.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordRabbitMqConnectionRecovery() =>
            _rabbitMqConnectionRecoveries.WithLabels(_instance).Inc();

        // ---- Workers / health -------------------------------------------------------------------------------

        /// <inheritdoc />
        public void SetWorkerRunning(string worker, bool running) =>
            _workerRunning.WithLabels(_instance, Bound(worker, Workers)).Set(running ? 1 : 0);

        /// <inheritdoc />
        public void SetWorkerLastSuccessTimestampSeconds(string worker, double unixSeconds) =>
            _workerLastSuccess.WithLabels(_instance, Bound(worker, Workers)).Set(unixSeconds);

        /// <inheritdoc />
        public void RecordWorkerFailure(string worker) =>
            _workerFailures.WithLabels(_instance, Bound(worker, Workers)).Inc();

        // ---- Process ----------------------------------------------------------------------------------------

        /// <inheritdoc />
        public void SetProcessMemoryGauges(
            long workingSetBytes,
            long privateMemoryBytes,
            long managedHeapBytes,
            long gen0,
            long gen1,
            long gen2)
        {
            _processWorkingSet.WithLabels(_instance).Set(workingSetBytes);
            _processPrivateBytes.WithLabels(_instance).Set(privateMemoryBytes);
            _processManagedHeap.WithLabels(_instance).Set(managedHeapBytes);
            _processGcCollections.WithLabels(_instance, "0").Set(gen0);
            _processGcCollections.WithLabels(_instance, "1").Set(gen1);
            _processGcCollections.WithLabels(_instance, "2").Set(gen2);
        }

        // ---- Volumes ----------------------------------------------------------------------------------------

        /// <inheritdoc />
        public void SetVolumeStates(int configured, int healthy, int degraded, int unavailable)
        {
            _volumesConfigured.WithLabels(_instance).Set(configured);
            _volumesHealthy.WithLabels(_instance).Set(healthy);
            _volumesDegraded.WithLabels(_instance).Set(degraded);
            _volumesUnavailable.WithLabels(_instance).Set(unavailable);
        }

        /// <inheritdoc />
        public void SetVolumeIoOutstanding(long outstanding) =>
            _volumesIoOutstanding.WithLabels(_instance).Set(outstanding);

        /// <inheritdoc />
        public void RecordVolumeIoRejected(long count) =>
            IncPositive(_volumesIoRejected.WithLabels(_instance), count);

        // ---- Capacity ---------------------------------------------------------------------------------------

        /// <inheritdoc />
        public void SetRoCacheCapacity(long availableBytes, long usedBytes, long totalBytes)
        {
            _roCacheAvailableBytes.WithLabels(_instance).Set(availableBytes);
            _roCacheUsedBytes.WithLabels(_instance).Set(usedBytes);
            _roCacheTotalBytes.WithLabels(_instance).Set(totalBytes);
        }

        // ---- Push health ------------------------------------------------------------------------------------

        /// <inheritdoc />
        public void RecordPrometheusPushSuccess() =>
            _prometheusPushSuccesses.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordPrometheusPushFailure() =>
            _prometheusPushFailures.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void SetLastPushTimestampSeconds(double unixSeconds) =>
            _prometheusLastSuccessTimestamp.WithLabels(_instance).Set(unixSeconds);

        /// <inheritdoc />
        public void SetPrometheusExporterUp(bool up) =>
            _prometheusExporterUp.WithLabels(_instance).Set(up ? 1 : 0);

        /// <summary>Clears the ambient install when it still points at this instance.</summary>
        /// <remarks>The registry is not disposed; the owner of the exporter controls its lifetime.</remarks>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) != 0)
            {
                return;
            }

            ClearInstalled(this);
        }

        /// <summary>Clears the ambient install when it still points at <paramref name="metrics"/>.</summary>
        /// <param name="metrics">Instance being disposed.</param>
        private static void ClearInstalled(IStoragePrometheusMetrics metrics)
        {
            if (ReferenceEquals(Volatile.Read(ref _installed), metrics))
            {
                Volatile.Write(ref _installed, null);
            }
        }

        private static Counter NewCounter(IMetricFactory factory, string name, string help, string[] labelNames) =>
            factory.CreateCounter(name, help, new CounterConfiguration { LabelNames = labelNames });

        private static Gauge NewGauge(IMetricFactory factory, string name, string help, string[] labelNames) =>
            factory.CreateGauge(name, help, new GaugeConfiguration { LabelNames = labelNames });

        private static Histogram NewHistogram(IMetricFactory factory, string name, string help, string[] labelNames, double[] buckets) =>
            factory.CreateHistogram(name, help, new HistogramConfiguration { LabelNames = labelNames, Buckets = buckets });

        /// <summary>Builds a closed label set with ordinal comparison.</summary>
        private static FrozenSet<string> Closed(params string[] values) =>
            values.ToFrozenSet(StringComparer.Ordinal);

        /// <summary>
        /// Returns the canonical member of <paramref name="allowed"/> equal to <paramref name="value"/>, or
        /// <see cref="StoragePrometheusOutcomes.Other"/> when it is null or not a member, keeping label cardinality closed.
        /// </summary>
        private static string Bound(string? value, FrozenSet<string> allowed) =>
            value is not null && allowed.TryGetValue(value, out var canonical)
                ? canonical
                : StoragePrometheusOutcomes.Other;

        /// <summary>Increments a counter only for strictly positive amounts (counters cannot decrease).</summary>
        private static void IncPositive(Counter.Child counter, long amount)
        {
            if (amount > 0)
            {
                counter.Inc(amount);
            }
        }

        /// <summary>Applies a signed delta to a gauge using Inc/Dec; zero is a no-op.</summary>
        private static void AdjustGauge(Gauge.Child gauge, long delta)
        {
            if (delta > 0)
            {
                gauge.Inc(delta);
            }
            else if (delta < 0)
            {
                gauge.Dec(-delta);
            }
        }

        /// <summary>No-op metrics used when the ambient install is cleared.</summary>
        private sealed class NullStoragePrometheusMetrics : IStoragePrometheusMetrics
        {
            public CollectorRegistry Registry { get; } = Metrics.NewCustomRegistry();

            public string Instance => string.Empty;

            public void RecordTakeThisReceived()
            {
            }

            public void RecordTakeThisOutcome(string result)
            {
            }

            public void AdjustTakeThisInFlight(int delta)
            {
            }

            public void ObserveTakeThisPayloadBytes(long bytes)
            {
            }

            public void ObserveTakeThisDurationSeconds(double seconds)
            {
            }

            public void RecordArticleRamAccepted()
            {
            }

            public void RecordArticlesSqliteCommitted(long count)
            {
            }

            public void SetIndexedArticles(long indexedArticles, long? estimatedArticles)
            {
            }

            public void RecordSegmentDumped(long bytes)
            {
            }

            public void RecordSegmentDumpFailure()
            {
            }

            public void ObserveSegmentDumpSeconds(double seconds)
            {
            }

            public void ObserveSegmentSizeBytes(long bytes)
            {
            }

            public void ObserveArticlesPerSegment(long articles)
            {
            }

            public void SetSealedAwaitingDump(long segments, long bytes)
            {
            }

            public void SetDumpInProgress(long segments, long bytes)
            {
            }

            public void SetDumpQueueDepth(bool queued)
            {
            }

            public void RecordBackpressureEvent()
            {
            }

            public void RecordSegmentRotation()
            {
            }

            public void RecordDeferredFlush(string result)
            {
            }

            public void SetRwCacheGauges(long retainedBytes, long capacityBytes, long retainedSegments)
            {
            }

            public void SetColdSegments(long segments)
            {
            }

            public void RecordMigrationStarted()
            {
            }

            public void RecordMigrationCompleted()
            {
            }

            public void RecordMigrationFailed()
            {
            }

            public void RecordMigrationRetry()
            {
            }

            public void AdjustMigrationActive(int delta)
            {
            }

            public void SetMigrationGauges(int active, long bytesInFlight)
            {
            }

            public void RecordMigrationBytes(long bytes)
            {
            }

            public void AdjustMigrationBytesInFlight(long deltaBytes)
            {
            }

            public void RecordMigrationDeferred(string reason)
            {
            }

            public void RecordMigrationColdEvictions(long count)
            {
            }

            public void ObserveMigrationSeconds(double seconds)
            {
            }

            public void ObserveMigrationPhaseSeconds(string phase, double seconds)
            {
            }

            public void RecordRetentionEvictions(long evictions, long bytesReclaimed)
            {
            }

            public void SetRetentionState(long pendingDelete, bool overTarget)
            {
            }

            public void RecordSqliteTransaction(string database, string operation, string result)
            {
            }

            public void ObserveSqliteTransactionSeconds(string database, string operation, double seconds)
            {
            }

            public void RecordSqliteRows(string database, string operation, string opType, long rows)
            {
            }

            public void RecordSqliteBusy(string database)
            {
            }

            public void RecordArticleRequest()
            {
            }

            public void RecordArticleOutcome(string result)
            {
            }

            public void RecordArticleTier(string storageTier)
            {
            }

            public void ObserveArticleReadSeconds(double seconds)
            {
            }

            public void RecordArticleBytes(long bytes)
            {
            }

            public void AdjustArticleReadsInFlight(int delta)
            {
            }

            public void RecordConnectionAccepted()
            {
            }

            public void AdjustConnectionsActive(int delta)
            {
            }

            public void RecordConnectionClosed()
            {
            }

            public void RecordTlsHandshake(string result)
            {
            }

            public void ObserveTlsHandshakeSeconds(double seconds)
            {
            }

            public void RecordProtocolCommand(string command)
            {
            }

            public void RecordProtocolError()
            {
            }

            public void RecordCacheRequestReceived()
            {
            }

            public void RecordCacheRequestOutcome(string result)
            {
            }

            public void ObserveCacheRequestSeconds(double seconds)
            {
            }

            public void AdjustCacheRequestsInFlight(int delta)
            {
            }

            public void RecordRabbitMqChannelRecovery()
            {
            }

            public void RecordRabbitMqConnectionRecovery()
            {
            }

            public void SetWorkerRunning(string worker, bool running)
            {
            }

            public void SetWorkerLastSuccessTimestampSeconds(string worker, double unixSeconds)
            {
            }

            public void RecordWorkerFailure(string worker)
            {
            }

            public void SetProcessMemoryGauges(
                long workingSetBytes,
                long privateMemoryBytes,
                long managedHeapBytes,
                long gen0,
                long gen1,
                long gen2)
            {
            }

            public void SetVolumeStates(int configured, int healthy, int degraded, int unavailable)
            {
            }

            public void SetVolumeIoOutstanding(long outstanding)
            {
            }

            public void RecordVolumeIoRejected(long count)
            {
            }

            public void SetRoCacheCapacity(long availableBytes, long usedBytes, long totalBytes)
            {
            }

            public void RecordPrometheusPushSuccess()
            {
            }

            public void RecordPrometheusPushFailure()
            {
            }

            public void SetLastPushTimestampSeconds(double unixSeconds)
            {
            }

            public void SetPrometheusExporterUp(bool up)
            {
            }
        }
    }
}

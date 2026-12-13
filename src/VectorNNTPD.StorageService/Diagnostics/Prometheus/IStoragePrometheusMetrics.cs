using Prometheus;

namespace VectorNNTPD.StorageService.Diagnostics.Prometheus
{
    /// <summary>
    /// Records StorageService operational metrics (ingest, segments, migration, retention, SQLite, reads,
    /// network, RabbitMQ cache requests, workers, process, volumes, capacity, and push health).
    /// </summary>
    /// <remarks>
    /// <para>
    /// Implementations must be safe on the TAKETHIS and ARTICLE hot paths: no network I/O, no unbounded label sets,
    /// and no global locks. Every series carries an <c>instance</c> label equal to <see cref="Instance"/>.
    /// </para>
    /// <para>
    /// Labels are bounded. Callers pass constants from <see cref="StoragePrometheusOutcomes"/> and its sibling label
    /// classes; values outside the closed set are recorded as <c>other</c>. Article IDs, Message-IDs, segment IDs, paths,
    /// IP addresses, and per-volume identifiers are never labels.
    /// </para>
    /// <para>Export is owned separately by the Pushgateway exporter.</para>
    /// </remarks>
    internal interface IStoragePrometheusMetrics
    {
        /// <summary>Collector registry that owns all Storage Prometheus series.</summary>
        CollectorRegistry Registry { get; }

        /// <summary>Stable instance identity label value (FQDN).</summary>
        string Instance { get; }

        // ---- Ingestion --------------------------------------------------------------------------------------

        /// <summary>Increments TAKETHIS commands received.</summary>
        void RecordTakeThisReceived();

        /// <summary>Records one terminal TAKETHIS outcome. Call exactly once per received command.</summary>
        /// <param name="result">One of <see cref="StoragePrometheusOutcomes.TakeThis"/>.</param>
        void RecordTakeThisOutcome(string result);

        /// <summary>Adjusts the in-flight TAKETHIS gauge (+1 begin / −1 end on every exit path).</summary>
        /// <param name="delta">+1 or −1.</param>
        void AdjustTakeThisInFlight(int delta);

        /// <summary>Records one TAKETHIS payload: adds to the cumulative byte counter and the size histogram.</summary>
        /// <param name="bytes">Stuffed payload octets received.</param>
        void ObserveTakeThisPayloadBytes(long bytes);

        /// <summary>Records TAKETHIS handling duration (command through status written).</summary>
        /// <param name="seconds">Elapsed seconds.</param>
        void ObserveTakeThisDurationSeconds(double seconds);

        /// <summary>Increments articles accepted into RAM (queue admission, not durability).</summary>
        void RecordArticleRamAccepted();

        /// <summary>
        /// Increments articles committed to ArticlesDB after a hot segment publish.
        /// </summary>
        /// <remarks>
        /// This is a SQLite transaction commit under the configured WAL / <c>synchronous</c> mode
        /// (typically <c>NORMAL</c>). It is not a claim of power-loss durability for the most recent commit.
        /// Renamed from the Phase 1 <c>storage_articles_durable_published_total</c> / <c>RecordArticlesDurablePublished</c>
        /// surface to avoid overstating durability.
        /// </remarks>
        /// <param name="count">Articles committed in the batch; non-positive values are ignored.</param>
        void RecordArticlesSqliteCommitted(long count);

        // ---- Index (sampled) --------------------------------------------------------------------------------

        /// <summary>Sets the sampled index gauges.</summary>
        /// <param name="indexedArticles">Articles currently in the published index.</param>
        /// <param name="estimatedArticles">Estimated total when the index can supply one; null leaves the estimate gauge unchanged.</param>
        void SetIndexedArticles(long indexedArticles, long? estimatedArticles);

        // ---- Segments ---------------------------------------------------------------------------------------

        /// <summary>Records one segment successfully dumped to disk.</summary>
        /// <param name="bytes">Segment bytes written; non-positive values do not advance the byte counter.</param>
        void RecordSegmentDumped(long bytes);

        /// <summary>Increments segment dump failures.</summary>
        void RecordSegmentDumpFailure();

        /// <summary>Records segment dump duration.</summary>
        /// <param name="seconds">Elapsed seconds.</param>
        void ObserveSegmentDumpSeconds(double seconds);

        /// <summary>Records a sealed segment's size.</summary>
        /// <param name="bytes">Segment size in bytes.</param>
        void ObserveSegmentSizeBytes(long bytes);

        /// <summary>Records the number of articles in a sealed segment.</summary>
        /// <param name="articles">Article count.</param>
        void ObserveArticlesPerSegment(long articles);

        /// <summary>Sets sealed-segment backlog gauges awaiting dump.</summary>
        /// <param name="segments">Sealed segments awaiting dump.</param>
        /// <param name="bytes">Bytes held by those segments.</param>
        void SetSealedAwaitingDump(long segments, long bytes);

        /// <summary>Sets in-progress dump gauges.</summary>
        /// <param name="segments">Segments currently being dumped.</param>
        /// <param name="bytes">Bytes of those segments.</param>
        void SetDumpInProgress(long segments, long bytes);

        /// <summary>Sets the dump queue indicator (0 or 1).</summary>
        /// <param name="queued">True when a dump is queued.</param>
        void SetDumpQueueDepth(bool queued);

        /// <summary>Increments ingest backpressure events.</summary>
        void RecordBackpressureEvent();

        /// <summary>Increments active-segment rotations.</summary>
        void RecordSegmentRotation();

        /// <summary>Increments deferred-flush outcomes.</summary>
        /// <param name="result">One of <see cref="StoragePrometheusOutcomes.DeferredFlush"/>.</param>
        void RecordDeferredFlush(string result);

        /// <summary>Sets RWCache retention gauges.</summary>
        /// <param name="retainedBytes">Bytes currently retained.</param>
        /// <param name="capacityBytes">Configured capacity in bytes.</param>
        /// <param name="retainedSegments">Segments currently retained.</param>
        void SetRwCacheGauges(long retainedBytes, long capacityBytes, long retainedSegments);

        /// <summary>Sets the number of cold segments.</summary>
        /// <param name="segments">Segments on cold volumes.</param>
        void SetColdSegments(long segments);

        // ---- Migration --------------------------------------------------------------------------------------

        /// <summary>Increments migrations started.</summary>
        void RecordMigrationStarted();

        /// <summary>Increments migrations completed.</summary>
        void RecordMigrationCompleted();

        /// <summary>Increments migrations failed.</summary>
        void RecordMigrationFailed();

        /// <summary>Increments migration retries.</summary>
        void RecordMigrationRetry();

        /// <summary>Adjusts the active migration gauge (+1 begin / −1 end on every exit path).</summary>
        /// <param name="delta">+1 or −1.</param>
        void AdjustMigrationActive(int delta);

        /// <summary>
        /// Sets absolute migration gauge values (preferred for exporter sampling; avoids delta double-count).
        /// </summary>
        /// <param name="active">Migrations currently running.</param>
        /// <param name="bytesInFlight">Bytes currently being copied.</param>
        void SetMigrationGauges(int active, long bytesInFlight);

        /// <summary>Adds bytes migrated.</summary>
        /// <param name="bytes">Bytes copied; non-positive values are ignored.</param>
        void RecordMigrationBytes(long bytes);

        /// <summary>Adjusts the bytes-in-flight gauge for migrations.</summary>
        /// <param name="deltaBytes">Positive when a migration begins, negative when it ends.</param>
        void AdjustMigrationBytesInFlight(long deltaBytes);

        /// <summary>Increments deferred migrations.</summary>
        /// <param name="reason">One of <see cref="StoragePrometheusOutcomes.MigrationDeferral"/>.</param>
        void RecordMigrationDeferred(string reason);

        /// <summary>Adds cold-tier evictions performed to make room for migration.</summary>
        /// <param name="count">Segments evicted; non-positive values are ignored.</param>
        void RecordMigrationColdEvictions(long count);

        /// <summary>Records total migration duration.</summary>
        /// <param name="seconds">Elapsed seconds.</param>
        void ObserveMigrationSeconds(double seconds);

        /// <summary>Records duration of one migration phase.</summary>
        /// <param name="phase">One of <see cref="StoragePrometheusOutcomes.MigrationPhase"/>.</param>
        /// <param name="seconds">Elapsed seconds.</param>
        void ObserveMigrationPhaseSeconds(string phase, double seconds);

        // ---- Retention --------------------------------------------------------------------------------------

        /// <summary>Records retention evictions and the bytes they reclaimed.</summary>
        /// <param name="evictions">Segments evicted; non-positive values are ignored.</param>
        /// <param name="bytesReclaimed">Bytes reclaimed; non-positive values are ignored.</param>
        void RecordRetentionEvictions(long evictions, long bytesReclaimed);

        /// <summary>Sets retention state gauges.</summary>
        /// <param name="pendingDelete">Segments awaiting deletion.</param>
        /// <param name="overTarget">True when retained data exceeds the retention target.</param>
        void SetRetentionState(long pendingDelete, bool overTarget);

        // ---- SQLite -----------------------------------------------------------------------------------------

        /// <summary>Increments SQLite transactions by terminal result.</summary>
        /// <param name="database">One of <see cref="StoragePrometheusDatabases"/>.</param>
        /// <param name="operation">One of <see cref="StoragePrometheusOperations"/>.</param>
        /// <param name="result">One of <see cref="StoragePrometheusOutcomes.Sqlite"/>.</param>
        void RecordSqliteTransaction(string database, string operation, string result);

        /// <summary>Records SQLite transaction duration.</summary>
        /// <param name="database">One of <see cref="StoragePrometheusDatabases"/>.</param>
        /// <param name="operation">One of <see cref="StoragePrometheusOperations"/>.</param>
        /// <param name="seconds">Elapsed seconds.</param>
        void ObserveSqliteTransactionSeconds(string database, string operation, double seconds);

        /// <summary>Adds SQLite rows affected.</summary>
        /// <param name="database">One of <see cref="StoragePrometheusDatabases"/>.</param>
        /// <param name="operation">One of <see cref="StoragePrometheusOperations"/>.</param>
        /// <param name="opType">One of <see cref="StoragePrometheusSqliteOpTypes"/>.</param>
        /// <param name="rows">Rows affected; non-positive values are ignored.</param>
        void RecordSqliteRows(string database, string operation, string opType, long rows);

        /// <summary>Increments SQLite busy / locked events.</summary>
        /// <param name="database">One of <see cref="StoragePrometheusDatabases"/>.</param>
        void RecordSqliteBusy(string database);

        // ---- ARTICLE / reads --------------------------------------------------------------------------------

        /// <summary>Increments ARTICLE requests received.</summary>
        void RecordArticleRequest();

        /// <summary>Records one terminal ARTICLE outcome. Call exactly once per request.</summary>
        /// <param name="result">One of <see cref="StoragePrometheusOutcomes.Article"/>.</param>
        void RecordArticleOutcome(string result);

        /// <summary>Increments the tier that served an ARTICLE.</summary>
        /// <param name="storageTier">One of <see cref="StoragePrometheusTiers"/>.</param>
        void RecordArticleTier(string storageTier);

        /// <summary>Records ARTICLE read duration (index lookup through payload materialised).</summary>
        /// <param name="seconds">Elapsed seconds.</param>
        void ObserveArticleReadSeconds(double seconds);

        /// <summary>Adds ARTICLE payload bytes served.</summary>
        /// <param name="bytes">Bytes served; non-positive values are ignored.</param>
        void RecordArticleBytes(long bytes);

        /// <summary>Adjusts the in-flight ARTICLE read gauge (+1 begin / −1 end on every exit path).</summary>
        /// <param name="delta">+1 or −1.</param>
        void AdjustArticleReadsInFlight(int delta);

        // ---- Network ----------------------------------------------------------------------------------------

        /// <summary>Increments accepted connections.</summary>
        void RecordConnectionAccepted();

        /// <summary>Adjusts the active connection gauge (+1 accepted / −1 closed).</summary>
        /// <param name="delta">+1 or −1.</param>
        void AdjustConnectionsActive(int delta);

        /// <summary>Increments closed connections.</summary>
        void RecordConnectionClosed();

        /// <summary>Increments TLS handshakes by result.</summary>
        /// <param name="result">One of <see cref="StoragePrometheusOutcomes.TlsHandshake"/>.</param>
        void RecordTlsHandshake(string result);

        /// <summary>Records TLS handshake duration.</summary>
        /// <param name="seconds">Elapsed seconds.</param>
        void ObserveTlsHandshakeSeconds(double seconds);

        /// <summary>Increments protocol commands received.</summary>
        /// <param name="command">One of <see cref="StoragePrometheusCommands"/>; unknown verbs map to <c>other</c>.</param>
        void RecordProtocolCommand(string command);

        /// <summary>Increments protocol errors (malformed or unsupported commands, oversize lines).</summary>
        void RecordProtocolError();

        // ---- RabbitMQ cache requests ------------------------------------------------------------------------

        /// <summary>Increments <c>cache.requests</c> deliveries received.</summary>
        void RecordCacheRequestReceived();

        /// <summary>Records one terminal cache request outcome. Call exactly once per received request.</summary>
        /// <param name="result">One of <see cref="StoragePrometheusOutcomes.CacheRequest"/>.</param>
        void RecordCacheRequestOutcome(string result);

        /// <summary>Records cache request handling duration (delivery through settlement).</summary>
        /// <param name="seconds">Elapsed seconds.</param>
        void ObserveCacheRequestSeconds(double seconds);

        /// <summary>Adjusts the in-flight cache request gauge (+1 begin / −1 end on every exit path).</summary>
        /// <param name="delta">+1 or −1.</param>
        void AdjustCacheRequestsInFlight(int delta);

        /// <summary>Increments successful RabbitMQ channel recoveries.</summary>
        void RecordRabbitMqChannelRecovery();

        /// <summary>Increments successful RabbitMQ connection recoveries.</summary>
        void RecordRabbitMqConnectionRecovery();

        // ---- Workers / health -------------------------------------------------------------------------------

        /// <summary>Sets whether a worker is running (1) or stopped (0).</summary>
        /// <param name="worker">One of <see cref="StoragePrometheusWorkers"/>.</param>
        /// <param name="running">True when the worker loop is running.</param>
        void SetWorkerRunning(string worker, bool running);

        /// <summary>Sets the Unix timestamp of a worker's last successful iteration.</summary>
        /// <param name="worker">One of <see cref="StoragePrometheusWorkers"/>.</param>
        /// <param name="unixSeconds">Unix time in seconds.</param>
        void SetWorkerLastSuccessTimestampSeconds(string worker, double unixSeconds);

        /// <summary>Increments a worker's failed iterations.</summary>
        /// <param name="worker">One of <see cref="StoragePrometheusWorkers"/>.</param>
        void RecordWorkerFailure(string worker);

        // ---- Process (sampled) ------------------------------------------------------------------------------

        /// <summary>Sets process memory and GC gauges.</summary>
        /// <param name="workingSetBytes">Process working set.</param>
        /// <param name="privateMemoryBytes">Process private memory.</param>
        /// <param name="managedHeapBytes">GC total memory.</param>
        /// <param name="gen0">Generation 0 collection count.</param>
        /// <param name="gen1">Generation 1 collection count.</param>
        /// <param name="gen2">Generation 2 collection count.</param>
        void SetProcessMemoryGauges(
            long workingSetBytes,
            long privateMemoryBytes,
            long managedHeapBytes,
            long gen0,
            long gen1,
            long gen2);

        // ---- Volumes (aggregated) ---------------------------------------------------------------------------

        /// <summary>Sets aggregated volume state counts. No per-volume labels.</summary>
        /// <param name="configured">Volumes configured.</param>
        /// <param name="healthy">Volumes Healthy.</param>
        /// <param name="degraded">Volumes Degraded.</param>
        /// <param name="unavailable">Volumes Failed or otherwise unavailable.</param>
        void SetVolumeStates(int configured, int healthy, int degraded, int unavailable);

        /// <summary>Sets aggregate outstanding volume I/O.</summary>
        /// <param name="outstanding">I/O operations currently admitted across volumes.</param>
        void SetVolumeIoOutstanding(long outstanding);

        /// <summary>Adds volume I/O admissions rejected by the I/O gates.</summary>
        /// <param name="count">Rejections; non-positive values are ignored.</param>
        void RecordVolumeIoRejected(long count);

        // ---- Capacity ---------------------------------------------------------------------------------------

        /// <summary>Sets ROCache capacity gauges from a capacity snapshot.</summary>
        /// <param name="availableBytes">Available bytes.</param>
        /// <param name="usedBytes">Used bytes.</param>
        /// <param name="totalBytes">Total bytes.</param>
        void SetRoCacheCapacity(long availableBytes, long usedBytes, long totalBytes);

        // ---- Push health ------------------------------------------------------------------------------------

        /// <summary>Increments a successful Pushgateway push.</summary>
        void RecordPrometheusPushSuccess();

        /// <summary>Increments a failed Pushgateway push.</summary>
        void RecordPrometheusPushFailure();

        /// <summary>
        /// Sets Unix seconds of the last successful Pushgateway publishing cycle
        /// (<c>storage_last_push_timestamp_seconds</c>). Initial value is 0 (never succeeded).
        /// </summary>
        /// <param name="unixSeconds">Unix time in seconds associated with the successful push payload.</param>
        void SetLastPushTimestampSeconds(double unixSeconds);

        /// <summary>
        /// Sets <c>storage_prometheus_exporter_up</c>: 1 when export is armed and the latest push
        /// attempt succeeded (or no attempt has failed since arming); 0 when disabled or after a push failure.
        /// </summary>
        /// <remarks>
        /// A retained value of 1 is not proof of current liveness. Use
        /// <c>storage_last_push_timestamp_seconds</c> age for stale detection.
        /// Distinct from <c>storage_up</c> (exporter loop running) and <c>storage_exporter_enabled</c>.
        /// </remarks>
        /// <param name="up"><see langword="true"/> when the exporter reports healthy operation.</param>
        void SetPrometheusExporterUp(bool up);

        // ---- Phase 2 (default no-ops so NullStoragePrometheusMetrics need not grow) -------------------------

        /// <summary>Sets active writable RAM buffer gauges (sampled).</summary>
        void SetActiveBuffer(long bytes, long capacityBytes, long articles, long activeSegments)
        {
        }

        /// <summary>
        /// Sets articles/bytes accepted into RAM (active + sealed undumped) that are not yet SQLite-committed.
        /// </summary>
        void SetRamNotSqliteCommitted(long articles, long bytes)
        {
        }

        /// <summary>Sets age in seconds of the oldest sealed segment awaiting dump (0 when none).</summary>
        void SetOldestSealedAwaitingDumpAgeSeconds(double seconds)
        {
        }

        /// <summary>Records one storage I/O operation with bytes and duration.</summary>
        /// <param name="storageTier">One of <see cref="StoragePrometheusTiers"/>.</param>
        /// <param name="op">One of <see cref="StoragePrometheusIoOps"/>.</param>
        /// <param name="bytes">Bytes transferred; non-positive values skip the byte counter.</param>
        /// <param name="seconds">Elapsed seconds.</param>
        void RecordStorageIo(string storageTier, string op, long bytes, double seconds)
        {
        }

        /// <summary>Increments a storage I/O failure.</summary>
        void RecordStorageIoFailure(string storageTier, string op)
        {
        }

        /// <summary>Adjusts the aggregate active disk-segment lease gauge.</summary>
        void AdjustLeasesActive(int delta)
        {
        }

        /// <summary>Records a lease acquisition attempt result.</summary>
        /// <param name="result">One of <see cref="StoragePrometheusOutcomes.Lease"/>.</param>
        void RecordLeaseAcquire(string result)
        {
        }

        /// <summary>Records lease-drain wait duration.</summary>
        void ObserveLeaseDrainSeconds(double seconds)
        {
        }

        /// <summary>Adjusts operations currently waiting for lease drain.</summary>
        void AdjustLeaseDrainWaiting(int delta)
        {
        }

        /// <summary>Records a lease-drain terminal outcome.</summary>
        /// <param name="result">One of <see cref="StoragePrometheusOutcomes.LeaseDrain"/>.</param>
        void RecordLeaseDrain(string result)
        {
        }

        /// <summary>Sets the liveness heartbeat (1 while the exporter loop is running).</summary>
        void SetUp(bool up)
        {
        }

        /// <summary>Sets process start time as Unix seconds.</summary>
        void SetStartTimeSeconds(double unixSeconds)
        {
        }

        /// <summary>Sets whether Pushgateway export is currently enabled.</summary>
        void SetExporterEnabled(bool enabled)
        {
        }

        /// <summary>Increments a Pushgateway push attempt (success or failure).</summary>
        void RecordPrometheusPushAttempt()
        {
        }

        /// <summary>
        /// Sets process CPU ratio (0–N cores of wall utilisation over the sample interval), uptime, and thread-pool gauges.
        /// </summary>
        /// <param name="cpuRatio">
        /// Process CPU time delta divided by wall time (not normalised by core count). A value of 1.0 means
        /// one full core of CPU over the interval; 4.0 on a 4-core host means all cores saturated.
        /// </param>
        /// <param name="uptimeSeconds">Process uptime in seconds.</param>
        /// <param name="threadPoolWorkers">Busy worker threads (max − available).</param>
        /// <param name="threadPoolWorkersAvailable">Available worker threads.</param>
        /// <param name="threadPoolCompletionPort">Busy IOCP/completion-port threads (max − available).</param>
        /// <param name="threadPoolQueueLength">Pending ThreadPool work items when the API is available; else 0.</param>
        void SetProcessRuntimeGauges(
            double cpuRatio,
            double uptimeSeconds,
            long threadPoolWorkers,
            long threadPoolWorkersAvailable,
            long threadPoolCompletionPort,
            long threadPoolQueueLength)
        {
        }

        /// <summary>Records a session lifetime when the session ends.</summary>
        void ObserveSessionSeconds(double seconds)
        {
        }

        /// <summary>Sets the high-water mark of concurrent connections observed this process.</summary>
        void SetConnectionsPeak(long peak)
        {
        }

        /// <summary>Adjusts connections currently in TLS handshake.</summary>
        void AdjustTlsHandshakesInFlight(int delta)
        {
        }

        /// <summary>Increments a connection establishment failure.</summary>
        /// <param name="reason">One of <see cref="StoragePrometheusOutcomes.ConnectionFailure"/>.</param>
        void RecordConnectionFailure(string reason)
        {
        }

        /// <summary>Increments a worker recovery after a prior failure (successful healthy iteration).</summary>
        void RecordWorkerRecovery(string worker)
        {
        }

        /// <summary>Records hot-tier bytes deleted after physical file removal succeeded.</summary>
        void RecordHotDeletedBytes(long bytes)
        {
        }
    }
}

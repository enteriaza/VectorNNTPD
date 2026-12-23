using System.Collections.Concurrent;
using System.Diagnostics;
using Prometheus;
using VectorNNTPD.BackFillerService.RabbitMq;

namespace VectorNNTPD.BackFillerService.Diagnostics.Prometheus
{
    /// <summary>
    /// Prometheus instruments for BackFiller, aggregated by canonical backbone and instance FQDN.
    /// </summary>
    /// <remarks>
    /// Uses a dedicated <see cref="CollectorRegistry"/> so tests and the push exporter do not share
    /// process-wide default collectors. Label cardinality is bounded to instance + backbone (+ outcome/error).
    /// </remarks>
    internal sealed class BackFillerPrometheusMetrics : IBackFillerPrometheusMetrics, IDisposable
    {
        /// <summary>Ambient install for hot-path sites that cannot take a constructor dependency.</summary>
        private static IBackFillerPrometheusMetrics? _installed;

        /// <summary>No-op used when nothing is installed.</summary>
        private static readonly IBackFillerPrometheusMetrics Null = new NullBackFillerPrometheusMetrics();

        /// <summary>Seconds buckets spanning fast local work through slow remote NNTP.</summary>
        private static readonly double[] LatencyBuckets =
        [
            0.001, 0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120,
        ];

        /// <summary>Payload size buckets in bytes (1 KiB through 10 MiB).</summary>
        private static readonly double[] PayloadBuckets =
        [
            1024, 4 * 1024, 16 * 1024, 64 * 1024, 256 * 1024, 1024 * 1024, 2 * 1024 * 1024, 5 * 1024 * 1024, 10 * 1024 * 1024,
        ];

        /// <summary>Queue-wait buckets spanning short local delay through multi-minute broker backlog.</summary>
        private static readonly double[] QueueWaitBuckets =
        [
            0.01, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, 30, 60, 120, 300, 600,
        ];

        private readonly CollectorRegistry _registry;
        private readonly string _instance;
        private readonly ConcurrentDictionary<string, string> _backboneCanon = new(StringComparer.OrdinalIgnoreCase);

        private readonly Counter _articleWorkReceived;
        private readonly Counter _articleWorkOutcomes;
        private readonly Gauge _articleWorkInFlight;
        private readonly Gauge _activeArticles;
        private readonly Gauge _activeArticlesPeak;
        private readonly Counter _articleCompleted;
        private readonly Histogram _articleCommandToStatus;
        private readonly Histogram _articlePayloadReceive;
        private readonly Histogram _articleDownload;
        private readonly Histogram _articlePayloadBytes;
        private readonly Counter _articleBytesTotal;
        private readonly Counter _nntpTxBytes;
        private readonly Counter _nntpRxBytes;
        private readonly Counter _nntpErrors;
        private readonly Gauge _icmpRttMilliseconds;
        private readonly Gauge _icmpProbeSuccess;
        private readonly Histogram _sessionAcquire;
        private readonly Histogram _sessionLease;
        private readonly Histogram _sessionLeaseToArticleCommand;
        private readonly Histogram _sessionLeaseReleaseTail;
        private readonly Counter _sessionAcquireTimeouts;
        private readonly Histogram _sessionConnect;
        private readonly Counter _sessionConnectFailures;
        private readonly Counter _sessionReconnects;
        private readonly Counter _sessionRetirements;
        private readonly Gauge _sessionMax;
        private readonly Gauge _sessionEstablished;
        private readonly Gauge _sessionUsable;
        private readonly Gauge _sessionBusy;
        private readonly Gauge _sessionIdle;
        private readonly Gauge _queueReady;
        private readonly Gauge _queueUnacked;
        private readonly Gauge _queueConsumers;
        private readonly Gauge _queueDeliverRate;
        private readonly Gauge _queueAckRate;
        private readonly Counter _consumerDeliveries;
        private readonly Counter _consumerAcks;
        private readonly Counter _consumerRequeues;
        private readonly Counter _replyPublished;
        private readonly Counter _replyPublishFailures;
        private readonly Histogram _replyConfirm;
        private readonly Gauge _retainedCount;
        private readonly Gauge _retainedPayloadBytes;
        private readonly Gauge _claimHeldPayloadBytes;
        private readonly Counter _retentionEvictions;
        private readonly Counter _retentionExpiries;
        private readonly Histogram _handlerDuration;
        private readonly Histogram _retentionDuration;
        private readonly Gauge _processWorkingSet;
        private readonly Gauge _processPrivateBytes;
        private readonly Gauge _processManagedHeap;
        private readonly Gauge _processGcGen0;
        private readonly Gauge _processGcGen1;
        private readonly Gauge _processGcGen2;
        private readonly Counter _rabbitMqRedeliveries;
        private readonly Counter _rabbitMqChannelRecoveries;
        private readonly Counter _rabbitMqConnectionRecoveries;
        private readonly Counter _rabbitMqSettlementFailures;
        private readonly Counter _nntpArticleNotFound;
        private readonly Counter _nntpArticleStatus;
        private readonly Counter _nntpArticleTimeouts;
        private readonly Histogram _articleWorkQueueWait;
        private readonly Counter _articleWorkProcessingFailures;
        private readonly Counter _sessionAcquireWaits;
        private readonly Counter _prometheusPushSuccesses;
        private readonly Counter _prometheusPushFailures;
        private readonly Gauge _prometheusLastSuccessTimestamp;
        private readonly Gauge _prometheusExporterUp;
        private readonly Gauge _startupConfigured;
        private readonly Gauge _startupConnecting;
        private readonly Gauge _startupInitializing;
        private readonly Gauge _startupRabbitMqInitializing;
        private readonly Gauge _startupReady;
        private readonly Gauge _startupFailedAttempts;
        private readonly Gauge _startupFirstUsableSession;
        private readonly Gauge _startupFirstCompletedArticle;
        private readonly Gauge _startupAllConnectionsInitialized;
        private readonly Gauge _sessionConnecting;
        private readonly Gauge _sessionFailed;
        private readonly Gauge _consumerDesired;
        private readonly Gauge _consumerStarting;
        private readonly Gauge _consumerRunning;
        private readonly Gauge _consumerFailed;

        private int _disposed;

        /// <summary>
        /// Creates instruments on a dedicated registry labeled with <paramref name="instanceFqdn"/>.
        /// </summary>
        /// <param name="instanceFqdn">Stable BackFiller FQDN used as the <c>instance</c> label.</param>
        /// <param name="registry">Optional registry; when null a new private registry is created.</param>
        internal BackFillerPrometheusMetrics(string instanceFqdn, CollectorRegistry? registry = null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(instanceFqdn);
            _instance = instanceFqdn.Trim();
            _registry = registry ?? Metrics.NewCustomRegistry();

            var factory = Metrics.WithCustomRegistry(_registry);

            _articleWorkReceived = factory.CreateCounter(
                "backfiller_article_work_received_total",
                "Article Work deliveries admitted for processing.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _articleWorkOutcomes = factory.CreateCounter(
                "backfiller_article_work_outcomes_total",
                "Terminal Article Work outcomes (exactly one per completed admission).",
                new CounterConfiguration { LabelNames = ["instance", "backbone", "outcome"] });
            _articleWorkInFlight = factory.CreateGauge(
                "backfiller_article_work_in_flight",
                "Article Work requests currently in the handler pipeline.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _activeArticles = factory.CreateGauge(
                "backfiller_nntp_active_articles",
                "In-flight upstream ARTICLE transactions (command through payload completion).",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _activeArticlesPeak = factory.CreateGauge(
                "backfiller_nntp_active_articles_peak",
                "Maximum observed concurrent ARTICLE transactions since process start.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _articleCompleted = factory.CreateCounter(
                "backfiller_nntp_article_completed_total",
                "Classified terminal ARTICLE transactions (successful 220, RFC 430, or provider 451). Excludes timeouts, connection loss, and other failures.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _articleCommandToStatus = factory.CreateHistogram(
                "backfiller_nntp_article_command_to_status_seconds",
                "ARTICLE command write through status line receive.",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = LatencyBuckets });
            _articlePayloadReceive = factory.CreateHistogram(
                "backfiller_nntp_article_payload_receive_seconds",
                "ARTICLE multiline payload receive duration.",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = LatencyBuckets });
            _articleDownload = factory.CreateHistogram(
                "backfiller_nntp_article_download_seconds",
                "Total ARTICLE download duration (command through payload).",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = LatencyBuckets });
            _articlePayloadBytes = factory.CreateHistogram(
                "backfiller_nntp_article_payload_bytes",
                "ARTICLE payload size distribution.",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = PayloadBuckets });
            _articleBytesTotal = factory.CreateCounter(
                "backfiller_nntp_article_bytes_total",
                "Cumulative ARTICLE payload bytes received.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _nntpTxBytes = factory.CreateCounter(
                "backfiller_nntp_tx_bytes_total",
                "Cumulative NNTP application-stream TX bytes (after TLS). Not Ethernet/IP or TLS-record wire bytes.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _nntpRxBytes = factory.CreateCounter(
                "backfiller_nntp_rx_bytes_total",
                "Cumulative NNTP application-stream RX bytes (after TLS). Not Ethernet/IP or TLS-record wire bytes.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _nntpErrors = factory.CreateCounter(
                "backfiller_nntp_errors_total",
                "NNTP errors by bounded category.",
                new CounterConfiguration { LabelNames = ["instance", "backbone", "error_category"] });
            _icmpRttMilliseconds = factory.CreateGauge(
                "backfiller_icmp_rtt_milliseconds",
                "Mean RTT in milliseconds of successful ICMP echoes. Published only after a successful burst; never primed to 0. Unchanged when probe_success becomes 0.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _icmpProbeSuccess = factory.CreateGauge(
                "backfiller_icmp_probe_success",
                "1 when the latest ICMP probe burst for the backbone had at least one successful echo; 0 when every echo failed, the host is empty, or the backbone has no catalog provider.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _sessionAcquire = factory.CreateHistogram(
                "backfiller_nntp_session_acquire_seconds",
                "Session lease acquisition wait.",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = LatencyBuckets });
            _sessionLease = factory.CreateHistogram(
                "backfiller_nntp_session_lease_seconds",
                "Exclusive NNTP session lease hold duration (issue through dispose).",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = LatencyBuckets });
            _sessionLeaseToArticleCommand = factory.CreateHistogram(
                "backfiller_nntp_session_lease_to_article_command_seconds",
                "Lease issue through ARTICLE command start.",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = LatencyBuckets });
            _sessionLeaseReleaseTail = factory.CreateHistogram(
                "backfiller_nntp_session_lease_release_tail_seconds",
                "ARTICLE download return through lease dispose.",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = LatencyBuckets });
            _sessionAcquireTimeouts = factory.CreateCounter(
                "backfiller_nntp_session_acquire_timeouts_total",
                "Session acquisition timeouts.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _sessionConnect = factory.CreateHistogram(
                "backfiller_nntp_session_connect_seconds",
                "Upstream session establishment duration.",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = LatencyBuckets });
            _sessionConnectFailures = factory.CreateCounter(
                "backfiller_nntp_session_connect_failures_total",
                "Upstream session establishment failures.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _sessionReconnects = factory.CreateCounter(
                "backfiller_nntp_session_reconnects_total",
                "Session reconnects after retirement or failure.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _sessionRetirements = factory.CreateCounter(
                "backfiller_nntp_session_retirements_total",
                "Session retirements.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _sessionMax = factory.CreateGauge(
                "backfiller_nntp_session_max",
                "Configured MaxSessions for the backbone.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _sessionEstablished = factory.CreateGauge(
                "backfiller_nntp_session_established",
                "Established upstream sessions.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _sessionUsable = factory.CreateGauge(
                "backfiller_nntp_session_usable",
                "Usable sessions published for Article Work capacity.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _sessionBusy = factory.CreateGauge(
                "backfiller_nntp_session_busy",
                "Sessions currently leased / busy.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _sessionIdle = factory.CreateGauge(
                "backfiller_nntp_session_idle",
                "Established sessions not currently leased.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _startupConfigured = factory.CreateGauge(
                "backfiller_startup_connections_configured",
                "Configured upstream NNTP connections.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _startupConnecting = factory.CreateGauge(
                "backfiller_startup_connections_connecting",
                "Upstream NNTP connection attempts currently connecting.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _startupInitializing = factory.CreateGauge(
                "backfiller_startup_connections_initializing",
                "Reserved upstream NNTP attempts that have not finished initialization.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _startupRabbitMqInitializing = factory.CreateGauge(
                "backfiller_startup_rabbitmq_initializing",
                "Article Work consumer channels currently initializing.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _startupReady = factory.CreateGauge(
                "backfiller_startup_connections_ready",
                "Upstream NNTP sessions that became ready during startup.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _startupFailedAttempts = factory.CreateGauge(
                "backfiller_startup_connection_failures",
                "Failed upstream NNTP or Article Work consumer startup attempts.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _startupFirstUsableSession = factory.CreateGauge(
                "backfiller_startup_first_usable_session_seconds",
                "Seconds from startup until the first usable upstream NNTP session.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _startupFirstCompletedArticle = factory.CreateGauge(
                "backfiller_startup_first_completed_article_seconds",
                "Seconds from startup until the first completed article.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _startupAllConnectionsInitialized = factory.CreateGauge(
                "backfiller_startup_all_connections_initialized_seconds",
                "Seconds from startup until every scheduled startup fill finished.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _sessionConnecting = factory.CreateGauge(
                "backfiller_nntp_session_connecting",
                "Upstream NNTP establishment attempts currently connecting.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _sessionFailed = factory.CreateGauge(
                "backfiller_nntp_session_establishment_failures",
                "Failed upstream NNTP establishment attempts.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _consumerDesired = factory.CreateGauge(
                "backfiller_article_work_consumers_desired",
                "Desired Article Work consumer channels.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _consumerStarting = factory.CreateGauge(
                "backfiller_article_work_consumers_starting",
                "Article Work consumer channels currently starting.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _consumerRunning = factory.CreateGauge(
                "backfiller_article_work_consumers_running",
                "Running Article Work consumer channels.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _consumerFailed = factory.CreateGauge(
                "backfiller_article_work_consumers_failed",
                "Failed Article Work consumer-channel starts.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _queueReady = factory.CreateGauge(
                "backfiller_rabbitmq_messages_ready",
                "Broker messages_ready from Management API (not ARTICLE concurrency).",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _queueUnacked = factory.CreateGauge(
                "backfiller_rabbitmq_messages_unacked",
                "Broker messages_unacknowledged from Management API.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _queueConsumers = factory.CreateGauge(
                "backfiller_rabbitmq_consumers",
                "Broker consumer count from Management API.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _queueDeliverRate = factory.CreateGauge(
                "backfiller_rabbitmq_deliver_get_rate",
                "Broker deliver_get message rate when reported by Management.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _queueAckRate = factory.CreateGauge(
                "backfiller_rabbitmq_ack_rate",
                "Broker ack message rate when reported by Management.",
                new GaugeConfiguration { LabelNames = ["instance", "backbone"] });
            _consumerDeliveries = factory.CreateCounter(
                "backfiller_rabbitmq_local_deliveries_total",
                "Locally observed Article Work deliveries.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _consumerAcks = factory.CreateCounter(
                "backfiller_rabbitmq_local_acks_total",
                "Locally observed Article Work acknowledgements.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _consumerRequeues = factory.CreateCounter(
                "backfiller_rabbitmq_local_requeues_total",
                "Locally observed requeue / NACK-requeue events.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _replyPublished = factory.CreateCounter(
                "backfiller_rabbitmq_replies_published_total",
                "Article Work replies published.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _replyPublishFailures = factory.CreateCounter(
                "backfiller_rabbitmq_reply_publish_failures_total",
                "Article Work reply publish failures.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _replyConfirm = factory.CreateHistogram(
                "backfiller_rabbitmq_reply_confirm_seconds",
                "Reply publish confirm duration.",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = LatencyBuckets });
            _retainedCount = factory.CreateGauge(
                "backfiller_retention_articles",
                "Retained article entries (process scope).",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _retainedPayloadBytes = factory.CreateGauge(
                "backfiller_retention_payload_bytes",
                "Retained ArtData bytes (process scope).",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _claimHeldPayloadBytes = factory.CreateGauge(
                "backfiller_retention_claim_held_bytes",
                "Claim-held payload bytes (process scope).",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _retentionEvictions = factory.CreateCounter(
                "backfiller_retention_evictions_total",
                "Retention pressure evictions.",
                new CounterConfiguration { LabelNames = ["instance"] });
            _retentionExpiries = factory.CreateCounter(
                "backfiller_retention_expiries_total",
                "Retention TTL expiries.",
                new CounterConfiguration { LabelNames = ["instance"] });
            _handlerDuration = factory.CreateHistogram(
                "backfiller_article_work_handler_seconds",
                "ProviderArticleWorkHandler duration.",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = LatencyBuckets });
            _retentionDuration = factory.CreateHistogram(
                "backfiller_article_work_retention_seconds",
                "Retention lifetime from admission until unindex (expiry, eviction, delivery commit, or dispose).",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = LatencyBuckets });
            _processWorkingSet = factory.CreateGauge(
                "backfiller_process_working_set_bytes",
                "Process working set.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _processPrivateBytes = factory.CreateGauge(
                "backfiller_process_private_memory_bytes",
                "Process private memory bytes.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _processManagedHeap = factory.CreateGauge(
                "backfiller_process_managed_heap_bytes",
                "GC total memory.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _processGcGen0 = factory.CreateGauge(
                "backfiller_process_gc_gen0_collections",
                "GC generation 0 collection count.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _processGcGen1 = factory.CreateGauge(
                "backfiller_process_gc_gen1_collections",
                "GC generation 1 collection count.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _processGcGen2 = factory.CreateGauge(
                "backfiller_process_gc_gen2_collections",
                "GC generation 2 collection count.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _rabbitMqRedeliveries = factory.CreateCounter(
                "backfiller_rabbitmq_redeliveries_total",
                "Broker deliveries marked redelivered.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _rabbitMqChannelRecoveries = factory.CreateCounter(
                "backfiller_rabbitmq_channel_recoveries_total",
                "Successful consumer channel recoveries.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _rabbitMqConnectionRecoveries = factory.CreateCounter(
                "backfiller_rabbitmq_connection_recoveries_total",
                "Successful RabbitMQ connection recoveries (process scope).",
                new CounterConfiguration { LabelNames = ["instance"] });
            _rabbitMqSettlementFailures = factory.CreateCounter(
                "backfiller_rabbitmq_settlement_failures_total",
                "Failed ACK/NACK settlement operations.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _nntpArticleNotFound = factory.CreateCounter(
                "backfiller_nntp_article_not_found_total",
                "Upstream ARTICLE 430 not-found responses (RFC miss; excludes provider 451).",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _nntpArticleStatus = factory.CreateCounter(
                "backfiller_nntp_article_status_total",
                "Upstream ARTICLE response classes.",
                new CounterConfiguration { LabelNames = ["instance", "backbone", "status_class"] });
            _nntpArticleTimeouts = factory.CreateCounter(
                "backfiller_nntp_article_timeouts_total",
                "ARTICLE transaction timeouts.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _articleWorkQueueWait = factory.CreateHistogram(
                "backfiller_article_work_queue_wait_seconds",
                "Time from AMQP publication timestamp to consumer delivery.",
                new HistogramConfiguration { LabelNames = ["instance", "backbone"], Buckets = QueueWaitBuckets });
            _articleWorkProcessingFailures = factory.CreateCounter(
                "backfiller_article_work_processing_failures_total",
                "Article Work processing failures (provider/unexpected/retention).",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _sessionAcquireWaits = factory.CreateCounter(
                "backfiller_nntp_session_acquire_waits_total",
                "Session acquisitions that waited for availability.",
                new CounterConfiguration { LabelNames = ["instance", "backbone"] });
            _prometheusPushSuccesses = factory.CreateCounter(
                "backfiller_prometheus_push_successes_total",
                "Successful Pushgateway push operations.",
                new CounterConfiguration { LabelNames = ["instance"] });
            _prometheusPushFailures = factory.CreateCounter(
                "backfiller_prometheus_push_failures_total",
                "Failed Pushgateway push operations.",
                new CounterConfiguration { LabelNames = ["instance"] });
            _prometheusLastSuccessTimestamp = factory.CreateGauge(
                "backfiller_last_push_timestamp_seconds",
                "Unix timestamp of the last successful Pushgateway publishing cycle (0 = never). Authoritative application heartbeat for stale detection.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _prometheusLastSuccessTimestamp.WithLabels(_instance).Set(0);
            _prometheusExporterUp = factory.CreateGauge(
                "backfiller_prometheus_exporter_up",
                "1 when Pushgateway export is armed and the latest push succeeded (or has not failed since arming); 0 when disabled or after push failure. Not proof of current liveness — use backfiller_last_push_timestamp_seconds.",
                new GaugeConfiguration { LabelNames = ["instance"] });
            _prometheusExporterUp.WithLabels(_instance).Set(0);

            EnsureCanonicalBackboneSeries();
        }

        /// <inheritdoc />
        public CollectorRegistry Registry => _registry;

        /// <inheritdoc />
        public string Instance => _instance;

        /// <summary>Currently installed ambient metrics, or a no-op when unset.</summary>
        internal static IBackFillerPrometheusMetrics Current => Volatile.Read(ref _installed) ?? Null;

        /// <summary>Publishes <paramref name="metrics"/> for ambient hot-path hooks.</summary>
        /// <param name="metrics">Metrics instance, or null to clear.</param>
        internal static void Install(IBackFillerPrometheusMetrics? metrics) =>
            Volatile.Write(ref _installed, metrics);

        /// <inheritdoc />
        public void RecordArticleWorkReceived(string backbone) =>
            _articleWorkReceived.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void AdjustArticleWorkInFlight(string backbone, int delta) =>
            AdjustGauge(_articleWorkInFlight.WithLabels(_instance, Canon(backbone)), delta);

        /// <inheritdoc />
        public void RecordArticleWorkOutcome(string backbone, string outcome) =>
            _articleWorkOutcomes.WithLabels(_instance, Canon(backbone), outcome).Inc();

        /// <inheritdoc />
        public void AdjustActiveArticles(string backbone, int delta)
        {
            var label = Canon(backbone);
            var gauge = _activeArticles.WithLabels(_instance, label);
            AdjustGauge(gauge, delta);
            if (delta > 0)
            {
                var peak = _activeArticlesPeak.WithLabels(_instance, label);
                var current = gauge.Value;
                if (current > peak.Value)
                {
                    peak.Set(current);
                }
            }
        }

        /// <inheritdoc />
        public void ObserveArticleCommandToStatusSeconds(string backbone, double seconds) =>
            _articleCommandToStatus.WithLabels(_instance, Canon(backbone)).Observe(seconds);

        /// <inheritdoc />
        public void ObserveArticlePayloadReceiveSeconds(string backbone, double seconds) =>
            _articlePayloadReceive.WithLabels(_instance, Canon(backbone)).Observe(seconds);

        /// <inheritdoc />
        public void ObserveArticleDownloadSeconds(string backbone, double seconds) =>
            _articleDownload.WithLabels(_instance, Canon(backbone)).Observe(seconds);

        /// <inheritdoc />
        public void RecordNntpArticleCompleted(string backbone) =>
            _articleCompleted.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void ObserveArticlePayloadBytes(string backbone, long bytes)
        {
            var label = Canon(backbone);
            _articlePayloadBytes.WithLabels(_instance, label).Observe(bytes);
            if (bytes > 0)
            {
                _articleBytesTotal.WithLabels(_instance, label).Inc(bytes);
            }
        }

        /// <inheritdoc />
        public void RecordNntpTxBytes(string backbone, long bytes)
        {
            if (bytes > 0)
            {
                _nntpTxBytes.WithLabels(_instance, Canon(backbone)).Inc(bytes);
            }
        }

        /// <inheritdoc />
        public void RecordNntpRxBytes(string backbone, long bytes)
        {
            if (bytes > 0)
            {
                _nntpRxBytes.WithLabels(_instance, Canon(backbone)).Inc(bytes);
            }
        }

        /// <inheritdoc />
        public void RecordNntpError(string backbone, string errorCategory) =>
            _nntpErrors.WithLabels(_instance, Canon(backbone), errorCategory).Inc();

        /// <inheritdoc />
        public void ObserveSessionAcquireSeconds(string backbone, double seconds) =>
            _sessionAcquire.WithLabels(_instance, Canon(backbone)).Observe(seconds);

        /// <inheritdoc />
        public void ObserveSessionLeaseSeconds(string backbone, double seconds) =>
            _sessionLease.WithLabels(_instance, Canon(backbone)).Observe(seconds);

        /// <inheritdoc />
        public void ObserveSessionLeaseToArticleCommandSeconds(string backbone, double seconds) =>
            _sessionLeaseToArticleCommand.WithLabels(_instance, Canon(backbone)).Observe(seconds);

        /// <inheritdoc />
        public void ObserveSessionLeaseReleaseTailSeconds(string backbone, double seconds) =>
            _sessionLeaseReleaseTail.WithLabels(_instance, Canon(backbone)).Observe(seconds);

        /// <inheritdoc />
        public void RecordSessionAcquireTimeout(string backbone) =>
            _sessionAcquireTimeouts.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void ObserveSessionConnectSeconds(string backbone, double seconds) =>
            _sessionConnect.WithLabels(_instance, Canon(backbone)).Observe(seconds);

        /// <inheritdoc />
        public void RecordSessionConnectFailure(string backbone) =>
            _sessionConnectFailures.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void RecordSessionReconnect(string backbone) =>
            _sessionReconnects.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void RecordSessionRetirement(string backbone) =>
            _sessionRetirements.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void SetStartupProgress(
            int configured,
            int connecting,
            int initializing,
            int rabbitMqInitializing,
            int ready,
            int failedAttempts,
            double firstUsableSessionSeconds,
            double firstCompletedArticleSeconds,
            double allConnectionsInitializedSeconds)
        {
            _startupConfigured.WithLabels(_instance).Set(configured);
            _startupConnecting.WithLabels(_instance).Set(connecting);
            _startupInitializing.WithLabels(_instance).Set(initializing);
            _startupRabbitMqInitializing.WithLabels(_instance).Set(rabbitMqInitializing);
            _startupReady.WithLabels(_instance).Set(ready);
            _startupFailedAttempts.WithLabels(_instance).Set(failedAttempts);
            _startupFirstUsableSession.WithLabels(_instance).Set(firstUsableSessionSeconds);
            _startupFirstCompletedArticle.WithLabels(_instance).Set(firstCompletedArticleSeconds);
            _startupAllConnectionsInitialized.WithLabels(_instance).Set(allConnectionsInitializedSeconds);
        }

        /// <inheritdoc />
        public void SetSessionAccounting(string backbone, int connectingSessions, int failedSessions)
        {
            var label = Canon(backbone);
            _sessionConnecting.WithLabels(_instance, label).Set(connectingSessions);
            _sessionFailed.WithLabels(_instance, label).Set(failedSessions);
        }

        /// <inheritdoc />
        public void SetConsumerAccounting(
            string backbone,
            int desiredConsumers,
            int startingConsumers,
            int runningConsumers,
            int failedConsumers)
        {
            var label = Canon(backbone);
            _consumerDesired.WithLabels(_instance, label).Set(desiredConsumers);
            _consumerStarting.WithLabels(_instance, label).Set(startingConsumers);
            _consumerRunning.WithLabels(_instance, label).Set(runningConsumers);
            _consumerFailed.WithLabels(_instance, label).Set(failedConsumers);
        }

        /// <inheritdoc />
        public void SetSessionCapacity(
            string backbone,
            int maxSessions,
            int established,
            int usable,
            int busy,
            int idle)
        {
            var label = Canon(backbone);
            _sessionMax.WithLabels(_instance, label).Set(maxSessions);
            _sessionEstablished.WithLabels(_instance, label).Set(established);
            _sessionUsable.WithLabels(_instance, label).Set(usable);
            _sessionBusy.WithLabels(_instance, label).Set(busy);
            _sessionIdle.WithLabels(_instance, label).Set(idle);
        }

        /// <inheritdoc />
        public void SetBrokerQueueGauges(
            string backbone,
            long ready,
            long unacked,
            long consumers,
            double? deliverGetRate,
            double? ackRate)
        {
            var label = Canon(backbone);
            _queueReady.WithLabels(_instance, label).Set(ready);
            _queueUnacked.WithLabels(_instance, label).Set(unacked);
            _queueConsumers.WithLabels(_instance, label).Set(consumers);
            if (deliverGetRate is { } d)
            {
                _queueDeliverRate.WithLabels(_instance, label).Set(d);
            }

            if (ackRate is { } a)
            {
                _queueAckRate.WithLabels(_instance, label).Set(a);
            }
        }

        /// <inheritdoc />
        public void RecordConsumerDelivery(string backbone) =>
            _consumerDeliveries.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void RecordConsumerAck(string backbone) =>
            _consumerAcks.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void RecordConsumerRequeue(string backbone) =>
            _consumerRequeues.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void RecordReplyPublished(string backbone) =>
            _replyPublished.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void RecordReplyPublishFailure(string backbone) =>
            _replyPublishFailures.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void ObserveReplyConfirmSeconds(string backbone, double seconds) =>
            _replyConfirm.WithLabels(_instance, Canon(backbone)).Observe(seconds);

        /// <inheritdoc />
        public void SetRetentionGauges(long retainedCount, long retainedPayloadBytes, long claimHeldPayloadBytes)
        {
            _retainedCount.WithLabels(_instance).Set(retainedCount);
            _retainedPayloadBytes.WithLabels(_instance).Set(retainedPayloadBytes);
            _claimHeldPayloadBytes.WithLabels(_instance).Set(claimHeldPayloadBytes);
        }

        /// <inheritdoc />
        public void RecordRetentionEviction(long count)
        {
            if (count > 0)
            {
                _retentionEvictions.WithLabels(_instance).Inc(count);
            }
        }

        /// <inheritdoc />
        public void RecordRetentionExpiry(long count)
        {
            if (count > 0)
            {
                _retentionExpiries.WithLabels(_instance).Inc(count);
            }
        }

        /// <inheritdoc />
        public void ObserveHandlerSeconds(string backbone, double seconds) =>
            _handlerDuration.WithLabels(_instance, Canon(backbone)).Observe(seconds);

        /// <inheritdoc />
        public void ObserveRetentionSeconds(string backbone, double seconds) =>
            _retentionDuration.WithLabels(_instance, Canon(backbone)).Observe(seconds);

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
            _processGcGen0.WithLabels(_instance).Set(gen0);
            _processGcGen1.WithLabels(_instance).Set(gen1);
            _processGcGen2.WithLabels(_instance).Set(gen2);
        }

        /// <inheritdoc />
        public void RecordRabbitMqRedelivery(string backbone) =>
            _rabbitMqRedeliveries.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void RecordRabbitMqChannelRecovery(string backbone) =>
            _rabbitMqChannelRecoveries.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void RecordRabbitMqConnectionRecovery() =>
            _rabbitMqConnectionRecoveries.WithLabels(_instance).Inc();

        /// <inheritdoc />
        public void RecordRabbitMqSettlementFailure(string backbone) =>
            _rabbitMqSettlementFailures.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void RecordNntpArticleNotFound(string backbone) =>
            _nntpArticleNotFound.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void RecordNntpArticleStatus(string backbone, string statusClass) =>
            _nntpArticleStatus.WithLabels(_instance, Canon(backbone), statusClass).Inc();

        /// <inheritdoc />
        public void RecordNntpArticleTimeout(string backbone) =>
            _nntpArticleTimeouts.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void ObserveArticleWorkQueueWaitSeconds(string backbone, double seconds) =>
            _articleWorkQueueWait.WithLabels(_instance, Canon(backbone)).Observe(seconds);

        /// <inheritdoc />
        public void RecordArticleWorkProcessingFailure(string backbone) =>
            _articleWorkProcessingFailures.WithLabels(_instance, Canon(backbone)).Inc();

        /// <inheritdoc />
        public void RecordSessionAcquireWait(string backbone) =>
            _sessionAcquireWaits.WithLabels(_instance, Canon(backbone)).Inc();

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

        /// <inheritdoc />
        public void SetIcmpRttMilliseconds(string backbone, double rttMilliseconds) =>
            _icmpRttMilliseconds.WithLabels(_instance, Canon(backbone)).Set(rttMilliseconds);

        /// <inheritdoc />
        public void SetIcmpProbeSuccess(string backbone, bool success) =>
            _icmpProbeSuccess.WithLabels(_instance, Canon(backbone)).Set(success ? 1 : 0);

        /// <inheritdoc />
        public void EnsureCanonicalBackboneSeries()
        {
            foreach (var backbone in BackFillerRabbitMqTopology.ProviderBackbones)
            {
                var label = Canon(backbone);
                SetSessionCapacity(backbone, maxSessions: 0, established: 0, usable: 0, busy: 0, idle: 0);
                // Success is primed to 0 for every backbone. RTT is not primed: a zero RTT would be
                // indistinguishable from a real measurement and would drag Grafana averages down.
                SetIcmpProbeSuccess(backbone, success: false);

                // Touch counter/histogram children so zero-valued series appear in text export.
                _ = _articleWorkReceived.WithLabels(_instance, label);
                _ = _articleCompleted.WithLabels(_instance, label);
                _ = _articleBytesTotal.WithLabels(_instance, label);
                _ = _nntpTxBytes.WithLabels(_instance, label);
                _ = _nntpRxBytes.WithLabels(_instance, label);
                _ = _nntpArticleNotFound.WithLabels(_instance, label);
                _ = _nntpArticleTimeouts.WithLabels(_instance, label);
                _ = _articleWorkProcessingFailures.WithLabels(_instance, label);
                _ = _articleDownload.WithLabels(_instance, label);
                _ = _articleCommandToStatus.WithLabels(_instance, label);
                _ = _articlePayloadReceive.WithLabels(_instance, label);
                _ = _articlePayloadBytes.WithLabels(_instance, label);
                _ = _sessionAcquire.WithLabels(_instance, label);
                _ = _sessionLease.WithLabels(_instance, label);
                _ = _sessionLeaseToArticleCommand.WithLabels(_instance, label);
                _ = _sessionLeaseReleaseTail.WithLabels(_instance, label);

                foreach (var outcome in CanonicalOutcomes)
                {
                    _ = _articleWorkOutcomes.WithLabels(_instance, label, outcome);
                }

                foreach (var errorCategory in CanonicalErrorCategories)
                {
                    _ = _nntpErrors.WithLabels(_instance, label, errorCategory);
                }

                foreach (var statusClass in CanonicalStatusClasses)
                {
                    _ = _nntpArticleStatus.WithLabels(_instance, label, statusClass);
                }
            }
        }

        private static readonly string[] CanonicalOutcomes =
        [
            BackFillerPrometheusOutcomes.Found,
            BackFillerPrometheusOutcomes.NotFound,
            BackFillerPrometheusOutcomes.Failed,
            BackFillerPrometheusOutcomes.ValidationFailed,
            BackFillerPrometheusOutcomes.Cancelled,
            BackFillerPrometheusOutcomes.Other,
        ];

        private static readonly string[] CanonicalErrorCategories =
        [
            BackFillerPrometheusErrorCategories.Timeout,
            BackFillerPrometheusErrorCategories.Connection,
            BackFillerPrometheusErrorCategories.Protocol,
            BackFillerPrometheusErrorCategories.Transport,
            BackFillerPrometheusErrorCategories.Validation,
            BackFillerPrometheusErrorCategories.RabbitMq,
            BackFillerPrometheusErrorCategories.Disconnect,
            BackFillerPrometheusErrorCategories.Other,
        ];

        private static readonly string[] CanonicalStatusClasses =
        [
            BackFillerPrometheusArticleStatusClasses.Follows,
            BackFillerPrometheusArticleStatusClasses.NotFound,
            BackFillerPrometheusArticleStatusClasses.Other,
        ];

        /// <inheritdoc />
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
        private static void ClearInstalled(IBackFillerPrometheusMetrics metrics)
        {
            if (ReferenceEquals(Volatile.Read(ref _installed), metrics))
            {
                Volatile.Write(ref _installed, null);
            }
        }

        /// <summary>
        /// Returns a stable backbone label string without allocating when already cached.
        /// Known providers map to <see cref="BackFillerRabbitMqTopology.ProviderBackbones"/> spelling.
        /// </summary>
        private string Canon(string backbone)
        {
            if (string.IsNullOrWhiteSpace(backbone))
            {
                return "unknown";
            }

            return _backboneCanon.GetOrAdd(
                backbone.Trim(),
                static key =>
                {
                    foreach (var canonical in BackFillerRabbitMqTopology.ProviderBackbones)
                    {
                        if (string.Equals(canonical, key, StringComparison.OrdinalIgnoreCase))
                        {
                            return canonical;
                        }
                    }

                    return key;
                });
        }

        private static void AdjustGauge(Gauge.Child gauge, int delta)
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
        private sealed class NullBackFillerPrometheusMetrics : IBackFillerPrometheusMetrics
        {
            public CollectorRegistry Registry { get; } = Metrics.NewCustomRegistry();

            public string Instance => string.Empty;

            public void RecordArticleWorkReceived(string backbone)
            {
            }

            public void AdjustArticleWorkInFlight(string backbone, int delta)
            {
            }

            public void RecordArticleWorkOutcome(string backbone, string outcome)
            {
            }

            public void AdjustActiveArticles(string backbone, int delta)
            {
            }

            public void ObserveArticleCommandToStatusSeconds(string backbone, double seconds)
            {
            }

            public void ObserveArticlePayloadReceiveSeconds(string backbone, double seconds)
            {
            }

            public void ObserveArticleDownloadSeconds(string backbone, double seconds)
            {
            }

            public void RecordNntpArticleCompleted(string backbone)
            {
            }

            public void ObserveArticlePayloadBytes(string backbone, long bytes)
            {
            }

            public void RecordNntpTxBytes(string backbone, long bytes)
            {
            }

            public void RecordNntpRxBytes(string backbone, long bytes)
            {
            }

            public void RecordNntpError(string backbone, string errorCategory)
            {
            }

            public void ObserveSessionAcquireSeconds(string backbone, double seconds)
            {
            }

            public void ObserveSessionLeaseSeconds(string backbone, double seconds)
            {
            }

            public void ObserveSessionLeaseToArticleCommandSeconds(string backbone, double seconds)
            {
            }

            public void ObserveSessionLeaseReleaseTailSeconds(string backbone, double seconds)
            {
            }

            public void RecordSessionAcquireTimeout(string backbone)
            {
            }

            public void ObserveSessionConnectSeconds(string backbone, double seconds)
            {
            }

            public void RecordSessionConnectFailure(string backbone)
            {
            }

            public void RecordSessionReconnect(string backbone)
            {
            }

            public void RecordSessionRetirement(string backbone)
            {
            }

            public void SetSessionCapacity(
                string backbone,
                int maxSessions,
                int established,
                int usable,
                int busy,
                int idle)
            {
            }

            public void SetBrokerQueueGauges(
                string backbone,
                long ready,
                long unacked,
                long consumers,
                double? deliverGetRate,
                double? ackRate)
            {
            }

            public void RecordConsumerDelivery(string backbone)
            {
            }

            public void RecordConsumerAck(string backbone)
            {
            }

            public void RecordConsumerRequeue(string backbone)
            {
            }

            public void RecordReplyPublished(string backbone)
            {
            }

            public void RecordReplyPublishFailure(string backbone)
            {
            }

            public void ObserveReplyConfirmSeconds(string backbone, double seconds)
            {
            }

            public void SetRetentionGauges(long retainedCount, long retainedPayloadBytes, long claimHeldPayloadBytes)
            {
            }

            public void RecordRetentionEviction(long count)
            {
            }

            public void RecordRetentionExpiry(long count)
            {
            }

            public void ObserveHandlerSeconds(string backbone, double seconds)
            {
            }

            public void ObserveRetentionSeconds(string backbone, double seconds)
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

            public void RecordRabbitMqRedelivery(string backbone)
            {
            }

            public void RecordRabbitMqChannelRecovery(string backbone)
            {
            }

            public void RecordRabbitMqConnectionRecovery()
            {
            }

            public void RecordRabbitMqSettlementFailure(string backbone)
            {
            }

            public void RecordNntpArticleNotFound(string backbone)
            {
            }

            public void RecordNntpArticleStatus(string backbone, string statusClass)
            {
            }

            public void RecordNntpArticleTimeout(string backbone)
            {
            }

            public void ObserveArticleWorkQueueWaitSeconds(string backbone, double seconds)
            {
            }

            public void RecordArticleWorkProcessingFailure(string backbone)
            {
            }

            public void RecordSessionAcquireWait(string backbone)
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

            public void SetIcmpRttMilliseconds(string backbone, double rttMilliseconds)
            {
            }

            public void SetIcmpProbeSuccess(string backbone, bool success)
            {
            }

            public void EnsureCanonicalBackboneSeries()
            {
            }

            public void SetSessionAccounting(string backbone, int connectingSessions, int failedSessions)
            {
            }

            public void SetConsumerAccounting(
                string backbone,
                int desiredConsumers,
                int startingConsumers,
                int runningConsumers,
                int failedConsumers)
            {
            }

            public void SetStartupProgress(
                int configured,
                int connecting,
                int initializing,
                int rabbitMqInitializing,
                int ready,
                int failedAttempts,
                double firstUsableSessionSeconds,
                double firstCompletedArticleSeconds,
                double allConnectionsInitializedSeconds)
            {
            }
        }
    }
}

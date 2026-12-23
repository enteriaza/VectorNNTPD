using Prometheus;

namespace VectorNNTPD.BackFillerService.Diagnostics.Prometheus
{
    /// <summary>
    /// Records BackFiller operational metrics aggregated by canonical backbone (and process scope).
    /// </summary>
    /// <remarks>
    /// Implementations must be safe on the Article Work hot path: no network I/O, no unbounded
    /// allocation of label sets, and no global locks that serialize concurrent retrieval.
    /// Export is owned separately by <see cref="PrometheusPushExporterHostedService"/>.
    /// </remarks>
    internal interface IBackFillerPrometheusMetrics
    {
        /// <summary>Collector registry that owns all BackFiller Prometheus series.</summary>
        CollectorRegistry Registry { get; }

        /// <summary>Stable instance identity label value (FQDN).</summary>
        string Instance { get; }

        /// <summary>Article Work delivery admitted for processing.</summary>
        /// <param name="backbone">Canonical backbone label.</param>
        void RecordArticleWorkReceived(string backbone);

        /// <summary>Adjusts in-flight Article Work gauge (+1 begin / −1 end).</summary>
        /// <param name="backbone">Canonical backbone label.</param>
        /// <param name="delta">+1 or −1.</param>
        void AdjustArticleWorkInFlight(string backbone, int delta);

        /// <summary>
        /// Records one terminal Article Work outcome. Call exactly once per admitted delivery that reaches a terminal classification.
        /// </summary>
        /// <param name="backbone">Canonical backbone label.</param>
        /// <param name="outcome">One of <see cref="BackFillerPrometheusOutcomes"/>.</param>
        void RecordArticleWorkOutcome(string backbone, string outcome);

        /// <summary>Adjusts active upstream ARTICLE transactions (+1 begin / −1 end on every exit path).</summary>
        /// <param name="backbone">Canonical backbone label.</param>
        /// <param name="delta">+1 or −1.</param>
        void AdjustActiveArticles(string backbone, int delta);

        /// <summary>Records ARTICLE command-to-status latency in seconds.</summary>
        void ObserveArticleCommandToStatusSeconds(string backbone, double seconds);

        /// <summary>Records ARTICLE payload receive latency in seconds.</summary>
        void ObserveArticlePayloadReceiveSeconds(string backbone, double seconds);

        /// <summary>
        /// Records one ARTICLE duration sample in seconds. Call exactly once per ARTICLE command that was started.
        /// Does not increment <c>backfiller_nntp_article_completed_total</c>.
        /// </summary>
        void ObserveArticleDownloadSeconds(string backbone, double seconds);

        /// <summary>
        /// Increments <c>backfiller_nntp_article_completed_total</c> for a classified terminal ARTICLE:
        /// successful 220 retrieve, RFC 430, or provider 451. Timeouts, connection loss, and other failures are excluded.
        /// </summary>
        /// <param name="backbone">Canonical backbone label.</param>
        void RecordNntpArticleCompleted(string backbone);

        /// <summary>Records payload size in bytes for a completed ARTICLE retrieve.</summary>
        void ObserveArticlePayloadBytes(string backbone, long bytes);

        /// <summary>
        /// Increments NNTP application-stream TX bytes (commands, framing, payload writes after TLS).
        /// Not Ethernet/IP or TLS-record wire bytes.
        /// </summary>
        /// <param name="backbone">Canonical backbone label.</param>
        /// <param name="bytes">Successfully written byte count; non-positive values are ignored.</param>
        void RecordNntpTxBytes(string backbone, long bytes);

        /// <summary>
        /// Increments NNTP application-stream RX bytes (status lines, framing, payload reads after TLS).
        /// Not Ethernet/IP or TLS-record wire bytes.
        /// </summary>
        /// <param name="backbone">Canonical backbone label.</param>
        /// <param name="bytes">Successfully read byte count; non-positive values are ignored.</param>
        void RecordNntpRxBytes(string backbone, long bytes);

        /// <summary>Increments a bounded NNTP error category counter.</summary>
        void RecordNntpError(string backbone, string errorCategory);

        /// <summary>Records session acquisition wait in seconds.</summary>
        void ObserveSessionAcquireSeconds(string backbone, double seconds);

        /// <summary>
        /// Records exclusive <c>NntpSessionLease</c> hold duration in seconds.
        /// Call exactly once per successfully issued lease, on every dispose path
        /// (success, provider rejection, transfer failure, cancellation).
        /// Do not call when acquisition never succeeded.
        /// </summary>
        /// <param name="backbone">Canonical backbone label.</param>
        /// <param name="seconds">Wall seconds from lease issue through dispose.</param>
        void ObserveSessionLeaseSeconds(string backbone, double seconds);

        /// <summary>
        /// Records seconds from successful lease issue until the ARTICLE command buffer is prepared
        /// (immediately before the wire write). Omits leases that never start an ARTICLE command.
        /// </summary>
        /// <param name="backbone">Canonical backbone label.</param>
        /// <param name="seconds">Lease-acquired → ARTICLE-command-started seconds.</param>
        void ObserveSessionLeaseToArticleCommandSeconds(string backbone, double seconds);

        /// <summary>
        /// Records seconds from ARTICLE download return until lease dispose begins returning the session.
        /// Observed once per lease that completed <c>DownloadArticleAsync</c> (any retrieval kind).
        /// </summary>
        /// <param name="backbone">Canonical backbone label.</param>
        /// <param name="seconds">Download-complete → lease-dispose seconds.</param>
        void ObserveSessionLeaseReleaseTailSeconds(string backbone, double seconds);

        /// <summary>Increments session acquisition timeout count.</summary>
        void RecordSessionAcquireTimeout(string backbone);

        /// <summary>Records connection establishment duration in seconds.</summary>
        void ObserveSessionConnectSeconds(string backbone, double seconds);

        /// <summary>Increments connection establishment failure count.</summary>
        void RecordSessionConnectFailure(string backbone);

        /// <summary>Increments session reconnect count.</summary>
        void RecordSessionReconnect(string backbone);

        /// <summary>Increments session retirement count.</summary>
        void RecordSessionRetirement(string backbone);

        /// <summary>
        /// Sets session capacity gauges for one backbone (configured max, established, usable, busy, idle).
        /// </summary>
        void SetSessionCapacity(
            string backbone,
            int maxSessions,
            int established,
            int usable,
            int busy,
            int idle);

        /// <summary>
        /// Sets broker-observed queue gauges for one backbone (Ready, Unacked, consumers).
        /// Values are Management API samples, not local ARTICLE concurrency.
        /// </summary>
        void SetBrokerQueueGauges(
            string backbone,
            long ready,
            long unacked,
            long consumers,
            double? deliverGetRate,
            double? ackRate);

        /// <summary>Increments local consumer delivery observation.</summary>
        void RecordConsumerDelivery(string backbone);

        /// <summary>Increments local acknowledgement observation.</summary>
        void RecordConsumerAck(string backbone);

        /// <summary>Increments requeue / redelivery observation.</summary>
        void RecordConsumerRequeue(string backbone);

        /// <summary>Increments reply publish success.</summary>
        void RecordReplyPublished(string backbone);

        /// <summary>Increments reply publish failure.</summary>
        void RecordReplyPublishFailure(string backbone);

        /// <summary>Records reply confirm duration in seconds.</summary>
        void ObserveReplyConfirmSeconds(string backbone, double seconds);

        /// <summary>Sets process-scoped retention gauges (not attributed per backbone).</summary>
        void SetRetentionGauges(long retainedCount, long retainedPayloadBytes, long claimHeldPayloadBytes);

        /// <summary>Increments retention eviction count (process scope).</summary>
        void RecordRetentionEviction(long count);

        /// <summary>Increments retention expiry count (process scope).</summary>
        void RecordRetentionExpiry(long count);

        /// <summary>Records handler duration in seconds.</summary>
        void ObserveHandlerSeconds(string backbone, double seconds);

        /// <summary>
        /// Records retention lifetime in seconds (admission clock until unindex: expiry, eviction, delivery commit, or dispose).
        /// </summary>
        void ObserveRetentionSeconds(string backbone, double seconds);

        /// <summary>Updates process memory gauges.</summary>
        void SetProcessMemoryGauges(
            long workingSetBytes,
            long privateMemoryBytes,
            long managedHeapBytes,
            long gen0,
            long gen1,
            long gen2);

        /// <summary>Increments broker redelivery count (AMQP <c>redelivered</c> flag).</summary>
        void RecordRabbitMqRedelivery(string backbone);

        /// <summary>Increments successful consumer channel recovery (backbone-attributed).</summary>
        void RecordRabbitMqChannelRecovery(string backbone);

        /// <summary>Increments successful process-wide RabbitMQ connection recovery (instance scope).</summary>
        void RecordRabbitMqConnectionRecovery();

        /// <summary>Increments failed ACK/NACK settlement (Failed or Ambiguous).</summary>
        void RecordRabbitMqSettlementFailure(string backbone);

        /// <summary>Increments upstream ARTICLE not-found responses (RFC 430 only).</summary>
        void RecordNntpArticleNotFound(string backbone);

        /// <summary>Increments ARTICLE response class counter.</summary>
        /// <param name="backbone">Canonical backbone label.</param>
        /// <param name="statusClass">One of <see cref="BackFillerPrometheusArticleStatusClasses"/>.</param>
        void RecordNntpArticleStatus(string backbone, string statusClass);

        /// <summary>Increments ARTICLE transaction timeout (not caller/shutdown cancel).</summary>
        void RecordNntpArticleTimeout(string backbone);

        /// <summary>
        /// Observes publication→delivery queue wait when a trustworthy AMQP timestamp is present.
        /// </summary>
        void ObserveArticleWorkQueueWaitSeconds(string backbone, double seconds);

        /// <summary>
        /// Increments processing failures (provider/unexpected/retention) once per delivery.
        /// Distinct convenience counter; outcomes_total{outcome="failed"} remains authoritative for PromQL filters.
        /// </summary>
        void RecordArticleWorkProcessingFailure(string backbone);

        /// <summary>Increments session acquisitions that waited for a permit/idle lease.</summary>
        void RecordSessionAcquireWait(string backbone);

        /// <summary>Increments a successful Pushgateway push (instance scope).</summary>
        void RecordPrometheusPushSuccess();

        /// <summary>Increments a failed Pushgateway push (instance scope).</summary>
        void RecordPrometheusPushFailure();

        /// <summary>
        /// Sets Unix seconds of the last successful Pushgateway publishing cycle
        /// (<c>backfiller_last_push_timestamp_seconds</c>). Initial value is 0 (never succeeded).
        /// </summary>
        /// <param name="unixSeconds">Unix time in seconds associated with the successful push payload.</param>
        void SetLastPushTimestampSeconds(double unixSeconds);

        /// <summary>
        /// Sets <c>backfiller_prometheus_exporter_up</c>: 1 when export is armed and the latest push
        /// attempt succeeded (or no attempt has failed since arming); 0 when disabled or after a push failure.
        /// </summary>
        /// <remarks>
        /// A retained value of 1 is not proof of current liveness. Use
        /// <c>backfiller_last_push_timestamp_seconds</c> age for stale detection.
        /// </remarks>
        /// <param name="up"><see langword="true"/> when the exporter reports healthy operation.</param>
        void SetPrometheusExporterUp(bool up);

        /// <summary>
        /// Sets ICMP probe RTT in milliseconds for one backbone.
        /// Only call after a successful probe; failed probes must leave RTT unchanged and set success to 0.
        /// </summary>
        /// <param name="backbone">Canonical backbone label.</param>
        /// <param name="rttMilliseconds">Round-trip time in milliseconds.</param>
        void SetIcmpRttMilliseconds(string backbone, double rttMilliseconds);

        /// <summary>Sets ICMP probe success gauge (1 = last probe succeeded, 0 = failed or never succeeded).</summary>
        /// <param name="backbone">Canonical backbone label.</param>
        /// <param name="success"><see langword="true"/> when the latest probe succeeded.</param>
        void SetIcmpProbeSuccess(string backbone, bool success);

        /// <summary>
        /// Ensures labelled children exist for every <see cref="RabbitMq.BackFillerRabbitMqTopology.ProviderBackbones"/>
        /// entry so Pushgateway export includes zero-valued series for unused backbones.
        /// ICMP RTT is not primed: that series appears only after a successful probe.
        /// </summary>
        void EnsureCanonicalBackboneSeries();

        /// <summary>
        /// Publishes aggregate BackFiller startup progress.
        /// </summary>
        /// <param name="configured">Configured NNTP connections.</param>
        /// <param name="connecting">NNTP attempts currently connecting.</param>
        /// <param name="initializing">Reserved NNTP attempts that have not finished.</param>
        /// <param name="rabbitMqInitializing">Article Work consumer channels currently initializing.</param>
        /// <param name="ready">Ready NNTP sessions.</param>
        /// <param name="failedAttempts">Failed startup attempts.</param>
        /// <param name="firstUsableSessionSeconds">Seconds from startup to the first usable session, or 0.</param>
        /// <param name="firstCompletedArticleSeconds">Seconds from startup to the first completed article, or 0.</param>
        /// <param name="allConnectionsInitializedSeconds">Seconds from startup until scheduled fills finished, or 0.</param>
        void SetStartupProgress(
            int configured,
            int connecting,
            int initializing,
            int rabbitMqInitializing,
            int ready,
            int failedAttempts,
            double firstUsableSessionSeconds,
            double firstCompletedArticleSeconds,
            double allConnectionsInitializedSeconds);

        /// <summary>Publishes per-backbone NNTP connecting and failed establishment counts.</summary>
        void SetSessionAccounting(string backbone, int connectingSessions, int failedSessions);

        /// <summary>Publishes per-backbone Article Work consumer-channel counts.</summary>
        void SetConsumerAccounting(
            string backbone,
            int desiredConsumers,
            int startingConsumers,
            int runningConsumers,
            int failedConsumers);
    }
}

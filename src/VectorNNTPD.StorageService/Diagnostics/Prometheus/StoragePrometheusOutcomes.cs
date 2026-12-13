namespace VectorNNTPD.StorageService.Diagnostics.Prometheus
{
    /// <summary>
    /// Bounded <c>result</c> / <c>reason</c> / <c>phase</c> label values for Storage Prometheus counters.
    /// </summary>
    /// <remarks>
    /// Every value here is a member of a closed set. <see cref="StoragePrometheusMetrics"/> maps any value outside
    /// the set for a given label to <see cref="Other"/>, so a call-site mistake cannot create unbounded series.
    /// Never use article IDs, Message-IDs, segment IDs, file paths, IP addresses, or volume IDs as label values.
    /// </remarks>
    internal static class StoragePrometheusOutcomes
    {
        /// <summary>Fallback label value substituted for any value outside the closed set of a label.</summary>
        internal const string Other = "other";

        /// <summary><c>result</c> values for <c>storage_takethis_outcomes_total</c>.</summary>
        internal static class TakeThis
        {
            /// <summary>Article admitted (<c>239</c>).</summary>
            internal const string Accepted = "accepted";

            /// <summary>Article already stored or already in flight.</summary>
            internal const string Duplicate = "duplicate";

            /// <summary>Article refused by policy or because the store was not ready.</summary>
            internal const string Rejected = "rejected";

            /// <summary>Framing, I/O, or internal failure while handling the article.</summary>
            internal const string Failed = "failed";
        }

        /// <summary><c>result</c> values for <c>storage_article_outcomes_total</c>.</summary>
        internal static class Article
        {
            /// <summary>Article located and delivered.</summary>
            internal const string Found = "found";

            /// <summary>Article not present in the published index.</summary>
            internal const string NotFound = "not_found";

            /// <summary>Article indexed but its tier could not be read (cold path fault).</summary>
            internal const string Unavailable = "unavailable";

            /// <summary>Hot-path storage fault or other unexpected error.</summary>
            internal const string Error = "error";
        }

        /// <summary><c>result</c> values for <c>storage_cache_requests_outcomes_total</c>.</summary>
        internal static class CacheRequest
        {
            /// <summary>Positive reply published and confirmed.</summary>
            internal const string Hit = "hit";

            /// <summary>Article absent; request acknowledged without a reply (silence-on-miss).</summary>
            internal const string MissSilent = "miss_silent";

            /// <summary>Request negatively acknowledged with requeue (transient publish failure).</summary>
            internal const string NackRequeue = "nack_requeue";

            /// <summary>Request negatively acknowledged without requeue (for example unroutable ReplyTo).</summary>
            internal const string NackDrop = "nack_drop";

            /// <summary>Unexpected handler error.</summary>
            internal const string Error = "error";
        }

        /// <summary><c>result</c> values for <c>storage_sqlite_transactions_total</c>.</summary>
        internal static class Sqlite
        {
            /// <summary>Transaction committed.</summary>
            internal const string Commit = "commit";

            /// <summary>Transaction rolled back by the caller.</summary>
            internal const string Rollback = "rollback";

            /// <summary>Transaction failed with an exception.</summary>
            internal const string Error = "error";
        }

        /// <summary><c>result</c> values for <c>storage_tls_handshake_total</c>.</summary>
        internal static class TlsHandshake
        {
            /// <summary>Handshake completed.</summary>
            internal const string Success = "success";

            /// <summary>Handshake failed (protocol, certificate, or I/O error).</summary>
            internal const string Failure = "failure";

            /// <summary>Handshake exceeded its deadline.</summary>
            internal const string Timeout = "timeout";
        }

        /// <summary><c>result</c> values for <c>storage_deferred_flush_total</c>.</summary>
        internal static class DeferredFlush
        {
            /// <summary>Deferred flush completed.</summary>
            internal const string Success = "success";

            /// <summary>Deferred flush failed.</summary>
            internal const string Failure = "failure";
        }

        /// <summary><c>reason</c> values for <c>storage_migration_deferred_total</c>.</summary>
        internal static class MigrationDeferral
        {
            /// <summary>Destination JBOD volume or SMART health did not permit writes.</summary>
            internal const string Health = "health";

            /// <summary>Destination had no capacity within the cold fill cap.</summary>
            internal const string Capacity = "capacity";
        }

        /// <summary><c>phase</c> values for <c>storage_migration_phase_seconds</c>.</summary>
        internal static class MigrationPhase
        {
            /// <summary>Copy of the segment to the destination temp file.</summary>
            internal const string Copy = "copy";

            /// <summary>Destination flush before publish.</summary>
            internal const string Flush = "flush";

            /// <summary>Index location update.</summary>
            internal const string Sqlite = "sqlite";

            /// <summary>Waiting for segment leases to drain.</summary>
            internal const string LeaseDrain = "lease_drain";

            /// <summary>Deletion of the source segment.</summary>
            internal const string Delete = "delete";
        }

        /// <summary><c>result</c> values for lease acquisition.</summary>
        internal static class Lease
        {
            /// <summary>Lease acquired.</summary>
            internal const string Success = "success";

            /// <summary>Acquire rejected because the segment is tombstoned.</summary>
            internal const string Tombstoned = "tombstoned";
        }

        /// <summary><c>result</c> values for lease drain waits.</summary>
        internal static class LeaseDrain
        {
            /// <summary>All leases drained before the deadline.</summary>
            internal const string Success = "success";

            /// <summary>Drain timed out.</summary>
            internal const string Timeout = "timeout";

            /// <summary>Drain cancelled.</summary>
            internal const string Cancelled = "cancelled";
        }

        /// <summary><c>reason</c> values for connection establishment failures.</summary>
        internal static class ConnectionFailure
        {
            /// <summary>Rejected at admission (capacity).</summary>
            internal const string Capacity = "capacity";

            /// <summary>TLS handshake failed or timed out.</summary>
            internal const string Handshake = "handshake";

            /// <summary>Other accept/setup failure.</summary>
            internal const string Other = "other";
        }
    }

    /// <summary>Bounded <c>storage_tier</c> label values.</summary>
    internal static class StoragePrometheusTiers
    {
        /// <summary>Article served from RAM.</summary>
        internal const string Ram = "ram";

        /// <summary>Article served from the writable hot cache (RWCache).</summary>
        internal const string RwCache = "rwcache";

        /// <summary>Article served from a read-only cold volume (ROCache).</summary>
        internal const string RoCache = "rocache";
    }

    /// <summary>Bounded <c>database</c> label values.</summary>
    internal static class StoragePrometheusDatabases
    {
        /// <summary><c>ArticlesDB.sqlite</c> (article index).</summary>
        internal const string Articles = "articles";

        /// <summary><c>StorageMetadataDB.sqlite</c> (volume inventory and SMART history).</summary>
        internal const string Metadata = "metadata";
    }

    /// <summary>Bounded SQLite <c>operation</c> label values (what the transaction was for).</summary>
    internal static class StoragePrometheusOperations
    {
        /// <summary>Publication of indexed articles after a segment dump.</summary>
        internal const string IndexPublish = "index_publish";

        /// <summary>Removal of index rows (retention or eviction).</summary>
        internal const string IndexDelete = "index_delete";

        /// <summary>Segment location update after migration.</summary>
        internal const string LocationUpdate = "location_update";

        /// <summary>Startup index load / recovery read.</summary>
        internal const string StartupLoad = "startup_load";

        /// <summary>Volume inventory persistence.</summary>
        internal const string VolumeInventory = "volume_inventory";

        /// <summary>SMART observation persistence or pruning.</summary>
        internal const string SmartObservation = "smart_observation";
    }

    /// <summary>Bounded <c>op_type</c> label values for SQLite row counters.</summary>
    internal static class StoragePrometheusSqliteOpTypes
    {
        /// <summary>Rows inserted.</summary>
        internal const string Insert = "insert";

        /// <summary>Rows updated.</summary>
        internal const string Update = "update";

        /// <summary>Rows deleted.</summary>
        internal const string Delete = "delete";

        /// <summary>Insert statements that were ignored (conflict / duplicate).</summary>
        internal const string Ignore = "ignore";
    }

    /// <summary>Bounded NNTP <c>command</c> label values. Any other verb is recorded as <c>other</c>.</summary>
    internal static class StoragePrometheusCommands
    {
        /// <summary><c>ARTICLE</c>.</summary>
        internal const string Article = "article";

        /// <summary><c>TAKETHIS</c>.</summary>
        internal const string TakeThis = "takethis";

        /// <summary><c>QUIT</c>.</summary>
        internal const string Quit = "quit";

        /// <summary>Unsupported or unrecognised command verb.</summary>
        internal const string Other = "other";
    }

    /// <summary>Bounded storage I/O <c>op</c> label values.</summary>
    internal static class StoragePrometheusIoOps
    {
        /// <summary>Segment or article payload read.</summary>
        internal const string Read = "read";

        /// <summary>Segment file write (temp or copy).</summary>
        internal const string Write = "write";

        /// <summary>File flush (managed or flush-to-disk).</summary>
        internal const string Flush = "flush";

        /// <summary>Atomic publish rename.</summary>
        internal const string Rename = "rename";

        /// <summary>Segment file deletion.</summary>
        internal const string Delete = "delete";
    }

    /// <summary>Bounded <c>worker</c> label values for background services and loops.</summary>
    internal static class StoragePrometheusWorkers
    {
        /// <summary>NNTP TLS listener accept loop.</summary>
        internal const string Listener = "listener";

        /// <summary>Shared <c>cache.{fqdn}</c> RabbitMQ consumer.</summary>
        internal const string CacheConsumer = "cache_consumer";

        /// <summary>Advertisement publisher (<c>cache.broadcast</c>).</summary>
        internal const string AdvertisementPublisher = "advertisement_publisher";

        /// <summary>Volume health monitor.</summary>
        internal const string VolumeHealthMonitor = "volume_health_monitor";

        /// <summary>SMART monitoring.</summary>
        internal const string SmartMonitoring = "smart_monitoring";

        /// <summary>Capacity monitor.</summary>
        internal const string CapacityMonitor = "capacity_monitor";

        /// <summary>Hot datastore sealed-segment dump worker.</summary>
        internal const string SegmentDump = "segment_dump";

        /// <summary>Hot-to-cold segment migration workers (aggregated across JBOD entries).</summary>
        internal const string Migration = "migration";

        /// <summary>Retention / eviction worker.</summary>
        internal const string Retention = "retention";

        /// <summary>ACME certificate renewal.</summary>
        internal const string Acme = "acme";

        /// <summary>Prometheus Pushgateway exporter.</summary>
        internal const string PrometheusPush = "prometheus_push";

        /// <summary>Process and index sampler.</summary>
        internal const string Sampler = "sampler";
    }
}

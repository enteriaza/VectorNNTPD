using Prometheus;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Hosting;

namespace VectorNNTPD.NumberingService.Diagnostics.Prometheus
{
    /// <summary>
    /// Operator-visible NumberingService Prometheus instruments.
    /// </summary>
    /// <remarks>
    /// Uses a dedicated <see cref="CollectorRegistry"/> so export does not share process-wide collectors.
    /// Labels never include Message-ID or newsgroup names. Gauges remain readable after failed rebuilds
    /// and degraded readiness because the exporter samples in-process counters rather than live SQLite rows.
    /// </remarks>
    internal sealed class NumberingPrometheusMetrics : IDisposable
    {
        private readonly CollectorRegistry _registry;
        private readonly string _instance;
        private readonly Gauge _processAlive;
        private readonly Gauge _ownershipHeld;
        private readonly Gauge _allocatorRecovered;
        private readonly Gauge _membershipStoreHealthy;
        private readonly Gauge _membershipIndexRecovered;
        private readonly Gauge _rabbitMqReady;
        private readonly Gauge _acceptingBatches;
        private readonly Gauge _membershipCount;
        private readonly Gauge _membershipDatabaseBytes;
        private readonly Gauge _bloomMemoryBytes;
        private readonly Gauge _bloomComplete;
        private readonly Counter _bloomPositives;
        private readonly Counter _bloomNegatives;
        private readonly Counter _bloomFalsePositives;
        private readonly Counter _sqliteLookups;
        private readonly Counter _duplicateHits;
        private readonly Counter _membershipInserts;
        private readonly Counter _membershipCleanupRows;
        private readonly Counter _membershipCleanupFailures;
        private readonly Gauge _bloomRebuildDurationSeconds;
        private readonly Counter _bloomRebuildSuccess;
        private readonly Counter _bloomRebuildFailures;
        private long _publishedBloomPositives;
        private long _publishedBloomNegatives;
        private long _publishedBloomFalsePositives;
        private long _publishedSqliteLookups;
        private long _publishedDuplicateHits;
        private long _publishedMembershipInserts;
        private long _publishedCleanupRows;
        private long _publishedCleanupFailures;
        private long _publishedRebuildSuccess;
        private long _publishedRebuildFailures;

        /// <summary>Creates a dedicated registry labelled with <paramref name="instance"/>.</summary>
        /// <param name="instance">Bounded instance label, typically the machine name.</param>
        internal NumberingPrometheusMetrics(string instance)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(instance);
            _instance = instance;
            _registry = Metrics.NewCustomRegistry();
            var factory = Metrics.WithCustomRegistry(_registry);
            _processAlive = factory.CreateGauge("numbering_process_alive", "1 while the NumberingService process is running.", "instance");
            _ownershipHeld = factory.CreateGauge("numbering_ownership_held", "1 when this process holds the allocator owner lease.", "instance");
            _allocatorRecovered = factory.CreateGauge("numbering_allocator_recovered", "1 when allocator and checkpoint recovery have completed.", "instance");
            _membershipStoreHealthy = factory.CreateGauge("numbering_membership_store_healthy", "1 when membership.sqlite is usable.", "instance");
            _membershipIndexRecovered = factory.CreateGauge("numbering_membership_index_recovered", "1 when the Bloom accelerator is complete.", "instance");
            _rabbitMqReady = factory.CreateGauge("numbering_rabbitmq_ready", "1 when RabbitMQ consumer channels are open.", "instance");
            _acceptingBatches = factory.CreateGauge("numbering_accepting_batches", "1 when NumberingService is accepting new numbering work.", "instance");
            _membershipCount = factory.CreateGauge("numbering_membership_retained", "Retained membership identity count.", "instance");
            _membershipDatabaseBytes = factory.CreateGauge("numbering_membership_database_bytes", "membership.sqlite, WAL, and SHM size in bytes.", "instance");
            _bloomMemoryBytes = factory.CreateGauge("numbering_bloom_memory_bytes", "Configured Bloom filter memory in bytes.", "instance");
            _bloomComplete = factory.CreateGauge("numbering_bloom_complete", "1 when a Bloom miss may skip SQLite.", "instance");
            _bloomPositives = factory.CreateCounter("numbering_bloom_positives_total", "Bloom lookups that required SQLite verification.", "instance");
            _bloomNegatives = factory.CreateCounter("numbering_bloom_negatives_total", "Bloom lookups that skipped SQLite.", "instance");
            _bloomFalsePositives = factory.CreateCounter("numbering_bloom_false_positives_total", "Bloom positives with no matching SQLite identity.", "instance");
            _sqliteLookups = factory.CreateCounter("numbering_sqlite_lookups_total", "Exact SQLite membership lookups.", "instance");
            _duplicateHits = factory.CreateCounter("numbering_duplicate_hits_total", "SQLite-confirmed duplicate membership hits.", "instance");
            _membershipInserts = factory.CreateCounter("numbering_membership_inserts_total", "Durable membership rows inserted.", "instance");
            _membershipCleanupRows = factory.CreateCounter("numbering_membership_cleanup_rows_total", "Membership rows removed by retention cleanup.", "instance");
            _membershipCleanupFailures = factory.CreateCounter("numbering_membership_cleanup_failures_total", "Membership cleanup or rebuild failures.", "instance");
            _bloomRebuildDurationSeconds = factory.CreateGauge("numbering_bloom_rebuild_duration_seconds", "Duration of the last Bloom rebuild.", "instance");
            _bloomRebuildSuccess = factory.CreateCounter("numbering_bloom_rebuild_success_total", "Successful Bloom rebuilds.", "instance");
            _bloomRebuildFailures = factory.CreateCounter("numbering_bloom_rebuild_failures_total", "Failed Bloom rebuilds.", "instance");
            _processAlive.WithLabels(_instance).Set(1);
        }

        /// <summary>Gets the dedicated collector registry used for Pushgateway export.</summary>
        internal CollectorRegistry Registry => _registry;

        /// <summary>Samples current in-process membership and readiness state.</summary>
        /// <param name="metrics">Process-local numbering counters.</param>
        /// <param name="runtime">Optional runtime used for readiness. Null in simulator-only mode.</param>
        /// <param name="identities">Optional membership index used to refresh gauges during degraded operation.</param>
        internal void Sample(NumberingMetrics metrics, NumberingRuntime? runtime, MembershipIndex? identities)
        {
            ArgumentNullException.ThrowIfNull(metrics);
            identities?.PublishGauges();
            _processAlive.WithLabels(_instance).Set(1);
            if (runtime is not null)
            {
                var readiness = runtime.CurrentReadiness();
                _ownershipHeld.WithLabels(_instance).Set(readiness.OwnershipHeld ? 1 : 0);
                _allocatorRecovered.WithLabels(_instance).Set(readiness.RecoveryComplete ? 1 : 0);
                _membershipStoreHealthy.WithLabels(_instance).Set(readiness.MembershipStoreHealthy ? 1 : 0);
                _membershipIndexRecovered.WithLabels(_instance).Set(readiness.MembershipIndexRecovered ? 1 : 0);
                _rabbitMqReady.WithLabels(_instance).Set(readiness.RabbitMqReady ? 1 : 0);
                _acceptingBatches.WithLabels(_instance).Set(readiness.AcceptingBatches ? 1 : 0);
            }
            else
            {
                _membershipStoreHealthy.WithLabels(_instance).Set(metrics.MembershipStoreHealthy ? 1 : 0);
                _membershipIndexRecovered.WithLabels(_instance).Set(metrics.BloomComplete ? 1 : 0);
                _bloomComplete.WithLabels(_instance).Set(metrics.BloomComplete ? 1 : 0);
            }

            _membershipCount.WithLabels(_instance).Set(metrics.MembershipCount);
            _membershipDatabaseBytes.WithLabels(_instance).Set(metrics.MembershipDatabaseBytes);
            _bloomMemoryBytes.WithLabels(_instance).Set(metrics.BloomMemoryBytes);
            _bloomComplete.WithLabels(_instance).Set(metrics.BloomComplete ? 1 : 0);
            Advance(_bloomPositives, ref _publishedBloomPositives, metrics.BloomPositives);
            Advance(_bloomNegatives, ref _publishedBloomNegatives, metrics.BloomNegatives);
            Advance(_bloomFalsePositives, ref _publishedBloomFalsePositives, metrics.BloomFalsePositives);
            Advance(_sqliteLookups, ref _publishedSqliteLookups, metrics.SqliteLookups);
            Advance(_duplicateHits, ref _publishedDuplicateHits, metrics.DuplicateHits);
            Advance(_membershipInserts, ref _publishedMembershipInserts, metrics.MembershipInserts);
            Advance(_membershipCleanupRows, ref _publishedCleanupRows, metrics.MembershipCleanupRows);
            Advance(_membershipCleanupFailures, ref _publishedCleanupFailures, metrics.MembershipCleanupFailures);
            Advance(_bloomRebuildSuccess, ref _publishedRebuildSuccess, metrics.BloomRebuildSuccess);
            Advance(_bloomRebuildFailures, ref _publishedRebuildFailures, metrics.BloomRebuildFailures);
            _bloomRebuildDurationSeconds.WithLabels(_instance).Set(metrics.BloomRebuildTicks / (double)System.Diagnostics.Stopwatch.Frequency);
        }

        /// <summary>Marks the process gauge down during exporter stop.</summary>
        internal void SetProcessAlive(bool alive) => _processAlive.WithLabels(_instance).Set(alive ? 1 : 0);

        /// <inheritdoc />
        public void Dispose()
        {
        }

        private void Advance(Counter counter, ref long published, long current)
        {
            var previous = Interlocked.Read(ref published);
            var delta = current - previous;
            if (delta <= 0)
            {
                return;
            }

            counter.WithLabels(_instance).Inc(delta);
            Interlocked.Exchange(ref published, current);
        }
    }
}

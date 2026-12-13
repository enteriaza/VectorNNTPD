using System.Globalization;
using System.Text;
using System.Text.RegularExpressions;
using Prometheus;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;

namespace VectorNNTPD.StorageService.Tests.Diagnostics.Prometheus
{
    /// <summary>
    /// Instrument registration, outcome separation, gauge symmetry, label cardinality, and ambient-install contracts of
    /// <see cref="StoragePrometheusMetrics"/>.
    /// </summary>
    [Collection(StoragePrometheusAmbientCollection.Name)]
    public sealed class StoragePrometheusMetricsTests
    {
        private const string Instance = "cache01.test.example";

        /// <summary>Label names that may legitimately appear in the Storage exposition (plus histogram <c>le</c>).</summary>
        private static readonly HashSet<string> AllowedLabelNames = new(StringComparer.Ordinal)
        {
            "instance", "result", "reason", "phase", "storage_tier", "command", "worker", "generation",
            "database", "operation", "op_type", "le",
        };

        [Fact]
        public async Task Counters_increment_once_per_call()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.RecordTakeThisReceived();
            metrics.RecordArticleRequest();
            metrics.RecordConnectionAccepted();
            metrics.RecordConnectionClosed();
            metrics.RecordProtocolError();
            metrics.RecordSegmentRotation();
            metrics.RecordSegmentDumpFailure();
            metrics.RecordCacheRequestReceived();

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(1, Value(text, "storage_takethis_received_total", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_article_requests_total", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_connections_accepted_total", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_connections_closed_total", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_protocol_errors_total", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_rotations_total", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_segments_dump_failures_total", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_cache_requests_received_total", ("instance", Instance)));
        }

        [Fact]
        public async Task Terminal_outcome_counters_keep_each_result_separate()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.RecordTakeThisOutcome(StoragePrometheusOutcomes.TakeThis.Accepted);
            metrics.RecordTakeThisOutcome(StoragePrometheusOutcomes.TakeThis.Accepted);
            metrics.RecordTakeThisOutcome(StoragePrometheusOutcomes.TakeThis.Duplicate);
            metrics.RecordArticleOutcome(StoragePrometheusOutcomes.Article.Found);
            metrics.RecordArticleOutcome(StoragePrometheusOutcomes.Article.NotFound);
            metrics.RecordCacheRequestOutcome(StoragePrometheusOutcomes.CacheRequest.Hit);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(2, Value(text, "storage_takethis_outcomes_total", ("result", "accepted")));
            Assert.Equal(1, Value(text, "storage_takethis_outcomes_total", ("result", "duplicate")));
            Assert.Null(Value(text, "storage_takethis_outcomes_total", ("result", "failed")));
            Assert.Equal(1, Value(text, "storage_article_outcomes_total", ("result", "found")));
            Assert.Equal(1, Value(text, "storage_article_outcomes_total", ("result", "not_found")));
            Assert.Equal(1, Value(text, "storage_cache_requests_outcomes_total", ("result", "hit")));
        }

        [Fact]
        public async Task TakeThis_ram_accepted_and_sqlite_committed_are_separate_counters()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);

            // Queue admission (239) happens before the SQLite commit; the two counters must not be coupled.
            metrics.RecordArticleRamAccepted();
            metrics.RecordArticleRamAccepted();
            metrics.RecordArticleRamAccepted();
            var admittedOnly = await CollectAsync(metrics.Registry);
            Assert.Equal(3, Value(admittedOnly, "storage_articles_ram_accepted_total", ("instance", Instance)));
            Assert.Equal(0, Value(admittedOnly, "storage_articles_sqlite_committed_total", ("instance", Instance)) ?? 0);
            Assert.Null(Value(admittedOnly, "storage_articles_durable_published_total", ("instance", Instance)));

            metrics.RecordArticlesSqliteCommitted(2);
            metrics.RecordArticlesSqliteCommitted(0);
            metrics.RecordArticlesSqliteCommitted(-5);
            var afterCommit = await CollectAsync(metrics.Registry);
            Assert.Equal(3, Value(afterCommit, "storage_articles_ram_accepted_total", ("instance", Instance)));
            Assert.Equal(2, Value(afterCommit, "storage_articles_sqlite_committed_total", ("instance", Instance)));
        }

        [Fact]
        public async Task In_flight_gauges_return_to_zero_after_matching_decrements()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.AdjustTakeThisInFlight(1);
            metrics.AdjustTakeThisInFlight(1);
            metrics.AdjustTakeThisInFlight(-1);
            metrics.AdjustArticleReadsInFlight(1);
            metrics.AdjustConnectionsActive(1);
            metrics.AdjustConnectionsActive(1);
            metrics.AdjustCacheRequestsInFlight(1);
            metrics.AdjustMigrationActive(1);

            var peak = await CollectAsync(metrics.Registry);
            Assert.Equal(1, Value(peak, "storage_takethis_in_flight", ("instance", Instance)));
            Assert.Equal(2, Value(peak, "storage_connections_active", ("instance", Instance)));

            metrics.AdjustTakeThisInFlight(-1);
            metrics.AdjustArticleReadsInFlight(-1);
            metrics.AdjustConnectionsActive(-1);
            metrics.AdjustConnectionsActive(-1);
            metrics.AdjustCacheRequestsInFlight(-1);
            metrics.AdjustMigrationActive(-1);
            metrics.AdjustMigrationActive(0);

            var settled = await CollectAsync(metrics.Registry);
            Assert.Equal(0, Value(settled, "storage_takethis_in_flight", ("instance", Instance)));
            Assert.Equal(0, Value(settled, "storage_article_reads_in_flight", ("instance", Instance)));
            Assert.Equal(0, Value(settled, "storage_connections_active", ("instance", Instance)));
            Assert.Equal(0, Value(settled, "storage_cache_requests_in_flight", ("instance", Instance)));
            Assert.Equal(0, Value(settled, "storage_migration_active", ("instance", Instance)));
        }

        [Fact]
        public async Task SetMigrationGauges_publishes_absolute_values_and_overrides_prior_deltas()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.AdjustMigrationActive(1);
            metrics.AdjustMigrationActive(1);
            metrics.AdjustMigrationBytesInFlight(10);

            metrics.SetMigrationGauges(active: 3, bytesInFlight: 4096);
            var absolute = await CollectAsync(metrics.Registry);
            Assert.Equal(3, Value(absolute, "storage_migration_active", ("instance", Instance)));
            Assert.Equal(4096, Value(absolute, "storage_migration_bytes_in_flight", ("instance", Instance)));

            // Repeating the same sample must be idempotent (a delta-based implementation would double count).
            metrics.SetMigrationGauges(active: 3, bytesInFlight: 4096);
            metrics.SetMigrationGauges(active: 0, bytesInFlight: 0);
            var idle = await CollectAsync(metrics.Registry);
            Assert.Equal(0, Value(idle, "storage_migration_active", ("instance", Instance)));
            Assert.Equal(0, Value(idle, "storage_migration_bytes_in_flight", ("instance", Instance)));
        }

        [Fact]
        public async Task Sqlite_commit_and_error_transactions_are_separate_series()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            const string db = StoragePrometheusDatabases.Articles;
            const string op = StoragePrometheusOperations.IndexPublish;
            metrics.RecordSqliteTransaction(db, op, StoragePrometheusOutcomes.Sqlite.Commit);
            metrics.RecordSqliteTransaction(db, op, StoragePrometheusOutcomes.Sqlite.Commit);
            metrics.RecordSqliteTransaction(db, op, StoragePrometheusOutcomes.Sqlite.Error);
            metrics.ObserveSqliteTransactionSeconds(db, op, 0.004);
            metrics.RecordSqliteRows(db, op, StoragePrometheusSqliteOpTypes.Insert, 7);
            metrics.RecordSqliteRows(db, op, StoragePrometheusSqliteOpTypes.Ignore, 0);
            metrics.RecordSqliteBusy(db);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(2, Value(text, "storage_sqlite_transactions_total", ("operation", "index_publish"), ("result", "commit")));
            Assert.Equal(1, Value(text, "storage_sqlite_transactions_total", ("operation", "index_publish"), ("result", "error")));
            Assert.Null(Value(text, "storage_sqlite_transactions_total", ("result", "rollback")));
            Assert.Equal(1, Value(text, "storage_sqlite_transaction_seconds_count", ("database", "articles"), ("operation", "index_publish")));
            Assert.Equal(7, Value(text, "storage_sqlite_rows_total", ("op_type", "insert")));
            Assert.Equal(0, Value(text, "storage_sqlite_rows_total", ("op_type", "ignore")) ?? 0);
            Assert.Equal(1, Value(text, "storage_sqlite_busy_total", ("database", "articles")));
        }

        [Fact]
        public async Task Histogram_places_observations_in_the_documented_buckets_and_ignores_negative_payloads()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.ObserveTakeThisPayloadBytes(64 * 1024);
            metrics.ObserveTakeThisPayloadBytes(-1);
            metrics.ObserveTakeThisDurationSeconds(0.03);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(1, Value(text, "storage_takethis_payload_bytes_count", ("instance", Instance)));
            Assert.Equal(0, Value(text, "storage_takethis_payload_bytes_bucket", ("le", "16384")));
            Assert.Equal(1, Value(text, "storage_takethis_payload_bytes_bucket", ("le", "65536")));
            Assert.Equal(64 * 1024, Value(text, "storage_takethis_payload_bytes_total", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_takethis_duration_seconds_count", ("instance", Instance)));
            Assert.Equal(0, Value(text, "storage_takethis_duration_seconds_bucket", ("le", "0.025")));
            Assert.Equal(1, Value(text, "storage_takethis_duration_seconds_bucket", ("le", "0.05")));
        }

        [Fact]
        public async Task Sampled_gauges_are_set_to_absolute_values()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.SetSealedAwaitingDump(segments: 2, bytes: 2048);
            metrics.SetDumpInProgress(segments: 1, bytes: 1024);
            metrics.SetRwCacheGauges(retainedBytes: 500, capacityBytes: 1000, retainedSegments: 4);
            metrics.SetVolumeStates(configured: 3, healthy: 2, degraded: 1, unavailable: 0);
            metrics.SetRoCacheCapacity(availableBytes: 70, usedBytes: 30, totalBytes: 100);
            metrics.SetProcessMemoryGauges(10, 20, 30, gen0: 5, gen1: 3, gen2: 1);
            metrics.SetIndexedArticles(100, estimatedArticles: null);

            var text = await CollectAsync(metrics.Registry);
            Assert.Equal(2, Value(text, "storage_sealed_awaiting_dump", ("instance", Instance)));
            Assert.Equal(2048, Value(text, "storage_sealed_awaiting_dump_bytes", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_dump_in_progress", ("instance", Instance)));
            Assert.Equal(500, Value(text, "storage_rwcache_retained_bytes", ("instance", Instance)));
            Assert.Equal(1000, Value(text, "storage_rwcache_capacity_bytes", ("instance", Instance)));
            Assert.Equal(2, Value(text, "storage_volumes_healthy", ("instance", Instance)));
            Assert.Equal(1, Value(text, "storage_volumes_degraded", ("instance", Instance)));
            Assert.Equal(70, Value(text, "storage_rocache_available_bytes", ("instance", Instance)));
            Assert.Equal(5, Value(text, "storage_process_gc_collection_count", ("generation", "0")));
            Assert.Equal(1, Value(text, "storage_process_gc_collection_count", ("generation", "2")));
            Assert.Equal(100, Value(text, "storage_indexed_articles", ("instance", Instance)));
            Assert.Null(Value(text, "storage_indexed_articles_estimated", ("instance", Instance)));

            // Overwrites replace; they do not accumulate.
            metrics.SetSealedAwaitingDump(segments: 0, bytes: 0);
            var drained = await CollectAsync(metrics.Registry);
            Assert.Equal(0, Value(drained, "storage_sealed_awaiting_dump", ("instance", Instance)));
        }

        [Fact]
        public async Task Push_health_timestamp_starts_at_zero_and_failures_are_counted()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            metrics.RecordPrometheusPushFailure();

            var before = await CollectAsync(metrics.Registry);
            Assert.Equal(0, Value(before, "storage_prometheus_last_success_timestamp_seconds", ("instance", Instance)));
            Assert.Equal(1, Value(before, "storage_prometheus_push_failures_total", ("instance", Instance)));
            Assert.Null(Value(before, "storage_prometheus_push_successes_total", ("instance", Instance)));

            metrics.RecordPrometheusPushSuccess();
            metrics.SetPrometheusLastSuccessTimestampSeconds(1_700_000_000);
            var after = await CollectAsync(metrics.Registry);
            Assert.Equal(1, Value(after, "storage_prometheus_push_successes_total", ("instance", Instance)));
            Assert.Equal(1_700_000_000, Value(after, "storage_prometheus_last_success_timestamp_seconds", ("instance", Instance)));
        }

        [Fact]
        public async Task Exposition_contains_only_storage_prefixed_metric_families()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            RecordBroadSample(metrics);

            var text = await CollectAsync(metrics.Registry);
            var families = Regex.Matches(text, @"^# TYPE (\S+) ", RegexOptions.Multiline)
                .Select(static m => m.Groups[1].Value)
                .ToArray();
            Assert.NotEmpty(families);
            Assert.All(families, static name => Assert.StartsWith("storage_", name, StringComparison.Ordinal));
            Assert.Contains("storage_takethis_outcomes_total", families);
            Assert.Contains("storage_article_outcomes_total", families);
            Assert.Contains("storage_sqlite_transactions_total", families);
        }

        [Fact]
        public async Task Exposition_never_carries_high_cardinality_labels_or_values()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            RecordBroadSample(metrics);

            // Feed identifier-shaped values into every bounded-label entry point. They must collapse to "other".
            const string messageId = "<abc123.part1@news.example>";
            const string ip = "192.168.12.34";
            const string path = "/mnt/disk07/segments/00001234.hsg";
            const string segment = "segment-4294967295";
            metrics.RecordTakeThisOutcome(messageId);
            metrics.RecordArticleOutcome(ip);
            metrics.RecordArticleTier(path);
            metrics.RecordProtocolCommand(segment);
            metrics.RecordCacheRequestOutcome(messageId);
            metrics.RecordTlsHandshake(ip);
            metrics.RecordDeferredFlush(path);
            metrics.RecordMigrationDeferred(segment);
            metrics.ObserveMigrationPhaseSeconds(path, 0.2);
            metrics.RecordSqliteTransaction(path, segment, ip);
            metrics.RecordSqliteRows(ip, messageId, path, 1);
            metrics.RecordSqliteBusy(messageId);
            metrics.SetWorkerRunning(ip, running: true);
            metrics.RecordWorkerFailure(path);

            var text = await CollectAsync(metrics.Registry);

            foreach (var forbidden in new[] { "message_id", "segment_id", "connection_id", "article_key", "volume_id", "path=" })
            {
                Assert.DoesNotContain(forbidden, text, StringComparison.OrdinalIgnoreCase);
            }

            foreach (var rawValue in new[] { messageId, ip, path, segment, "abc123", "disk07" })
            {
                Assert.DoesNotContain(rawValue, text, StringComparison.Ordinal);
            }

            // No IPv4-shaped token anywhere in the exposition (the instance label is an FQDN).
            Assert.DoesNotMatch(@"\b\d{1,3}\.\d{1,3}\.\d{1,3}\.\d{1,3}\b", text);

            Assert.Equal(1, Value(text, "storage_takethis_outcomes_total", ("result", "other")));
            Assert.Equal(1, Value(text, "storage_article_outcomes_total", ("result", "other")));
            Assert.Equal(1, Value(text, "storage_article_tier_total", ("storage_tier", "other")));
            Assert.Equal(1, Value(text, "storage_protocol_commands_total", ("command", "other")));

            var labelNames = Regex.Matches(text, @"[{,](\w+)=""")
                .Select(static m => m.Groups[1].Value)
                .ToHashSet(StringComparer.Ordinal);
            Assert.NotEmpty(labelNames);
            Assert.Subset(AllowedLabelNames, labelNames);
        }

        [Fact]
        public async Task Distinct_instances_are_distinguishable_and_isolated()
        {
            using var a = new StoragePrometheusMetrics("cache01.a.example");
            using var b = new StoragePrometheusMetrics("cache02.b.example");
            a.RecordTakeThisReceived();
            b.RecordTakeThisReceived();
            b.RecordTakeThisReceived();

            var textA = await CollectAsync(a.Registry);
            var textB = await CollectAsync(b.Registry);
            Assert.Equal(1, Value(textA, "storage_takethis_received_total", ("instance", "cache01.a.example")));
            Assert.DoesNotContain("cache02.b.example", textA, StringComparison.Ordinal);
            Assert.Equal(2, Value(textB, "storage_takethis_received_total", ("instance", "cache02.b.example")));
        }

        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData("   ")]
        public void Constructor_rejects_missing_instance(string? instance)
        {
            Assert.ThrowsAny<ArgumentException>(() => new StoragePrometheusMetrics(instance!));
        }

        [Fact]
        public async Task Install_publishes_ambient_metrics_and_null_install_returns_to_no_op()
        {
            using var metrics = new StoragePrometheusMetrics(Instance);
            StoragePrometheusMetrics.Install(null);
            try
            {
                // Nothing installed: hot-path hooks hit the no-op and never reach any registry.
                Assert.NotSame(metrics, StoragePrometheusMetrics.Current);
                StoragePrometheusMetrics.Current.RecordTakeThisReceived();
                StoragePrometheusMetrics.Current.AdjustConnectionsActive(1);
                var untouched = await CollectAsync(metrics.Registry);
                Assert.Null(Value(untouched, "storage_takethis_received_total", ("instance", Instance)));

                StoragePrometheusMetrics.Install(metrics);
                Assert.Same(metrics, StoragePrometheusMetrics.Current);
                StoragePrometheusMetrics.Current.RecordTakeThisReceived();
                StoragePrometheusMetrics.Current.AdjustConnectionsActive(1);
                // Clear ambient before CollectAndExport so parallel suite tests never contend on an
                // installed registry during exposition (Collect can lock child updates).
                StoragePrometheusMetrics.Install(null);
                Assert.NotSame(metrics, StoragePrometheusMetrics.Current);
                var recorded = await CollectAsync(metrics.Registry);
                Assert.Equal(1, Value(recorded, "storage_takethis_received_total", ("instance", Instance)));
                Assert.Equal(1, Value(recorded, "storage_connections_active", ("instance", Instance)));

                StoragePrometheusMetrics.Current.RecordTakeThisReceived();
                var afterClear = await CollectAsync(metrics.Registry);
                Assert.Equal(1, Value(afterClear, "storage_takethis_received_total", ("instance", Instance)));
            }
            finally
            {
                StoragePrometheusMetrics.Install(null);
            }
        }

        [Fact]
        public void Dispose_clears_only_its_own_ambient_install()
        {
            var stale = new StoragePrometheusMetrics("cache01.stale.example");
            var owner = new StoragePrometheusMetrics("cache02.owner.example");
            try
            {
                StoragePrometheusMetrics.Install(owner);
                stale.Dispose();
                Assert.Same(owner, StoragePrometheusMetrics.Current);

                owner.Dispose();
                Assert.NotSame(owner, StoragePrometheusMetrics.Current);
            }
            finally
            {
                StoragePrometheusMetrics.Install(null);
            }
        }

        /// <summary>Touches a representative instrument from every group so label-bearing families are exported.</summary>
        private static void RecordBroadSample(StoragePrometheusMetrics metrics)
        {
            metrics.RecordTakeThisReceived();
            metrics.RecordTakeThisOutcome(StoragePrometheusOutcomes.TakeThis.Accepted);
            metrics.RecordArticleRequest();
            metrics.RecordArticleOutcome(StoragePrometheusOutcomes.Article.Found);
            metrics.RecordArticleTier(StoragePrometheusTiers.Ram);
            metrics.RecordProtocolCommand(StoragePrometheusCommands.Article);
            metrics.RecordCacheRequestOutcome(StoragePrometheusOutcomes.CacheRequest.MissSilent);
            metrics.RecordTlsHandshake(StoragePrometheusOutcomes.TlsHandshake.Success);
            metrics.RecordDeferredFlush(StoragePrometheusOutcomes.DeferredFlush.Success);
            metrics.RecordMigrationDeferred(StoragePrometheusOutcomes.MigrationDeferral.Capacity);
            metrics.ObserveMigrationPhaseSeconds(StoragePrometheusOutcomes.MigrationPhase.Copy, 1.5);
            metrics.RecordSqliteTransaction(
                StoragePrometheusDatabases.Articles,
                StoragePrometheusOperations.IndexPublish,
                StoragePrometheusOutcomes.Sqlite.Commit);
            metrics.RecordSqliteRows(
                StoragePrometheusDatabases.Articles,
                StoragePrometheusOperations.IndexPublish,
                StoragePrometheusSqliteOpTypes.Insert,
                3);
            metrics.RecordSqliteBusy(StoragePrometheusDatabases.Articles);
            metrics.SetWorkerRunning(StoragePrometheusWorkers.Listener, running: true);
            metrics.RecordWorkerFailure(StoragePrometheusWorkers.Migration);
            metrics.SetProcessMemoryGauges(1, 2, 3, 0, 0, 0);
            metrics.ObserveTakeThisPayloadBytes(2048);
        }

        private static async Task<string> CollectAsync(CollectorRegistry registry)
        {
            await using var stream = new MemoryStream();
            await registry.CollectAndExportAsTextAsync(stream);
            return Encoding.UTF8.GetString(stream.ToArray());
        }

        /// <summary>
        /// Returns the value of the first exposition sample named <paramref name="name"/> whose labels include every
        /// <paramref name="labels"/> pair, or <see langword="null"/> when no such series exists.
        /// </summary>
        private static double? Value(string text, string name, params (string Key, string Value)[] labels)
        {
            foreach (var line in text.Split('\n'))
            {
                if (!line.StartsWith(name, StringComparison.Ordinal))
                {
                    continue;
                }

                var rest = line.AsSpan(name.Length);
                if (rest.Length == 0 || (rest[0] != '{' && rest[0] != ' '))
                {
                    continue;
                }

                var braceEnd = line.IndexOf('}', name.Length);
                var labelText = rest[0] == '{' && braceEnd > 0 ? line[name.Length..(braceEnd + 1)] : string.Empty;
                if (!labels.All(l => labelText.Contains($"{l.Key}=\"{l.Value}\"", StringComparison.Ordinal)))
                {
                    continue;
                }

                var valueText = line[(braceEnd > 0 ? braceEnd + 1 : name.Length)..].Trim();
                return double.Parse(valueText, CultureInfo.InvariantCulture);
            }

            return null;
        }
    }
}

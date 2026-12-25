using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Diagnostics.Prometheus;

namespace VectorNNTPD.NumberingService.Tests.Diagnostics
{
    /// <summary>Operator-visible numbering metrics keep membership and readiness gauges without identity labels.</summary>
    public sealed class NumberingPrometheusMetricsTests
    {
        /// <summary>Sampled metrics export retained membership, Bloom, SQLite, and readiness gauges.</summary>
        [Fact]
        public async Task Sample_ExportsMembershipAndReadinessWithoutIdentityLabels()
        {
            var counters = new NumberingMetrics();
            counters.SetMembershipCount(12);
            counters.SetMembershipDatabaseBytes(4096);
            counters.SetBloomMemoryBytes(1024);
            counters.SetBloomComplete(false);
            counters.SetMembershipStoreHealthy(false);
            counters.RecordBloomPositive();
            counters.RecordBloomNegative();
            counters.RecordBloomFalsePositive();
            counters.RecordSqliteLookup();
            counters.RecordDuplicateHit();
            counters.RecordMembershipInsert(3);
            counters.RecordMembershipCleanup(2);
            counters.RecordMembershipCleanupFailure();
            counters.RecordBloomRebuild(System.Diagnostics.Stopwatch.Frequency, success: false);

            using var metrics = new NumberingPrometheusMetrics("numbering-test");
            metrics.Sample(counters, runtime: null, identities: null);

            await using var stream = new MemoryStream();
            await metrics.Registry.CollectAndExportAsTextAsync(stream, TestContext.Current.CancellationToken);
            var text = System.Text.Encoding.UTF8.GetString(stream.ToArray());
            Assert.Contains("numbering_membership_retained", text, StringComparison.Ordinal);
            Assert.Contains("numbering_membership_database_bytes", text, StringComparison.Ordinal);
            Assert.Contains("numbering_bloom_memory_bytes", text, StringComparison.Ordinal);
            Assert.Contains("numbering_bloom_complete", text, StringComparison.Ordinal);
            Assert.Contains("numbering_bloom_positives_total", text, StringComparison.Ordinal);
            Assert.Contains("numbering_bloom_negatives_total", text, StringComparison.Ordinal);
            Assert.Contains("numbering_bloom_false_positives_total", text, StringComparison.Ordinal);
            Assert.Contains("numbering_sqlite_lookups_total", text, StringComparison.Ordinal);
            Assert.Contains("numbering_duplicate_hits_total", text, StringComparison.Ordinal);
            Assert.Contains("numbering_membership_inserts_total", text, StringComparison.Ordinal);
            Assert.Contains("numbering_membership_cleanup_rows_total", text, StringComparison.Ordinal);
            Assert.Contains("numbering_membership_cleanup_failures_total", text, StringComparison.Ordinal);
            Assert.Contains("numbering_bloom_rebuild_duration_seconds", text, StringComparison.Ordinal);
            Assert.Contains("numbering_membership_store_healthy", text, StringComparison.Ordinal);
            Assert.Contains("numbering_membership_index_recovered", text, StringComparison.Ordinal);
            Assert.Contains("numbering_process_alive", text, StringComparison.Ordinal);
            Assert.DoesNotContain("message_id", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("newsgroup", text, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>An empty or non-absolute prometheusurl disables export.</summary>
        [Theory]
        [InlineData(null)]
        [InlineData("")]
        [InlineData("not-a-url")]
        [InlineData("ftp://metrics.example")]
        public void PrometheusUrl_RejectsUnusableDestinations(string? raw)
        {
            Assert.False(PrometheusUrlInterpreter.TryResolvePushEndpoint(raw, out _, out var reason));
            Assert.False(string.IsNullOrWhiteSpace(reason));
        }
    }
}

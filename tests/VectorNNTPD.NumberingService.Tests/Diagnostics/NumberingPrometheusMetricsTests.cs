using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Diagnostics.Prometheus;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Diagnostics
{
    /// <summary>Operator-visible numbering metrics keep stage counters, histograms, and readiness gauges without identity labels.</summary>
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

            var text = await ExportAsync(metrics, counters);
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
            AssertNoUnboundedLabels(text);
        }

        /// <summary>Handoff, allocation, heartbeat, and histogram series export after the corresponding counters advance.</summary>
        [Fact]
        public async Task Sample_ExportsStageCountersAndDurationHistograms()
        {
            var counters = new NumberingMetrics();
            counters.RecordInputBatchReceived();
            counters.RecordInputRecords(4);
            counters.RecordAllocationRequested();
            counters.RecordFresh();
            counters.RecordReuse();
            counters.RecordAllocationUnsettled();
            counters.RecordAllocationRejected();
            counters.RecordAllocationFailure();
            counters.RecordMembershipInsert(1);
            counters.RecordPublicationSuccess();
            counters.RecordPublicationFailure();
            counters.RecordCallbackApplied();
            counters.RecordCallbackConfirmed();
            counters.RecordOperationsReceived(4);
            counters.RecordOperationCompleted();
            counters.RecordCallbackUnmatched();
            counters.RecordCallbackAck();
            counters.RecordCallbackNackRequeue();
            counters.RecordInputAck();
            counters.RecordInputNack();
            counters.RecordDeadLetter();
            counters.RecordReservation();
            counters.RecordReservationFailure();
            counters.RecordHeartbeatPublishSuccess();
            counters.RecordHeartbeatPublishFailure();
            counters.RecordCheckpoint();
            counters.RecordCheckpointWriteFailure();
            counters.RecordRecovery(System.Diagnostics.Stopwatch.Frequency, success: true);
            counters.RecordAllocate(System.Diagnostics.Stopwatch.Frequency / 1000);
            counters.RecordReservationLatency(System.Diagnostics.Stopwatch.Frequency / 100);
            counters.RecordPublishWait(System.Diagnostics.Stopwatch.Frequency / 50);
            counters.RecordCallbackApply(System.Diagnostics.Stopwatch.Frequency / 200);
            counters.RecordMembershipInsertDuration(System.Diagnostics.Stopwatch.Frequency / 500);
            counters.RecordMembershipLookupDuration(System.Diagnostics.Stopwatch.Frequency / 2000);
            counters.RecordMembershipConfirmDuration(System.Diagnostics.Stopwatch.Frequency / 1500);
            counters.SetCallbackBacklog(7);
            counters.SetLastCheckpointUnixMs(DateTimeOffset.UtcNow.ToUnixTimeMilliseconds());

            using var metrics = new NumberingPrometheusMetrics("numbering-test");
            metrics.Sample(counters, runtime: null, identities: null);
            var text = await ExportAsync(metrics, counters);

            Assert.Contains("numbering_input_batches_received_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_input_records_received_total{instance=\"numbering-test\"} 4", text, StringComparison.Ordinal);
            Assert.Contains("numbering_allocation_requests_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_fresh_allocations_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_reused_allocations_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_allocation_unsettled_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_allocation_rejected_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_allocation_failures_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_publication_success_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_publication_failures_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_callbacks_applied_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_callbacks_confirmed_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_operations_received_total{instance=\"numbering-test\"} 4", text, StringComparison.Ordinal);
            Assert.Contains("numbering_operations_completed_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_callbacks_unmatched_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_heartbeat_publish_success_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_heartbeat_publish_failures_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_reservation_failures_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_callback_backlog{instance=\"numbering-test\"} 7", text, StringComparison.Ordinal);
            Assert.Contains("numbering_input_acks_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_input_nacks_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_dead_letters_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_callback_acks_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_callback_nack_requeues_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_allocate_duration_seconds_bucket{instance=\"numbering-test\",le=\"0.001\"}", text, StringComparison.Ordinal);
            Assert.Contains("numbering_allocate_duration_seconds_count{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_membership_insert_duration_seconds_count{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_membership_lookup_duration_seconds_count{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_membership_confirm_duration_seconds", text, StringComparison.Ordinal);
            Assert.Contains("numbering_process_working_set_bytes", text, StringComparison.Ordinal);
            Assert.Contains("numbering_gc_heap_bytes", text, StringComparison.Ordinal);
            AssertNoUnboundedLabels(text);
        }

        /// <summary>A second sample advances counters by the new delta and does not reset gauges after a failed rebuild.</summary>
        [Fact]
        public async Task Sample_KeepsCountersMonotonicAndGaugesCurrent()
        {
            var counters = new NumberingMetrics();
            counters.RecordFresh();
            counters.SetMembershipStoreHealthy(false);
            counters.SetBloomComplete(false);
            using var metrics = new NumberingPrometheusMetrics("numbering-test");
            metrics.Sample(counters, runtime: null, identities: null);
            counters.RecordFresh();
            counters.SetMembershipCount(3);
            metrics.Sample(counters, runtime: null, identities: null);

            var text = await ExportAsync(metrics, counters);
            Assert.Contains("numbering_fresh_allocations_total{instance=\"numbering-test\"} 2", text, StringComparison.Ordinal);
            Assert.Contains("numbering_membership_retained{instance=\"numbering-test\"} 3", text, StringComparison.Ordinal);
            Assert.Contains("numbering_membership_store_healthy{instance=\"numbering-test\"} 0", text, StringComparison.Ordinal);
            Assert.Contains("numbering_bloom_complete{instance=\"numbering-test\"} 0", text, StringComparison.Ordinal);
        }

        /// <summary>Membership insert updates in-memory gauges without stating database files until the exporter sample.</summary>
        [Fact]
        public async Task Insert_DoesNotPublishDatabaseBytesUntilFilesystemSample()
        {
            var counters = new NumberingMetrics();
            var directory = NumberingTestSupport.CreateTempDirectory();
            var identities = NumberingTestSupport.OpenMembershipIndex(directory, metrics: counters);
            try
            {
                var (catalogue, lease, allocator, opened) = await NumberingTestSupport.OpenAllocatorAsync(100, "metrics.test");
                opened.Dispose();
                allocator = new NumberingAllocator(
                    catalogue,
                    NumberingTestSupport.CreateAllocatorOptions(100),
                    TimeProvider.System,
                    identities,
                    counters);
                allocator.SetLease(lease);
                await NumberingTestSupport.AllocateAsync(allocator, "<metrics@example.test>", "metrics.test");

                Assert.True(counters.MembershipInserts > 0);
                Assert.Equal(0, counters.MembershipDatabaseBytes);
                identities.PublishFilesystemGauges();
                Assert.True(counters.MembershipDatabaseBytes > 0);
                Assert.True(counters.MembershipLookupDuration.Snapshot().Count > 0);
                Assert.True(counters.MembershipInsertDuration.Snapshot().Count > 0);
            }
            finally
            {
                identities.Dispose();
                try
                {
                    Directory.Delete(directory, recursive: true);
                }
                catch (IOException)
                {
                }
            }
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

        /// <summary>Collects the sampled registry and duration histograms as exposition text.</summary>
        private static async Task<string> ExportAsync(NumberingPrometheusMetrics metrics, NumberingMetrics counters)
        {
            await using var stream = new MemoryStream();
            await metrics.ExportAsync(stream, counters, TestContext.Current.CancellationToken);
            return System.Text.Encoding.UTF8.GetString(stream.ToArray());
        }

        /// <summary>Asserts that exported labels never include unbounded article or producer identity.</summary>
        private static void AssertNoUnboundedLabels(string text)
        {
            Assert.DoesNotContain("message_id", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("newsgroup", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("producer_id", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("producer=", text, StringComparison.OrdinalIgnoreCase);
        }
    }
}

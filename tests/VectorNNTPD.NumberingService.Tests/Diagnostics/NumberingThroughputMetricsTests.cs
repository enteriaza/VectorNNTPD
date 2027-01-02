using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Callbacks;
using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Diagnostics.Prometheus;
using VectorNNTPD.NumberingService.Tests.Fixtures;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Tests.Diagnostics
{
    /// <summary>Completed-operation accounting, rolling throughput, and Prometheus export contracts.</summary>
    public sealed class NumberingThroughputMetricsTests
    {
        /// <summary>A matching committed callback completes one article exactly once across redelivery.</summary>
        [Fact]
        public async Task CommittedCallback_CompletesOnce_AndRedeliveryDoesNotRecount()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test");
            try
            {
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<complete@example.test>", 7, "alt.test");
                var allocation = batch.Allocations[0];
                var metrics = new NumberingMetrics();
                metrics.RecordOperationsReceived(1);
                metrics.AddOperationsUnsettled(1);
                Assert.Equal(1, identities.CountIncompleteArticles());

                var applier = new NumberingCallbackApplier(allocator, identities);
                var callback = CreateCommitted(allocation, "<complete@example.test>");
                var first = applier.Apply(callback);
                Assert.True(first.Confirmed);
                Assert.True(first.FirstConfirmed);
                Assert.True(first.ArticleCompleted);
                metrics.RecordOperationCompleted();
                metrics.AddOperationsUnsettled(-1);

                var second = applier.Apply(callback);
                Assert.True(second.Confirmed);
                Assert.False(second.FirstConfirmed);
                Assert.False(second.ArticleCompleted);
                Assert.Equal(1, metrics.OperationsCompleted);
                Assert.Equal(0, metrics.OperationsUnsettled);
                Assert.Equal(0, identities.CountIncompleteArticles());
                Assert.True(identities.TryGet(allocation.Identity, allocation.GroupOctets, allocation.MessageIdOctets, out var stored));
                Assert.Equal(AllocationState.Confirmed, stored!.State);
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>A cross-post article completes only after every membership is confirmed.</summary>
        [Fact]
        public async Task CrossPost_CompletesAfterLastMembershipConfirmation()
        {
            var (_, _, allocator, identities) = await NumberingTestSupport.OpenAllocatorAsync(100, "alt.test", "alt.two");
            try
            {
                var batch = await NumberingTestSupport.AllocateAsync(allocator, "<cross@example.test>", 3, "alt.test", "alt.two");
                Assert.Equal(2, batch.Allocations.Count);
                Assert.Equal(1, identities.CountIncompleteArticles());
                var applier = new NumberingCallbackApplier(allocator, identities);

                var first = applier.Apply(CreateCommitted(batch.Allocations[0], "<cross@example.test>"));
                Assert.True(first.FirstConfirmed);
                Assert.False(first.ArticleCompleted);
                Assert.Equal(1, identities.CountIncompleteArticles());

                var second = applier.Apply(CreateCommitted(batch.Allocations[1], "<cross@example.test>", "alt.two"));
                Assert.True(second.FirstConfirmed);
                Assert.True(second.ArticleCompleted);
                Assert.Equal(0, identities.CountIncompleteArticles());
            }
            finally
            {
                identities.Dispose();
            }
        }

        /// <summary>Rejected and failed operation counters remain distinct from completions.</summary>
        [Fact]
        public void FailureAndRejectionCounters_AreDistinctFromCompletion()
        {
            var metrics = new NumberingMetrics();
            metrics.RecordOperationsReceived(3);
            metrics.RecordOperationRejected();
            metrics.RecordOperationsFailed(2);
            metrics.RecordOperationCompleted();

            Assert.Equal(3, metrics.OperationsReceived);
            Assert.Equal(1, metrics.OperationsRejected);
            Assert.Equal(2, metrics.OperationsFailed);
            Assert.Equal(1, metrics.OperationsCompleted);
        }

        /// <summary>Rolling rates use cumulative deltas, stay zero at startup and on reset, and ignore idle intervals.</summary>
        [Fact]
        public void ThroughputSampler_HandlesStartupResetZeroActivityAndInterval()
        {
            var sampler = new NumberingThroughputSampler();
            sampler.Observe(0, 0, 0, 1_000);
            Assert.Equal(0, sampler.CompletedPerSecond);
            Assert.Equal(0, sampler.ReceivedPerSecond);

            sampler.Observe(0, 0, 5_000, 1_000);
            Assert.Equal(0, sampler.CompletedPerSecond);
            Assert.Equal(0, sampler.ReceivedPerSecond);

            sampler.Observe(40, 50, 10_000, 1_000);
            Assert.Equal(8, sampler.CompletedPerSecond);
            Assert.Equal(10, sampler.ReceivedPerSecond);

            sampler.Observe(10, 12, 15_000, 1_000);
            Assert.Equal(0, sampler.CompletedPerSecond);
            Assert.Equal(0, sampler.ReceivedPerSecond);

            sampler.Observe(10, 12, 15_000, 1_000);
            Assert.Equal(0, sampler.CompletedPerSecond);
        }

        /// <summary>A delayed sample uses the actual elapsed time rather than the configured five-second cadence.</summary>
        [Fact]
        public void ThroughputSampler_DelayedInterval_UsesActualElapsedTime()
        {
            var sampler = new NumberingThroughputSampler();
            sampler.Observe(0, 0, 0, 1_000);
            sampler.Observe(40, 50, 10_000, 1_000);
            Assert.Equal(4, sampler.CompletedPerSecond);
            Assert.Equal(5, sampler.ReceivedPerSecond);
        }

        /// <summary>Variable sample intervals each divide by their own elapsed time.</summary>
        [Fact]
        public void ThroughputSampler_VariableIntervals_UseEachElapsedDuration()
        {
            var sampler = new NumberingThroughputSampler();
            sampler.Observe(0, 0, 1_000, 1_000);
            sampler.Observe(20, 20, 3_000, 1_000);
            Assert.Equal(10, sampler.CompletedPerSecond);
            Assert.Equal(10, sampler.ReceivedPerSecond);

            sampler.Observe(50, 56, 8_000, 1_000);
            Assert.Equal(6, sampler.CompletedPerSecond);
            Assert.Equal(7.2, sampler.ReceivedPerSecond);

            sampler.Observe(53, 59, 9_000, 1_000);
            Assert.Equal(3, sampler.CompletedPerSecond);
            Assert.Equal(3, sampler.ReceivedPerSecond);
        }

        /// <summary>A counter reset rebases and the next delayed interval uses the recovered counters.</summary>
        [Fact]
        public void ThroughputSampler_CounterReset_RebasesThenUsesLaterElapsedTime()
        {
            var sampler = new NumberingThroughputSampler();
            sampler.Observe(100, 120, 0, 1_000);
            sampler.Observe(140, 160, 5_000, 1_000);
            Assert.Equal(8, sampler.CompletedPerSecond);

            sampler.Observe(4, 6, 12_000, 1_000);
            Assert.Equal(0, sampler.CompletedPerSecond);
            Assert.Equal(0, sampler.ReceivedPerSecond);

            sampler.Observe(24, 36, 22_000, 1_000);
            Assert.Equal(2, sampler.CompletedPerSecond);
            Assert.Equal(3, sampler.ReceivedPerSecond);
        }

        /// <summary>Inflight and unsettled gauges recover after work leaves the processing path.</summary>
        [Fact]
        public void Gauges_RecoverAfterInflightAndUnsettledWorkCompletes()
        {
            var metrics = new NumberingMetrics();
            metrics.AddOperationsInflight(4);
            metrics.AddOperationsUnsettled(4);
            Assert.Equal(4, metrics.OperationsInflight);
            Assert.Equal(4, metrics.OperationsUnsettled);
            metrics.AddOperationsInflight(-4);
            metrics.AddOperationsUnsettled(-4);
            Assert.Equal(0, metrics.OperationsInflight);
            Assert.Equal(0, metrics.OperationsUnsettled);
        }

        /// <summary>Prometheus export includes the operations series without unbounded identity labels.</summary>
        [Fact]
        public async Task Sample_ExportsOperationsThroughputWithoutIdentityLabels()
        {
            var counters = new NumberingMetrics();
            counters.RecordOperationsReceived(8);
            counters.RecordOperationCompleted();
            counters.RecordOperationsFailed(1);
            counters.RecordOperationRejected();
            counters.AddOperationsInflight(2);
            counters.AddOperationsUnsettled(3);
            counters.RecordCallbackQueueWait(System.Diagnostics.Stopwatch.Frequency / 1000);
            counters.RecordOperationDuration(0.25);

            using var metrics = new NumberingPrometheusMetrics("numbering-test");
            metrics.Sample(counters, runtime: null, identities: null);
            counters.RecordOperationCompleted();
            metrics.Sample(counters, runtime: null, identities: null);

            await using var stream = new MemoryStream();
            await metrics.ExportAsync(stream, counters, TestContext.Current.CancellationToken);
            var text = System.Text.Encoding.UTF8.GetString(stream.ToArray());
            Assert.Contains("numbering_operations_received_total{instance=\"numbering-test\"} 8", text, StringComparison.Ordinal);
            Assert.Contains("numbering_operations_completed_total{instance=\"numbering-test\"} 2", text, StringComparison.Ordinal);
            Assert.Contains("numbering_operations_failed_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_operations_rejected_total{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_operations_inflight{instance=\"numbering-test\"} 2", text, StringComparison.Ordinal);
            Assert.Contains("numbering_operations_unsettled{instance=\"numbering-test\"} 3", text, StringComparison.Ordinal);
            Assert.Contains("numbering_operations_completed_per_second{instance=\"numbering-test\"}", text, StringComparison.Ordinal);
            Assert.Contains("numbering_operations_received_per_second{instance=\"numbering-test\"}", text, StringComparison.Ordinal);
            Assert.Contains("numbering_callback_queue_wait_seconds_count{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_operation_duration_seconds_count{instance=\"numbering-test\"} 1", text, StringComparison.Ordinal);
            Assert.DoesNotContain("message_id", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("newsgroup", text, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("producer_id", text, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>Builds a committed callback for one allocation.</summary>
        internal static NmcbFrame CreateCommitted(AllocationRecord allocation, string messageId, string group = "alt.test")
        {
            Span<byte> groupHash = stackalloc byte[32];
            Span<byte> messageHash = stackalloc byte[32];
            NumberingIdentity.HashGroup(System.Text.Encoding.UTF8.GetBytes(group), groupHash);
            NumberingIdentity.HashMessageId(System.Text.Encoding.ASCII.GetBytes(messageId), messageHash);
            return new NmcbFrame
            {
                EventKind = NmcbEventKind.Committed,
                Flags = 1,
                AvailabilityVersion = 1,
                OwnerGeneration = allocation.OwnerGeneration,
                AllocationGeneration = allocation.AllocationGeneration,
                ArticleNumber = allocation.ArticleNumber,
                PreviousAllocationGeneration = 0,
                StoredGeneration = 0,
                AvailableHigh = 1,
                GroupHash = groupHash.ToArray(),
                MessageIdHash = messageHash.ToArray(),
                PreviousMessageIdHash = NmcbCodec.EmptyHash(),
                StoredMessageIdHash = NmcbCodec.EmptyHash(),
                GroupOctets = System.Text.Encoding.UTF8.GetBytes(group),
                MessageIdOctets = System.Text.Encoding.ASCII.GetBytes(messageId),
                PreviousMessageIdOctets = [],
                StoredMessageIdOctets = [],
            };
        }
    }
}

using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Diagnostics.Prometheus;

namespace VectorNNTPD.NumberingService.Tests.Diagnostics
{
    /// <summary>Input and callback settlement counters distinguish ACK, NACK, reject, and requeue.</summary>
    public sealed class NumberingSettlementMetricsTests
    {
        /// <summary>Each settlement counter advances independently and keeps ACK distinct from NACK and reject.</summary>
        [Fact]
        public void SettlementCounters_DistinguishAckNackRejectAndRequeue()
        {
            var metrics = new NumberingMetrics();
            metrics.RecordInputAck();
            metrics.RecordInputAck();
            metrics.RecordInputNack();
            metrics.RecordDeadLetter();
            metrics.RecordCallbackAck();
            metrics.RecordCallbackNackRequeue();
            metrics.RecordCallbackNackNoRequeue();

            Assert.Equal(2, metrics.InputAcks);
            Assert.Equal(1, metrics.InputNacks);
            Assert.Equal(1, metrics.DeadLetters);
            Assert.Equal(1, metrics.CallbackAcks);
            Assert.Equal(2, metrics.CallbackNacks);
            Assert.Equal(1, metrics.CallbackNackRequeues);
            Assert.Equal(1, metrics.CallbackNackNoRequeues);
        }

        /// <summary>Prometheus export publishes the split settlement series with the process-local values.</summary>
        [Fact]
        public async Task Sample_ExportsSplitSettlementCounters()
        {
            var counters = new NumberingMetrics();
            counters.RecordInputAck();
            counters.RecordInputNack();
            counters.RecordDeadLetter();
            counters.RecordCallbackAck();
            counters.RecordCallbackNackRequeue();
            counters.RecordCallbackNackNoRequeue();

            using var metrics = new NumberingPrometheusMetrics("settlement-test");
            metrics.Sample(counters, runtime: null, identities: null);
            await using var stream = new MemoryStream();
            await metrics.ExportAsync(stream, counters, TestContext.Current.CancellationToken);
            var text = System.Text.Encoding.UTF8.GetString(stream.ToArray());

            Assert.Contains("numbering_input_acks_total{instance=\"settlement-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_input_nacks_total{instance=\"settlement-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_dead_letters_total{instance=\"settlement-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_callback_acks_total{instance=\"settlement-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_callback_nacks_total{instance=\"settlement-test\"} 2", text, StringComparison.Ordinal);
            Assert.Contains("numbering_callback_nack_requeues_total{instance=\"settlement-test\"} 1", text, StringComparison.Ordinal);
            Assert.Contains("numbering_callback_nack_no_requeues_total{instance=\"settlement-test\"} 1", text, StringComparison.Ordinal);
        }
    }
}

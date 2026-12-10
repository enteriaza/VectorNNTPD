using VectorNNTPD.BackFillerService.Diagnostics.Prometheus;

namespace VectorNNTPD.BackFillerService.Tests.Diagnostics.Prometheus
{
    /// <summary>Validates MySQL prometheusurl enable/disable interpretation.</summary>
    public sealed class PrometheusUrlInterpreterTests
    {
        [Fact]
        public void Missing_url_disables_export()
        {
            Assert.False(PrometheusUrlInterpreter.TryResolvePushEndpoint(null, out _, out var reason));
            Assert.Contains("absent", reason, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void Empty_url_disables_export()
        {
            Assert.False(PrometheusUrlInterpreter.TryResolvePushEndpoint("   ", out _, out var reason));
            Assert.Contains("empty", reason, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void Valid_http_url_enables_export()
        {
            Assert.True(PrometheusUrlInterpreter.TryResolvePushEndpoint(
                "http://pushgateway.example:9091",
                out var endpoint,
                out _));
            Assert.Equal("http://pushgateway.example:9091", endpoint);
        }

        [Fact]
        public void Invalid_url_disables_export_safely()
        {
            Assert.False(PrometheusUrlInterpreter.TryResolvePushEndpoint("not a uri", out _, out var reason));
            Assert.Contains("absolute", reason, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void Redaction_strips_userinfo_and_query()
        {
            var redacted = PrometheusUrlInterpreter.RedactForLog(
                "https://user:secret@push.example/metrics?token=abc");
            Assert.DoesNotContain("secret", redacted, StringComparison.Ordinal);
            Assert.DoesNotContain("token=abc", redacted, StringComparison.Ordinal);
            Assert.Contains("push.example", redacted, StringComparison.Ordinal);
        }
    }
}

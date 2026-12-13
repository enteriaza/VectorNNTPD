using VectorNNTPD.StorageService.Diagnostics.Prometheus;

namespace VectorNNTPD.StorageService.Tests.Diagnostics.Prometheus
{
    /// <summary>Validates MySQL <c>prometheusurl</c> enable/disable interpretation for StorageService.</summary>
    public sealed class PrometheusUrlInterpreterTests
    {
        [Fact]
        public void Null_url_disables_export()
        {
            Assert.False(PrometheusUrlInterpreter.TryResolvePushEndpoint(null, out var endpoint, out var reason));
            Assert.Null(endpoint);
            Assert.Contains("absent", reason, StringComparison.OrdinalIgnoreCase);
        }

        [Theory]
        [InlineData("")]
        [InlineData(" ")]
        [InlineData("   \t ")]
        public void Empty_or_whitespace_url_disables_export(string raw)
        {
            Assert.False(PrometheusUrlInterpreter.TryResolvePushEndpoint(raw, out var endpoint, out var reason));
            Assert.Null(endpoint);
            Assert.Contains("empty", reason, StringComparison.OrdinalIgnoreCase);
        }

        [Theory]
        [InlineData("http://pushgateway.example:9091")]
        [InlineData("https://pushgateway.example/metrics")]
        public void Valid_http_or_https_url_enables_export(string raw)
        {
            Assert.True(PrometheusUrlInterpreter.TryResolvePushEndpoint(raw, out var endpoint, out var reason));
            Assert.Equal(raw, endpoint);
            Assert.Null(reason);
        }

        [Fact]
        public void Surrounding_whitespace_is_trimmed_from_the_endpoint()
        {
            Assert.True(PrometheusUrlInterpreter.TryResolvePushEndpoint(
                "  http://pushgateway.example:9091  ",
                out var endpoint,
                out _));
            Assert.Equal("http://pushgateway.example:9091", endpoint);
        }

        [Theory]
        [InlineData("not a uri")]
        [InlineData("pushgateway.example:9091")]
        [InlineData("/relative/path")]
        [InlineData("ftp://pushgateway.example/")]
        [InlineData("file:///tmp/metrics")]
        public void Invalid_or_non_http_url_disables_export_safely(string raw)
        {
            Assert.False(PrometheusUrlInterpreter.TryResolvePushEndpoint(raw, out var endpoint, out var reason));
            Assert.Null(endpoint);
            Assert.Contains("absolute", reason, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public void Redaction_strips_userinfo_and_query()
        {
            var redacted = PrometheusUrlInterpreter.RedactForLog(
                "https://user:secret@push.example/metrics?token=abc");
            Assert.DoesNotContain("secret", redacted, StringComparison.Ordinal);
            Assert.DoesNotContain("user:", redacted, StringComparison.Ordinal);
            Assert.DoesNotContain("token=abc", redacted, StringComparison.Ordinal);
            Assert.Contains("push.example", redacted, StringComparison.Ordinal);
        }

        [Theory]
        [InlineData(null, "(none)")]
        [InlineData("", "(none)")]
        [InlineData("   ", "(none)")]
        [InlineData("not a uri", "(unparseable)")]
        public void Redaction_reports_absent_and_unparseable_values_without_echoing_them(string? url, string expected)
        {
            Assert.Equal(expected, PrometheusUrlInterpreter.RedactForLog(url));
        }
    }
}

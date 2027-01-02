using System.Diagnostics.CodeAnalysis;

namespace VectorNNTPD.NumberingService.Diagnostics.Prometheus
{
    /// <summary>
    /// Interprets MySQL <c>nntpsharedconfig.prometheusurl</c> for NumberingService metrics export.
    /// </summary>
    /// <remarks>
    /// Common stores the column and does not interpret it. A non-empty absolute HTTP or HTTPS URI
    /// enables Pushgateway export. Empty or invalid values disable export without failing startup.
    /// </remarks>
    internal static class PrometheusUrlInterpreter
    {
        /// <summary>Attempts to resolve a push destination from the raw MySQL column value.</summary>
        /// <param name="raw">Raw <c>prometheusurl</c>, or <see langword="null"/>.</param>
        /// <param name="endpoint">Absolute HTTP(S) endpoint suitable for <c>MetricPusher</c>.</param>
        /// <param name="disableReason">Reason export is disabled, or <see langword="null"/> when enabled.</param>
        /// <returns><see langword="true"/> when exporting should be enabled.</returns>
        internal static bool TryResolvePushEndpoint(
            string? raw,
            [NotNullWhen(true)] out string? endpoint,
            [NotNullWhen(false)] out string? disableReason)
        {
            endpoint = null;
            if (string.IsNullOrWhiteSpace(raw))
            {
                disableReason = "prometheusurl is absent or empty";
                return false;
            }

            var trimmed = raw.Trim();
            if (!Uri.TryCreate(trimmed, UriKind.Absolute, out var uri)
                || (uri.Scheme != Uri.UriSchemeHttp && uri.Scheme != Uri.UriSchemeHttps))
            {
                disableReason = "prometheusurl is not an absolute http(s) URI";
                return false;
            }

            endpoint = trimmed;
            disableReason = null;
            return true;
        }

        /// <summary>Returns a log-safe form of <paramref name="url"/> with user-info redacted.</summary>
        /// <param name="url">Configured destination, or <see langword="null"/>.</param>
        /// <returns>Redacted display string, or <c>(none)</c>.</returns>
        internal static string RedactForLog(string? url)
        {
            if (string.IsNullOrWhiteSpace(url))
            {
                return "(none)";
            }

            if (!Uri.TryCreate(url, UriKind.Absolute, out var uri) || string.IsNullOrEmpty(uri.UserInfo))
            {
                return url;
            }

            var builder = new UriBuilder(uri) { UserName = "redacted", Password = string.Empty };
            return builder.Uri.GetComponents(UriComponents.AbsoluteUri, UriFormat.UriEscaped);
        }
    }
}

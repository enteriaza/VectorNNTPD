using System.Diagnostics.CodeAnalysis;

namespace VectorNNTPD.StorageService.Diagnostics.Prometheus
{
    /// <summary>
    /// Interprets MySQL <c>nntpsharedconfig.prometheusurl</c> for StorageService metrics export.
    /// </summary>
    /// <remarks>
    /// The shared column is historically “stored only” and never interpreted by Common.
    /// StorageService treats a non-empty absolute HTTP or HTTPS URI as a Prometheus Pushgateway
    /// base URL (or a full <c>/metrics</c> push path). Empty, whitespace, or non-absolute values
    /// disable exporting without failing host startup.
    /// </remarks>
    internal static class PrometheusUrlInterpreter
    {
        /// <summary>
        /// Attempts to resolve a push destination from the raw MySQL column value.
        /// </summary>
        /// <param name="raw">Raw <c>prometheusurl</c>, or <see langword="null"/>.</param>
        /// <param name="endpoint">Absolute HTTP(S) endpoint suitable for <c>MetricPusher</c>, or null when disabled.</param>
        /// <param name="disableReason">
        /// Human-readable reason when exporting is disabled. Null when <paramref name="endpoint"/> is set.
        /// </param>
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

            // MetricPusher accepts either the Pushgateway root or an explicit /metrics path.
            endpoint = trimmed;
            disableReason = null;
            return true;
        }

        /// <summary>
        /// Returns a log-safe form of <paramref name="url"/> with user-info and sensitive query values redacted.
        /// </summary>
        /// <param name="url">Configured destination, or null.</param>
        /// <returns>Redacted display string, or <c>(none)</c>.</returns>
        internal static string RedactForLog(string? url)
        {
            if (string.IsNullOrWhiteSpace(url))
            {
                return "(none)";
            }

            if (!Uri.TryCreate(url.Trim(), UriKind.Absolute, out var uri))
            {
                return "(unparseable)";
            }

            var builder = new UriBuilder(uri)
            {
                UserName = string.IsNullOrEmpty(uri.UserInfo) ? string.Empty : "***",
                Password = string.Empty,
            };

            if (!string.IsNullOrEmpty(uri.Query))
            {
                builder.Query = "redacted";
            }

            return builder.Uri.GetComponents(
                UriComponents.SchemeAndServer | UriComponents.Path | UriComponents.Query,
                UriFormat.UriEscaped);
        }
    }
}

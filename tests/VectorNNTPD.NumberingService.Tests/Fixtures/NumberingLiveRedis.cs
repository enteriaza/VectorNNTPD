using System.Globalization;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.NumberingService.Tests.Fixtures
{
    /// <summary>Opt-in live Redis endpoint for NumberingService heartbeat tests.</summary>
    internal static class NumberingLiveRedis
    {
        /// <summary>Dedicated Redis endpoint for live tests (<c>host:port</c>).</summary>
        internal const string EndpointEnvironmentVariable = "VECTORNNTP_REDIS_INTEGRATION";

        /// <summary>Skip reason when the opt-in endpoint is absent.</summary>
        internal const string SkipReason =
            "Set VECTORNNTP_REDIS_INTEGRATION=198.18.0.70:6379 to run live Numbering Redis tests.";

        /// <summary>Reads the opt-in Redis endpoint. Does not fall back to host JSON.</summary>
        /// <returns>Parsed Redis options, or <see langword="null"/> when the variable is unset or the host is empty.</returns>
        internal static RedisOptions? TryGetOptions()
        {
            var value = Environment.GetEnvironmentVariable(EndpointEnvironmentVariable);
            if (string.IsNullOrWhiteSpace(value))
            {
                return null;
            }

            var endpoint = value.Trim();
            var port = RedisOptions.DefaultPort;
            var host = endpoint;
            var separator = endpoint.LastIndexOf(':');
            if (separator > 0
                && separator < endpoint.Length - 1
                && int.TryParse(endpoint.AsSpan(separator + 1), NumberStyles.None, CultureInfo.InvariantCulture, out var parsed)
                && parsed is > 0 and <= 65535)
            {
                host = endpoint[..separator];
                port = parsed;
            }

            return string.IsNullOrWhiteSpace(host) ? null : new RedisOptions { Host = [host], Port = port };
        }
    }
}

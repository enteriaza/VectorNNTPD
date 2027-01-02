using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Logging;

namespace VectorNNTPD.OverviewDbService.Configuration
{
    /// <summary>Validates OverviewDB host options before the store opens.</summary>
    /// <remarks>
    /// Does not create directories or open the store. Failure messages never include secrets.
    /// </remarks>
    public sealed class OverviewDbOptionsValidator : IValidateOptions<OverviewDbOptions>
    {
        /// <inheritdoc />
        public ValidateOptionsResult Validate(string? name, OverviewDbOptions options)
        {
            ArgumentNullException.ThrowIfNull(options);

            var failures = new List<string>();

            if (options.ServerId is null)
            {
                failures.Add("OverviewDb:ServerId is required.");
            }
            else if (options.ServerId is < 1 or > 255)
            {
                failures.Add("OverviewDb:ServerId must be 1 through 255.");
            }

            if (options.GrantSize < 1)
            {
                failures.Add("OverviewDb:GrantSize must be at least 1.");
            }

            if (!VectorNNTPD.Common.Articles.OverviewDb.OverviewMembershipEndpoint.TryParse(options.QueryEndpoint, out var queryHost, out _))
            {
                failures.Add("OverviewDb:QueryEndpoint must be a host:port membership endpoint.");
            }
            else if (IsWildcardHost(queryHost))
            {
                failures.Add("OverviewDb:QueryEndpoint must be a unicast host, not a wildcard address.");
            }

            var allowed = options.MembershipAllowedSources ?? [];
            for (var i = 0; i < allowed.Length; i++)
            {
                if (!System.Net.IPAddress.TryParse(allowed[i], out var source) || source.Equals(System.Net.IPAddress.Any) || source.Equals(System.Net.IPAddress.IPv6Any))
                {
                    failures.Add("OverviewDb:MembershipAllowedSources must contain unicast IP addresses.");
                    break;
                }
            }

            if (VectorNNTPD.Common.Articles.OverviewDb.OverviewMembershipEndpoint.TryParse(options.QueryEndpoint, out queryHost, out _)
                && !IsLoopbackHost(queryHost)
                && allowed.Length == 0)
            {
                failures.Add("OverviewDb:MembershipAllowedSources is required when QueryEndpoint is not a loopback address.");
            }

            ValidateLocatorEndpoints(options, failures);

            if (string.IsNullOrWhiteSpace(options.DataDirectory))
            {
                failures.Add("OverviewDb:DataDirectory is required.");
            }
            else
            {
                try
                {
                    _ = ApplicationLocalPath.ResolveApplicationLocalPath(options.DataDirectory, AppContext.BaseDirectory);
                }
                catch (Exception ex) when (ex is ArgumentException or NotSupportedException or PathTooLongException)
                {
                    failures.Add("OverviewDb:DataDirectory is not a valid filesystem path.");
                }
            }

            if (options.MaxPendingRecords < 1)
            {
                failures.Add("OverviewDb:MaxPendingRecords must be at least 1.");
            }

            if (options.CommitIntervalMs < 0)
            {
                failures.Add("OverviewDb:CommitIntervalMs cannot be negative.");
            }

            if (options.MaxSegmentBytes < 256)
            {
                failures.Add("OverviewDb:MaxSegmentBytes is too small.");
            }

            if (options.MaxPendingBatches < 1)
            {
                failures.Add("OverviewDb:MaxPendingBatches must be at least 1.");
            }

            if (options.MaxPendingBytes < 1)
            {
                failures.Add("OverviewDb:MaxPendingBytes must be at least 1.");
            }

            if (string.IsNullOrWhiteSpace(options.ApplicationName))
            {
                failures.Add("OverviewDb:ApplicationName must be a non-empty string.");
            }
            else if (options.ApplicationName.Length > 128)
            {
                failures.Add("OverviewDb:ApplicationName must be 128 characters or fewer.");
            }

            if (options.GracefulShutdownTimeout < TimeSpan.FromSeconds(1))
            {
                failures.Add("OverviewDb:GracefulShutdownTimeout must be at least 1 second.");
            }

            if (options.GracefulShutdownTimeout > TimeSpan.FromHours(1))
            {
                failures.Add("OverviewDb:GracefulShutdownTimeout must not exceed 1 hour.");
            }

            if (options.StartupTimeout is { } startup)
            {
                if (startup < TimeSpan.FromSeconds(1))
                {
                    failures.Add("OverviewDb:StartupTimeout must be at least 1 second when set.");
                }

                if (startup > TimeSpan.FromHours(1))
                {
                    failures.Add("OverviewDb:StartupTimeout must not exceed 1 hour when set.");
                }
            }

            HostLoggingValidation.AppendFailures(
                options.Logging ?? new HostLoggingOptions(),
                "OverviewDb:Logging",
                failures);

            return failures.Count > 0
                ? ValidateOptionsResult.Fail(failures)
                : ValidateOptionsResult.Success;
        }

        private static void ValidateLocatorEndpoints(OverviewDbOptions options, List<string> failures)
        {
            if (string.IsNullOrWhiteSpace(options.LocatorListenAddress))
            {
                failures.Add("OverviewDb:LocatorListenAddress is required.");
            }
            else if (!IsWildcardHost(options.LocatorListenAddress)
                && !IsLoopbackHost(options.LocatorListenAddress)
                && !System.Net.IPAddress.TryParse(options.LocatorListenAddress, out _)
                && options.LocatorListenAddress.IndexOfAny(['/', '\\', ' ']) >= 0)
            {
                failures.Add("OverviewDb:LocatorListenAddress must be a bind address or wildcard.");
            }

            if (options.LocatorListenPort is < 1 or > 65535)
            {
                failures.Add("OverviewDb:LocatorListenPort must be 1 through 65535.");
            }

            if (string.IsNullOrWhiteSpace(options.LocatorAdvertisedAddress)
                || IsWildcardHost(options.LocatorAdvertisedAddress))
            {
                failures.Add("OverviewDb:LocatorAdvertisedAddress must be a unicast host, not a wildcard address.");
            }

            if (options.LocatorAdvertisedPort is < 1 or > 65535)
            {
                failures.Add("OverviewDb:LocatorAdvertisedPort must be 1 through 65535.");
            }

            var advertised = FormatEndpoint(options.LocatorAdvertisedAddress, options.LocatorAdvertisedPort);
            if (VectorNNTPD.Common.Articles.OverviewDb.OverviewMembershipEndpoint.TryParse(
                    options.QueryEndpoint,
                    out _,
                    out _)
                && string.Equals(advertised, options.QueryEndpoint.Trim(), StringComparison.OrdinalIgnoreCase))
            {
                failures.Add("OverviewDb locator advertised endpoint must differ from QueryEndpoint.");
            }

            var listenIsLoopback = IsLoopbackHost(options.LocatorListenAddress);
            var advertisedIsLoopback = IsLoopbackHost(options.LocatorAdvertisedAddress);
            if (!listenIsLoopback && advertisedIsLoopback)
            {
                failures.Add(
                    "OverviewDb:LocatorAdvertisedAddress must not be loopback when the locator listener is not loopback.");
            }

            var allowed = options.LocatorAllowedSources ?? [];
            for (var i = 0; i < allowed.Length; i++)
            {
                if (!System.Net.IPAddress.TryParse(allowed[i], out var source)
                    || source.Equals(System.Net.IPAddress.Any)
                    || source.Equals(System.Net.IPAddress.IPv6Any))
                {
                    failures.Add("OverviewDb:LocatorAllowedSources must contain unicast IP addresses.");
                    break;
                }
            }

            if ((!listenIsLoopback || !advertisedIsLoopback) && allowed.Length == 0)
            {
                failures.Add(
                    "OverviewDb:LocatorAllowedSources is required when the locator listener or advertised address is not loopback.");
            }
        }

        /// <summary>Formats a catalogue locator endpoint from advertised host and port.</summary>
        /// <param name="host">Advertised host.</param>
        /// <param name="port">Advertised port.</param>
        /// <returns>Catalogue endpoint text.</returns>
        internal static string FormatEndpoint(string host, int port)
        {
            if (System.Net.IPAddress.TryParse(host, out var address)
                && address.AddressFamily == System.Net.Sockets.AddressFamily.InterNetworkV6)
            {
                return "[" + host + "]:" + port.ToString(System.Globalization.CultureInfo.InvariantCulture);
            }

            return host + ":" + port.ToString(System.Globalization.CultureInfo.InvariantCulture);
        }

        private static bool IsWildcardHost(string host) =>
            string.Equals(host, "*", StringComparison.Ordinal)
            || string.Equals(host, "0.0.0.0", StringComparison.Ordinal)
            || string.Equals(host, "::", StringComparison.Ordinal)
            || string.Equals(host, "[::]", StringComparison.Ordinal);

        private static bool IsLoopbackHost(string host)
        {
            if (string.Equals(host, "localhost", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }

            return System.Net.IPAddress.TryParse(host, out var address) && System.Net.IPAddress.IsLoopback(address);
        }
    }
}

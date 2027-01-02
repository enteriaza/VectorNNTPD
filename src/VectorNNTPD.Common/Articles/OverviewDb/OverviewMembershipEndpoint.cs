using System.Globalization;
using System.Net;

namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>Parses and formats catalogue-recorded OverviewDB membership endpoints.</summary>
    internal static class OverviewMembershipEndpoint
    {
        /// <summary>Parses a <c>host:port</c> endpoint. IPv6 hosts must be bracketed.</summary>
        /// <param name="endpoint">Catalogue endpoint text.</param>
        /// <param name="host">Parsed host.</param>
        /// <param name="port">Parsed TCP port.</param>
        /// <returns><see langword="true"/> when the endpoint is usable.</returns>
        public static bool TryParse(string? endpoint, out string host, out int port)
        {
            host = string.Empty;
            port = 0;
            if (string.IsNullOrWhiteSpace(endpoint))
            {
                return false;
            }

            var text = endpoint.Trim();
            string hostPart;
            string portPart;
            if (text[0] == '[')
            {
                var close = text.IndexOf(']');
                if (close <= 1 || close + 2 >= text.Length || text[close + 1] != ':')
                {
                    return false;
                }

                hostPart = text[1..close];
                portPart = text[(close + 2)..];
            }
            else
            {
                var split = text.LastIndexOf(':');
                if (split <= 0 || split == text.Length - 1)
                {
                    return false;
                }

                hostPart = text[..split];
                portPart = text[(split + 1)..];
            }

            if (!int.TryParse(portPart, NumberStyles.None, CultureInfo.InvariantCulture, out port)
                || port is < 1 or > 65535
                || string.IsNullOrWhiteSpace(hostPart))
            {
                return false;
            }

            host = hostPart;
            return true;
        }

        /// <summary>Formats an endpoint from a bound address and port.</summary>
        /// <param name="address">Bound IP address.</param>
        /// <param name="port">Bound TCP port.</param>
        /// <returns>The catalogue endpoint text.</returns>
        public static string Format(IPAddress address, int port)
        {
            ArgumentNullException.ThrowIfNull(address);
            return address.AddressFamily == System.Net.Sockets.AddressFamily.InterNetworkV6
                ? "[" + address + "]:" + port.ToString(CultureInfo.InvariantCulture)
                : address + ":" + port.ToString(CultureInfo.InvariantCulture);
        }
    }
}

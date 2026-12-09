using System.Globalization;
using System.Text;
using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.Common.NntpDb
{
    /// <summary>
    /// Shared RabbitMQ AMQP and Management connectivity from one <c>nntpsharedconfig</c> row.
    /// </summary>
    /// <remarks>
    /// Credentials remain on <see cref="NntpSharedConfiguration"/> (<c>rabbitmqusername</c> /
    /// <c>rabbitmqpassword</c>). Workload fields are <see cref="NntpSharedRabbitMqWorkload"/>.
    /// Never log secrets; this type holds none.
    /// </remarks>
    /// <param name="HostsCsv">Comma-separated broker hosts (1–7 unique after parse).</param>
    /// <param name="Port">AMQP TCP port.</param>
    /// <param name="EnableSsl">Whether AMQP uses TLS.</param>
    /// <param name="VirtualHost">RabbitMQ virtual host.</param>
    /// <param name="ManagementBaseUrl">
    /// Absolute Management HTTP API root, or <see langword="null"/> when Management is disabled.
    /// </param>
    /// <param name="ManagementRequestTimeoutSeconds">Management per-request timeout seconds.</param>
    /// <param name="RequestedHeartbeatSeconds">AMQP heartbeat seconds.</param>
    /// <param name="SocketTimeoutSeconds">Socket / connection-establishment timeout seconds.</param>
    /// <param name="RpcTimeoutSeconds">Client RPC / handshake timeout seconds.</param>
    /// <param name="ConnectionBlockedTimeoutSeconds">Broker-blocked retirement timeout seconds.</param>
    /// <param name="NetworkRecoveryIntervalSeconds">Client recovery-interval setting seconds.</param>
    /// <param name="PoolReconnectBaseDelayMs">Application reconnect base delay milliseconds.</param>
    /// <param name="PoolReconnectMaxDelayMs">Application reconnect max delay milliseconds.</param>
    /// <param name="RequestedChannelMax">Requested channel max per connection.</param>
    internal readonly record struct NntpSharedRabbitMqConnectivity(
        string HostsCsv,
        int Port,
        bool EnableSsl,
        string VirtualHost,
        string? ManagementBaseUrl,
        int ManagementRequestTimeoutSeconds,
        int RequestedHeartbeatSeconds,
        int SocketTimeoutSeconds,
        int RpcTimeoutSeconds,
        int ConnectionBlockedTimeoutSeconds,
        int NetworkRecoveryIntervalSeconds,
        int PoolReconnectBaseDelayMs,
        int PoolReconnectMaxDelayMs,
        int RequestedChannelMax)
    {
        /// <summary>
        /// Non-secret stand-in used when tests construct a shared-config candidate without connectivity columns.
        /// </summary>
        /// <remarks>
        /// HostsCsv uses the historical JSON stand-in <c>Placeholder</c> (classic Article Work topology)
        /// until MySQL Publish overwrites with the operator row. Not a runtime fallback for production.
        /// </remarks>
        internal static NntpSharedRabbitMqConnectivity Placeholder { get; } = new(
            HostsCsv: "Placeholder",
            Port: 5672,
            EnableSsl: false,
            VirtualHost: "/",
            ManagementBaseUrl: "http://127.0.0.1:15672",
            ManagementRequestTimeoutSeconds: 5,
            RequestedHeartbeatSeconds: 60,
            SocketTimeoutSeconds: 30,
            RpcTimeoutSeconds: 30,
            ConnectionBlockedTimeoutSeconds: 30,
            NetworkRecoveryIntervalSeconds: 5,
            PoolReconnectBaseDelayMs: 250,
            PoolReconnectMaxDelayMs: 30000,
            RequestedChannelMax: 2047);

        /// <summary>
        /// Parses and de-duplicates <see cref="HostsCsv"/> using the same uniqueness rules as
        /// <see cref="RabbitMqOptionsValidator"/>.
        /// </summary>
        /// <returns>Canonical host list (1–7 entries).</returns>
        /// <exception cref="InvalidOperationException">The CSV is empty, has duplicates, or exceeds seven hosts.</exception>
        internal string[] ParseHosts()
        {
            if (string.IsNullOrWhiteSpace(HostsCsv))
            {
                throw new InvalidOperationException("nntpsharedconfig.rabbitmqhosts is required and cannot be empty.");
            }

            var parts = HostsCsv.Split(',', StringSplitOptions.TrimEntries | StringSplitOptions.RemoveEmptyEntries);
            if (parts.Length == 0)
            {
                throw new InvalidOperationException("nntpsharedconfig.rabbitmqhosts is required and cannot be empty.");
            }

            var unique = new List<string>(parts.Length);
            var seen = new HashSet<string>(StringComparer.OrdinalIgnoreCase);
            foreach (var part in parts)
            {
                if (!seen.Add(part))
                {
                    throw new InvalidOperationException(
                        "nntpsharedconfig.rabbitmqhosts entries must be unique (case-insensitive).");
                }

                if (part.Contains("://", StringComparison.Ordinal)
                    || part.Contains('/', StringComparison.Ordinal)
                    || part.Contains('@', StringComparison.Ordinal)
                    || part.Contains('?', StringComparison.Ordinal))
                {
                    throw new InvalidOperationException(
                        "nntpsharedconfig.rabbitmqhosts entries must be hostnames or IP addresses without URI scheme, credentials, path, or query.");
                }

                unique.Add(part);
            }

            if (unique.Count is < 1 or > 7)
            {
                throw new InvalidOperationException(
                    "nntpsharedconfig.rabbitmqhosts must contain between 1 and 7 unique hosts.");
            }

            return unique.ToArray();
        }

        /// <summary>
        /// Stable non-secret fingerprint of AMQP-affecting fields for reconnect decisions.
        /// </summary>
        /// <remarks>
        /// Excludes Management BaseUrl/timeout: those apply on the next HTTP call without retiring the AMQP generation.
        /// </remarks>
        internal string ConnectivityFingerprint()
        {
            var hosts = string.Join(',', ParseHosts());
            return string.Create(
                CultureInfo.InvariantCulture,
                $"{hosts}|{Port}|{EnableSsl}|{VirtualHost}|{RequestedHeartbeatSeconds}|{SocketTimeoutSeconds}|{RpcTimeoutSeconds}|{ConnectionBlockedTimeoutSeconds}|{NetworkRecoveryIntervalSeconds}|{PoolReconnectBaseDelayMs}|{PoolReconnectMaxDelayMs}|{RequestedChannelMax}");
        }

        /// <summary>
        /// Copies shared connectivity onto <paramref name="options"/> without touching topology/workload fields.
        /// </summary>
        /// <param name="options">Live RabbitMQ options mutated in place.</param>
        /// <param name="username">Validated broker username.</param>
        /// <param name="password">Validated broker password. Secret.</param>
        internal void CopyTo(RabbitMqOptions options, string username, string password)
        {
            ArgumentNullException.ThrowIfNull(options);
            options.Hosts = ParseHosts();
            options.Port = Port;
            options.EnableSsl = EnableSsl;
            options.VirtualHost = VirtualHost;
            options.Username = username;
            options.Password = password;
            options.RequestedHeartbeatSeconds = RequestedHeartbeatSeconds;
            options.SocketTimeoutSeconds = SocketTimeoutSeconds;
            options.RpcTimeoutSeconds = RpcTimeoutSeconds;
            options.ConnectionBlockedTimeoutSeconds = ConnectionBlockedTimeoutSeconds;
            options.NetworkRecoveryIntervalSeconds = NetworkRecoveryIntervalSeconds;
            options.PoolReconnectBaseDelayMs = PoolReconnectBaseDelayMs;
            options.PoolReconnectMaxDelayMs = PoolReconnectMaxDelayMs;
            options.RequestedChannelMax = RequestedChannelMax;
            options.Management ??= new RabbitMqManagementOptions();
            options.Management.BaseUrl = ManagementBaseUrl;
            options.Management.RequestTimeoutSeconds = ManagementRequestTimeoutSeconds;
        }

        /// <summary>Writes members without secrets (none are stored here).</summary>
        private bool PrintMembers(StringBuilder builder)
        {
            builder.Append("HostsCsv = ").Append(HostsCsv)
                .Append(", Port = ").Append(Port)
                .Append(", EnableSsl = ").Append(EnableSsl)
                .Append(", VirtualHost = ").Append(VirtualHost)
                .Append(", ManagementBaseUrl = ").Append(ManagementBaseUrl)
                .Append(", ManagementRequestTimeoutSeconds = ").Append(ManagementRequestTimeoutSeconds)
                .Append(", RequestedHeartbeatSeconds = ").Append(RequestedHeartbeatSeconds)
                .Append(", SocketTimeoutSeconds = ").Append(SocketTimeoutSeconds)
                .Append(", RpcTimeoutSeconds = ").Append(RpcTimeoutSeconds)
                .Append(", ConnectionBlockedTimeoutSeconds = ").Append(ConnectionBlockedTimeoutSeconds)
                .Append(", NetworkRecoveryIntervalSeconds = ").Append(NetworkRecoveryIntervalSeconds)
                .Append(", PoolReconnectBaseDelayMs = ").Append(PoolReconnectBaseDelayMs)
                .Append(", PoolReconnectMaxDelayMs = ").Append(PoolReconnectMaxDelayMs)
                .Append(", RequestedChannelMax = ").Append(RequestedChannelMax);
            return true;
        }
    }
}

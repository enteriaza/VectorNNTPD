using System.Net.Sockets;
using MySqlConnector;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.NumberingService.Configuration;

namespace VectorNNTPD.NumberingService.Tests.Fixtures
{
    /// <summary>Discovers live MySQL and RabbitMQ endpoints from the development environment. Never logs secrets.</summary>
    internal static class NumberingLiveEnvironment
    {
        /// <summary>Skip reason when live numbering endpoints cannot be resolved.</summary>
        internal const string SkipReason =
            "Live numbering tests require ConnectionStrings__NntpDB or VECTORNNTP_NNTPDB_INTEGRATION, MySQL, and either a reachable nntpsharedconfig RabbitMQ host or a complete VECTORNNTP_NUMBERING_RABBITMQ_* override.";

        /// <summary>Serializes the one-shot probe.</summary>
        private static readonly object Gate = new();

        /// <summary>Cached probe result. Null means the probe failed or endpoints are unavailable.</summary>
        private static NumberingLiveEndpoints? _cached;

        /// <summary>True after the first probe attempt.</summary>
        private static bool _probed;

        /// <summary>Returns true when live numbering endpoints were resolved.</summary>
        /// <returns><see langword="true"/> when <see cref="TryGetEndpoints"/> returns a value.</returns>
        internal static bool IsEnabled() => TryGetEndpoints() is not null;

        /// <summary>Probes live endpoints once and returns the cached result.</summary>
        /// <returns>Resolved endpoints, or <see langword="null"/> when MySQL or RabbitMQ cannot be reached.</returns>
        internal static NumberingLiveEndpoints? TryGetEndpoints()
        {
            lock (Gate)
            {
                if (_probed)
                {
                    return _cached;
                }

                _probed = true;
                _cached = Probe();
                return _cached;
            }
        }

        /// <summary>
        /// Reads <c>VECTORNNTP_NNTPDB_INTEGRATION</c>, then <c>ConnectionStrings__NntpDB</c>.
        /// The connection string is never logged.
        /// </summary>
        /// <returns>The trimmed connection string, or <see langword="null"/> when neither variable is set.</returns>
        internal static string? TryGetConnectionString()
        {
            var dedicated = Environment.GetEnvironmentVariable("VECTORNNTP_NNTPDB_INTEGRATION");
            if (!string.IsNullOrWhiteSpace(dedicated))
            {
                return dedicated.Trim();
            }

            var shared = Environment.GetEnvironmentVariable("ConnectionStrings__NntpDB");
            return string.IsNullOrWhiteSpace(shared) ? null : shared.Trim();
        }

        /// <summary>
        /// Opens MySQL, reads <c>nntpsharedconfig</c> RabbitMQ settings, applies a dedicated override when present,
        /// and requires a TCP connect to the broker within two seconds.
        /// </summary>
        /// <returns>Resolved endpoints, or <see langword="null"/> on missing configuration or probe failure.</returns>
        private static NumberingLiveEndpoints? Probe()
        {
            var connectionString = TryGetConnectionString();
            if (connectionString is null)
            {
                return null;
            }

            try
            {
                using var mysql = new MySqlConnection(connectionString);
                mysql.Open();
                using var command = mysql.CreateCommand();
                command.CommandText =
                    """
                    SELECT rabbitmqhosts, rabbitmqport, rabbitmqenablessl, rabbitmqvirtualhost,
                           rabbitmqusername, rabbitmqpassword, rabbitmqmanagementbaseurl
                    FROM nntpsharedconfig LIMIT 1;
                    """;
                using var reader = command.ExecuteReader();
                if (!reader.Read())
                {
                    return null;
                }

                var hosts = reader.GetString(0);
                var port = reader.GetInt32(1);
                var ssl = reader.GetInt32(2) != 0;
                var vhost = reader.GetString(3);
                var username = reader.GetString(4);
                var password = reader.GetString(5);
                var management = reader.IsDBNull(6) ? null : reader.GetString(6);
                var host = hosts.Split(',')[0].Trim();
                if (NumberingRabbitMqEnvironment.TryRead(out var dedicated))
                {
                    host = dedicated.Host;
                    port = dedicated.Port;
                    ssl = false;
                    vhost = dedicated.VirtualHost;
                    username = dedicated.Username;
                    password = dedicated.Password;
                    management = dedicated.ManagementBaseUrl ?? management;
                }

                if (!CanConnect(host, port))
                {
                    return null;
                }

                return new NumberingLiveEndpoints(
                    connectionString,
                    host,
                    port,
                    ssl,
                    vhost,
                    username,
                    password,
                    management);
            }
            catch (Exception ex) when (ex is MySqlException or SocketException or InvalidOperationException or TimeoutException)
            {
                return null;
            }
        }

        /// <summary>Attempts a TCP connect with a two-second wait.</summary>
        /// <param name="host">Broker host.</param>
        /// <param name="port">Broker port.</param>
        /// <returns><see langword="true"/> when the socket connects.</returns>
        private static bool CanConnect(string host, int port)
        {
            try
            {
                using var client = new TcpClient();
                var connect = client.ConnectAsync(host, port);
                return connect.Wait(TimeSpan.FromSeconds(2)) && client.Connected;
            }
            catch (Exception ex) when (ex is SocketException or AggregateException)
            {
                return false;
            }
        }
    }

    /// <summary>Resolved live endpoints. Password is held for connections and is never logged.</summary>
    internal sealed class NumberingLiveEndpoints
    {
        /// <summary>Captures resolved live endpoints. The password is retained for connections and is never logged.</summary>
        /// <param name="connectionString">MySQL connection string.</param>
        /// <param name="rabbitHost">RabbitMQ host.</param>
        /// <param name="rabbitPort">AMQP port.</param>
        /// <param name="rabbitSsl">Whether TLS is enabled.</param>
        /// <param name="virtualHost">AMQP virtual host.</param>
        /// <param name="username">Broker username.</param>
        /// <param name="password">Broker password. Never logged.</param>
        /// <param name="managementBaseUrl">Optional Management HTTP base URL.</param>
        internal NumberingLiveEndpoints(
            string connectionString,
            string rabbitHost,
            int rabbitPort,
            bool rabbitSsl,
            string virtualHost,
            string username,
            string password,
            string? managementBaseUrl)
        {
            ConnectionString = connectionString;
            RabbitHost = rabbitHost;
            RabbitPort = rabbitPort;
            RabbitSsl = rabbitSsl;
            VirtualHost = virtualHost;
            Username = username;
            Password = password;
            ManagementBaseUrl = managementBaseUrl;
        }

        /// <summary>Gets the MySQL connection string. Never log this value.</summary>
        internal string ConnectionString { get; }

        /// <summary>Gets the RabbitMQ host.</summary>
        internal string RabbitHost { get; }

        /// <summary>Gets the AMQP port.</summary>
        internal int RabbitPort { get; }

        /// <summary>Gets whether RabbitMQ TLS is enabled.</summary>
        internal bool RabbitSsl { get; }

        /// <summary>Gets the AMQP virtual host.</summary>
        internal string VirtualHost { get; }

        /// <summary>Gets the broker username.</summary>
        internal string Username { get; }

        /// <summary>Gets the broker password. Never log this value.</summary>
        internal string Password { get; }

        /// <summary>Gets the optional Management HTTP base URL.</summary>
        internal string? ManagementBaseUrl { get; }

        /// <summary>Builds RabbitMQ options from the resolved broker endpoints.</summary>
        /// <returns>RabbitMQ options for test connections.</returns>
        internal RabbitMqOptions CreateRabbitMqOptions() =>
            new()
            {
                Hosts = [RabbitHost],
                Port = RabbitPort,
                EnableSsl = RabbitSsl,
                VirtualHost = VirtualHost,
                Username = Username,
                Password = Password,
            };

        /// <summary>Builds NntpDB options from the resolved MySQL connection string.</summary>
        /// <returns>NntpDB options. The connection string is never logged.</returns>
        internal NntpDbOptions CreateNntpDbOptions() =>
            new()
            {
                ConnectionString = ConnectionString,
            };
    }
}

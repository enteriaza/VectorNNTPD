using VectorNNTPD.Common.Messaging.RabbitMq;

namespace VectorNNTPD.StorageService.Tests.RabbitMq
{
    /// <summary>
    /// Opt-in controls for live exclusive <c>cache.{fqdn}</c> verification against the WSL co-located
    /// three-node RabbitMQ cluster (<c>VectorNNTP-RMQ1</c> services <c>rabbitmq-rmq1/2/3</c>).
    /// </summary>
    /// <remarks>
    /// Disabled unless <see cref="EnableEnvironmentVariable"/> is exactly <c>1</c>. Credentials come
    /// from <c>VECTOR__RABBITMQ__USERNAME</c> / <c>VECTOR__RABBITMQ__PASSWORD</c> (never logged).
    /// </remarks>
    internal static class StorageRabbitMqClusterLabOptions
    {
        /// <summary>Master gate. Must be <c>1</c>; any other value keeps live tests skipped.</summary>
        internal const string EnableEnvironmentVariable = "VECTORNNTPD_STORAGE_RABBITMQ_CLUSTER_LAB";

        /// <summary>Isolated lab vhost (not the default <c>/</c>).</summary>
        internal const string VirtualHost = "vectornntp";

        /// <summary>AMQP port shared by all three co-located nodes (distinct bind addresses).</summary>
        internal const int AmqpPort = 5672;

        /// <summary>Node 1 AMQP / Management endpoints.</summary>
        internal static readonly ClusterNodeEndpoint Node1 = new("127.0.0.1", 5672, 15672, "rmq1@vectornntp-rmq1");

        /// <summary>Node 2 AMQP / Management endpoints.</summary>
        internal static readonly ClusterNodeEndpoint Node2 = new("127.0.0.2", 5672, 15673, "rmq2@vectornntp-rmq2");

        /// <summary>Node 3 AMQP / Management endpoints.</summary>
        internal static readonly ClusterNodeEndpoint Node3 = new("127.0.0.3", 5672, 15674, "rmq3@vectornntp-rmq3");

        /// <summary>Returns whether live cluster scenarios should execute.</summary>
        /// <returns><see langword="true"/> when the environment gate equals <c>1</c>.</returns>
        internal static bool IsEnabled() =>
            string.Equals(
                Environment.GetEnvironmentVariable(EnableEnvironmentVariable),
                "1",
                StringComparison.Ordinal);

        /// <summary>Skips the calling test when the live lab gate is not enabled.</summary>
        internal static void SkipUnlessEnabled()
        {
            if (!IsEnabled())
            {
                Assert.Skip(
                    "Set "
                    + EnableEnvironmentVariable
                    + "=1 and VECTOR__RABBITMQ__USERNAME/PASSWORD for live RabbitMQ cluster verification.");
            }
        }

        /// <summary>Builds options that dial exactly one cluster node (single Hosts entry).</summary>
        /// <param name="node">Cluster member whose AMQP host and management port to use.</param>
        /// <returns>RabbitMQ options suitable for a single-node lab connection.</returns>
        /// <exception cref="InvalidOperationException">Username or password environment variables are missing.</exception>
        internal static RabbitMqOptions CreateOptionsForNode(ClusterNodeEndpoint node)
        {
            ArgumentNullException.ThrowIfNull(node);
            var username = Environment.GetEnvironmentVariable("VECTOR__RABBITMQ__USERNAME");
            var password = Environment.GetEnvironmentVariable("VECTOR__RABBITMQ__PASSWORD");
            if (string.IsNullOrWhiteSpace(username) || string.IsNullOrWhiteSpace(password))
            {
                throw new InvalidOperationException(
                    "VECTOR__RABBITMQ__USERNAME and VECTOR__RABBITMQ__PASSWORD are required for "
                    + "Storage RabbitMQ cluster lab runs.");
            }

            return new RabbitMqOptions
            {
                Hosts = [node.AmqpHost],
                Port = node.AmqpPort,
                VirtualHost = VirtualHost,
                Username = username,
                Password = password,
                EnableSsl = false,
                MinConnections = 1,
                MaxConnections = 4,
                ChannelPoolSize = 64,
                PoolReconnectBaseDelayMs = 50,
                PoolReconnectMaxDelayMs = 250,
                ArticleWorkQueueMaxLength = 10000,
                ArticleWorkQueueMessageTtlMilliseconds = 60000,
                ConsumerPrefetchCount = 1,
                Management = new RabbitMqManagementOptions
                {
                    BaseUrl = $"http://{node.AmqpHost}:{node.ManagementPort}",
                    RequestTimeoutSeconds = 5,
                },
            };
        }

        /// <summary>One co-located RabbitMQ cluster member reachable from Windows.</summary>
        /// <param name="AmqpHost">Loopback bind address for AMQP.</param>
        /// <param name="AmqpPort">AMQP port (5672 on every node).</param>
        /// <param name="ManagementPort">HTTP management port for this node.</param>
        /// <param name="ErlangNodeName">Erlang node name used by rabbitmqctl.</param>
        internal sealed record ClusterNodeEndpoint(
            string AmqpHost,
            int AmqpPort,
            int ManagementPort,
            string ErlangNodeName);
    }
}

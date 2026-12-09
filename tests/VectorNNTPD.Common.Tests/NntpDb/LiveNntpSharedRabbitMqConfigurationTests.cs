using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.Common.Tests.NntpDb
{
    /// <summary>
    /// Opt-in live verification that <c>nntpsharedconfig</c> RabbitMQ columns exist and validate.
    /// </summary>
    /// <remarks>
    /// Enabled only when <c>VECTORNNTPD_LIVE_NNTPDB_VERIFY=1</c> and <c>ConnectionStrings__NntpDB</c> is set.
    /// Never logs the connection string or credentials.
    /// </remarks>
    public sealed class LiveNntpSharedRabbitMqConfigurationTests
    {
        private const string EnableVariable = "VECTORNNTPD_LIVE_NNTPDB_VERIFY";

        /// <summary>Common reader SELECT + Validate succeeds against the configured live database.</summary>
        [Fact]
        public async Task Live_common_reader_loads_validated_rabbitmq_snapshot()
        {
            if (!IsEnabled())
            {
                return;
            }

            var connectionString = Environment.GetEnvironmentVariable("ConnectionStrings__NntpDB");
            Assert.False(string.IsNullOrWhiteSpace(connectionString));

            var factory = new MySqlNntpDbConnectionFactory();
            await using var session = await factory.OpenAsync(connectionString!, CancellationToken.None);
            var shared = await NntpSharedConfigurationReader.ReadAsync(session, CancellationToken.None);

            Assert.False(string.IsNullOrWhiteSpace(shared.RabbitMqUsername));
            Assert.False(string.IsNullOrWhiteSpace(shared.RabbitMqPassword));
            Assert.False(string.IsNullOrWhiteSpace(shared.RabbitMqConnectivity.HostsCsv));
            var hosts = shared.RabbitMqConnectivity.ParseHosts();
            Assert.InRange(hosts.Length, 1, 7);
            Assert.InRange(shared.RabbitMqConnectivity.Port, 1, 65535);
            Assert.False(string.IsNullOrWhiteSpace(shared.RabbitMqConnectivity.VirtualHost));
            Assert.Equal(5, shared.RabbitMqWorkload.ArticleWorkDeliveryLimit);
            Assert.Equal(10000, shared.RabbitMqWorkload.ArticleWorkQueueMaxLength);
            Assert.Equal(60000, shared.RabbitMqWorkload.ArticleWorkQueueMessageTtlMilliseconds);

            var options = new VectorNNTPD.Common.Messaging.RabbitMq.RabbitMqOptions();
            shared.CopyRabbitMqCredentialsTo(options);
            Assert.Equal(hosts, options.Hosts!);
            Assert.Equal(shared.RabbitMqUsername, options.Username);
            Assert.Equal(shared.RabbitMqConnectivityFingerprint(), options.AmqpConnectivityFingerprint());
        }

        private static bool IsEnabled() =>
            string.Equals(Environment.GetEnvironmentVariable(EnableVariable), "1", StringComparison.Ordinal);
    }
}

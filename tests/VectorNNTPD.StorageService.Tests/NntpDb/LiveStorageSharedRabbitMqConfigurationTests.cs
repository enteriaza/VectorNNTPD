using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.StorageService.NntpDb;

namespace VectorNNTPD.StorageService.Tests.NntpDb
{
    /// <summary>
    /// Opt-in live verification that Storage's shared-config SELECT maps RabbitMQ columns.
    /// </summary>
    /// <remarks>
    /// Enabled only when <c>VECTORNNTPD_LIVE_NNTPDB_VERIFY=1</c> and <c>ConnectionStrings__NntpDB</c> is set.
    /// </remarks>
    public sealed class LiveStorageSharedRabbitMqConfigurationTests
    {
        private const string EnableVariable = "VECTORNNTPD_LIVE_NNTPDB_VERIFY";

        /// <summary>Storage subset reader loads a validated RabbitMQ snapshot from live MySQL.</summary>
        [Fact]
        public async Task Live_storage_reader_loads_validated_rabbitmq_snapshot()
        {
            if (!IsEnabled())
            {
                return;
            }

            var connectionString = Environment.GetEnvironmentVariable("ConnectionStrings__NntpDB");
            Assert.False(string.IsNullOrWhiteSpace(connectionString));

            var factory = new MySqlNntpDbConnectionFactory();
            await using var session = await factory.OpenAsync(connectionString!, CancellationToken.None);
            var shared = await StorageServerSharedConfigurationReader.ReadAsync(session, CancellationToken.None);

            Assert.False(string.IsNullOrWhiteSpace(shared.RabbitMqUsername));
            Assert.False(string.IsNullOrWhiteSpace(shared.RabbitMqPassword));
            Assert.False(string.IsNullOrWhiteSpace(shared.RabbitMqConnectivity.HostsCsv));
            Assert.InRange(shared.RabbitMqConnectivity.ParseHosts().Length, 1, 7);
            Assert.False(string.IsNullOrWhiteSpace(shared.RabbitMqConnectivity.ManagementBaseUrl));
            Assert.StartsWith("http", shared.RabbitMqConnectivity.ManagementBaseUrl, StringComparison.OrdinalIgnoreCase);
            Assert.False(string.IsNullOrWhiteSpace(shared.RabbitMqConnectivity.VirtualHost));
            Assert.InRange(shared.RabbitMqConnectivity.Port, 1, 65535);
            Assert.Equal(5, shared.RabbitMqWorkload.ArticleWorkDeliveryLimit);
        }

        private static bool IsEnabled() =>
            string.Equals(Environment.GetEnvironmentVariable(EnableVariable), "1", StringComparison.Ordinal);
    }
}

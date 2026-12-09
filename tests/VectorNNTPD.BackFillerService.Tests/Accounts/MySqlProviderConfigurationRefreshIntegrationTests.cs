using System.Data;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.BackFillerService.Accounts;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.BackFillerService.Tests.Accounts
{
    /// <summary>
    /// Opt-in MySQL proof that the production dual-query refresh runs under Repeatable Read.
    /// Returns immediately unless <c>VECTORNNTP_NNTPDB_INTEGRATION</c> is set.
    /// </summary>
    public sealed class MySqlProviderConfigurationRefreshIntegrationTests
    {
        /// <summary>Environment variable holding a dedicated MySQL connection string.</summary>
        public const string ConnectionStringEnvironmentVariable = "VECTORNNTP_NNTPDB_INTEGRATION";

        /// <summary>
        /// When a live connection string is available, completes one atomic refresh read against MySQL.
        /// </summary>
        [Fact]
        public async Task Live_mysql_atomic_refresh_read_completes_under_repeatable_read()
        {
            var connectionString = Environment.GetEnvironmentVariable(ConnectionStringEnvironmentVariable);
            if (string.IsNullOrWhiteSpace(connectionString))
            {
                // Not configured in this environment — fake-source tests cover publication atomicity only.
                return;
            }

            await using var database = new NntpDbService(
                new MySqlNntpDbConnectionFactory(),
                Options.Create(new NntpDbOptions { ConnectionString = connectionString }),
                NullLogger<NntpDbService>.Instance);
            await database.StartAsync(CancellationToken.None);

            Assert.Equal(IsolationLevel.RepeatableRead, MySqlProviderConfigurationRefreshSource.RefreshIsolationLevel);
            var source = new MySqlProviderConfigurationRefreshSource(database, serverId: 1);
            var snapshot = await source.ReadAsync(CancellationToken.None);
            Assert.False(string.IsNullOrWhiteSpace(snapshot.Shared.DnsSuffix));
            Assert.NotNull(snapshot.Accounts);
        }
    }
}

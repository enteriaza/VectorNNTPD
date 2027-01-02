using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Tests.Fixtures
{
    /// <summary>Live MySQL helper for D2 catalogue tests. Never logs the connection string.</summary>
    internal static class OverviewDbMySqlIntegration
    {
        public const string IntegrationVariable = "VECTORNNTP_NNTPDB_INTEGRATION";

        public const string SkipReason =
            "Set VECTORNNTP_NNTPDB_INTEGRATION or ConnectionStrings__NntpDB to run live OverviewDB catalogue tests.";

        public static string? TryGetConnectionString()
        {
            var dedicated = Environment.GetEnvironmentVariable(IntegrationVariable);
            if (!string.IsNullOrWhiteSpace(dedicated))
            {
                return dedicated.Trim();
            }

            var shared = Environment.GetEnvironmentVariable("ConnectionStrings__NntpDB");
            return string.IsNullOrWhiteSpace(shared) ? null : shared.Trim();
        }

        public static async Task<NntpDbService> StartDatabaseAsync()
        {
            var connectionString = TryGetConnectionString()
                ?? throw new InvalidOperationException(SkipReason);
            var database = new NntpDbService(
                new MySqlNntpDbConnectionFactory(),
                Options.Create(new NntpDbOptions { ConnectionString = connectionString, StartupTimeout = TimeSpan.FromSeconds(15) }),
                NullLogger<NntpDbService>.Instance);
            await database.StartAsync(CancellationToken.None);
            await using var session = await database.OpenAsync();
            await OverviewDbPlacementSchema.EnsureCreatedAsync(session);
            await RestoreLabLocatorShardSeedAsync(database);
            return database;
        }

        /// <summary>
        /// Restores the shared lab locator-shard seed so live host tests cannot leak Unavailable state.
        /// </summary>
        /// <param name="database">Started catalogue database.</param>
        /// <returns>A task that completes when the 256 seed shards are Open and uninitialised.</returns>
        public static async Task RestoreLabLocatorShardSeedAsync(NntpDbService database)
        {
            await using var session = await database.OpenAsync();
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                UPDATE overviewdb_locator_shards
                SET server_id = 1,
                    generation = 1,
                    state = 'Open',
                    destination_server_id = NULL,
                    movement_source_generation = NULL,
                    store_initialized = 0,
                    updated_utc = UTC_TIMESTAMP(3)
                WHERE shard_id BETWEEN 1 AND 256
                """;
            await command.ExecuteNonQueryAsync();
            await using var movements = session.CreateCommand();
            movements.CommandText = "DELETE FROM overviewdb_locator_movements";
            await movements.ExecuteNonQueryAsync();
        }

        /// <summary>
        /// Deletes leftover UniqueId-range live-test newsgroups so rebuild inventory can be read completely.
        /// </summary>
        /// <param name="database">Started catalogue database.</param>
        /// <returns>A task that completes when leftover UniqueId test groups are removed.</returns>
        /// <remarks>
        /// Live tests allocate newsgroup and partition identities at or above 1,000,000,000. Lab seed
        /// locator shards are restored separately. This cleanup restores an empty test partition inventory.
        /// It must not run concurrently with another live test that mutates the shared lab catalogue.
        /// </remarks>
        public static async Task RestoreLabTestInventoryAsync(NntpDbService database)
        {
            await using var session = await database.OpenAsync();
            var ids = new List<ulong>();
            await using (var list = session.CreateCommand())
            {
                list.CommandText =
                    """
                    SELECT CAST(newsgroup_id AS UNSIGNED)
                    FROM overviewdb_newsgroups
                    WHERE newsgroup_id >= 1000000000
                    """;
                await using var reader = await list.ExecuteReaderAsync();
                while (await reader.ReadAsync())
                {
                    ids.Add(OverviewDbUnsigned64.ReadRequired(reader, 0, "newsgroup_id"));
                }
            }

            foreach (var id in ids)
            {
                await DeleteByNewsgroupAsync(session, "DELETE FROM overviewdb_grants WHERE newsgroup_id = @id", id);
                await DeleteByNewsgroupAsync(session, "UPDATE overviewdb_newsgroups SET tail_partition_id = NULL WHERE newsgroup_id = @id", id);
                await DeleteByNewsgroupAsync(session, "DELETE FROM overviewdb_tail_successors WHERE newsgroup_id = @id", id);
                await DeleteByNewsgroupAsync(
                    session,
                    "DELETE FROM overviewdb_producer_streams WHERE partition_id IN (SELECT partition_id FROM overviewdb_partitions WHERE newsgroup_id = @id)",
                    id);
                await DeleteByNewsgroupAsync(session, "DELETE FROM overviewdb_partitions WHERE newsgroup_id = @id", id);
                await DeleteByNewsgroupAsync(session, "DELETE FROM overviewdb_newsgroups WHERE newsgroup_id = @id", id);
            }
        }

        public static ulong UniqueId() =>
            1_000_000_000UL + (ulong)Random.Shared.NextInt64(1, 1_000_000_000L);

        private static async Task DeleteByNewsgroupAsync(INntpDbSession session, string sql, ulong id)
        {
            await using var command = session.CreateCommand();
            command.CommandText = sql;
            OverviewDbUnsigned64.Add(command, "@id", id);
            await command.ExecuteNonQueryAsync();
        }
    }
}

using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MySqlConnector;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.NumberingService.Catalogue;

namespace VectorNNTPD.NumberingService.Tests.Fixtures
{
    /// <summary>Live MySQL helpers for numbering catalogue tests. Never logs the connection string.</summary>
    internal static class NumberingLiveMySql
    {
        /// <summary>Starts an NntpDB service against the resolved live endpoints.</summary>
        /// <param name="endpoints">Live MySQL connection.</param>
        /// <returns>The started database service. The caller owns stop and dispose.</returns>
        internal static async Task<NntpDbService> StartDatabaseAsync(NumberingLiveEndpoints endpoints)
        {
            var database = new NntpDbService(
                new MySqlNntpDbConnectionFactory(),
                Options.Create(endpoints.CreateNntpDbOptions()),
                NullLogger<NntpDbService>.Instance);
            await database.StartAsync(CancellationToken.None);
            return database;
        }

        /// <summary>Inserts an empty test group with <c>count_low = 0</c> and <c>count_high = 0</c>.</summary>
        /// <param name="connectionString">MySQL connection string. Never logged.</param>
        /// <param name="groupName">Group name to insert.</param>
        internal static async Task InsertGroupAsync(string connectionString, string groupName)
        {
            await using var connection = new MySqlConnection(connectionString);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText =
                """
                INSERT INTO nntpgroups(
                  group_name, group_description, count_high, count_low, posting_status,
                  last_update, last_stored_message_id, last_stored_article_date, last_stored_article_number)
                VALUES (@name, '', 0, 0, 'y', UTC_TIMESTAMP(), '', 0, 0);
                """;
            command.Parameters.AddWithValue("@name", groupName);
            await command.ExecuteNonQueryAsync();
        }

        /// <summary>Reads <c>count_low</c> and <c>count_high</c> for one group.</summary>
        /// <param name="connectionString">MySQL connection string. Never logged.</param>
        /// <param name="groupName">Group name.</param>
        /// <returns>The stored watermarks.</returns>
        internal static async Task<(ulong CountLow, ulong CountHigh)> ReadWatermarksAsync(string connectionString, string groupName)
        {
            await using var connection = new MySqlConnection(connectionString);
            await connection.OpenAsync();
            await using var command = connection.CreateCommand();
            command.CommandText = "SELECT count_low, count_high FROM nntpgroups WHERE group_name = @name;";
            command.Parameters.AddWithValue("@name", groupName);
            await using var reader = await command.ExecuteReaderAsync();
            Assert.True(await reader.ReadAsync());
            return (reader.GetUInt64(0), reader.GetUInt64(1));
        }

        /// <summary>
        /// Deletes leftover <c>vector.numbering.%</c> group rows.
        /// Allocator coordination now lives in the test SQLite data directory, not MySQL.
        /// </summary>
        /// <param name="connectionString">MySQL connection string. Never logged.</param>
        internal static async Task DeleteLeftoverTestGroupsAsync(string connectionString)
        {
            await using var connection = new MySqlConnection(connectionString);
            await connection.OpenAsync();
            await using var group = connection.CreateCommand();
            group.CommandText = "DELETE FROM nntpgroups WHERE group_name LIKE 'vector.numbering.%';";
            await group.ExecuteNonQueryAsync();
        }

        /// <summary>Deletes one test group row.</summary>
        /// <param name="connectionString">MySQL connection string. Never logged.</param>
        /// <param name="groupName">Group name to delete.</param>
        internal static async Task DeleteTestGroupAsync(string connectionString, string groupName)
        {
            await using var connection = new MySqlConnection(connectionString);
            await connection.OpenAsync();
            await using var group = connection.CreateCommand();
            group.CommandText = "DELETE FROM nntpgroups WHERE group_name = @name;";
            group.Parameters.AddWithValue("@name", groupName);
            await group.ExecuteNonQueryAsync();
        }

        /// <summary>
        /// Starts NntpDB, opens a temporary SQLite catalogue, and takes ownership.
        /// The cutover guard is disabled so leftover lab MySQL allocator tables cannot block isolated test directories.
        /// </summary>
        /// <param name="endpoints">Live MySQL endpoints.</param>
        /// <param name="dataDirectory">Optional data directory. A new temporary directory is created when omitted.</param>
        /// <returns>The catalogue, current lease, started database service, and data directory.</returns>
        internal static async Task<(NumberingCatalogue Catalogue, OwnerLease Lease, NntpDbService Database, string Directory)> OpenCatalogueAsync(
            NumberingLiveEndpoints endpoints,
            string? dataDirectory = null)
        {
            var directory = dataDirectory ?? NumberingTestSupport.CreateTempDirectory();
            var database = await StartDatabaseAsync(endpoints);
            var catalogue = new NumberingCatalogue(database, directory, TimeProvider.System);
            await catalogue.EnsureSchemaAsync(CancellationToken.None);
            var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromSeconds(30), CancellationToken.None);
            return (catalogue, lease, database, directory);
        }

        /// <summary>Disposes a catalogue opened by <see cref="OpenCatalogueAsync"/> and deletes its temporary directory when requested.</summary>
        /// <param name="catalogue">Catalogue to dispose. May be <see langword="null"/>.</param>
        /// <param name="directory">Temporary directory to delete, or <see langword="null"/> to leave the directory.</param>
        internal static void DisposeCatalogue(NumberingCatalogue? catalogue, string? directory)
        {
            catalogue?.Dispose();
            if (directory is null)
            {
                return;
            }

            try
            {
                if (Directory.Exists(directory))
                {
                    Directory.Delete(directory, recursive: true);
                }
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }
    }
}

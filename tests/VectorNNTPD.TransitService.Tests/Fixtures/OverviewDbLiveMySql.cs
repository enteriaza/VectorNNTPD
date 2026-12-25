namespace VectorNNTPD.TransitService.Tests.Fixtures;

/// <summary>Live MySQL helper for Transit OverviewDB publication tests. Never logs the connection string.</summary>
internal static class OverviewDbLiveMySql
{
    public const string SkipReason =
        "Set VECTORNNTP_NNTPDB_INTEGRATION or ConnectionStrings__NntpDB to run live Transit OverviewDB tests.";

    public static string? TryGetConnectionString()
    {
        var dedicated = Environment.GetEnvironmentVariable("VECTORNNTP_NNTPDB_INTEGRATION");
        if (!string.IsNullOrWhiteSpace(dedicated))
        {
            return dedicated.Trim();
        }

        var shared = Environment.GetEnvironmentVariable("ConnectionStrings__NntpDB");
        return string.IsNullOrWhiteSpace(shared) ? null : shared.Trim();
    }

    /// <summary>Restores the shared lab locator-shard seed after a live host test.</summary>
    public static async Task RestoreLabLocatorShardSeedAsync(VectorNNTPD.Common.NntpDb.NntpDbService database)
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
}

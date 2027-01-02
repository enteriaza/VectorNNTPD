using System.Globalization;
using System.Net;
using System.Net.Sockets;
using System.Text;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Logging;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Isolated live-catalogue helpers for D6 Stage 8 measurement.
    /// </summary>
    /// <remarks>
    /// Connection strings are never written to reports. UniqueId-range newsgroups are restored after each run.
    /// </remarks>
    internal static class OverviewDbD6Lab
    {
        /// <summary>Returns the live catalogue connection string when configured.</summary>
        /// <returns>The connection string, or <see langword="null"/> when live MySQL is not configured.</returns>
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

        /// <summary>Starts a catalogue session without logging the connection string.</summary>
        /// <param name="connectionString">Live MySQL connection string.</param>
        /// <returns>The started NntpDB service.</returns>
        internal static async Task<NntpDbService> StartDatabaseAsync(string connectionString)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
            var database = new NntpDbService(
                new MySqlNntpDbConnectionFactory(),
                Options.Create(new NntpDbOptions { ConnectionString = connectionString, StartupTimeout = TimeSpan.FromSeconds(15) }),
                NullLogger<NntpDbService>.Instance);
            await database.StartAsync(CancellationToken.None).ConfigureAwait(false);
            await RestoreLabLocatorShardSeedAsync(database).ConfigureAwait(false);
            return database;
        }

        /// <summary>Reads MySQL version without returning the connection string.</summary>
        /// <param name="database">Started catalogue database.</param>
        /// <returns>Server version text.</returns>
        internal static async Task<string> ReadMysqlVersionAsync(NntpDbService database)
        {
            ArgumentNullException.ThrowIfNull(database);
            await using var session = await database.OpenAsync().ConfigureAwait(false);
            await using var command = session.CreateCommand();
            command.CommandText = "SELECT VERSION()";
            var value = await command.ExecuteScalarAsync().ConfigureAwait(false);
            return Convert.ToString(value, CultureInfo.InvariantCulture) ?? "unknown";
        }

        /// <summary>Reads MySQL hostname/location label without credentials.</summary>
        /// <param name="database">Started catalogue database.</param>
        /// <returns>Hostname reported by the server.</returns>
        internal static async Task<string> ReadMysqlHostAsync(NntpDbService database)
        {
            ArgumentNullException.ThrowIfNull(database);
            await using var session = await database.OpenAsync().ConfigureAwait(false);
            await using var command = session.CreateCommand();
            command.CommandText = "SELECT @@hostname";
            var value = await command.ExecuteScalarAsync().ConfigureAwait(false);
            return Convert.ToString(value, CultureInfo.InvariantCulture) ?? "unknown";
        }

        /// <summary>Restores the 256-shard lab seed and deletes leftover movement rows.</summary>
        /// <param name="database">Started catalogue database.</param>
        /// <returns>A task that completes when the seed is restored.</returns>
        internal static async Task RestoreLabLocatorShardSeedAsync(NntpDbService database)
        {
            ArgumentNullException.ThrowIfNull(database);
            await using var session = await database.OpenAsync().ConfigureAwait(false);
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
            await command.ExecuteNonQueryAsync().ConfigureAwait(false);
            await using var movements = session.CreateCommand();
            movements.CommandText = "DELETE FROM overviewdb_locator_movements";
            await movements.ExecuteNonQueryAsync().ConfigureAwait(false);
        }

        /// <summary>Deletes UniqueId-range live measurement newsgroups.</summary>
        /// <param name="database">Started catalogue database.</param>
        /// <returns>A task that completes when leftover UniqueId groups are removed.</returns>
        internal static async Task RestoreLabTestInventoryAsync(NntpDbService database)
        {
            ArgumentNullException.ThrowIfNull(database);
            await using var session = await database.OpenAsync().ConfigureAwait(false);
            var ids = new List<ulong>();
            await using (var list = session.CreateCommand())
            {
                list.CommandText =
                    """
                    SELECT CAST(newsgroup_id AS UNSIGNED)
                    FROM overviewdb_newsgroups
                    WHERE newsgroup_id >= 1000000000
                    """;
                await using var reader = await list.ExecuteReaderAsync().ConfigureAwait(false);
                while (await reader.ReadAsync().ConfigureAwait(false))
                {
                    ids.Add(OverviewDbUnsigned64.FromProviderValue(reader.GetValue(0), "newsgroup_id"));
                }
            }

            foreach (var id in ids)
            {
                await DeleteByNewsgroupAsync(session, "DELETE FROM overviewdb_grants WHERE newsgroup_id = @id", id).ConfigureAwait(false);
                await DeleteByNewsgroupAsync(session, "UPDATE overviewdb_newsgroups SET tail_partition_id = NULL WHERE newsgroup_id = @id", id).ConfigureAwait(false);
                await DeleteByNewsgroupAsync(session, "DELETE FROM overviewdb_tail_successors WHERE newsgroup_id = @id", id).ConfigureAwait(false);
                await DeleteByNewsgroupAsync(
                    session,
                    "DELETE FROM overviewdb_producer_streams WHERE partition_id IN (SELECT partition_id FROM overviewdb_partitions WHERE newsgroup_id = @id)",
                    id).ConfigureAwait(false);
                await DeleteByNewsgroupAsync(session, "DELETE FROM overviewdb_partitions WHERE newsgroup_id = @id", id).ConfigureAwait(false);
                await DeleteByNewsgroupAsync(session, "DELETE FROM overviewdb_newsgroups WHERE newsgroup_id = @id", id).ConfigureAwait(false);
            }
        }

        /// <summary>Allocates a UniqueId-range catalogue identity.</summary>
        /// <returns>An identity at or above 1,000,000,000.</returns>
        internal static ulong UniqueId() =>
            1_000_000_000UL + (ulong)Random.Shared.NextInt64(1, 1_000_000_000L);

        /// <summary>Allocates an unused loopback TCP port.</summary>
        /// <returns>A currently free port.</returns>
        internal static int AllocatePort()
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();
            return port;
        }

        /// <summary>Starts the production OverviewDB Generic Host against live MySQL.</summary>
        /// <param name="dataDirectory">Isolated data directory.</param>
        /// <param name="connectionString">Live catalogue connection string.</param>
        /// <param name="serverId">Local server identity.</param>
        /// <param name="queryPort">Membership listen port.</param>
        /// <param name="locatorPort">Locator listen port.</param>
        /// <returns>The started host.</returns>
        internal static async Task<IHost> StartProductionHostAsync(
            string dataDirectory,
            string connectionString,
            int serverId,
            int queryPort,
            int locatorPort)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(dataDirectory);
            ArgumentException.ThrowIfNullOrWhiteSpace(connectionString);
            var logDirectory = Path.Combine(dataDirectory, "logs");
            Directory.CreateDirectory(dataDirectory);
            Directory.CreateDirectory(logDirectory);
            var builder = OverviewDbHost.CreateApplicationBuilder([], HostLoggingCommandLine.FromArguments([]));
            builder.Configuration.AddInMemoryCollection(new Dictionary<string, string?>
            {
                ["OverviewDb:DataDirectory"] = dataDirectory,
                ["OverviewDb:ServerId"] = serverId.ToString(CultureInfo.InvariantCulture),
                ["OverviewDb:QueryEndpoint"] = "127.0.0.1:" + queryPort.ToString(CultureInfo.InvariantCulture),
                ["OverviewDb:LocatorListenAddress"] = "127.0.0.1",
                ["OverviewDb:LocatorListenPort"] = locatorPort.ToString(CultureInfo.InvariantCulture),
                ["OverviewDb:LocatorAdvertisedAddress"] = "127.0.0.1",
                ["OverviewDb:LocatorAdvertisedPort"] = locatorPort.ToString(CultureInfo.InvariantCulture),
                ["OverviewDb:Logging:File:LogDir"] = logDirectory,
                ["ConnectionStrings:NntpDB"] = connectionString,
            });
            var host = builder.Build();
            await host.StartAsync().ConfigureAwait(false);
            var lifecycle = host.Services.GetRequiredService<ApplicationLifecycle>();
            if (lifecycle.State != ApplicationState.Running)
            {
                throw new InvalidOperationException("OverviewDB production host did not reach Running.");
            }

            return host;
        }

        /// <summary>Creates a CanonicalV1 article for membership publication.</summary>
        /// <param name="messageId">Exact Message-ID text including angle brackets.</param>
        /// <param name="groups">Canonical newsgroup names.</param>
        /// <returns>The accepted article record.</returns>
        internal static ArticleRecord CreateRecord(string messageId, params string[] groups)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(messageId);
            ArgumentNullException.ThrowIfNull(groups);
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 25 Dec 2026 00:00:00 +0000\r\n" +
                "Message-ID: " + messageId + "\r\n" +
                "Newsgroups: " + string.Join(',', groups) + "\r\n" +
                "From: user@example.test\r\n" +
                "Subject: d6-stage8\r\n" +
                "\r\n" +
                "body\r\n";
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser("nntpd01.usenet.ninja"),
                Encoding.ASCII.GetBytes(destuffed));
            if (!created.IsAccepted)
            {
                throw new InvalidOperationException("D6 measurement article was rejected.");
            }

            return created.Record;
        }

        /// <summary>Builds a realistic Message-ID with mixed length and a sequence number.</summary>
        /// <param name="index">Corpus index.</param>
        /// <returns>Exact Message-ID octets.</returns>
        internal static byte[] MessageId(int index)
        {
            var lengthPad = (index % 3) switch
            {
                0 => "short",
                1 => "medium-length-token",
                _ => "longer-usenet-message-id-token-value",
            };
            return Encoding.ASCII.GetBytes(
                "<d6." + index.ToString("D8", CultureInfo.InvariantCulture) + "." + lengthPad + "@news.example.com>");
        }

        /// <summary>Builds a canonical newsgroup name.</summary>
        /// <param name="index">Corpus index used to vary length.</param>
        /// <returns>Canonical newsgroup octets.</returns>
        internal static byte[] Newsgroup(int index)
        {
            var name = (index % 3) switch
            {
                0 => "alt.test",
                1 => "alt.binaries.multimedia",
                _ => "comp.os.linux.networking.questions",
            };
            return Encoding.ASCII.GetBytes(name);
        }

        /// <summary>Selects an article number, including the full unsigned 64-bit range.</summary>
        /// <param name="index">Corpus index.</param>
        /// <returns>A non-zero article number.</returns>
        internal static ulong ArticleNumber(int index)
        {
            if (index % 17 == 0)
            {
                return ulong.MaxValue - (ulong)(index % 13);
            }

            if (index % 11 == 0)
            {
                return (ulong)long.MaxValue + (ulong)(index + 1);
            }

            return (ulong)index + 1UL;
        }

        /// <summary>Deletes a scratch directory and ignores sharing violations after process exit.</summary>
        /// <param name="path">Directory to delete.</param>
        internal static void TryDeleteDirectory(string path)
        {
            try
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, recursive: true);
                }
            }
            catch (IOException)
            {
            }
            catch (UnauthorizedAccessException)
            {
            }
        }

        private static async Task DeleteByNewsgroupAsync(INntpDbSession session, string sql, ulong id)
        {
            await using var command = session.CreateCommand();
            command.CommandText = sql;
            command.Parameters.AddWithValue("@id", id);
            await command.ExecuteNonQueryAsync().ConfigureAwait(false);
        }
    }
}

using System.Globalization;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Independent-process replacement-tail publisher used by operator recovery and tests.
    /// </summary>
    /// <remarks>
    /// The helper opens the live catalogue and local store, publishes one replacement tail,
    /// and writes the replacement partition identity. Connection strings are never logged.
    /// </remarks>
    internal static class ReplacementTailProcess
    {
        /// <summary>Publishes one replacement tail described by a JSON manifest.</summary>
        /// <param name="manifestPath">Manifest path written by the operator or test.</param>
        /// <returns>Zero on success; otherwise a non-zero exit code.</returns>
        internal static async Task<int> RunPublishAsync(string manifestPath)
        {
            var json = await File.ReadAllTextAsync(manifestPath).ConfigureAwait(false);
            var manifest = JsonSerializer.Deserialize<ReplacementTailManifest>(
                    json,
                    new JsonSerializerOptions { PropertyNameCaseInsensitive = true })
                ?? throw new InvalidOperationException("Replacement-tail manifest is missing.");
            var connectionString = Environment.GetEnvironmentVariable("ConnectionStrings__NntpDB");
            if (string.IsNullOrWhiteSpace(connectionString))
            {
                connectionString = Environment.GetEnvironmentVariable("VECTORNNTP_NNTPDB_INTEGRATION");
            }

            if (string.IsNullOrWhiteSpace(connectionString))
            {
                Console.Error.WriteLine("Replacement-tail helper requires a live catalogue connection.");
                return 2;
            }

            var database = new NntpDbService(
                new MySqlNntpDbConnectionFactory(),
                Options.Create(new NntpDbOptions { ConnectionString = connectionString.Trim(), StartupTimeout = TimeSpan.FromSeconds(15) }),
                NullLogger<NntpDbService>.Instance);
            await database.StartAsync(CancellationToken.None).ConfigureAwait(false);
            OverviewStore? store = null;
            try
            {
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database, manifest.ServerId);
                await catalogue.VerifySchemaAsync().ConfigureAwait(false);
                store = await OverviewStore.OpenAsync(
                    manifest.DataDirectory,
                    new PartitionOptions
                    {
                        Directory = manifest.DataDirectory,
                        Placement = catalogue,
                        MaxPendingRecords = 1,
                        CommitInterval = TimeSpan.Zero,
                    }).ConfigureAwait(false);
                var publisher = new OverviewDbReplacementTailPublisher(catalogue, store);
                var replacement = await publisher.PublishAsync(manifest.NewsgroupId, manifest.PreviousPartitionId)
                    .ConfigureAwait(false);
                await File.WriteAllTextAsync(
                    manifest.ResultPath,
                    replacement.PartitionId.ToString(CultureInfo.InvariantCulture)).ConfigureAwait(false);
                return 0;
            }
            catch (Exception ex) when (ex is OverviewDbPlacementException or OverviewStoreException or IOException)
            {
                Console.Error.WriteLine(ex.Message);
                return 1;
            }
            finally
            {
                if (store is not null)
                {
                    await store.DisposeAsync().ConfigureAwait(false);
                }

                await database.DisposeAsync().ConfigureAwait(false);
            }
        }

        private sealed class ReplacementTailManifest
        {
            public int ServerId { get; set; }

            public string DataDirectory { get; set; } = "";

            public ulong NewsgroupId { get; set; }

            public ulong PreviousPartitionId { get; set; }

            public string ResultPath { get; set; } = "";
        }
    }
}

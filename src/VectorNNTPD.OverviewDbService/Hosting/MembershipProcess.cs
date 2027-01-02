using System.Globalization;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Membership;
using VectorNNTPD.OverviewDbService.Placement;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Independent-process membership server used by D5 cross-server tests.
    /// </summary>
    /// <remarks>
    /// The helper opens the live MySQL catalogue, recovers one local store, opens locally owned
    /// locator shards, and serves membership RPC and <c>OVDL</c> UpsertConfirm, LookupMessageId, and ExportMemberships.
    /// It does not start RabbitMQ. Connection strings are read from the environment and never logged.
    /// </remarks>
    internal static class MembershipProcess
    {
        /// <summary>Serves membership lookup, frozen ingest, and locator UpsertConfirm until the process is killed.</summary>
        /// <param name="manifestPath">JSON manifest written by the cross-server test.</param>
        /// <returns>Exit code. The method normally does not return because the test stops the process.</returns>
        internal static async Task<int> RunServeAsync(string manifestPath)
        {
            var json = await File.ReadAllTextAsync(manifestPath).ConfigureAwait(false);
            var manifest = JsonSerializer.Deserialize<MembershipServeManifest>(
                    json,
                    new JsonSerializerOptions { PropertyNameCaseInsensitive = true })
                ?? throw new InvalidOperationException("Membership serve manifest is missing.");
            var connectionString = Environment.GetEnvironmentVariable("ConnectionStrings__NntpDB");
            if (string.IsNullOrWhiteSpace(connectionString))
            {
                connectionString = Environment.GetEnvironmentVariable("VECTORNNTP_NNTPDB_INTEGRATION");
            }

            if (string.IsNullOrWhiteSpace(connectionString))
            {
                Console.Error.WriteLine("Membership serve helper requires a live catalogue connection.");
                return 2;
            }

            var database = new NntpDbService(
                new MySqlNntpDbConnectionFactory(),
                Options.Create(new NntpDbOptions { ConnectionString = connectionString.Trim(), StartupTimeout = TimeSpan.FromSeconds(15) }),
                NullLogger<NntpDbService>.Instance);
            await database.StartAsync(CancellationToken.None).ConfigureAwait(false);
            OverviewStore? store = null;
            LocatorShardHost? locatorHost = null;
            OverviewLocatorListenerService? locatorListener = null;
            OverviewMembershipListenerService? listener = null;
            try
            {
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database, manifest.ServerId);
                await catalogue.VerifySchemaAsync().ConfigureAwait(false);
                var locatorEndpoint = string.IsNullOrWhiteSpace(manifest.LocatorEndpoint)
                    ? "127.0.0.1:" + manifest.LocatorListenPort.ToString(CultureInfo.InvariantCulture)
                    : manifest.LocatorEndpoint;
                await catalogue.EnsureLocalServerAsync(manifest.QueryEndpoint, locatorEndpoint).ConfigureAwait(false);
                store = await OverviewStore.OpenAsync(
                    manifest.DataDirectory,
                    new PartitionOptions
                    {
                        Directory = manifest.DataDirectory,
                        Placement = catalogue,
                        MaxPendingRecords = 1,
                        CommitInterval = TimeSpan.Zero,
                    }).ConfigureAwait(false);
                await store.RecoverExistingPartitionsAsync().ConfigureAwait(false);
                locatorHost = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
                await locatorHost.StartAsync(manifest.DataDirectory, 268_435_456).ConfigureAwait(false);
                var locatorClient = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10));
                var locatorPublisher = new OverviewLocatorPublisher(
                    catalogue,
                    locatorHost,
                    locatorClient,
                    NullLogger.Instance);
                var locatorPort = manifest.LocatorListenPort == 0 ? 11991 : manifest.LocatorListenPort;
                var holder = new OverviewStoreHolder();
                holder.Publish(store);
                locatorListener = new OverviewLocatorListenerService(
                    Options.Create(new OverviewDbOptions
                    {
                        ServerId = manifest.ServerId,
                        QueryEndpoint = manifest.QueryEndpoint,
                        DataDirectory = manifest.DataDirectory,
                        LocatorListenAddress = "127.0.0.1",
                        LocatorListenPort = locatorPort,
                        LocatorAdvertisedAddress = "127.0.0.1",
                        LocatorAdvertisedPort = locatorPort,
                    }),
                    catalogue,
                    locatorHost,
                    NullLogger<OverviewLocatorListenerService>.Instance,
                    holder);
                await locatorListener.StartAsync(CancellationToken.None).ConfigureAwait(false);
                listener = new OverviewMembershipListenerService(
                    Options.Create(new OverviewDbOptions
                    {
                        ServerId = manifest.ServerId,
                        QueryEndpoint = manifest.QueryEndpoint,
                        DataDirectory = manifest.DataDirectory,
                    }),
                    catalogue,
                    holder,
                    locatorPublisher,
                    NullLogger<OverviewMembershipListenerService>.Instance);
                await listener.StartAsync(CancellationToken.None).ConfigureAwait(false);
                await File.WriteAllTextAsync(
                    manifest.ReadyPath,
                    manifest.ServerId.ToString(CultureInfo.InvariantCulture)).ConfigureAwait(false);
                await Task.Delay(Timeout.InfiniteTimeSpan).ConfigureAwait(false);
                return 0;
            }
            finally
            {
                if (listener is not null)
                {
                    await listener.DisposeAsync().ConfigureAwait(false);
                }

                if (locatorListener is not null)
                {
                    await locatorListener.DisposeAsync().ConfigureAwait(false);
                }

                if (locatorHost is not null)
                {
                    await locatorHost.DisposeAsync().ConfigureAwait(false);
                }

                if (store is not null)
                {
                    await store.DisposeAsync().ConfigureAwait(false);
                }

                await database.DisposeAsync().ConfigureAwait(false);
            }
        }

        private sealed class MembershipServeManifest
        {
            public int ServerId { get; set; }

            public string DataDirectory { get; set; } = "";

            public string QueryEndpoint { get; set; } = "";

            public string LocatorEndpoint { get; set; } = "";

            public int LocatorListenPort { get; set; }

            public string ReadyPath { get; set; } = "";
        }
    }
}

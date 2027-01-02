using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Hosting;
using VectorNNTPD.OverviewDbService.Tests.Membership;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class OverviewLocatorMovementLiveTests
    {
        [OverviewDbMySqlFact]
        public async Task SchemaVersionFour_IsRejected()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            await using (var session = await database.OpenAsync())
            {
                await using var command = session.CreateCommand();
                command.CommandText = "UPDATE overviewdb_schema SET schema_version = 4 WHERE schema_name = 'placement'";
                await command.ExecuteNonQueryAsync();
            }

            try
            {
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
                var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(() => catalogue.VerifySchemaAsync());
                Assert.Contains("schema version", error.Message, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                await using var session = await database.OpenAsync();
                await using var restore = session.CreateCommand();
                restore.CommandText = "UPDATE overviewdb_schema SET schema_version = 5 WHERE schema_name = 'placement'";
                await restore.ExecuteNonQueryAsync();
            }
        }

        [OverviewDbMySqlFact]
        public async Task LiveMove_SwitchesOwnerAndPreservesLookup()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(2, 1, 8, startInProcessListeners: false);
            var sourceDir = Path.Combine(harness.Root, "server-1");
            var destDir = Path.Combine(harness.Root, "server-2");
            Directory.CreateDirectory(sourceDir);
            Directory.CreateDirectory(destDir);
            var source = harness.Catalogue(1);
            var dest = harness.Catalogue(2);
            await source.VerifySchemaAsync();
            var sourceHost = new LocatorShardHost(source, NullLogger<LocatorShardHost>.Instance);
            await sourceHost.StartAsync(sourceDir, 268_435_456);
            var destHost = new LocatorShardHost(dest, NullLogger<LocatorShardHost>.Instance);
            await destHost.StartAsync(destDir, 268_435_456);
            var client = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10));
            var sourceMovement = new OverviewLocatorMovement(
                source,
                sourceHost,
                client,
                Options.Create(new OverviewDbOptions { DataDirectory = sourceDir, MaxSegmentBytes = 268_435_456 }),
                NullLogger<OverviewLocatorMovement>.Instance);
            var destMovement = new OverviewLocatorMovement(
                dest,
                destHost,
                client,
                Options.Create(new OverviewDbOptions { DataDirectory = destDir, MaxSegmentBytes = 268_435_456 }),
                NullLogger<OverviewLocatorMovement>.Instance);
            var sourcePort = int.Parse(harness.LocatorEndpoints[1].Split(':')[1], System.Globalization.CultureInfo.InvariantCulture);
            var destPort = int.Parse(harness.LocatorEndpoints[2].Split(':')[1], System.Globalization.CultureInfo.InvariantCulture);
            var sourceListener = CreateListener(1, source, sourceHost, sourceMovement, sourceDir, sourcePort);
            var destListener = CreateListener(2, dest, destHost, destMovement, destDir, destPort);
            try
            {
                await sourceListener.StartAsync(CancellationToken.None);
                await destListener.StartAsync(CancellationToken.None);
                var messageId = "<live-move@example.com>"u8.ToArray();
                var shardId = await source.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId));
                await sourceHost.GetShard(shardId).UpsertAsync(messageId, "alt.test"u8.ToArray(), harness.Groups[0].PartitionId, 4);
                var result = await sourceMovement.MoveAsync(shardId, 2);
                Assert.True(
                    result.Status == OverviewLocatorMoveStatus.Completed,
                    result.Status + " " + result.Phase + " " + result.FailureReason);
                var live = await source.GetLocatorShardAsync(shardId);
                Assert.Equal(2, live.ServerId);
                Assert.Equal(2UL, live.Generation);
                var found = await destHost.GetShard(shardId).LookupAsync(messageId);
                Assert.Single(found);
                Assert.Equal(4UL, found[0].ArticleNumber);
            }
            finally
            {
                await sourceListener.DisposeAsync();
                await destListener.DisposeAsync();
                await sourceMovement.DisposeAsync();
                await destMovement.DisposeAsync();
                await sourceHost.DisposeAsync();
                await destHost.DisposeAsync();
            }
        }

        private static OverviewLocatorListenerService CreateListener(
            int serverId,
            MySqlOverviewDbPlacementCatalogue catalogue,
            LocatorShardHost host,
            OverviewLocatorMovement movement,
            string dataDirectory,
            int port) =>
            new(
                Options.Create(new OverviewDbOptions
                {
                    ServerId = serverId,
                    QueryEndpoint = "127.0.0.1:11990",
                    DataDirectory = dataDirectory,
                    LocatorListenAddress = "127.0.0.1",
                    LocatorListenPort = port,
                    LocatorAdvertisedAddress = "127.0.0.1",
                    LocatorAdvertisedPort = port,
                }),
                catalogue,
                host,
                NullLogger<OverviewLocatorListenerService>.Instance,
                store: null,
                movement);
    }
}

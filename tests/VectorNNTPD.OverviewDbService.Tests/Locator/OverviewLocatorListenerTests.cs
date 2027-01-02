using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Hosting;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    [Collection(SerilogCollection.Name)]
    public sealed class OverviewLocatorListenerTests
    {
        [Fact]
        public async Task Listener_BindsConfiguredAddress_AndServesUpsertConfirm()
        {
            var directory = LocatorTestSupport.CreateDataDirectory();
            var port = OverviewDbHostTestSupport.AllocatePort();
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            await catalogue.EnsureLocalServerAsync("127.0.0.1:11990", "127.0.0.1:" + port.ToString(System.Globalization.CultureInfo.InvariantCulture));
            var host = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
            await host.StartAsync(directory, 256L * 1024 * 1024);
            var options = Options.Create(new OverviewDbOptions
            {
                ServerId = 1,
                QueryEndpoint = "127.0.0.1:11990",
                LocatorListenAddress = "127.0.0.1",
                LocatorListenPort = port,
                LocatorAdvertisedAddress = "127.0.0.1",
                LocatorAdvertisedPort = port,
            });
            var listener = new OverviewLocatorListenerService(
                options,
                catalogue,
                host,
                NullLogger<OverviewLocatorListenerService>.Instance);
            try
            {
                await listener.StartAsync(CancellationToken.None);
                Assert.Equal("127.0.0.1:" + port.ToString(System.Globalization.CultureInfo.InvariantCulture), listener.BoundEndpoint);

                var messageId = "<listener-upsert@example.com>"u8.ToArray();
                var bucketId = LocatorHash.BucketId(messageId);
                var shardId = await catalogue.GetLocatorBucketShardAsync(bucketId);
                var client = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(5));
                var response = await client.CallAsync(
                    listener.BoundEndpoint,
                    OverviewLocatorRpc.EncodeUpsertConfirm(new OverviewLocatorRpcRequest
                    {
                        Operation = OverviewLocatorRpc.OperationUpsertConfirm,
                        ShardId = shardId,
                        ServerId = 1,
                        Generation = 1,
                        BucketId = bucketId,
                        MessageId = messageId,
                        Newsgroup = "alt.test"u8.ToArray(),
                        PartitionId = 21,
                        ArticleNumber = 4,
                    }));
                Assert.Equal((byte)OverviewLocatorRpcStatus.Durable, response.Status);
                Assert.Equal(21UL, response.PartitionId);
                Assert.Equal(4UL, response.ArticleNumber);

                await listener.StopAsync(CancellationToken.None);
            }
            finally
            {
                await listener.DisposeAsync();
                await host.DisposeAsync();
                try
                {
                    Directory.Delete(directory, recursive: true);
                }
                catch (IOException)
                {
                }
            }
        }

        [Fact]
        public async Task Host_RegistersAdvertisedEndpoint_AndStartsListener()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(directory);
                await host.StartAsync(TestContext.Current.CancellationToken);
                var options = host.Services.GetRequiredService<Microsoft.Extensions.Options.IOptions<OverviewDbOptions>>().Value;
                var catalogue = host.Services.GetRequiredService<IOverviewDbPlacementCatalogue>();
                var server = await catalogue.GetServerAsync(1);
                Assert.Equal(
                    OverviewDbOptionsValidator.FormatEndpoint(options.LocatorAdvertisedAddress, options.LocatorAdvertisedPort),
                    server.LocatorEndpoint);
                Assert.NotEqual(options.QueryEndpoint, server.LocatorEndpoint);

                var messageId = "<host-locator@example.com>"u8.ToArray();
                var bucketId = LocatorHash.BucketId(messageId);
                var shardId = await catalogue.GetLocatorBucketShardAsync(bucketId);
                var client = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(5));
                var response = await client.CallAsync(
                    server.LocatorEndpoint!,
                    OverviewLocatorRpc.EncodeUpsertConfirm(new OverviewLocatorRpcRequest
                    {
                        Operation = OverviewLocatorRpc.OperationUpsertConfirm,
                        ShardId = shardId,
                        ServerId = 1,
                        Generation = 1,
                        BucketId = bucketId,
                        MessageId = messageId,
                        Newsgroup = "alt.test"u8.ToArray(),
                        PartitionId = 9,
                        ArticleNumber = 3,
                    }),
                    TestContext.Current.CancellationToken);
                Assert.True(
                    response.Status is (byte)OverviewLocatorRpcStatus.Durable or (byte)OverviewLocatorRpcStatus.AlreadyPresent);

                var shards = host.Services.GetRequiredService<LocatorShardHost>();
                Assert.Equal(OverviewDbPlacementLimits.InitialLocatorShardCount, shards.OpenedCount);
                await host.StopAsync(TestContext.Current.CancellationToken);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }
    }
}

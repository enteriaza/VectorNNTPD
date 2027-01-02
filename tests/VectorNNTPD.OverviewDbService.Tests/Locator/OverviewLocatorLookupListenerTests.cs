using System.Net.Sockets;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Tests.Hosting;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class OverviewLocatorLookupListenerTests
    {
        [Fact]
        public async Task Listener_ServesLookup_AndDoesNotTreatTransportFailureAsNotFound()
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
                var messageId = "<listener-lookup@example.com>"u8.ToArray();
                var bucketId = LocatorHash.BucketId(messageId);
                var shardId = await catalogue.GetLocatorBucketShardAsync(bucketId);
                var receiver = new OverviewLocatorReceiver(catalogue, host, NullLogger.Instance);
                Assert.Equal(
                    (byte)OverviewLocatorRpcStatus.Durable,
                    (await receiver.HandleAsync(
                        new OverviewLocatorRpcRequest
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
                        },
                        CancellationToken.None)).Status);

                var client = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(5));
                var found = await client.CallLookupAsync(
                    listener.BoundEndpoint,
                    OverviewLocatorRpc.EncodeLookup(new OverviewLocatorLookupRequest
                    {
                        Operation = OverviewLocatorRpc.OperationLookupMessageId,
                        ShardId = shardId,
                        ServerId = 1,
                        Generation = 1,
                        BucketId = bucketId,
                        MessageId = messageId,
                    }));
                Assert.Equal((byte)OverviewLocatorRpcStatus.Found, found.Status);
                Assert.Equal(4UL, Assert.Single(found.Memberships).ArticleNumber);

                var missingId = "<listener-missing@example.com>"u8.ToArray();
                var missingBucket = LocatorHash.BucketId(missingId);
                var missingShard = await catalogue.GetLocatorBucketShardAsync(missingBucket);
                var missing = await client.CallLookupAsync(
                    listener.BoundEndpoint,
                    OverviewLocatorRpc.EncodeLookup(new OverviewLocatorLookupRequest
                    {
                        Operation = OverviewLocatorRpc.OperationLookupMessageId,
                        ShardId = missingShard,
                        ServerId = 1,
                        Generation = 1,
                        BucketId = missingBucket,
                        MessageId = missingId,
                    }));
                Assert.Equal((byte)OverviewLocatorRpcStatus.NotFound, missing.Status);

                await listener.StopAsync(CancellationToken.None);
                var error = await Assert.ThrowsAnyAsync<Exception>(
                    () => client.CallLookupAsync(
                        listener.BoundEndpoint,
                        OverviewLocatorRpc.EncodeLookup(new OverviewLocatorLookupRequest
                        {
                            Operation = OverviewLocatorRpc.OperationLookupMessageId,
                            ShardId = shardId,
                            ServerId = 1,
                            Generation = 1,
                            BucketId = bucketId,
                            MessageId = messageId,
                        })));
                Assert.True(error is IOException or SocketException or ObjectDisposedException);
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
        public async Task MalformedLookup_DoesNotCrashListener()
        {
            var directory = LocatorTestSupport.CreateDataDirectory();
            var port = OverviewDbHostTestSupport.AllocatePort();
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            await catalogue.EnsureLocalServerAsync("127.0.0.1:11990", "127.0.0.1:" + port.ToString(System.Globalization.CultureInfo.InvariantCulture));
            var host = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
            await host.StartAsync(directory, 256L * 1024 * 1024);
            var listener = new OverviewLocatorListenerService(
                Options.Create(new OverviewDbOptions
                {
                    ServerId = 1,
                    QueryEndpoint = "127.0.0.1:11990",
                    LocatorListenAddress = "127.0.0.1",
                    LocatorListenPort = port,
                    LocatorAdvertisedAddress = "127.0.0.1",
                    LocatorAdvertisedPort = port,
                }),
                catalogue,
                host,
                NullLogger<OverviewLocatorListenerService>.Instance);
            try
            {
                await listener.StartAsync(CancellationToken.None);
                using var client = new TcpClient();
                await client.ConnectAsync(System.Net.IPAddress.Loopback, port);
                await using var stream = client.GetStream();
                var malformed = OverviewLocatorRpc.EncodeLookup(new OverviewLocatorLookupRequest
                {
                    Operation = OverviewLocatorRpc.OperationLookupMessageId,
                    ShardId = 1,
                    ServerId = 1,
                    Generation = 1,
                    BucketId = 0,
                    MessageId = "<bad@example.com>"u8.ToArray(),
                });
                malformed[0] ^= 0xFF;
                await OverviewLocatorRpc.WriteFrameAsync(stream, malformed, CancellationToken.None);
                var payload = await OverviewLocatorRpc.ReadFrameAsync(stream, CancellationToken.None);
                var response = OverviewLocatorRpc.DecodeResponse(payload);
                Assert.Equal((byte)OverviewLocatorRpcStatus.InvalidRequest, response.Status);

                var messageId = "<after-malformed@example.com>"u8.ToArray();
                var bucketId = LocatorHash.BucketId(messageId);
                var shardId = await catalogue.GetLocatorBucketShardAsync(bucketId);
                var lookup = await new OverviewLocatorRpcClient(TimeSpan.FromSeconds(5)).CallLookupAsync(
                    listener.BoundEndpoint,
                    OverviewLocatorRpc.EncodeLookup(new OverviewLocatorLookupRequest
                    {
                        Operation = OverviewLocatorRpc.OperationLookupMessageId,
                        ShardId = shardId,
                        ServerId = 1,
                        Generation = 1,
                        BucketId = bucketId,
                        MessageId = messageId,
                    }));
                Assert.Equal((byte)OverviewLocatorRpcStatus.NotFound, lookup.Status);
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
    }
}

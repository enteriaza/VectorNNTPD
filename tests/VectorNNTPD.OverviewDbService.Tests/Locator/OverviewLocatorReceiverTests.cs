using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class OverviewLocatorReceiverTests
    {
        [Fact]
        public async Task NewReference_IsDurable()
        {
            await using var harness = await ReceiverHarness.CreateAsync();
            var response = await harness.Receiver.HandleAsync(harness.Request("<new@example.com>", 21, 4), CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.Durable, response.Status);
            var found = await harness.Host.GetShard(harness.ShardId).LookupAsync("<new@example.com>"u8.ToArray());
            Assert.Single(found);
        }

        [Fact]
        public async Task IdenticalRetry_ReturnsAlreadyPresent()
        {
            await using var harness = await ReceiverHarness.CreateAsync();
            var request = harness.Request("<retry@example.com>", 21, 4);
            Assert.Equal((byte)OverviewLocatorRpcStatus.Durable, (await harness.Receiver.HandleAsync(request, CancellationToken.None)).Status);
            Assert.Equal((byte)OverviewLocatorRpcStatus.AlreadyPresent, (await harness.Receiver.HandleAsync(request, CancellationToken.None)).Status);
        }

        [Fact]
        public async Task ConflictingAssignment_IsRejectedAndPreserved()
        {
            await using var harness = await ReceiverHarness.CreateAsync();
            var first = harness.Request("<conflict@example.com>", 21, 4);
            Assert.Equal((byte)OverviewLocatorRpcStatus.Durable, (await harness.Receiver.HandleAsync(first, CancellationToken.None)).Status);
            var conflict = harness.Request("<conflict@example.com>", 22, 9);
            var response = await harness.Receiver.HandleAsync(conflict, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.Conflict, response.Status);
            var found = await harness.Host.GetShard(harness.ShardId).LookupAsync("<conflict@example.com>"u8.ToArray());
            Assert.Equal(21UL, Assert.Single(found).PartitionId);
            Assert.Equal(4UL, found[0].ArticleNumber);
        }

        [Fact]
        public async Task WrongOwner_IsRejected()
        {
            await using var harness = await ReceiverHarness.CreateAsync();
            var other = harness.Catalogue.ForServer(2);
            var receiver = new OverviewLocatorReceiver(other, harness.Host, NullLogger.Instance);
            var response = await receiver.HandleAsync(harness.Request("<owner@example.com>", 21, 4), CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.OwnershipMismatch, response.Status);
        }

        [Fact]
        public async Task AdvisoryGeneration_IsNotAuthority()
        {
            await using var harness = await ReceiverHarness.CreateAsync();
            var request = harness.Request("<advisory@example.com>", 21, 4, generation: 99);
            var response = await harness.Receiver.HandleAsync(request, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.Durable, response.Status);
        }

        [Fact]
        public async Task NonWritableShard_IsRejected()
        {
            await using var harness = await ReceiverHarness.CreateAsync();
            var request = harness.Request("<quiesce@example.com>", 21, 4);
            var live = await harness.Catalogue.GetLocatorShardAsync(request.ShardId);
            harness.Catalogue.ReplaceShard(live with { State = OverviewDbLocatorShardState.Quiescing });
            var response = await harness.Receiver.HandleAsync(request, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.ShardNotWritable, response.Status);
        }

        [Fact]
        public async Task BucketMismatch_IsRejected()
        {
            await using var harness = await ReceiverHarness.CreateAsync();
            var request = harness.Request("<bucket@example.com>", 21, 4);
            var mismatched = new OverviewLocatorRpcRequest
            {
                Operation = request.Operation,
                ShardId = request.ShardId == 1 ? 2UL : 1UL,
                ServerId = request.ServerId,
                Generation = request.Generation,
                BucketId = request.BucketId,
                MessageId = request.MessageId,
                Newsgroup = request.Newsgroup,
                PartitionId = request.PartitionId,
                ArticleNumber = request.ArticleNumber,
            };
            var response = await harness.Receiver.HandleAsync(mismatched, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.BucketMismatch, response.Status);
        }

        [Fact]
        public async Task CatalogueFailure_FailsClosed()
        {
            await using var harness = await ReceiverHarness.CreateAsync();
            var request = harness.Request("<cat@example.com>", 21, 4);
            harness.Catalogue.Unavailable = true;
            var response = await harness.Receiver.HandleAsync(request, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.CatalogueUnavailable, response.Status);
        }

        [Fact]
        public async Task GenerationChange_IsRejected()
        {
            await using var harness = await ReceiverHarness.CreateAsync();
            var request = harness.Request("<gen@example.com>", 21, 4);
            var live = await harness.Catalogue.GetLocatorShardAsync(request.ShardId);
            harness.Catalogue.ReplaceShard(live with { Generation = live.Generation + 1 });
            var response = await harness.Receiver.HandleAsync(request, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.GenerationMismatch, response.Status);
        }

        [Fact]
        public async Task FenceLostDuringDurableAppend_FailsClosed_AndRetryIsAlreadyPresent()
        {
            await using var harness = await ReceiverHarness.CreateAsync();
            var request = harness.Request("<fence@example.com>", 21, 4);
            harness.Catalogue.ShardConfirmHeldCount = 0;
            harness.Catalogue.FailShardConfirmHeldOnCount = 3;
            var failed = await harness.Receiver.HandleAsync(request, CancellationToken.None);
            Assert.NotEqual((byte)OverviewLocatorRpcStatus.Durable, failed.Status);
            Assert.NotEqual((byte)OverviewLocatorRpcStatus.AlreadyPresent, failed.Status);

            var found = await harness.Host.GetShard(request.ShardId).LookupAsync(request.MessageId);
            Assert.Equal(4UL, Assert.Single(found).ArticleNumber);

            var retry = await harness.Receiver.HandleAsync(request, CancellationToken.None);
            Assert.NotEqual((byte)OverviewLocatorRpcStatus.Durable, retry.Status);
            Assert.NotEqual((byte)OverviewLocatorRpcStatus.AlreadyPresent, retry.Status);
            var preserved = await harness.Host.GetShard(request.ShardId).LookupAsync(request.MessageId);
            Assert.Equal(4UL, Assert.Single(preserved).ArticleNumber);
        }
    }

    internal sealed class ReceiverHarness : IAsyncDisposable
    {
        private ReceiverHarness(
            string directory,
            InMemoryOverviewDbPlacementCatalogue catalogue,
            LocatorShardHost host,
            OverviewLocatorReceiver receiver)
        {
            Directory = directory;
            Catalogue = catalogue;
            Host = host;
            Receiver = receiver;
        }

        public string Directory { get; }

        public InMemoryOverviewDbPlacementCatalogue Catalogue { get; }

        public LocatorShardHost Host { get; }

        public OverviewLocatorReceiver Receiver { get; }

        public ulong ShardId { get; private set; }

        public static async Task<ReceiverHarness> CreateAsync()
        {
            var directory = LocatorTestSupport.CreateDataDirectory();
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            await catalogue.EnsureLocalServerAsync("127.0.0.1:11990", "127.0.0.1:11991");
            var host = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
            await host.StartAsync(directory, 256L * 1024 * 1024);
            var harness = new ReceiverHarness(
                directory,
                catalogue,
                host,
                new OverviewLocatorReceiver(catalogue, host, NullLogger.Instance));
            harness.ShardId = await catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId("<new@example.com>"u8));
            return harness;
        }

        public OverviewLocatorRpcRequest Request(string messageId, ulong partitionId, ulong articleNumber, ulong generation = 1)
        {
            var octets = System.Text.Encoding.ASCII.GetBytes(messageId);
            var bucketId = LocatorHash.BucketId(octets);
            var shardId = Catalogue.GetLocatorBucketShardAsync(bucketId).GetAwaiter().GetResult();
            ShardId = shardId;
            return new OverviewLocatorRpcRequest
            {
                Operation = OverviewLocatorRpc.OperationUpsertConfirm,
                ShardId = shardId,
                ServerId = 1,
                Generation = generation,
                BucketId = bucketId,
                MessageId = octets,
                Newsgroup = "alt.test"u8.ToArray(),
                PartitionId = partitionId,
                ArticleNumber = articleNumber,
            };
        }

        public async ValueTask DisposeAsync()
        {
            await Host.DisposeAsync();
            try
            {
                System.IO.Directory.Delete(Directory, recursive: true);
            }
            catch (IOException)
            {
            }
        }
    }
}

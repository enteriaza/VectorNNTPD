using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class OverviewLocatorLookupReceiverTests
    {
        [Fact]
        public async Task Lookup_ReturnsEveryExactMembership()
        {
            await using var harness = await LookupReceiverHarness.CreateAsync();
            await harness.UpsertAsync("<multi@example.com>", "alt.test", 21, 4);
            await harness.UpsertAsync("<multi@example.com>", "alt.binaries", 22, 8);
            var response = await harness.Receiver.HandleLookupAsync(harness.LookupRequest("<multi@example.com>"), CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.Found, response.Status);
            Assert.Equal(2, response.Memberships.Length);
            Assert.True(response.MessageId.AsSpan().SequenceEqual("<multi@example.com>"u8));
            Assert.True(response.Memberships[0].Newsgroup.AsSpan().SequenceEqual("alt.binaries"u8));
            Assert.True(response.Memberships[1].Newsgroup.AsSpan().SequenceEqual("alt.test"u8));
        }

        [Fact]
        public async Task MissingMessageId_OnOpenShard_IsNotFound()
        {
            await using var harness = await LookupReceiverHarness.CreateAsync();
            var response = await harness.Receiver.HandleLookupAsync(harness.LookupRequest("<missing@example.com>"), CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.NotFound, response.Status);
            Assert.Empty(response.Memberships);
        }

        [Fact]
        public async Task WrongOwner_IsRejected()
        {
            await using var harness = await LookupReceiverHarness.CreateAsync();
            var other = harness.Catalogue.ForServer(2);
            var receiver = new OverviewLocatorReceiver(other, harness.Host, NullLogger.Instance);
            var response = await receiver.HandleLookupAsync(harness.LookupRequest("<owner@example.com>"), CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.OwnershipMismatch, response.Status);
        }

        [Fact]
        public async Task UnavailableAndRebuilding_FailClosed()
        {
            await using var harness = await LookupReceiverHarness.CreateAsync();
            var request = harness.LookupRequest("<state@example.com>");
            var live = await harness.Catalogue.GetLocatorShardAsync(request.ShardId);
            harness.Catalogue.ReplaceShard(live with { State = OverviewDbLocatorShardState.Unavailable });
            var unavailable = await harness.Receiver.HandleLookupAsync(request, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.ShardNotReadable, unavailable.Status);
            harness.Catalogue.ReplaceShard(live with { State = OverviewDbLocatorShardState.Rebuilding });
            var rebuilding = await harness.Receiver.HandleLookupAsync(request, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.ShardNotReadable, rebuilding.Status);
        }

        [Fact]
        public async Task Quiescing_CanReturnHits_ButDoesNotConfirmAbsence()
        {
            await using var harness = await LookupReceiverHarness.CreateAsync();
            await harness.UpsertAsync("<quiesce-hit@example.com>", "alt.test", 21, 4);
            var request = harness.LookupRequest("<quiesce-hit@example.com>");
            var live = await harness.Catalogue.GetLocatorShardAsync(request.ShardId);
            harness.Catalogue.ReplaceShard(live with { State = OverviewDbLocatorShardState.Quiescing });
            var hit = await harness.Receiver.HandleLookupAsync(request, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.Found, hit.Status);
            var missId = LookupReceiverHarness.FindSameShardMessageId("<quiesce-hit@example.com>", request.ShardId, harness.Catalogue);
            var missRequest = harness.LookupRequest(missId);
            harness.Catalogue.ReplaceShard(live with { State = OverviewDbLocatorShardState.Quiescing });
            var miss = await harness.Receiver.HandleLookupAsync(missRequest, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.Indeterminate, miss.Status);
            Assert.NotEqual((byte)OverviewLocatorRpcStatus.NotFound, miss.Status);
        }

        [Fact]
        public async Task BucketMismatch_IsRejected()
        {
            await using var harness = await LookupReceiverHarness.CreateAsync();
            var request = harness.LookupRequest("<bucket@example.com>");
            var mismatched = new OverviewLocatorLookupRequest
            {
                Operation = request.Operation,
                ShardId = request.ShardId,
                ServerId = request.ServerId,
                Generation = request.Generation,
                BucketId = (ushort)(request.BucketId == 0 ? 1 : 0),
                MessageId = request.MessageId,
            };
            var response = await harness.Receiver.HandleLookupAsync(mismatched, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.BucketMismatch, response.Status);
        }

        [Fact]
        public async Task CatalogueFailure_IsNotNotFound()
        {
            await using var harness = await LookupReceiverHarness.CreateAsync();
            var request = harness.LookupRequest("<cat@example.com>");
            harness.Catalogue.Unavailable = true;
            var response = await harness.Receiver.HandleLookupAsync(request, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.CatalogueUnavailable, response.Status);
            Assert.NotEqual((byte)OverviewLocatorRpcStatus.NotFound, response.Status);
        }

        [Fact]
        public async Task GenerationMismatch_FailsClosed()
        {
            await using var harness = await LookupReceiverHarness.CreateAsync();
            var request = harness.LookupRequest("<gen@example.com>");
            var live = await harness.Catalogue.GetLocatorShardAsync(request.ShardId);
            harness.Catalogue.ReplaceShard(live with { Generation = live.Generation + 1 });
            var response = await harness.Receiver.HandleLookupAsync(request, CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.GenerationMismatch, response.Status);
        }
    }

    internal sealed class LookupReceiverHarness : IAsyncDisposable
    {
        private LookupReceiverHarness(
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

        public static async Task<LookupReceiverHarness> CreateAsync()
        {
            var directory = LocatorTestSupport.CreateDataDirectory();
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            await catalogue.EnsureLocalServerAsync("127.0.0.1:11990", "127.0.0.1:11991");
            var host = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
            await host.StartAsync(directory, 256L * 1024 * 1024);
            return new LookupReceiverHarness(
                directory,
                catalogue,
                host,
                new OverviewLocatorReceiver(catalogue, host, NullLogger.Instance));
        }

        public async Task UpsertAsync(string messageId, string group, ulong partitionId, ulong articleNumber)
        {
            var octets = System.Text.Encoding.ASCII.GetBytes(messageId);
            var bucketId = LocatorHash.BucketId(octets);
            var shardId = await Catalogue.GetLocatorBucketShardAsync(bucketId);
            var response = await Receiver.HandleAsync(
                new OverviewLocatorRpcRequest
                {
                    Operation = OverviewLocatorRpc.OperationUpsertConfirm,
                    ShardId = shardId,
                    ServerId = 1,
                    Generation = 1,
                    BucketId = bucketId,
                    MessageId = octets,
                    Newsgroup = System.Text.Encoding.ASCII.GetBytes(group),
                    PartitionId = partitionId,
                    ArticleNumber = articleNumber,
                },
                CancellationToken.None);
            Assert.Equal((byte)OverviewLocatorRpcStatus.Durable, response.Status);
        }

        public static string FindSameShardMessageId(string existing, ulong shardId, InMemoryOverviewDbPlacementCatalogue catalogue)
        {
            for (var i = 0; i < 10_000; i++)
            {
                var candidate = "<quiesce-miss-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture) + "@example.com>";
                var octets = System.Text.Encoding.ASCII.GetBytes(candidate);
                var mapped = catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(octets)).GetAwaiter().GetResult();
                if (mapped == shardId && !string.Equals(candidate, existing, StringComparison.Ordinal))
                {
                    return candidate;
                }
            }

            throw new InvalidOperationException("Could not find a second Message-ID on the same shard.");
        }

        public OverviewLocatorLookupRequest LookupRequest(string messageId)
        {
            var octets = System.Text.Encoding.ASCII.GetBytes(messageId);
            var bucketId = LocatorHash.BucketId(octets);
            var shardId = Catalogue.GetLocatorBucketShardAsync(bucketId).GetAwaiter().GetResult();
            return new OverviewLocatorLookupRequest
            {
                Operation = OverviewLocatorRpc.OperationLookupMessageId,
                ShardId = shardId,
                ServerId = 1,
                Generation = 1,
                BucketId = bucketId,
                MessageId = octets,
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

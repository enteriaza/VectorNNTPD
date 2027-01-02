using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorFencedConcurrencyTests
    {
        [Fact]
        public async Task FencedBatchUpserts_ShareOneDurableBoundary()
        {
            await using var harness = await FencedConcurrencyHarness.CreateAsync();
            var first = LocatorTestSupport.MessageId("batch-a");
            var second = LocatorTestSupport.MessageId("batch-b");
            var shardId = harness.Shard.ShardId;
            for (var i = 0; (ulong)(LocatorHash.BucketId(first) / 256) + 1UL != shardId && i < 10_000; i++)
            {
                first = LocatorTestSupport.MessageId("batch-a-" + i);
            }

            for (var i = 0; ((ulong)(LocatorHash.BucketId(second) / 256) + 1UL != shardId || second.AsSpan().SequenceEqual(first)) && i < 10_000; i++)
            {
                second = LocatorTestSupport.MessageId("batch-b-" + i);
            }
            var statuses = await harness.Shard.UpsertBatchAsync(
                [first, second],
                [LocatorTestSupport.Group("alt.test"), LocatorTestSupport.Group("alt.test")],
                [3UL, 3UL],
                [10UL, 11UL]);
            Assert.Equal(2, statuses.Length);
            Assert.All(statuses, status => Assert.Equal(LocatorUpsertStatus.Inserted, status));
            Assert.Single(await harness.Shard.LookupAsync(first));
            Assert.Single(await harness.Shard.LookupAsync(second));
        }

        [Fact]
        public async Task ConcurrentFencedIdenticalUpserts_ProduceOneDurableMembership()
        {
            await using var harness = await FencedConcurrencyHarness.CreateAsync();
            var first = harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10);
            var second = harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10);
            var results = await Task.WhenAll(first, second);
            Assert.Contains(LocatorUpsertStatus.Inserted, results);
            Assert.Contains(LocatorUpsertStatus.AlreadyPresent, results);
            Assert.Single(await harness.Shard.LookupAsync(harness.MessageId));
        }

        [Fact]
        public async Task ConcurrentFencedConflictingUpserts_FailClosedWithoutOverwrite()
        {
            await using var harness = await FencedConcurrencyHarness.CreateAsync();
            var first = ObserveAsync(harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            var second = ObserveAsync(harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 11));
            var outcomes = await Task.WhenAll(first, second);
            Assert.Contains(LocatorUpsertStatus.Inserted, outcomes.Where(static status => status is not null).Select(static status => status!.Value));
            Assert.Contains(null, outcomes);
            var found = Assert.Single(await harness.Shard.LookupAsync(harness.MessageId));
            Assert.True(found.ArticleNumber is 10UL or 11UL);
        }

        [Fact]
        public async Task LookupDuringQuiesce_RemainsServingAndDoesNotInventAbsence()
        {
            await using var harness = await FencedConcurrencyHarness.CreateAsync();
            Assert.Equal(
                LocatorUpsertStatus.Inserted,
                await harness.Shard.UpsertAsync(harness.MessageId, LocatorTestSupport.Group("alt.test"), 3, 10));
            var lookupStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseLookup = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var lookup = Task.Run(async () =>
            {
                lookupStarted.SetResult();
                await releaseLookup.Task;
                return await harness.Shard.LookupAsync(harness.MessageId);
            });
            await lookupStarted.Task;
            var quiesce = harness.Shard.QuiesceWritesAsync();
            releaseLookup.SetResult();
            await quiesce;
            var found = await lookup;
            Assert.Single(found);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.Shard.UpsertAsync(LocatorTestSupport.MessageId("after-quiesce"), LocatorTestSupport.Group("alt.test"), 3, 12));
            Assert.Contains("unavailable for writes", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Single(await harness.Shard.LookupAsync(harness.MessageId));
        }

        private static async Task<LocatorUpsertStatus?> ObserveAsync(Task<LocatorUpsertStatus> upsert)
        {
            try
            {
                return await upsert;
            }
            catch (Exception ex) when (ex is LocatorShardException or OverviewDbPlacementException)
            {
                return null;
            }
        }

        private sealed class FencedConcurrencyHarness : IAsyncDisposable
        {
            private FencedConcurrencyHarness(
                string dataDirectory,
                LocatorFencedShard shard,
                byte[] messageId)
            {
                DataDirectory = dataDirectory;
                Shard = shard;
                MessageId = messageId;
            }

            public string DataDirectory { get; }

            public LocatorFencedShard Shard { get; }

            public byte[] MessageId { get; }

            public static async Task<FencedConcurrencyHarness> CreateAsync()
            {
                var dataDirectory = LocatorTestSupport.CreateDataDirectory();
                var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
                var messageId = LocatorTestSupport.MessageId("stage8-fence");
                var shardId = await catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId));
                var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, shardId));
                await catalogue.MarkLocatorShardStoreInitializedAsync(shardId, 1);
                return new FencedConcurrencyHarness(
                    dataDirectory,
                    new LocatorFencedShard(catalogue, store, 1),
                    messageId);
            }

            public async ValueTask DisposeAsync()
            {
                await Shard.DisposeAsync();
                Directory.Delete(DataDirectory, recursive: true);
            }
        }
    }
}

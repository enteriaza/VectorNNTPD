using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    [Collection(SerilogCollection.Name)]
    public sealed class OverviewLocatorRebuildCrashTests
    {
        [Theory]
        [InlineData((int)LocatorRebuildCheckpoint.BeforeStagingCreated)]
        [InlineData((int)LocatorRebuildCheckpoint.DuringSegmentCreation)]
        [InlineData((int)LocatorRebuildCheckpoint.DuringFrameAppend)]
        [InlineData((int)LocatorRebuildCheckpoint.AfterAppendBeforeFlush)]
        [InlineData((int)LocatorRebuildCheckpoint.AfterFlushBeforeInventoryComplete)]
        [InlineData((int)LocatorRebuildCheckpoint.AfterInventoryBeforeValidation)]
        [InlineData((int)LocatorRebuildCheckpoint.AfterValidationBeforePublication)]
        [InlineData((int)LocatorRebuildCheckpoint.DuringStoragePublication)]
        [InlineData((int)LocatorRebuildCheckpoint.AfterPublicationBeforeOpen)]
        [InlineData((int)LocatorRebuildCheckpoint.AfterOpenBeforeSuccess)]
        public async Task InterruptedRebuild_RemainsUnavailableUntilRetry(int checkpointValue)
        {
            var checkpoint = (LocatorRebuildCheckpoint)checkpointValue;
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-crash@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-crash@example.com>");
            harness.Rebuild.Observer = new CheckpointObserver(checkpoint);
            var interrupted = await harness.Rebuild.RebuildAsync(shardId);
            Assert.NotEqual(OverviewLocatorRebuildStatus.Completed, interrupted.Status);
            var state = (await harness.Catalogue.GetLocatorShardAsync(shardId)).State;
            Assert.NotEqual(OverviewDbLocatorShardState.Open, state);

            var lookup = await harness.Lookup.LookupAsync("<rebuild-crash@example.com>"u8.ToArray());
            if (state != OverviewDbLocatorShardState.Open)
            {
                Assert.NotEqual(OverviewMessageIdLookupStatus.NotFound, lookup.Status);
            }

            harness.Rebuild.Observer = null;
            var retry = await harness.Rebuild.RebuildAsync(shardId);
            Assert.Equal(OverviewLocatorRebuildStatus.Completed, retry.Status);
            var restored = await harness.Lookup.LookupAsync("<rebuild-crash@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.Found, restored.Status);
        }

        [Fact]
        public async Task StagingFiles_AreNotTreatedAsCompletedRebuild()
        {
            await using var harness = await OverviewLocatorRebuildHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            await harness.PublishAsync("<rebuild-staging@example.com>", "alt.test", 21, 1);
            var shardId = await harness.ShardForAsync("<rebuild-staging@example.com>");
            harness.Rebuild.Observer = new CheckpointObserver(LocatorRebuildCheckpoint.AfterValidationBeforePublication);
            var interrupted = await harness.Rebuild.RebuildAsync(shardId);
            Assert.NotEqual(OverviewLocatorRebuildStatus.Completed, interrupted.Status);
            var staging = Path.Combine(harness.Directory, "locator-rebuild", $"{shardId:x16}");
            Assert.True(Directory.Exists(staging));
            Assert.NotEqual(OverviewDbLocatorShardState.Open, (await harness.Catalogue.GetLocatorShardAsync(shardId)).State);
        }
    }
}

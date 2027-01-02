using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorShardDirectoryTests
    {
        [Fact]
        public async Task InvalidOvllNameWithMissingSidecar_FailsClosedAndDoesNotCreateAnEmptyReplacement()
        {
            var dataDirectory = await WriteOneMembershipAsync();
            var shardDirectory = LocatorTestSupport.ShardDirectory(dataDirectory);
            File.Delete(Path.Combine(shardDirectory, LocatorShardStateCodec.FileName));
            var original = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var invalid = Path.Combine(Path.GetDirectoryName(original)!, "shard.ovll");
            File.Move(original, invalid);
            var originalBytes = await File.ReadAllBytesAsync(invalid, TestContext.Current.CancellationToken);
            var snapshot = LocatorTestSupport.SnapshotTree(shardDirectory);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("unrecognised", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(originalBytes, await File.ReadAllBytesAsync(invalid, TestContext.Current.CancellationToken));
            Assert.False(File.Exists(Path.Combine(shardDirectory, "log", LocatorSegmentRecovery.FileName(1))));
            Assert.False(File.Exists(Path.Combine(shardDirectory, LocatorShardStateCodec.FileName)));
            LocatorTestSupport.AssertTreeUnchanged(shardDirectory, snapshot);
            LocatorTestSupport.AssertSegmentHandlesReleased(dataDirectory);
        }

        [Fact]
        public async Task InvalidOvllNameWithWatermarkZero_FailsClosedAndLeavesOriginalFilesUnchanged()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using (await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)))
            {
            }

            var shardDirectory = LocatorTestSupport.ShardDirectory(dataDirectory);
            var sidecar = LocatorShardStateCodec.Decode(await File.ReadAllBytesAsync(Path.Combine(shardDirectory, LocatorShardStateCodec.FileName), TestContext.Current.CancellationToken));
            Assert.Equal(0UL, sidecar.LastCommittedLogSeq);
            var recognised = Path.Combine(shardDirectory, "log", LocatorSegmentRecovery.FileName(1));
            var invalid = Path.Combine(shardDirectory, "log", "not-a-segment.ovll");
            File.Copy(recognised, invalid);
            var snapshot = LocatorTestSupport.SnapshotTree(shardDirectory);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("unrecognised", error.Message, StringComparison.OrdinalIgnoreCase);
            LocatorTestSupport.AssertTreeUnchanged(shardDirectory, snapshot);
            Assert.True(File.Exists(recognised));
        }

        [Fact]
        public async Task ValidSegmentBesideInvalidlyNamedSegment_FailsClosedWithoutReplacement()
        {
            var dataDirectory = await WriteOneMembershipAsync();
            var shardDirectory = LocatorTestSupport.ShardDirectory(dataDirectory);
            var valid = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var invalid = Path.Combine(Path.GetDirectoryName(valid)!, "0001.ovll");
            File.Copy(valid, invalid);
            var snapshot = LocatorTestSupport.SnapshotTree(shardDirectory);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("unrecognised", error.Message, StringComparison.OrdinalIgnoreCase);
            LocatorTestSupport.AssertTreeUnchanged(shardDirectory, snapshot);
            Assert.Equal(2, Directory.GetFiles(Path.Combine(shardDirectory, "log")).Length);
        }

        [Fact]
        public async Task UnexpectedLogDirectoryFile_FailsClosedAndLeavesOriginalFilesUnchanged()
        {
            var dataDirectory = await WriteOneMembershipAsync();
            var shardDirectory = LocatorTestSupport.ShardDirectory(dataDirectory);
            var unexpected = Path.Combine(shardDirectory, "log", "notes.txt");
            await File.WriteAllBytesAsync(unexpected, [9, 8, 7], TestContext.Current.CancellationToken);
            var snapshot = LocatorTestSupport.SnapshotTree(shardDirectory);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("unrecognised", error.Message, StringComparison.OrdinalIgnoreCase);
            LocatorTestSupport.AssertTreeUnchanged(shardDirectory, snapshot);

            var second = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("unrecognised", second.Message, StringComparison.OrdinalIgnoreCase);
            LocatorTestSupport.AssertTreeUnchanged(shardDirectory, snapshot);
            LocatorTestSupport.AssertSegmentHandlesReleased(dataDirectory);
        }

        private static async Task<string> WriteOneMembershipAsync()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            await store.UpsertAsync(LocatorTestSupport.MessageId("dir"), LocatorTestSupport.Group("alt.test"), 3, 10);
            return dataDirectory;
        }
    }
}

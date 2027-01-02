using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorShardSidecarTests
    {
        [Fact]
        public async Task MissingSidecarWithValidLog_RebuildsWatermarkFromTheLog()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var shardDirectory = LocatorTestSupport.ShardDirectory(dataDirectory);
            File.Delete(Path.Combine(shardDirectory, LocatorShardStateCodec.FileName));

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(2, reopened.MembershipCount);
            Assert.Single(reopened.Lookup(LocatorTestSupport.MessageId("one")));
            var sidecar = LocatorShardStateCodec.Decode(await File.ReadAllBytesAsync(Path.Combine(shardDirectory, LocatorShardStateCodec.FileName), TestContext.Current.CancellationToken));
            Assert.Equal(2UL, sidecar.LastCommittedLogSeq);
        }

        [Fact]
        public async Task TruncatedSidecar_FailsClosedWithoutModifyingTheLog()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var shardDirectory = LocatorTestSupport.ShardDirectory(dataDirectory);
            var sidecarPath = Path.Combine(shardDirectory, LocatorShardStateCodec.FileName);
            var logPath = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var logBytes = await File.ReadAllBytesAsync(logPath, TestContext.Current.CancellationToken);
            await File.WriteAllBytesAsync(sidecarPath, [1, 2, 3, 4], TestContext.Current.CancellationToken);
            var sidecarBytes = await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("sidecar", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(logBytes, await File.ReadAllBytesAsync(logPath, TestContext.Current.CancellationToken));
            Assert.Equal(sidecarBytes, await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task CrcInvalidSidecar_FailsClosedWithoutModifyingTheLog()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var shardDirectory = LocatorTestSupport.ShardDirectory(dataDirectory);
            var sidecarPath = Path.Combine(shardDirectory, LocatorShardStateCodec.FileName);
            var logPath = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var logBytes = await File.ReadAllBytesAsync(logPath, TestContext.Current.CancellationToken);
            var sidecarBytes = await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken);
            sidecarBytes[^1] ^= 0xFF;
            await File.WriteAllBytesAsync(sidecarPath, sidecarBytes, TestContext.Current.CancellationToken);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("checksum", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(logBytes, await File.ReadAllBytesAsync(logPath, TestContext.Current.CancellationToken));
            Assert.Equal(sidecarBytes, await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task SidecarWithInvalidVersion_FailsClosedWithoutModifyingTheLog()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var shardDirectory = LocatorTestSupport.ShardDirectory(dataDirectory);
            var sidecarPath = Path.Combine(shardDirectory, LocatorShardStateCodec.FileName);
            var logPath = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var logBytes = await File.ReadAllBytesAsync(logPath, TestContext.Current.CancellationToken);
            var sidecarBytes = await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken);
            sidecarBytes[4] = 2;
            BitConverter.TryWriteBytes(sidecarBytes.AsSpan(22, 4), Crc32C.Compute(sidecarBytes.AsSpan(0, 22)));
            await File.WriteAllBytesAsync(sidecarPath, sidecarBytes, TestContext.Current.CancellationToken);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("version", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(logBytes, await File.ReadAllBytesAsync(logPath, TestContext.Current.CancellationToken));
            Assert.Equal(sidecarBytes, await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task SidecarWithInvalidIdentity_FailsClosedWithoutModifyingTheLog()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var shardDirectory = LocatorTestSupport.ShardDirectory(dataDirectory);
            var sidecarPath = Path.Combine(shardDirectory, LocatorShardStateCodec.FileName);
            var logPath = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var logBytes = await File.ReadAllBytesAsync(logPath, TestContext.Current.CancellationToken);
            await File.WriteAllBytesAsync(
                sidecarPath,
                LocatorShardStateCodec.Encode(new LocatorShardState { ShardId = 99, LastCommittedLogSeq = 2 }),
                TestContext.Current.CancellationToken);
            var sidecarBytes = await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("identity", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(logBytes, await File.ReadAllBytesAsync(logPath, TestContext.Current.CancellationToken));
            Assert.Equal(sidecarBytes, await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task SidecarWatermarkBehindValidLog_AdvancesWithoutDuplicateMembership()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var sidecarPath = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), LocatorShardStateCodec.FileName);
            await File.WriteAllBytesAsync(
                sidecarPath,
                LocatorShardStateCodec.Encode(new LocatorShardState { ShardId = LocatorTestSupport.ShardId, LastCommittedLogSeq = 1 }),
                TestContext.Current.CancellationToken);

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(2, reopened.MembershipCount);
            Assert.Equal(
                LocatorUpsertStatus.AlreadyPresent,
                await reopened.UpsertAsync(LocatorTestSupport.MessageId("two"), LocatorTestSupport.Group("alt.test"), 3, 11));
            var sidecar = LocatorShardStateCodec.Decode(await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken));
            Assert.Equal(2UL, sidecar.LastCommittedLogSeq);
        }

        [Fact]
        public async Task SidecarWatermarkAheadOfRecoveredLog_FailsClosedWithoutModifyingAuthoritativeData()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var shardDirectory = LocatorTestSupport.ShardDirectory(dataDirectory);
            var sidecarPath = Path.Combine(shardDirectory, LocatorShardStateCodec.FileName);
            var logPath = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var logBytes = await File.ReadAllBytesAsync(logPath, TestContext.Current.CancellationToken);
            await File.WriteAllBytesAsync(
                sidecarPath,
                LocatorShardStateCodec.Encode(new LocatorShardState { ShardId = LocatorTestSupport.ShardId, LastCommittedLogSeq = 3 }),
                TestContext.Current.CancellationToken);
            var sidecarBytes = await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("watermark", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(logBytes, await File.ReadAllBytesAsync(logPath, TestContext.Current.CancellationToken));
            Assert.Equal(sidecarBytes, await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken));
        }

        private static async Task<string> WriteTwoMembershipsAsync()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            await store.UpsertAsync(LocatorTestSupport.MessageId("one"), LocatorTestSupport.Group("alt.test"), 3, 10);
            await store.UpsertAsync(LocatorTestSupport.MessageId("two"), LocatorTestSupport.Group("alt.test"), 3, 11);
            return dataDirectory;
        }
    }
}

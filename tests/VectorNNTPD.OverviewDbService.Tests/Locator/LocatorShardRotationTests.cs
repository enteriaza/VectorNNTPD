using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorShardRotationTests
    {
        [Fact]
        public async Task SmallMaxSegmentBytes_RotatesRecoversAndAppendsOnTheActiveSegment()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var first = LocatorTestSupport.MessageId("rot-1");
            var second = LocatorTestSupport.MessageId("rot-2");
            var third = LocatorTestSupport.MessageId("rot-3");
            var group = LocatorTestSupport.Group("alt.test");
            var maxBytes = LocatorTestSupport.OneFrameSegmentBytes(first, group);

            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, maxSegmentBytes: maxBytes)))
            {
                await store.UpsertAsync(first, group, 3, 10);
                await store.UpsertAsync(second, group, 3, 11);
                await store.UpsertAsync(third, group, 3, 12);
                Assert.Equal(3, store.MembershipCount);
            }

            var logDirectory = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), "log");
            Assert.True(File.Exists(Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(1))));
            Assert.True(File.Exists(Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(2))));
            Assert.True(File.Exists(Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(3))));
            Assert.Equal(3, Directory.GetFiles(logDirectory, "*.ovll").Length);

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, maxSegmentBytes: maxBytes));
            Assert.Equal(10UL, reopened.Lookup(first)[0].ArticleNumber);
            Assert.Equal(11UL, reopened.Lookup(second)[0].ArticleNumber);
            Assert.Equal(12UL, reopened.Lookup(third)[0].ArticleNumber);

            var fourth = LocatorTestSupport.MessageId("rot-4");
            Assert.Equal(LocatorUpsertStatus.Inserted, await reopened.UpsertAsync(fourth, group, 3, 13));
            await reopened.DisposeAsync();
            Assert.True(File.Exists(Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(4))));
            var thirdBytes = await File.ReadAllBytesAsync(Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(3)), TestContext.Current.CancellationToken);
            var fourthBytes = await File.ReadAllBytesAsync(Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(4)), TestContext.Current.CancellationToken);
            Assert.Equal(maxBytes, thirdBytes.Length);
            Assert.True(fourthBytes.Length > LocatorLimits.SegmentHeaderBytes);
        }

        [Fact]
        public async Task HeaderOnlyFinalSegment_RecoversAndAcceptsTheNextAppend()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var first = LocatorTestSupport.MessageId("head-1");
            var group = LocatorTestSupport.Group("alt.test");
            var maxBytes = LocatorTestSupport.OneFrameSegmentBytes(first, group);
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, maxSegmentBytes: maxBytes)))
            {
                await store.UpsertAsync(first, group, 3, 10);
            }

            var logDirectory = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), "log");
            await CreateHeaderOnlySegmentAsync(logDirectory, 2, 2);

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, maxSegmentBytes: maxBytes));
            Assert.Equal(1, reopened.MembershipCount);
            Assert.Equal(10UL, reopened.Lookup(first)[0].ArticleNumber);
            var second = LocatorTestSupport.MessageId("head-2");
            Assert.Equal(LocatorUpsertStatus.Inserted, await reopened.UpsertAsync(second, group, 3, 11));
            Assert.Equal(11UL, reopened.Lookup(second)[0].ArticleNumber);
            await reopened.DisposeAsync();
            var secondBytes = await File.ReadAllBytesAsync(Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(2)), TestContext.Current.CancellationToken);
            Assert.True(secondBytes.Length > LocatorLimits.SegmentHeaderBytes);
        }

        [Fact]
        public async Task CorruptCompleteFrameInNonFinalSegment_FailsClosedWithoutModification()
        {
            var dataDirectory = await WriteTwoRotatedMembershipsAsync();
            var firstPath = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), "log", LocatorSegmentRecovery.FileName(1));
            var bytes = await File.ReadAllBytesAsync(firstPath, TestContext.Current.CancellationToken);
            bytes[^1] ^= 0xFF;
            await File.WriteAllBytesAsync(firstPath, bytes, TestContext.Current.CancellationToken);
            var snapshot = LocatorTestSupport.SnapshotTree(LocatorTestSupport.ShardDirectory(dataDirectory));

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("corrupt complete frame", error.Message, StringComparison.Ordinal);
            LocatorTestSupport.AssertTreeUnchanged(LocatorTestSupport.ShardDirectory(dataDirectory), snapshot);
        }

        [Fact]
        public async Task IncompleteFrameInNonFinalSegment_FailsClosedWithoutTruncation()
        {
            var dataDirectory = await WriteTwoRotatedMembershipsAsync();
            var firstPath = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), "log", LocatorSegmentRecovery.FileName(1));
            await using (var stream = new FileStream(firstPath, FileMode.Open, FileAccess.Write, FileShare.None))
            {
                stream.SetLength(stream.Length + 3);
            }

            var torn = await File.ReadAllBytesAsync(firstPath, TestContext.Current.CancellationToken);
            var snapshot = LocatorTestSupport.SnapshotTree(LocatorTestSupport.ShardDirectory(dataDirectory));
            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("not the last segment", error.Message, StringComparison.Ordinal);
            Assert.Equal(torn, await File.ReadAllBytesAsync(firstPath, TestContext.Current.CancellationToken));
            LocatorTestSupport.AssertTreeUnchanged(LocatorTestSupport.ShardDirectory(dataDirectory), snapshot);
        }

        [Fact]
        public async Task InterruptedRotation_HeaderOnlyNextSegment_RecoversDeterministically()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var first = LocatorTestSupport.MessageId("int-1");
            var group = LocatorTestSupport.Group("alt.test");
            var maxBytes = LocatorTestSupport.OneFrameSegmentBytes(first, group);
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, maxSegmentBytes: maxBytes)))
            {
                await store.UpsertAsync(first, group, 3, 10);
                await store.UpsertAsync(LocatorTestSupport.MessageId("int-2"), group, 3, 11);
            }

            var logDirectory = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), "log");
            File.Delete(Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(2)));
            await CreateHeaderOnlySegmentAsync(logDirectory, 2, 2);
            var sidecarPath = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), LocatorShardStateCodec.FileName);
            await File.WriteAllBytesAsync(
                sidecarPath,
                LocatorShardStateCodec.Encode(new LocatorShardState { ShardId = LocatorTestSupport.ShardId, LastCommittedLogSeq = 1 }),
                TestContext.Current.CancellationToken);

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, maxSegmentBytes: maxBytes));
            Assert.Equal(1, reopened.MembershipCount);
            Assert.Equal(10UL, reopened.Lookup(first)[0].ArticleNumber);
            Assert.Equal(LocatorUpsertStatus.Inserted, await reopened.UpsertAsync(LocatorTestSupport.MessageId("int-2"), group, 3, 11));
        }

        [Fact]
        public async Task SegmentIdentityGap_FailsClosed()
        {
            var dataDirectory = await WriteTwoRotatedMembershipsAsync();
            var logDirectory = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), "log");
            File.Move(
                Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(2)),
                Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(3)));
            var snapshot = LocatorTestSupport.SnapshotTree(LocatorTestSupport.ShardDirectory(dataDirectory));

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("gap", error.Message, StringComparison.OrdinalIgnoreCase);
            LocatorTestSupport.AssertTreeUnchanged(LocatorTestSupport.ShardDirectory(dataDirectory), snapshot);
        }

        private static async Task<string> WriteTwoRotatedMembershipsAsync()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var first = LocatorTestSupport.MessageId("nf-1");
            var second = LocatorTestSupport.MessageId("nf-2");
            var group = LocatorTestSupport.Group("alt.test");
            var maxBytes = LocatorTestSupport.OneFrameSegmentBytes(first, group);
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, maxSegmentBytes: maxBytes));
            await store.UpsertAsync(first, group, 3, 10);
            await store.UpsertAsync(second, group, 3, 11);
            return dataDirectory;
        }

        private static async Task CreateHeaderOnlySegmentAsync(string logDirectory, ulong segmentId, ulong firstLogSeq)
        {
            var header = new byte[LocatorLimits.SegmentHeaderBytes];
            Assert.Equal(
                ContractError.None,
                LocatorLogCodec.TryEncodeHeader(
                    new LocatorSegmentHeader
                    {
                        ShardId = LocatorTestSupport.ShardId,
                        SegmentId = segmentId,
                        FirstLogSeq = firstLogSeq,
                        CreatedUnix = 1,
                    },
                    header));
            await File.WriteAllBytesAsync(
                Path.Combine(logDirectory, LocatorSegmentRecovery.FileName(segmentId)),
                header,
                TestContext.Current.CancellationToken);
        }
    }
}

using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorShardRecoveryTests
    {
        [Fact]
        public async Task AppendDisposeReopen_ReconstructsTheSameLogicalIndex()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var first = LocatorTestSupport.MessageId("reopen-1");
            var second = LocatorTestSupport.MessageId("reopen-2");
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)))
            {
                await store.UpsertAsync(first, LocatorTestSupport.Group("alt.test"), 3, 10);
                await store.UpsertAsync(first, LocatorTestSupport.Group("alt.binaries"), 4, 20);
                await store.UpsertAsync(second, LocatorTestSupport.Group("alt.test"), 3, 11);
                Assert.Equal(3, store.MembershipCount);
            }

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(3, reopened.MembershipCount);
            Assert.Equal(2, reopened.Lookup(first).Count);
            Assert.Single(reopened.Lookup(second));
            Assert.Equal(LocatorUpsertStatus.AlreadyPresent, await reopened.UpsertAsync(first, LocatorTestSupport.Group("alt.test"), 3, 10));
            Assert.Equal(3, reopened.MembershipCount);
        }

        [Fact]
        public async Task IncompleteUnacknowledgedSuffix_IsTruncatedAndEarlierFramesReplay()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var path = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            await using (var stream = new FileStream(path, FileMode.Open, FileAccess.Write, FileShare.None))
            {
                stream.SetLength(stream.Length + 3);
            }

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(2, reopened.MembershipCount);
        }

        [Fact]
        public async Task TornAcknowledgedFinalFrame_FailsClosedBecauseTheSidecarWatermarkIsAhead()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var shardDirectory = LocatorTestSupport.ShardDirectory(dataDirectory);
            var path = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var sidecarPath = Path.Combine(shardDirectory, LocatorShardStateCodec.FileName);
            await using (var stream = new FileStream(path, FileMode.Open, FileAccess.Write, FileShare.None))
            {
                stream.SetLength(stream.Length - 3);
            }

            var segmentBytes = await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken);
            var sidecarBytes = await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken);
            var snapshot = LocatorTestSupport.SnapshotTree(shardDirectory);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("watermark", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(segmentBytes, await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken));
            Assert.Equal(sidecarBytes, await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken));
            Assert.Equal([path], LocatorTestSupport.SegmentPaths(dataDirectory));
            LocatorTestSupport.AssertTreeUnchanged(shardDirectory, snapshot);
            LocatorTestSupport.AssertSegmentHandlesReleased(dataDirectory);

            var second = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("watermark", second.Message, StringComparison.OrdinalIgnoreCase);
            LocatorTestSupport.AssertTreeUnchanged(shardDirectory, snapshot);
            LocatorTestSupport.AssertSegmentHandlesReleased(dataDirectory);
        }

        [Fact]
        public async Task CorruptCompleteFinalFrame_FailsClosedAndIsNotTruncated()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var path = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var bytes = await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken);
            bytes[^1] ^= 0xFF;
            await File.WriteAllBytesAsync(path, bytes, TestContext.Current.CancellationToken);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("corrupt complete frame", error.Message, StringComparison.Ordinal);
            Assert.Equal(bytes, await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task MalformedCompleteRecord_FailsClosed()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var path = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var bytes = await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken);
            var payloadOffset = LocatorLimits.SegmentHeaderBytes + LocatorLimits.FramePrefixBytes;
            bytes[payloadOffset] = 2;
            RewriteFrameCrc(bytes, LocatorLimits.SegmentHeaderBytes);
            await File.WriteAllBytesAsync(path, bytes, TestContext.Current.CancellationToken);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("corrupt complete frame", error.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task SidecarWatermarkAheadOfRecoveredLog_FailsClosed()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var sidecarPath = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), LocatorShardStateCodec.FileName);
            var sidecar = LocatorShardStateCodec.Decode(await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken));
            await File.WriteAllBytesAsync(
                sidecarPath,
                LocatorShardStateCodec.Encode(new LocatorShardState
                {
                    ShardId = sidecar.ShardId,
                    LastCommittedLogSeq = sidecar.LastCommittedLogSeq + 1,
                }),
                TestContext.Current.CancellationToken);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("watermark", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task MissingLogWithCommittedWatermark_IsNotTreatedAsEmpty()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            foreach (var path in LocatorTestSupport.SegmentPaths(dataDirectory))
            {
                File.Delete(path);
            }

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("missing shard log", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task RecoveredMembershipIdentityConflict_FailsClosed()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("aaaa");
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)))
            {
                await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.test"), 3, 10);
                await store.UpsertAsync(LocatorTestSupport.MessageId("bbbb"), LocatorTestSupport.Group("alt.test"), 3, 11);
            }

            var path = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var bytes = await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken);
            var secondFrame = FindSecondFrame(bytes);
            var conflicting = new LocatorMembershipReference(messageId, LocatorTestSupport.Group("alt.test"), 4, 99);
            var encoded = new byte[LocatorLimits.FramePrefixBytes + LocatorLimits.MaxPayloadBytes];
            Assert.Equal(ContractError.None, LocatorRecordCodec.TryEncodeFrame(conflicting, encoded, out var written));
            Assert.Equal(written, bytes.Length - secondFrame);
            encoded.AsSpan(0, written).CopyTo(bytes.AsSpan(secondFrame));
            await File.WriteAllBytesAsync(path, bytes, TestContext.Current.CancellationToken);

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("conflict", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task FailedRecovery_ReleasesTheWriterLockAndDoesNotLeaveAWritableStore()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var path = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var bytes = await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken);
            bytes[^1] ^= 0xFF;
            await File.WriteAllBytesAsync(path, bytes, TestContext.Current.CancellationToken);

            await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            var second = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("corrupt complete frame", second.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task DuplicateIdenticalRecoveryFrames_CollapseToOneMembership()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("dup");
            var group = LocatorTestSupport.Group("alt.test");
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)))
            {
                await store.UpsertAsync(messageId, group, 3, 10);
            }

            var path = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var reference = new LocatorMembershipReference(messageId, group, 3, 10);
            var frame = new byte[LocatorLimits.FramePrefixBytes + LocatorLimits.MaxPayloadBytes];
            Assert.Equal(ContractError.None, LocatorRecordCodec.TryEncodeFrame(reference, frame, out var written));
            await using (var stream = new FileStream(path, FileMode.Append, FileAccess.Write, FileShare.None))
            {
                await stream.WriteAsync(frame.AsMemory(0, written), TestContext.Current.CancellationToken);
            }

            var sidecarPath = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), LocatorShardStateCodec.FileName);
            await File.WriteAllBytesAsync(
                sidecarPath,
                LocatorShardStateCodec.Encode(new LocatorShardState { ShardId = LocatorTestSupport.ShardId, LastCommittedLogSeq = 2 }),
                TestContext.Current.CancellationToken);

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(1, reopened.MembershipCount);
            Assert.Equal(LocatorUpsertStatus.AlreadyPresent, await reopened.UpsertAsync(messageId, group, 3, 10));
            Assert.Equal(1, reopened.MembershipCount);
        }

        [Fact]
        public async Task FirstRecognisedSegmentIdentity_MustBeOne()
        {
            var dataDirectory = await WriteTwoMembershipsAsync();
            var original = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var renamed = Path.Combine(Path.GetDirectoryName(original)!, LocatorSegmentRecovery.FileName(2));
            File.Move(original, renamed);
            var snapshot = LocatorTestSupport.SnapshotTree(LocatorTestSupport.ShardDirectory(dataDirectory));

            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)));
            Assert.Contains("not 1", error.Message, StringComparison.Ordinal);
            LocatorTestSupport.AssertTreeUnchanged(LocatorTestSupport.ShardDirectory(dataDirectory), snapshot);
            Assert.False(File.Exists(original));
        }

        [Fact]
        public async Task MissingSegmentIdentity_FailsClosedWithoutCreatingAReplacement()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("rot-gap1");
            var group = LocatorTestSupport.Group("alt.test");
            var maxBytes = LocatorTestSupport.OneFrameSegmentBytes(messageId, group);
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, maxSegmentBytes: maxBytes)))
            {
                await store.UpsertAsync(messageId, group, 3, 10);
                await store.UpsertAsync(LocatorTestSupport.MessageId("rot-gap2"), group, 3, 11);
            }

            var first = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), "log", LocatorSegmentRecovery.FileName(1));
            File.Delete(first);
            var snapshot = LocatorTestSupport.SnapshotTree(LocatorTestSupport.ShardDirectory(dataDirectory));
            var error = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, maxSegmentBytes: maxBytes)));
            Assert.Contains("not 1", error.Message, StringComparison.Ordinal);
            LocatorTestSupport.AssertTreeUnchanged(LocatorTestSupport.ShardDirectory(dataDirectory), snapshot);
        }

        [Fact]
        public async Task DerivedJunkSnapshot_DoesNotOverrideTheAuthoritativeLog()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("derived");
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)))
            {
                await store.UpsertAsync(messageId, LocatorTestSupport.Group("alt.test"), 3, 10);
            }

            await File.WriteAllBytesAsync(
                Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), "index.ovli"),
                [1, 2, 3, 4],
                TestContext.Current.CancellationToken);

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(10UL, reopened.Lookup(messageId)[0].ArticleNumber);
        }

        private static async Task<string> WriteTwoMembershipsAsync()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            await store.UpsertAsync(LocatorTestSupport.MessageId("one"), LocatorTestSupport.Group("alt.test"), 3, 10);
            await store.UpsertAsync(LocatorTestSupport.MessageId("two"), LocatorTestSupport.Group("alt.test"), 3, 11);
            return dataDirectory;
        }

        private static void RewriteFrameCrc(byte[] bytes, int frameOffset)
        {
            var payloadLength = BitConverter.ToUInt32(bytes, frameOffset);
            var crc = Crc32C.Compute(bytes.AsSpan(frameOffset + LocatorLimits.FramePrefixBytes, (int)payloadLength));
            BitConverter.TryWriteBytes(bytes.AsSpan(frameOffset + 4, 4), crc);
        }

        private static int FindSecondFrame(byte[] bytes)
        {
            var payloadLength = BitConverter.ToUInt32(bytes, LocatorLimits.SegmentHeaderBytes);
            return LocatorLimits.SegmentHeaderBytes + LocatorLimits.FramePrefixBytes + (int)payloadLength;
        }
    }
}

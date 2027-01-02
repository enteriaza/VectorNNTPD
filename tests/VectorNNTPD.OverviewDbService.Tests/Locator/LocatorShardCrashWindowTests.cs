using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorShardCrashWindowTests
    {
        [Fact]
        public async Task FailureAfterLogFlushBeforeSidecarReplace_RecoversTheFlushedMembership()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var first = LocatorTestSupport.MessageId("crash-1");
            var second = LocatorTestSupport.MessageId("crash-2");
            var group = LocatorTestSupport.Group("alt.test");
            var storage = new FailSidecarFlushStorage();

            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, storage: storage)))
            {
                await store.UpsertAsync(first, group, 3, 10);
                storage.FailNextSidecarFlush = true;
                var error = await Assert.ThrowsAsync<LocatorShardException>(
                    () => store.UpsertAsync(second, group, 3, 11).AsTask());
                Assert.Contains("writer failed", error.Message, StringComparison.OrdinalIgnoreCase);
                Assert.Equal(1, store.MembershipCount);
            }

            var path = LocatorTestSupport.SegmentPaths(dataDirectory).Single();
            var bytes = await File.ReadAllBytesAsync(path, TestContext.Current.CancellationToken);
            Assert.True(ContainsCompleteFrame(bytes, second, group, 3, 11));
            var sidecarPath = Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), LocatorShardStateCodec.FileName);
            var sidecar = LocatorShardStateCodec.Decode(await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken));
            Assert.Equal(1UL, sidecar.LastCommittedLogSeq);

            await using (var failed = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)))
            {
                Assert.Equal(2, failed.MembershipCount);
                Assert.Equal(11UL, failed.Lookup(second)[0].ArticleNumber);
            }

            sidecar = LocatorShardStateCodec.Decode(await File.ReadAllBytesAsync(sidecarPath, TestContext.Current.CancellationToken));
            Assert.Equal(2UL, sidecar.LastCommittedLogSeq);

            await using var retried = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(LocatorUpsertStatus.AlreadyPresent, await retried.UpsertAsync(second, group, 3, 11));
            Assert.Equal(2, retried.MembershipCount);
            var conflict = await Assert.ThrowsAsync<LocatorShardException>(
                () => retried.UpsertAsync(second, group, 4, 11).AsTask());
            Assert.Contains("conflict", conflict.Message, StringComparison.OrdinalIgnoreCase);
        }

        [Fact]
        public async Task FailedOpenAfterAppendStreamIsOpened_ReleasesHandlesAndTheWriterLock()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)))
            {
                await store.UpsertAsync(LocatorTestSupport.MessageId("cleanup"), LocatorTestSupport.Group("alt.test"), 3, 10);
            }

            File.Delete(Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), LocatorShardStateCodec.FileName));
            var storage = new FailSidecarFlushStorage { FailNextSidecarFlush = true };
            await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory, storage: storage)));
            LocatorTestSupport.AssertSegmentHandlesReleased(dataDirectory);

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(1, reopened.MembershipCount);
        }

        [Fact]
        public async Task SequenceOverflow_FailsBeforeAppendingAFrame()
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var first = LocatorTestSupport.MessageId("ovf-1");
            var second = LocatorTestSupport.MessageId("ovf-2");
            var group = LocatorTestSupport.Group("alt.test");
            await using (var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory)))
            {
                await store.UpsertAsync(first, group, 3, 10);
                store.SetNextLogSequenceForTests(ulong.MaxValue);
                var error = await Assert.ThrowsAsync<LocatorShardException>(
                    () => store.UpsertAsync(second, group, 3, 11).AsTask());
                Assert.Contains("overflow", error.Message, StringComparison.OrdinalIgnoreCase);
            }

            await using var reopened = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(dataDirectory));
            Assert.Equal(1, reopened.MembershipCount);
            Assert.Empty(reopened.Lookup(second));
            Assert.Equal(10UL, reopened.Lookup(first)[0].ArticleNumber);
        }

        private static bool ContainsCompleteFrame(byte[] bytes, byte[] messageId, byte[] newsgroup, ulong partitionId, ulong articleNumber)
        {
            var offset = LocatorLimits.SegmentHeaderBytes;
            while (offset + LocatorLimits.FramePrefixBytes <= bytes.Length)
            {
                var payloadLength = BitConverter.ToUInt32(bytes, offset);
                var frameLength = LocatorLimits.FramePrefixBytes + (int)payloadLength;
                if (offset + frameLength > bytes.Length)
                {
                    return false;
                }

                if (LocatorRecordCodec.TryDecodeFrame(bytes.AsSpan(offset, frameLength), out var reference) == ContractError.None
                    && reference is not null
                    && reference.MessageId.AsSpan().SequenceEqual(messageId)
                    && reference.Newsgroup.AsSpan().SequenceEqual(newsgroup)
                    && reference.PartitionId == partitionId
                    && reference.ArticleNumber == articleNumber)
                {
                    return true;
                }

                offset += frameLength;
            }

            return false;
        }

        private sealed class FailSidecarFlushStorage : IDurableStorage
        {
            internal bool FailNextSidecarFlush { get; set; }

            public void FlushFile(FileStream stream)
            {
                if (FailNextSidecarFlush && stream.Name.Contains("state.ovls", StringComparison.OrdinalIgnoreCase))
                {
                    FailNextSidecarFlush = false;
                    throw new IOException("Injected sidecar flush failure.");
                }

                stream.Flush(flushToDisk: true);
            }

            public void FlushDirectory(string directory)
            {
                PlatformDurableStorage.Instance.FlushDirectory(directory);
            }
        }
    }
}

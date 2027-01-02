using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    public sealed class LocatorShardRolloverFailureTests
    {
        [Fact]
        public async Task ActiveSegmentFlushFailure_FailsClosedAndReopensTheCommittedMembership()
        {
            var fixture = await StartRotationAsync("roll-flush");
            try
            {
                fixture.Storage.FailActiveSegmentFlush = true;
                await AssertRolloverFailsClosedAsync(fixture, fixture.Storage.Injected);
            }
            finally
            {
                await fixture.Store.DisposeAsync();
            }

            LocatorTestSupport.AssertSegmentHandlesReleased(fixture.DataDirectory);
            Assert.False(File.Exists(NextSegmentPath(fixture.DataDirectory)));

            await using var reopened = await LocatorShardStore.OpenAsync(fixture.Options);
            Assert.Equal(10UL, reopened.Lookup(fixture.First)[0].ArticleNumber);
            Assert.Empty(reopened.Lookup(fixture.Second));
            Assert.Equal(LocatorUpsertStatus.Inserted, await reopened.UpsertAsync(fixture.Second, fixture.Group, 3, 11));
        }

        [Fact]
        public async Task NextSegmentCreationFailure_FailsClosedAndReopenMatchesTheLeftoverFile()
        {
            var fixture = await StartRotationAsync("roll-create");
            var firstPath = CurrentSegmentPath(fixture.DataDirectory, 1);
            var firstBytes = await ReadSharedBytesAsync(firstPath);
            await File.WriteAllBytesAsync(NextSegmentPath(fixture.DataDirectory), [], TestContext.Current.CancellationToken);

            try
            {
                var error = await Assert.ThrowsAsync<LocatorShardException>(
                    () => fixture.Store.UpsertAsync(fixture.Second, fixture.Group, 3, 11).AsTask());
                Assert.IsType<IOException>(error.InnerException);
                Assert.IsNotType<LocatorShardException>(error.InnerException);
                await AssertFailedLiveStoreAsync(fixture);
            }
            finally
            {
                await fixture.Store.DisposeAsync();
            }

            LocatorTestSupport.AssertSegmentHandlesReleased(fixture.DataDirectory);
            Assert.Equal(firstBytes, await File.ReadAllBytesAsync(firstPath, TestContext.Current.CancellationToken));
            Assert.Empty(await File.ReadAllBytesAsync(NextSegmentPath(fixture.DataDirectory), TestContext.Current.CancellationToken));

            var reopen = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(fixture.Options));
            Assert.Contains("shorter than the 64-byte header", reopen.Message, StringComparison.Ordinal);
            Assert.Equal(firstBytes, await File.ReadAllBytesAsync(firstPath, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task HeaderWriteFailure_FailsClosedWithoutRepairingThePartialNextSegment()
        {
            var fixture = await StartRotationAsync("roll-header-write");
            fixture.Storage.FailHeaderWriteByTruncating = true;
            var firstPath = CurrentSegmentPath(fixture.DataDirectory, 1);
            var firstBytes = await ReadSharedBytesAsync(firstPath);

            try
            {
                await AssertRolloverFailsClosedAsync(fixture, fixture.Storage.Injected);
                Assert.True(fixture.Storage.HeaderFlushObserved);
            }
            finally
            {
                await fixture.Store.DisposeAsync();
            }

            LocatorTestSupport.AssertSegmentHandlesReleased(fixture.DataDirectory);
            var nextBytes = await File.ReadAllBytesAsync(NextSegmentPath(fixture.DataDirectory), TestContext.Current.CancellationToken);
            Assert.Equal(10, nextBytes.Length);
            Assert.Equal(firstBytes, await File.ReadAllBytesAsync(firstPath, TestContext.Current.CancellationToken));

            var reopen = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(fixture.Options));
            Assert.Contains("shorter than the 64-byte header", reopen.Message, StringComparison.Ordinal);
            Assert.Equal(10, (await File.ReadAllBytesAsync(NextSegmentPath(fixture.DataDirectory), TestContext.Current.CancellationToken)).Length);
            Assert.Equal(firstBytes, await File.ReadAllBytesAsync(firstPath, TestContext.Current.CancellationToken));
        }

        [Fact]
        public async Task HeaderFlushFailure_FailsClosedAndRecoveryFollowsTheDurableNextSegment()
        {
            var fixture = await StartRotationAsync("roll-header-flush");
            fixture.Storage.FailHeaderFlush = true;
            var firstPath = CurrentSegmentPath(fixture.DataDirectory, 1);
            var firstBytes = await ReadSharedBytesAsync(firstPath);

            try
            {
                await AssertRolloverFailsClosedAsync(fixture, fixture.Storage.Injected);
                Assert.True(fixture.Storage.HeaderFlushObserved);
            }
            finally
            {
                await fixture.Store.DisposeAsync();
            }

            LocatorTestSupport.AssertSegmentHandlesReleased(fixture.DataDirectory);
            Assert.Equal(firstBytes, await File.ReadAllBytesAsync(firstPath, TestContext.Current.CancellationToken));
            await AssertRecoveryAgainstActualNextSegmentAsync(fixture);
        }

        [Fact]
        public async Task DirectoryFlushFailure_FailsClosedAndReopensTheHeaderOnlyNextSegment()
        {
            var fixture = await StartRotationAsync("roll-dir-flush");
            fixture.Storage.FailLogDirectoryFlush = true;

            try
            {
                await AssertRolloverFailsClosedAsync(fixture, fixture.Storage.Injected);
                Assert.True(fixture.Storage.LogDirectoryFlushObserved);
            }
            finally
            {
                await fixture.Store.DisposeAsync();
            }

            LocatorTestSupport.AssertSegmentHandlesReleased(fixture.DataDirectory);
            var nextBytes = await File.ReadAllBytesAsync(NextSegmentPath(fixture.DataDirectory), TestContext.Current.CancellationToken);
            Assert.Equal(LocatorLimits.SegmentHeaderBytes, nextBytes.Length);

            await using var reopened = await LocatorShardStore.OpenAsync(fixture.Options);
            Assert.Equal(10UL, reopened.Lookup(fixture.First)[0].ArticleNumber);
            Assert.Equal(LocatorUpsertStatus.Inserted, await reopened.UpsertAsync(fixture.Second, fixture.Group, 3, 11));
            await reopened.DisposeAsync();
            var appended = await File.ReadAllBytesAsync(NextSegmentPath(fixture.DataDirectory), TestContext.Current.CancellationToken);
            Assert.True(appended.Length > LocatorLimits.SegmentHeaderBytes);
        }

        [Fact]
        public async Task NewAppendStreamOpenFailure_FailsClosedAndReopensTheHeaderOnlyNextSegment()
        {
            var fixture = await StartRotationAsync("roll-open");
            fixture.Storage.HoldNextSegmentDuringLogDirectoryFlush = true;

            try
            {
                await AssertRolloverFailsClosedAsync(fixture, injected: null);
                Assert.NotNull(fixture.Storage.HeldNextSegment);
            }
            finally
            {
                fixture.Storage.ReleaseHeldNextSegment();
                await fixture.Store.DisposeAsync();
            }

            LocatorTestSupport.AssertSegmentHandlesReleased(fixture.DataDirectory);
            var nextBytes = await File.ReadAllBytesAsync(NextSegmentPath(fixture.DataDirectory), TestContext.Current.CancellationToken);
            Assert.Equal(LocatorLimits.SegmentHeaderBytes, nextBytes.Length);

            await using var reopened = await LocatorShardStore.OpenAsync(fixture.Options);
            Assert.Equal(10UL, reopened.Lookup(fixture.First)[0].ArticleNumber);
            Assert.Equal(LocatorUpsertStatus.Inserted, await reopened.UpsertAsync(fixture.Second, fixture.Group, 3, 11));
            await reopened.DisposeAsync();
            var appended = await File.ReadAllBytesAsync(NextSegmentPath(fixture.DataDirectory), TestContext.Current.CancellationToken);
            Assert.True(appended.Length > LocatorLimits.SegmentHeaderBytes);
        }

        [Fact]
        public async Task AppendFlushFailureAfterSuccessfulRollover_FailsClosedWithoutLeakingTheNewStream()
        {
            var fixture = await StartRotationAsync("roll-append");
            fixture.Storage.FailNewSegmentAppendFlush = true;

            try
            {
                await AssertRolloverFailsClosedAsync(fixture, fixture.Storage.Injected);
                Assert.True(fixture.Storage.NewSegmentAppendFlushObserved);
            }
            finally
            {
                await fixture.Store.DisposeAsync();
            }

            LocatorTestSupport.AssertSegmentHandlesReleased(fixture.DataDirectory);

            await using var reopened = await LocatorShardStore.OpenAsync(fixture.Options);
            Assert.Equal(10UL, reopened.Lookup(fixture.First)[0].ArticleNumber);
            var recoveredSecond = reopened.Lookup(fixture.Second);
            if (recoveredSecond.Count == 0)
            {
                Assert.Equal(LocatorUpsertStatus.Inserted, await reopened.UpsertAsync(fixture.Second, fixture.Group, 3, 11));
            }
            else
            {
                Assert.Equal(11UL, recoveredSecond[0].ArticleNumber);
                Assert.Equal(LocatorUpsertStatus.AlreadyPresent, await reopened.UpsertAsync(fixture.Second, fixture.Group, 3, 11));
            }
        }

        private static async Task<RolloverFixture> StartRotationAsync(string local)
        {
            var dataDirectory = LocatorTestSupport.CreateDataDirectory();
            var first = LocatorTestSupport.MessageId(local + "-1");
            var second = LocatorTestSupport.MessageId(local + "-2");
            var group = LocatorTestSupport.Group("alt.test");
            var storage = new RolloverFaultStorage();
            var options = LocatorTestSupport.Options(
                dataDirectory,
                storage: storage,
                maxSegmentBytes: LocatorTestSupport.OneFrameSegmentBytes(first, group));
            var store = await LocatorShardStore.OpenAsync(options);
            Assert.Equal(LocatorUpsertStatus.Inserted, await store.UpsertAsync(first, group, 3, 10));
            Assert.Equal(10UL, store.Lookup(first)[0].ArticleNumber);
            return new RolloverFixture(dataDirectory, first, second, group, storage, options, store);
        }

        private static async Task AssertRolloverFailsClosedAsync(RolloverFixture fixture, IOException? injected)
        {
            var error = await Assert.ThrowsAsync<LocatorShardException>(
                () => fixture.Store.UpsertAsync(fixture.Second, fixture.Group, 3, 11).AsTask());
            Assert.Contains("writer failed", error.Message, StringComparison.OrdinalIgnoreCase);
            Assert.IsNotType<ObjectDisposedException>(error);
            if (injected is not null)
            {
                Assert.Same(injected, error.InnerException);
            }
            else
            {
                Assert.IsType<IOException>(error.InnerException);
                Assert.IsNotType<ObjectDisposedException>(error.InnerException);
            }

            await AssertFailedLiveStoreAsync(fixture);
        }

        private static async Task AssertFailedLiveStoreAsync(RolloverFixture fixture)
        {
            var lookup = Assert.Throws<LocatorShardException>(() => fixture.Store.Lookup(fixture.First));
            Assert.Contains("must be reopened", lookup.Message, StringComparison.OrdinalIgnoreCase);
            Assert.IsNotType<ObjectDisposedException>(lookup);

            var upsert = await Assert.ThrowsAsync<LocatorShardException>(
                () => fixture.Store.UpsertAsync(LocatorTestSupport.MessageId("roll-later"), fixture.Group, 3, 12).AsTask());
            Assert.Contains("must be reopened", upsert.Message, StringComparison.OrdinalIgnoreCase);
            Assert.IsNotType<ObjectDisposedException>(upsert);

            var locked = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(fixture.Options));
            Assert.Contains("Exclusive locator shard writer ownership", locked.Message, StringComparison.Ordinal);
        }

        private static async Task AssertRecoveryAgainstActualNextSegmentAsync(RolloverFixture fixture)
        {
            var nextPath = NextSegmentPath(fixture.DataDirectory);
            Assert.True(File.Exists(nextPath));
            var nextBytes = await File.ReadAllBytesAsync(nextPath, TestContext.Current.CancellationToken);
            var headerValid = nextBytes.Length >= LocatorLimits.SegmentHeaderBytes
                && LocatorLogCodec.TryDecodeHeader(nextBytes, out var header) == ContractError.None
                && header is not null
                && header.SegmentId == 2
                && header.FirstLogSeq == 2;
            if (!headerValid)
            {
                var reopen = await Assert.ThrowsAsync<LocatorShardException>(() => LocatorShardStore.OpenAsync(fixture.Options));
                Assert.False(string.IsNullOrWhiteSpace(reopen.Message));
                Assert.Equal(nextBytes, await File.ReadAllBytesAsync(nextPath, TestContext.Current.CancellationToken));
                return;
            }

            await using var reopened = await LocatorShardStore.OpenAsync(fixture.Options);
            Assert.Equal(10UL, reopened.Lookup(fixture.First)[0].ArticleNumber);
            Assert.Equal(LocatorUpsertStatus.Inserted, await reopened.UpsertAsync(fixture.Second, fixture.Group, 3, 11));
        }

        /// <summary>
        /// Reads a locator file while the live store still holds the append stream with <see cref="FileShare.Read"/>.
        /// </summary>
        /// <param name="path">File path.</param>
        /// <returns>The current file bytes.</returns>
        private static async Task<byte[]> ReadSharedBytesAsync(string path)
        {
            await using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            using var buffer = new MemoryStream();
            await stream.CopyToAsync(buffer, TestContext.Current.CancellationToken);
            return buffer.ToArray();
        }

        private static string CurrentSegmentPath(string dataDirectory, ulong segmentId) =>
            Path.Combine(LocatorTestSupport.ShardDirectory(dataDirectory), "log", LocatorSegmentRecovery.FileName(segmentId));

        private static string NextSegmentPath(string dataDirectory) => CurrentSegmentPath(dataDirectory, 2);

        private sealed record RolloverFixture(
            string DataDirectory,
            byte[] First,
            byte[] Second,
            byte[] Group,
            RolloverFaultStorage Storage,
            LocatorShardOptions Options,
            LocatorShardStore Store);

        /// <summary>
        /// Injects locator rollover durability and open failures through <see cref="IDurableStorage"/>
        /// and a narrow file-share hold after the next-segment directory flush.
        /// </summary>
        private sealed class RolloverFaultStorage : IDurableStorage
        {
            internal IOException Injected { get; } = new("Injected locator rollover failure.");

            internal bool FailActiveSegmentFlush { get; set; }

            internal bool FailHeaderWriteByTruncating { get; set; }

            internal bool FailHeaderFlush { get; set; }

            internal bool FailLogDirectoryFlush { get; set; }

            internal bool HoldNextSegmentDuringLogDirectoryFlush { get; set; }

            internal bool FailNewSegmentAppendFlush { get; set; }

            internal bool HeaderFlushObserved { get; private set; }

            internal bool LogDirectoryFlushObserved { get; private set; }

            internal bool NewSegmentAppendFlushObserved { get; private set; }

            internal FileStream? HeldNextSegment { get; private set; }

            public void FlushFile(FileStream stream)
            {
            if (FailActiveSegmentFlush && IsActiveAppendStream(stream, LocatorSegmentRecovery.FileName(1)))
                {
                    FailActiveSegmentFlush = false;
                    throw Injected;
                }

                if (IsHeaderWriteStream(stream, LocatorSegmentRecovery.FileName(2)))
                {
                    HeaderFlushObserved = true;
                    if (FailHeaderWriteByTruncating)
                    {
                        FailHeaderWriteByTruncating = false;
                        stream.SetLength(10);
                        throw Injected;
                    }

                    if (FailHeaderFlush)
                    {
                        FailHeaderFlush = false;
                        throw Injected;
                    }
                }

                if (FailNewSegmentAppendFlush && IsActiveAppendStream(stream, LocatorSegmentRecovery.FileName(2)))
                {
                    FailNewSegmentAppendFlush = false;
                    NewSegmentAppendFlushObserved = true;
                    throw Injected;
                }

                stream.Flush(flushToDisk: true);
            }

            public void FlushDirectory(string directory)
            {
                if (string.Equals(Path.GetFileName(directory), "log", StringComparison.Ordinal)
                    && File.Exists(Path.Combine(directory, LocatorSegmentRecovery.FileName(2))))
                {
                    LogDirectoryFlushObserved = true;
                    if (FailLogDirectoryFlush)
                    {
                        FailLogDirectoryFlush = false;
                        throw Injected;
                    }

                    PlatformDurableStorage.Instance.FlushDirectory(directory);
                    if (HoldNextSegmentDuringLogDirectoryFlush)
                    {
                        HoldNextSegmentDuringLogDirectoryFlush = false;
                        HeldNextSegment = new FileStream(
                            Path.Combine(directory, LocatorSegmentRecovery.FileName(2)),
                            FileMode.Open,
                            FileAccess.ReadWrite,
                            FileShare.None);
                    }

                    return;
                }

                PlatformDurableStorage.Instance.FlushDirectory(directory);
            }

            internal void ReleaseHeldNextSegment()
            {
                HeldNextSegment?.Dispose();
                HeldNextSegment = null;
            }

            private static bool IsActiveAppendStream(FileStream stream, string fileName) =>
                stream.CanRead
                && stream.CanWrite
                && string.Equals(Path.GetFileName(stream.Name), fileName, StringComparison.Ordinal);

            private static bool IsHeaderWriteStream(FileStream stream, string fileName) =>
                !stream.CanRead
                && stream.CanWrite
                && string.Equals(Path.GetFileName(stream.Name), fileName, StringComparison.Ordinal);
        }
    }
}

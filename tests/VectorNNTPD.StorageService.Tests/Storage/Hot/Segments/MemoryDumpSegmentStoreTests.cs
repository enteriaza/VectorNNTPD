using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Core MemoryDumpSegmentStore contracts: active-RAM publish/read, first-wins duplicates, seal/dump/restart durability, solo oversized segments, opaque payloads, and dump metrics.
    /// </summary>
    public sealed class MemoryDumpSegmentStoreTests
    {
        /// <summary>
        /// Verifies publish and read from active memory.
        /// </summary>
        [Fact]
        public async Task PublishAndRead_FromActiveMemory()
        {
            await using var h = await CreateAsync(capacity: 4 * 1024 * 1024);
            var id = HashedMessageId.FromMessageId("<mem-active@example>"u8);
            var payload = "Subject: x\r\n\r\nbody\r\n"u8.ToArray();
            await using (var input = new MemoryStream(payload))
            {
                var r = await h.Store.PublishAsync(id, input, payload.Length, CancellationToken.None);
                Assert.Equal(HotArticlePublishStatus.Published, r.Status);
            }

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(payload, ms.ToArray());
            }
        }

        /// <summary>
        /// Verifies duplicate returns already exists.
        /// </summary>
        [Fact]
        public async Task Duplicate_ReturnsAlreadyExists()
        {
            await using var h = await CreateAsync(capacity: 4 * 1024 * 1024);
            var id = HashedMessageId.FromMessageId("<mem-dup@example>"u8);
            var first = "first\r\n"u8.ToArray();
            await using (var input = new MemoryStream(first))
            {
                Assert.Equal(
                    HotArticlePublishStatus.Published,
                    (await h.Store.PublishAsync(id, input, first.Length, CancellationToken.None)).Status);
            }

            await using (var input = new MemoryStream("second\r\n"u8.ToArray()))
            {
                Assert.Equal(
                    HotArticlePublishStatus.AlreadyExists,
                    (await h.Store.PublishAsync(id, input, 7, CancellationToken.None)).Status);
            }
        }

        /// <summary>
        /// Verifies concurrent same id one wins.
        /// </summary>
        [Fact]
        public async Task ConcurrentSameId_OneWins()
        {
            await using var h = await CreateAsync(capacity: 8 * 1024 * 1024);
            var id = HashedMessageId.FromMessageId("<mem-conc@example>"u8);
            var payload = new byte[4096];
            Random.Shared.NextBytes(payload);
            var results = await Task.WhenAll(Enumerable.Range(0, 16).Select(async _ =>
            {
                await using var input = new MemoryStream(payload);
                return await h.Store.PublishAsync(id, input, payload.Length, CancellationToken.None);
            }));
            Assert.Equal(1, results.Count(static r => r.Status == HotArticlePublishStatus.Published));
            Assert.All(
                results,
                static r => Assert.True(
                    r.Status is HotArticlePublishStatus.Published or HotArticlePublishStatus.AlreadyExists));
        }

        /// <summary>
        /// Verifies seal and dump then read from disk and survive restart.
        /// </summary>
        [Fact]
        public async Task SealAndDump_ThenReadFromDisk_AndSurviveRestart()
        {
            var root = Path.Join(Path.GetTempPath(), "memdump-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                var id = HashedMessageId.FromMessageId("<mem-disk@example>"u8);
                var payload = new byte[32 * 1024];
                payload.AsSpan().Fill(0x42);

                await using (var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 256 * 1024,
                    PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                }))
                {
                    await store.OpenAsync();
                    // Fill enough to force seal (capacity 256 KiB, header 64 + records).
                    for (var i = 0; i < 12; i++)
                    {
                        var mid = HashedMessageId.FromMessageId(
                            System.Text.Encoding.ASCII.GetBytes("<fill-" + i + "@example>"));
                        await using var input = new MemoryStream(payload);
                        var r = await store.PublishAsync(mid, input, payload.Length, CancellationToken.None);
                        Assert.Equal(HotArticlePublishStatus.Published, r.Status);
                    }

                    await using (var input = new MemoryStream(payload))
                    {
                        Assert.Equal(
                            HotArticlePublishStatus.Published,
                            (await store.PublishAsync(id, input, payload.Length, CancellationToken.None)).Status);
                    }

                    await store.SealActiveAsync();
                    // Wait for dump slot free / dump complete.
                    var deadline = DateTime.UtcNow.AddSeconds(10);
                    while (DateTime.UtcNow < deadline && store.Metrics.SegmentsDumped < 1)
                    {
                        await Task.Delay(20);
                    }

                    Assert.True(store.Metrics.SegmentsDumped >= 1);
                    Assert.Equal(0, store.Metrics.DumpFailures);

                    var open = await store.OpenReadAsync(id, CancellationToken.None);
                    Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                    await using (open.Stream)
                    {
                        var buf = new byte[payload.Length];
                        Assert.Equal(payload.Length, await open.Stream!.ReadAsync(buf));
                        Assert.Equal(payload, buf);
                    }
                }

                await using (var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 256 * 1024,
                }))
                {
                    var report = await store.OpenAsync();
                    Assert.True(report.RecordsAccepted >= 1);
                    var open = await store.OpenReadAsync(id, CancellationToken.None);
                    Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                    await using (open.Stream)
                    {
                        var buf = new byte[payload.Length];
                        Assert.Equal(payload.Length, await open.Stream!.ReadAsync(buf));
                        Assert.Equal(payload, buf);
                    }
                }
            }
            finally
            {
                try { Directory.Delete(root, true); } catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex)) { /* Best-effort temporary-directory cleanup. */ }
            }
        }

        /// <summary>
        /// Verifies payload larger than reusable segment is published via solo segment.
        /// </summary>
        [Fact]
        public async Task PayloadLargerThanReusableSegment_IsPublishedViaSoloSegment()
        {
            var root = Path.Join(Path.GetTempPath(), "memdump-huge-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                await using var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 256 * 1024,
                    PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                });
                await store.OpenAsync();
                var id = HashedMessageId.FromMessageId("<mem-huge@example>"u8);
                // Larger than empty reusable usable capacity → temporary solo segment + dump.
                var payload = new byte[300 * 1024];
                payload.AsSpan().Fill(0xA5);
                var r = await store.PublishAsync(id, payload, CancellationToken.None);
                Assert.Equal(HotArticlePublishStatus.Published, r.Status);

                var deadline = DateTime.UtcNow.AddSeconds(10);
                while (DateTime.UtcNow < deadline && store.Metrics.SegmentsDumped < 1)
                {
                    await Task.Delay(20);
                }

                Assert.True(store.Metrics.SegmentsDumped >= 1);
                var open = await store.OpenReadAsync(id, CancellationToken.None);
                Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                await using (open.Stream)
                {
                    var got = new byte[payload.Length];
                    Assert.Equal(payload.Length, await open.Stream!.ReadAsync(got));
                    Assert.Equal(payload, got);
                }
            }
            finally
            {
                try { Directory.Delete(root, true); } catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex)) { /* Best-effort temporary-directory cleanup. */ }
            }
        }

        /// <summary>
        /// Verifies opaque payload does not depend on embedded message id.
        /// </summary>
        [Fact]
        public async Task OpaquePayload_DoesNotDependOnEmbeddedMessageId()
        {
            await using var h = await CreateAsync(capacity: 1024 * 1024);
            var commandId = HashedMessageId.FromMessageId("<cmd-id@example>"u8);
            var payload = "Message-ID: <payload-id@example>\r\n\r\nbody\r\n"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(commandId, payload, CancellationToken.None)).Status);

            Assert.Equal(
                HotArticleOpenStatus.Found,
                (await h.Store.OpenReadAsync(commandId, CancellationToken.None)).Status);
            Assert.Equal(
                HotArticleOpenStatus.NotFound,
                (await h.Store.OpenReadAsync(
                    HashedMessageId.FromMessageId("<payload-id@example>"u8),
                    CancellationToken.None)).Status);
        }

        /// <summary>
        /// Verifies empty payload is accepted.
        /// </summary>
        [Fact]
        public async Task EmptyPayload_IsAccepted()
        {
            await using var h = await CreateAsync(capacity: 1024 * 1024);
            var id = HashedMessageId.FromMessageId("<empty@example>"u8);
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, ReadOnlyMemory<byte>.Empty, CancellationToken.None)).Status);
            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                Assert.Equal(0, open.Stream!.Length);
            }
        }

        /// <summary>
        /// Verifies duplicate identity is identity based without content compare.
        /// </summary>
        [Fact]
        public async Task DuplicateIdentity_IsIdentityBased_WithoutContentCompare()
        {
            await using var h = await CreateAsync(capacity: 1024 * 1024);
            var id = HashedMessageId.FromMessageId("<dup-id@example>"u8);
            var first = "AAAA"u8.ToArray();
            var second = "BBBB"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, first, CancellationToken.None)).Status);
            Assert.Equal(
                HotArticlePublishStatus.AlreadyExists,
                (await h.Store.PublishAsync(id, second, CancellationToken.None)).Status);

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            await using (open.Stream)
            {
                var got = new byte[4];
                Assert.Equal(4, await open.Stream!.ReadAsync(got));
                Assert.Equal(first, got);
            }
        }

        /// <summary>
        /// Verifies concurrent producers distinct ids.
        /// </summary>
        [Fact]
        public async Task ConcurrentProducers_DistinctIds()
        {
            await using var h = await CreateAsync(capacity: 16 * 1024 * 1024);
            var results = await Task.WhenAll(Enumerable.Range(0, 32).Select(async i =>
            {
                var id = HashedMessageId.FromMessageId(
                    System.Text.Encoding.ASCII.GetBytes("<mem-p-" + i + "@example>"));
                var payload = new byte[8192];
                payload.AsSpan().Fill((byte)i);
                await using var input = new MemoryStream(payload);
                return await h.Store.PublishAsync(id, input, payload.Length, CancellationToken.None);
            }));
            Assert.All(results, static r => Assert.Equal(HotArticlePublishStatus.Published, r.Status));
        }

        /// <summary>
        /// Verifies temp dump files are not recovered as completed.
        /// </summary>
        [Fact]
        public async Task TempDumpFiles_AreNotRecoveredAsCompleted()
        {
            var root = Path.Join(Path.GetTempPath(), "memdump-tmp-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                SegmentPathLayout.EnsureHotDirectory(root);
                var tmp = SegmentPathLayout.GetHotSegmentTempPath(root, 99);
                await File.WriteAllBytesAsync(tmp, new byte[] { 1, 2, 3, 4 });

                await using var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 1024 * 1024,
                });
                var report = await store.OpenAsync();
                Assert.Equal(0, report.RecordsAccepted);
                Assert.False(File.Exists(tmp), "Orphan .hsg.tmp files must be deleted at open.");
            }
            finally
            {
                try { Directory.Delete(root, true); } catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex)) { /* Best-effort temporary-directory cleanup. */ }
            }
        }

        /// <summary>
        /// Verifies published segments live directly under hot directory.
        /// </summary>
        [Fact]
        public async Task PublishedSegments_LiveDirectlyUnderHotDirectory()
        {
            await using var h = await CreateAsync(capacity: 64 * 1024);
            var payload = new byte[24 * 1024];
            for (var i = 0; i < 8; i++)
            {
                var id = HashedMessageId.FromMessageId(
                    System.Text.Encoding.ASCII.GetBytes("<flat-" + i + "@example>"));
                await using var input = new MemoryStream(payload);
                Assert.Equal(
                    HotArticlePublishStatus.Published,
                    (await h.Store.PublishAsync(id, input, payload.Length, CancellationToken.None)).Status);
            }

            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();

            var files = SegmentPathLayout.EnumerateHotSegmentFiles(h.Root).ToArray();
            Assert.NotEmpty(files);
            var hotRoot = Path.GetFullPath(h.Root);
            Assert.All(
                files,
                f =>
                {
                    Assert.Equal(hotRoot, Path.GetFullPath(Path.GetDirectoryName(f)!), StringComparer.OrdinalIgnoreCase);
                    Assert.Equal(
                        Path.GetDirectoryName(f),
                        Path.GetDirectoryName(SegmentPathLayout.GetHotSegmentTempPath(h.Root, 1)));
                });
            Assert.Empty(Directory.GetDirectories(h.Root));
            Assert.DoesNotContain(
                Directory.EnumerateFileSystemEntries(h.Root),
                static p => Path.GetFileName(p) is "segments" or "part00");

            var firstId = HashedMessageId.FromMessageId("<flat-0@example>"u8);
            var open = await h.Store.OpenReadAsync(firstId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await open.Stream!.DisposeAsync();
        }

        /// <summary>
        /// Creates and opens the scenario harness under a unique temp root.
        /// </summary>
        /// <param name="capacity">SegmentCapacityBytes.</param>
        /// <returns>Async result for the helper.</returns>
        private static async Task<Harness> CreateAsync(int capacity)
        {
            var root = Path.Join(Path.GetTempPath(), "memdump-h-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
            {
                RootDirectory = root,
                SegmentCapacityBytes = capacity,
                PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
            });
            await store.OpenAsync();
            return new Harness(root, store);
        }

        /// <summary>
        /// Verifies seal and dump without forced flush publishes and reads.
        /// </summary>
        /// <param name="mode">Dump persistence mode.</param>
        [Theory]
        [InlineData(MemoryDumpPersistenceMode.NoForcedFlush)]
        [InlineData(MemoryDumpPersistenceMode.DeferredFlush)]
        public async Task SealAndDump_WithoutForcedFlush_PublishesAndReads(MemoryDumpPersistenceMode mode)
        {
            var root = Path.Join(Path.GetTempPath(), "memdump-nf-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                var payload = new byte[24 * 1024];
                payload.AsSpan().Fill(0x55);
                await using var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 256 * 1024,
                    PersistenceMode = mode,
                });
                await store.OpenAsync();
                for (var i = 0; i < 12; i++)
                {
                    var mid = HashedMessageId.FromMessageId(
                        System.Text.Encoding.ASCII.GetBytes("<nf-" + mode + "-" + i + "@example>"));
                    await using var input = new MemoryStream(payload);
                    var r = await store.PublishAsync(mid, input, payload.Length, CancellationToken.None);
                    Assert.Equal(HotArticlePublishStatus.Published, r.Status);
                }

                await store.SealActiveAsync();
                var deadline = DateTime.UtcNow.AddSeconds(10);
                while (DateTime.UtcNow < deadline && store.Metrics.SegmentsDumped < 1)
                {
                    await Task.Delay(20);
                }

                Assert.True(store.Metrics.SegmentsDumped >= 1);
                Assert.Equal(0, store.Metrics.DumpFailures);
                Assert.Equal(0, store.Metrics.DumpFlushToDiskTicks);

                var id = HashedMessageId.FromMessageId(
                    System.Text.Encoding.ASCII.GetBytes("<nf-" + mode + "-0@example>"));
                var open = await store.OpenReadAsync(id, CancellationToken.None);
                Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                await using (open.Stream)
                {
                    var buf = new byte[payload.Length];
                    Assert.Equal(payload.Length, await open.Stream!.ReadAsync(buf));
                    Assert.Equal(payload, buf);
                }

                if (mode == MemoryDumpPersistenceMode.DeferredFlush)
                {
                    var deferDeadline = DateTime.UtcNow.AddSeconds(5);
                    while (DateTime.UtcNow < deferDeadline
                           && store.Metrics.DeferredFlushesCompleted + store.Metrics.DeferredFlushesSkipped < 1)
                    {
                        await Task.Delay(20);
                    }
                }
            }
            finally
            {
                try { Directory.Delete(root, true); } catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex)) { /* Best-effort temporary-directory cleanup. */ }
            }
        }

        /// <summary>
        /// Verifies dump metrics record phase timings when forced flush.
        /// </summary>
        [Fact]
        public async Task DumpMetrics_RecordPhaseTimings_WhenForcedFlush()
        {
            var root = Path.Join(Path.GetTempPath(), "memdump-ph-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                var payload = new byte[24 * 1024];
                await using var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 256 * 1024,
                    PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                });
                await store.OpenAsync();
                for (var i = 0; i < 12; i++)
                {
                    var mid = HashedMessageId.FromMessageId(
                        System.Text.Encoding.ASCII.GetBytes("<ph-" + i + "@example>"));
                    await using var input = new MemoryStream(payload);
                    Assert.Equal(
                        HotArticlePublishStatus.Published,
                        (await store.PublishAsync(mid, input, payload.Length, CancellationToken.None)).Status);
                }

                await store.SealActiveAsync();
                var deadline = DateTime.UtcNow.AddSeconds(10);
                while (DateTime.UtcNow < deadline && store.Metrics.SegmentsDumped < 1)
                {
                    await Task.Delay(20);
                }

                Assert.True(store.Metrics.SegmentsDumped >= 1);
                Assert.True(store.Metrics.DumpWriteTicks > 0);
                Assert.True(store.Metrics.DumpTotalTicks > 0);
                Assert.True(store.Metrics.DumpFlushToDiskTicks > 0 || store.Metrics.DumpCloseTicks > 0);

                var samples = store.Metrics.GetSegmentSamples();
                Assert.NotEmpty(samples);
                var sample = samples[^1];
                Assert.True(sample.BytesWritten > 0);
                Assert.True(sample.SealedUtcTicks > 0);
                Assert.True(sample.WriteStartedUtcTicks >= sample.SealedUtcTicks);
                Assert.True(sample.WriteCompletedUtcTicks >= sample.WriteStartedUtcTicks);
                Assert.True(sample.FlushToDiskStartedUtcTicks >= sample.WriteCompletedUtcTicks);
                Assert.True(sample.FlushToDiskCompletedUtcTicks >= sample.FlushToDiskStartedUtcTicks);
                Assert.True(sample.RenameCompletedUtcTicks >= sample.FlushToDiskCompletedUtcTicks);
                Assert.True(sample.BufferReleasedUtcTicks >= sample.RenameCompletedUtcTicks);
                Assert.True(sample.WriteStopwatchTicks > 0);
                Assert.True(sample.FlushToDiskStopwatchTicks > 0 || sample.CloseStopwatchTicks > 0);
                Assert.Equal(MemoryDumpPersistenceMode.FlushBeforePublish, sample.PersistenceMode);
                Assert.True(sample.WriteMebibytesPerSecond > 0);
                Assert.True(sample.ArticleCount > 0);
                Assert.True(sample.ActivatedUtcTicks > 0);
                Assert.True(sample.FirstRecordUtcTicks >= sample.ActivatedUtcTicks);
                Assert.True(sample.LastRecordUtcTicks >= sample.FirstRecordUtcTicks);
                Assert.True(sample.AppendWorkStopwatchTicks > 0);
                Assert.True(sample.FillMebibytesPerSecond > 0);
            }
            finally
            {
                try { Directory.Delete(root, true); } catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex)) { /* Best-effort temporary-directory cleanup. */ }
            }
        }

        /// <summary>
        /// Verifies publish framed memory commits and reads.
        /// </summary>
        [Fact]
        public async Task PublishFramedMemory_CommitsAndReads()
        {
            await using var h = await CreateAsync(capacity: 4 * 1024 * 1024);
            var id = HashedMessageId.FromMessageId("<mem-framed@example>"u8);
            var payload = "Subject: framed\r\n\r\nbody\r\n"u8.ToArray();
            var r = await h.Store.PublishAsync(id, payload, CancellationToken.None);
            Assert.Equal(HotArticlePublishStatus.Published, r.Status);

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(payload, ms.ToArray());
            }
        }

        /// <summary>
        /// Verifies dump metrics segment samples omit flush timestamps when no forced flush.
        /// </summary>
        [Fact]
        public async Task DumpMetrics_SegmentSamples_OmitFlushTimestamps_WhenNoForcedFlush()
        {
            var root = Path.Join(Path.GetTempPath(), "memdump-ph-nf-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                var payload = new byte[24 * 1024];
                await using var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 256 * 1024,
                    PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                });
                await store.OpenAsync();
                for (var i = 0; i < 12; i++)
                {
                    var mid = HashedMessageId.FromMessageId(
                        System.Text.Encoding.ASCII.GetBytes("<phnf-" + i + "@example>"));
                    await using var input = new MemoryStream(payload);
                    Assert.Equal(
                        HotArticlePublishStatus.Published,
                        (await store.PublishAsync(mid, input, payload.Length, CancellationToken.None)).Status);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();

                Assert.True(store.Metrics.SegmentsDumped >= 1);
                var samples = store.Metrics.GetSegmentSamples();
                Assert.NotEmpty(samples);
                var sample = samples[^1];
                Assert.Equal(0, sample.FlushToDiskStartedUtcTicks);
                Assert.Equal(0, sample.FlushToDiskCompletedUtcTicks);
                Assert.Equal(0, sample.FlushToDiskStopwatchTicks);
                Assert.Equal(0, sample.PersistenceFlushMebibytesPerSecond);
                Assert.True(sample.WriteMebibytesPerSecond > 0);
                Assert.True(sample.RenameCompletedUtcTicks > 0);
                Assert.True(sample.BufferReleasedUtcTicks >= sample.RenameCompletedUtcTicks);
            }
            finally
            {
                try { Directory.Delete(root, true); } catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex)) { /* Best-effort temporary-directory cleanup. */ }
            }
        }

        /// <summary>
        /// Temp root + store harness that deletes the directory on dispose.
        /// </summary>
        private sealed class Harness : IAsyncDisposable
        {
            /// <summary>
            /// Creates a harness owning the temporary root and opened store.
            /// </summary>
            /// <param name="root">The root argument.</param>
            /// <param name="store">The store argument.</param>
            public Harness(string root, MemoryDumpSegmentStore store)
            {
                Root = root;
                Store = store;
            }

            /// <summary>
            /// Temporary filesystem root owned by the harness.
            /// </summary>
            /// <value>Temporary filesystem root owned by the harness.</value>
            public string Root { get; }

            /// <summary>
            /// Opened MemoryDumpSegmentStore under test.
            /// </summary>
            /// <value>Opened MemoryDumpSegmentStore under test.</value>
            public MemoryDumpSegmentStore Store { get; }

            /// <summary>
            /// Releases owned store/index resources and deletes temporary directories when configured.
            /// </summary>
            public async ValueTask DisposeAsync()
            {
                await Store.DisposeAsync();
                try { Directory.Delete(Root, true); } catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex)) { /* Best-effort temporary-directory cleanup. */ }
            }
        }
    }
}
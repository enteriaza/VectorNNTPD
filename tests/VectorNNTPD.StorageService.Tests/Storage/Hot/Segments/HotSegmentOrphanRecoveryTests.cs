using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Deterministic coverage of the hot <c>.hsg</c> rename-before-SQLite failure window (F-P1-02)
    /// and explicit <see cref="StorageIndexRebuilder"/> recovery.
    /// </summary>
    public sealed class HotSegmentOrphanRecoveryTests
    {
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(30);

        [Fact]
        public async Task Rename_succeeds_sqlite_commit_fails_leaves_orphan_and_latches_dump_fault()
        {
            await using var fx = await Fixture.CreateAsync();
            fx.Store.TestAfterHotRenameBeforeSqliteAsync = () =>
                throw new InvalidOperationException("injected-sqlite-commit-failure");

            var id = HashedMessageId.FromMessageId("<orphan-a@test>"u8);
            var payload = "orphan-a-body\r\n"u8.ToArray();
            await PublishAndSealAsync(fx.Store, id, payload);

            await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

            Assert.True(fx.Store.HasDumpFault);
            Assert.True(fx.Store.Metrics.DumpFailures >= 1);

            var hsgFiles = SegmentPathLayout.EnumerateHotSegmentFiles(fx.HotRoot).ToArray();
            Assert.Single(hsgFiles);
            Assert.True(File.Exists(hsgFiles[0]));
            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentTempFiles(fx.HotRoot));

            Assert.False(fx.Index.TryGetSegment(ParseSegmentId(hsgFiles[0]), out _));
            Assert.False(fx.Index.TryGetArticle(id, out _));
            Assert.Empty(fx.Index.ListPublishedSegments());

            // Live RAM index still has the article from TAKETHIS commit; SQLite does not.
            Assert.True(fx.Store.ContainsPublished(id));
            Assert.True(fx.Store.TryGetLocator(id, out _));
        }

        [Fact]
        public async Task Restart_after_orphan_does_not_import_and_leaves_file_for_maintenance()
        {
            await using var fx = await Fixture.CreateAsync();
            fx.PreserveDirectories();
            var hotRoot = fx.HotRoot;
            var indexDir = fx.IndexDir;
            try
            {
                var goodId = HashedMessageId.FromMessageId("<good-b@test>"u8);
                var orphanId = HashedMessageId.FromMessageId("<orphan-b@test>"u8);

                // Durable indexed segment first.
                await PublishAndSealAsync(fx.Store, goodId, "good-b-body\r\n"u8.ToArray());
                await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);
                Assert.True(fx.Index.TryGetArticle(goodId, out _));
                var goodSegmentId = fx.Index.ListPublishedSegments().Single().SegmentId;

                // Orphan failure window on the next sealed segment.
                fx.Store.TestAfterHotRenameBeforeSqliteAsync = () =>
                    throw new InvalidOperationException("injected-sqlite-commit-failure");
                await PublishAndSealAsync(fx.Store, orphanId, "orphan-b-body\r\n"u8.ToArray());
                await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);
                Assert.True(fx.Store.HasDumpFault);
                Assert.False(fx.Index.TryGetArticle(orphanId, out _));

                var files = SegmentPathLayout.EnumerateHotSegmentFiles(hotRoot).OrderBy(static p => p).ToArray();
                Assert.Equal(2, files.Length);
                var orphanPath = files.Single(p => ParseSegmentId(p) != goodSegmentId);

                await fx.Store.DisposeAsync();
                await fx.Index.DisposeAsync();

                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                await using var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = hotRoot,
                        SegmentCapacityBytes = 256 * 1024,
                        LogicalMaxBytes = 1L << 30,
                        PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                    },
                    sqliteIndex: index);
                var report = await store.OpenAsync();
                Assert.False(store.HasDumpFault);
                Assert.True(store.LastStartupMetrics.LoadedFromSqlite);
                Assert.Equal(0, store.LastStartupMetrics.HsgFilesOpened);
                Assert.Equal(0, store.LastStartupMetrics.HotDirectoryEnumerationsForArticleIndex);
                Assert.Equal(0, report.SegmentFilesScanned);
                Assert.True(File.Exists(orphanPath));
                Assert.True(store.ContainsPublished(goodId));
                Assert.False(store.ContainsPublished(orphanId));
                Assert.True(index.TryGetArticle(goodId, out _));
                Assert.False(index.TryGetArticle(orphanId, out _));
                Assert.Single(index.ListPublishedSegments());
                Assert.True(index.TryGetSegment(goodSegmentId, out _));
            }
            finally
            {
                TryDelete(hotRoot);
                TryDelete(indexDir);
            }
        }

        [Fact]
        public async Task Explicit_rebuilder_recovers_orphan_then_store_serves_article()
        {
            await using var fx = await Fixture.CreateAsync();
            fx.PreserveDirectories();
            var hotRoot = fx.HotRoot;
            var indexDir = fx.IndexDir;
            var id = HashedMessageId.FromMessageId("<orphan-c@test>"u8);
            var payload = "orphan-c-body\r\n"u8.ToArray();
            try
            {
                fx.Store.TestAfterHotRenameBeforeSqliteAsync = () =>
                    throw new InvalidOperationException("injected-sqlite-commit-failure");
                await PublishAndSealAsync(fx.Store, id, payload);
                await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);
                var orphanPath = SegmentPathLayout.EnumerateHotSegmentFiles(hotRoot).Single();

                await fx.Store.DisposeAsync();
                await fx.Index.DisposeAsync();

                await using (var index = CreateIndex(indexDir))
                {
                    await index.OpenAsync();
                    Assert.False(index.TryGetArticle(id, out _));

                    var report = StorageIndexRebuilder.Rebuild(index, hotRoot, []);
                    Assert.True(report.FilesScanned >= 1);
                    Assert.True(report.OrphanSegmentsImported >= 1);
                    Assert.True(report.ArticlesImported >= 1);
                    Assert.True(index.TryGetArticle(id, out var row));
                    Assert.Equal(ParseSegmentId(orphanPath), row.SegmentId);

                    // Idempotent repeat.
                    var again = StorageIndexRebuilder.Rebuild(index, hotRoot, []);
                    Assert.True(again.FilesScanned >= 1);
                    Assert.Equal(0, again.OrphanSegmentsImported);
                    Assert.True(index.TryGetArticle(id, out _));
                }

                await using (var index = CreateIndex(indexDir))
                {
                    await index.OpenAsync();
                    await using var store = new MemoryDumpSegmentStore(
                        new MemoryDumpSegmentOptions
                        {
                            RootDirectory = hotRoot,
                            SegmentCapacityBytes = 256 * 1024,
                            LogicalMaxBytes = 1L << 30,
                            PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                        },
                        sqliteIndex: index);
                    await store.OpenAsync();
                    Assert.True(store.ContainsPublished(id));
                    var open = await store.OpenReadAsync(id, CancellationToken.None);
                    Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                    await using (open.Stream)
                    {
                        using var ms = new MemoryStream();
                        await open.Stream!.CopyToAsync(ms);
                        Assert.Equal(payload, ms.ToArray());
                    }
                }
            }
            finally
            {
                TryDelete(hotRoot);
                TryDelete(indexDir);
            }
        }

        [Fact]
        public async Task Rebuilder_skips_corrupt_incomplete_and_temp_files_without_deleting_them()
        {
            var hotRoot = Path.Combine(Path.GetTempPath(), "orphan-bad-" + Guid.NewGuid().ToString("N"));
            var indexDir = Path.Combine(Path.GetTempPath(), "orphan-bad-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(hotRoot);
            Directory.CreateDirectory(indexDir);
            SegmentPathLayout.EnsureHotDirectory(hotRoot);

            try
            {
                // Valid orphan that should import.
                var goodId = HashedMessageId.FromMessageId("<good-d@test>"u8);
                var goodPayload = "good-d\r\n"u8.ToArray();
                await using (var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = hotRoot,
                        SegmentCapacityBytes = 256 * 1024,
                        LogicalMaxBytes = 1L << 30,
                        PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                    }))
                {
                    await store.OpenAsync();
                    await PublishAndSealAsync(store, goodId, goodPayload);
                    await store.WaitForIdleDumpAsync().WaitAsync(Safety);
                }

                var validPath = SegmentPathLayout.EnumerateHotSegmentFiles(hotRoot).Single();

                var corruptPath = SegmentPathLayout.GetHotSegmentPath(hotRoot, 9001);
                await File.WriteAllBytesAsync(corruptPath, [0xDE, 0xAD, 0xBE, 0xEF, 0x00, 0x01, 0x02, 0x03]);

                var shortPath = SegmentPathLayout.GetHotSegmentPath(hotRoot, 9002);
                await File.WriteAllBytesAsync(shortPath, [1, 2, 3]);

                var tempPath = SegmentPathLayout.GetHotSegmentTempPath(hotRoot, 9003);
                await File.WriteAllBytesAsync(tempPath, new byte[SegmentRecordFormat.SegmentHeaderSize + 16]);

                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                var report = StorageIndexRebuilder.Rebuild(index, hotRoot, []);

                Assert.True(index.TryGetArticle(goodId, out _));
                Assert.False(index.TryGetSegment(9001, out _));
                Assert.False(index.TryGetSegment(9002, out _));
                Assert.False(index.TryGetSegment(9003, out _));
                Assert.True(report.CorruptSkipped >= 1 || report.IncompleteSkipped >= 1);
                Assert.True(File.Exists(corruptPath));
                Assert.True(File.Exists(shortPath));
                Assert.True(File.Exists(tempPath));
                Assert.True(File.Exists(validPath));
                Assert.DoesNotContain(
                    report.Notes,
                    n => n.Contains(tempPath, StringComparison.OrdinalIgnoreCase));
            }
            finally
            {
                TryDelete(hotRoot);
                TryDelete(indexDir);
            }
        }

        [Fact]
        public async Task Sqlite_commit_success_then_bookkeeping_fault_is_not_treated_as_orphan()
        {
            await using var fx = await Fixture.CreateAsync();
            fx.PreserveDirectories();
            var hotRoot = fx.HotRoot;
            var indexDir = fx.IndexDir;
            var id = HashedMessageId.FromMessageId("<commit-ok@test>"u8);
            var payload = "commit-ok-body\r\n"u8.ToArray();
            try
            {
                fx.Store.TestAfterSqliteCommitAsync = () =>
                    throw new InvalidOperationException("injected-post-commit-bookkeeping-failure");
                await PublishAndSealAsync(fx.Store, id, payload);
                await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

                Assert.True(fx.Store.HasDumpFault);
                Assert.True(fx.Index.TryGetArticle(id, out _));
                Assert.Single(fx.Index.ListPublishedSegments());
                Assert.Single(SegmentPathLayout.EnumerateHotSegmentFiles(hotRoot));

                await fx.Store.DisposeAsync();
                await fx.Index.DisposeAsync();

                await using (var index = CreateIndex(indexDir))
                {
                    await index.OpenAsync();
                    Assert.True(index.TryGetArticle(id, out _));

                    var before = index.ListPublishedSegments().Count;
                    var report = StorageIndexRebuilder.Rebuild(index, hotRoot, []);
                    Assert.Equal(0, report.OrphanSegmentsImported);
                    Assert.Equal(before, index.ListPublishedSegments().Count);
                }

                await using (var index = CreateIndex(indexDir))
                {
                    await index.OpenAsync();
                    await using var store = new MemoryDumpSegmentStore(
                        new MemoryDumpSegmentOptions
                        {
                            RootDirectory = hotRoot,
                            SegmentCapacityBytes = 256 * 1024,
                            LogicalMaxBytes = 1L << 30,
                            PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                        },
                        sqliteIndex: index);
                    await store.OpenAsync();
                    Assert.False(store.HasDumpFault);
                    Assert.True(store.ContainsPublished(id));
                    var open = await store.OpenReadAsync(id, CancellationToken.None);
                    Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                    await using (open.Stream)
                    {
                        using var ms = new MemoryStream();
                        await open.Stream!.CopyToAsync(ms);
                        Assert.Equal(payload, ms.ToArray());
                    }
                }
            }
            finally
            {
                TryDelete(hotRoot);
                TryDelete(indexDir);
            }
        }

        private static async Task PublishAndSealAsync(
            MemoryDumpSegmentStore store,
            HashedMessageId id,
            byte[] payload)
        {
            await using var input = new MemoryStream(payload);
            var result = await store.PublishAsync(id, input, payload.Length, CancellationToken.None);
            Assert.Equal(HotArticlePublishStatus.Published, result.Status);
            await store.SealActiveAsync();
        }

        private static uint ParseSegmentId(string path)
        {
            var name = Path.GetFileNameWithoutExtension(path);
            Assert.StartsWith("seg-", name, StringComparison.Ordinal);
            return uint.Parse(name.AsSpan(4));
        }

        private static StorageSqliteIndex CreateIndex(string directory) =>
            new(Options.Create(new StorageIndexOptions
            {
                Directory = directory,
                FileName = "articles.db",
                Enabled = true,
            }));

        private static void TryDelete(string path)
        {
            try
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, recursive: true);
                }
            }
            catch (Exception)
            {
            }
        }

        private sealed class Fixture : IAsyncDisposable
        {
            private int _disposed;
            private int _deleteDirectories = 1;

            private Fixture(
                string hotRoot,
                string indexDir,
                StorageSqliteIndex index,
                MemoryDumpSegmentStore store)
            {
                HotRoot = hotRoot;
                IndexDir = indexDir;
                Index = index;
                Store = store;
            }

            public string HotRoot { get; }

            public string IndexDir { get; }

            public StorageSqliteIndex Index { get; }

            public MemoryDumpSegmentStore Store { get; }

            /// <summary>
            /// Leaves hot/index directories on disk after dispose so a later reopen can observe them.
            /// Caller must delete the directories.
            /// </summary>
            public void PreserveDirectories() => Volatile.Write(ref _deleteDirectories, 0);

            public static async Task<Fixture> CreateAsync()
            {
                var hotRoot = Path.Combine(Path.GetTempPath(), "orphan-hot-" + Guid.NewGuid().ToString("N"));
                var indexDir = Path.Combine(Path.GetTempPath(), "orphan-idx-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(hotRoot);
                Directory.CreateDirectory(indexDir);
                var index = CreateIndex(indexDir);
                await index.OpenAsync();
                var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = hotRoot,
                        SegmentCapacityBytes = 256 * 1024,
                        LogicalMaxBytes = 1L << 30,
                        PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                    },
                    sqliteIndex: index);
                await store.OpenAsync();
                return new Fixture(hotRoot, indexDir, index, store);
            }

            public async ValueTask DisposeAsync()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 1)
                {
                    return;
                }

                try
                {
                    await Store.DisposeAsync();
                }
                catch (Exception)
                {
                    // Already disposed by multi-phase tests.
                }

                try
                {
                    await Index.DisposeAsync();
                }
                catch (Exception)
                {
                    // Already disposed by multi-phase tests.
                }

                if (Volatile.Read(ref _deleteDirectories) == 1)
                {
                    TryDelete(HotRoot);
                    TryDelete(IndexDir);
                }
            }
        }
    }
}

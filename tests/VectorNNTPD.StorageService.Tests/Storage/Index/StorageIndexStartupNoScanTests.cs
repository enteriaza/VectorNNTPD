using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;

namespace VectorNNTPD.StorageService.Tests.Storage.Index
{
    /// <summary>
    /// Locks normal OpenAsync to SQLite-only index load without opening or enumerating .hsg content.
    /// </summary>
    public sealed class StorageIndexStartupNoScanTests
    {
        /// <summary>
        /// Verifies open with SQLite loads articles without opening .hsg files.
        /// </summary>
        [Fact]
        public async Task OpenAsync_WithSqlite_LoadsArticlesWithoutOpeningHsgFiles()
        {
            var root = Path.Join(Path.GetTempPath(), "noscan-hot-" + Guid.NewGuid().ToString("N"));
            var indexDir = Path.Join(Path.GetTempPath(), "noscan-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(indexDir);
            var id = HashedMessageId.FromMessageId("<noscan@example>"u8);
            var payload = new byte[4096];
            payload.AsSpan().Fill(0xAB);

            try
            {
                string hsgPath;
                await using (var index = CreateIndex(indexDir))
                {
                    await index.OpenAsync();
                    await using var store = new MemoryDumpSegmentStore(
                        new MemoryDumpSegmentOptions
                        {
                            RootDirectory = root,
                            SegmentCapacityBytes = 64 * 1024,
                            PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                        },
                        sqliteIndex: index);
                    await store.OpenAsync();
                    await using (var input = new MemoryStream(payload))
                    {
                        Assert.Equal(
                            HotArticlePublishStatus.Published,
                            (await store.PublishAsync(id, input, payload.Length, CancellationToken.None)).Status);
                    }

                    await store.SealActiveAsync();
                    await store.WaitForIdleDumpAsync();
                    hsgPath = SegmentPathLayout.EnumerateHotSegmentFiles(root).Single();
                }

                // Rename the published file so any accidental open/parse would fail hard.
                var hidden = hsgPath + ".hidden";
                File.Move(hsgPath, hidden);

                await using (var index = CreateIndex(indexDir))
                {
                    await index.OpenAsync();
                    await using var store = new MemoryDumpSegmentStore(
                        new MemoryDumpSegmentOptions
                        {
                            RootDirectory = root,
                            SegmentCapacityBytes = 64 * 1024,
                            PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                        },
                        sqliteIndex: index);
                    var report = await store.OpenAsync();
                    var metrics = store.LastStartupMetrics;

                    Assert.True(metrics.LoadedFromSqlite);
                    Assert.Equal(0, metrics.HsgFilesOpened);
                    Assert.Equal(0, metrics.SegmentBytesRead);
                    Assert.Equal(0, metrics.HotDirectoryEnumerationsForArticleIndex);
                    Assert.Equal(0, metrics.ColdDirectoryEnumerationsForArticleIndex);
                    Assert.True(metrics.PublishedSegmentRowsLoaded >= 1);
                    Assert.True(metrics.ArticleRowsLoaded >= 1);
                    Assert.Equal(0, report.SegmentFilesScanned);
                    Assert.True(store.TryGetLocator(id, out _));

                    // Index hit from SQLite/RAM; open fails because the file was moved (I/O, not a miss).
                    var open = await store.OpenReadAsync(id, CancellationToken.None);
                    Assert.Equal(HotArticleOpenStatus.StorageError, open.Status);
                    Assert.Contains(
                        index.ListAllSegments(),
                        static s => s.State is IndexedSegmentState.Missing or IndexedSegmentState.Published);
                }

                File.Move(hidden, hsgPath);
            }
            finally
            {
                TryDelete(root);
                TryDelete(indexDir);
            }
        }
        /// <summary>
        /// Verifies open does not enumerate cold for article index.
        /// </summary>
        [Fact]
        public async Task OpenAsync_DoesNotEnumerateColdForArticleIndex()
        {
            var root = Path.Join(Path.GetTempPath(), "noscan-coldhot-" + Guid.NewGuid().ToString("N"));
            var jbod = Path.Join(Path.GetTempPath(), "noscan-jbod-" + Guid.NewGuid().ToString("N"));
            var indexDir = Path.Join(Path.GetTempPath(), "noscan-cold-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(jbod);
            Directory.CreateDirectory(indexDir);

            // Plant an unreadable decoy cold tree that would explode a content scan.
            var decoyDir = Path.Join(jbod, "aa");
            Directory.CreateDirectory(decoyDir);
            var decoy = Path.Join(decoyDir, "seg-00999999.hsg");
            await File.WriteAllBytesAsync(decoy, [1, 2, 3, 4]);

            try
            {
                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                await using var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = root,
                        SegmentCapacityBytes = 64 * 1024,
                        PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                    },
                    sqliteIndex: index,
                    coldDestinations: [("jbod-0000", jbod)]);
                await store.OpenAsync();
                Assert.Equal(0, store.LastStartupMetrics.ColdDirectoryEnumerationsForArticleIndex);
                Assert.Equal(0, store.LastStartupMetrics.HsgFilesOpened);

                // RecoverMigrationState must not parse decoy contents either.
                store.RecoverMigrationState([("jbod-0000", jbod)]);
                Assert.False(index.TryGetSegment(999999, out _));
            }
            finally
            {
                TryDelete(root);
                TryDelete(jbod);
                TryDelete(indexDir);
            }
        }
        /// <summary>
        /// Verifies corrupt SQLite fails open without scanning segments.
        /// </summary>
        [Fact]
        public async Task CorruptSqlite_FailsOpen_WithoutScanningSegments()
        {
            var root = Path.Join(Path.GetTempPath(), "noscan-corrupt-" + Guid.NewGuid().ToString("N"));
            var indexDir = Path.Join(Path.GetTempPath(), "noscan-corrupt-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(indexDir);
            var dbPath = Path.Join(indexDir, "ArticlesDB.sqlite");
            await File.WriteAllTextAsync(dbPath, "not-a-sqlite-database");

            // Plant a valid-looking segment that must not be used as a fallback rebuild source.
            SegmentPathLayout.EnsureHotDirectory(root);
            var path = SegmentPathLayout.GetHotSegmentPath(root, 1);
            await using (var fs = new FileStream(path, FileMode.CreateNew, FileAccess.Write))
            {
                Span<byte> header = stackalloc byte[SegmentRecordFormat.SegmentHeaderSize];
                SegmentRecordFormat.WriteSegmentHeader(header, 1, 0, 0);
                fs.Write(header);
            }

            try
            {
                await using var index = CreateIndex(indexDir);
                var ex = await Assert.ThrowsAsync<InvalidOperationException>(async () => await index.OpenAsync());
                Assert.Contains("does not rebuild", ex.Message, StringComparison.OrdinalIgnoreCase);

                await using var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = root,
                        SegmentCapacityBytes = 64 * 1024,
                    },
                    sqliteIndex: index);
                await Assert.ThrowsAsync<InvalidOperationException>(async () => await store.OpenAsync());
            }
            finally
            {
                TryDelete(root);
                TryDelete(indexDir);
            }
        }
        /// <summary>
        /// Verifies explicit rebuild imports from segment files.
        /// </summary>
        [Fact]
        public async Task ExplicitRebuild_ImportsFromSegmentFiles()
        {
            var root = Path.Join(Path.GetTempPath(), "rebuild-hot-" + Guid.NewGuid().ToString("N"));
            var indexDir = Path.Join(Path.GetTempPath(), "rebuild-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(indexDir);
            var id = HashedMessageId.FromMessageId("<rebuild@example>"u8);
            var payload = "rebuild-body\r\n"u8.ToArray();

            try
            {
                await using (var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = root,
                        SegmentCapacityBytes = 64 * 1024,
                        PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                    }))
                {
                    await store.OpenAsync();
                    await using var input = new MemoryStream(payload);
                    await store.PublishAsync(id, input, payload.Length, CancellationToken.None);
                    await store.SealActiveAsync();
                    await store.WaitForIdleDumpAsync();
                }

                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                Assert.Empty(index.ListPublishedSegments());

                var progressHits = 0;
                var report = StorageIndexRebuilder.Rebuild(
                    index,
                    root,
                    [],
                    progress: _ => progressHits++);
                Assert.True(report.FilesScanned >= 1);
                Assert.True(report.SegmentsImported >= 1);
                Assert.True(progressHits >= 1);
                Assert.True(index.TryGetArticle(id, out _));

                // Repeatable / restartable.
                var again = StorageIndexRebuilder.Rebuild(index, root, []);
                Assert.True(again.FilesScanned >= 1);
                Assert.True(index.TryGetArticle(id, out _));
            }
            finally
            {
                TryDelete(root);
                TryDelete(indexDir);
            }
        }
        /// <summary>
        /// Verifies missing segment file does not trigger full rebuild on open.
        /// </summary>
        [Fact]
        public async Task MissingSegmentFile_DoesNotTriggerFullRebuildOnOpen()
        {
            var root = Path.Join(Path.GetTempPath(), "noscan-missing-" + Guid.NewGuid().ToString("N"));
            var indexDir = Path.Join(Path.GetTempPath(), "noscan-missing-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(indexDir);
            var id = HashedMessageId.FromMessageId("<missing-seg@example>"u8);

            try
            {
                await using (var index = CreateIndex(indexDir))
                {
                    await index.OpenAsync();
                    var entry = new SegmentIndexEntry(42, 64, 8);
                    index.CommitHotSegmentPublished(
                        42,
                        "seg-00000042.hsg",
                        100,
                        [(id, entry)],
                        DateTimeOffset.UtcNow);
                }

                await using (var index = CreateIndex(indexDir))
                {
                    await index.OpenAsync();
                    await using var store = new MemoryDumpSegmentStore(
                        new MemoryDumpSegmentOptions
                        {
                            RootDirectory = root,
                            SegmentCapacityBytes = 64 * 1024,
                        },
                        sqliteIndex: index);
                    await store.OpenAsync();
                    Assert.True(store.LastStartupMetrics.LoadedFromSqlite);
                    Assert.Equal(0, store.LastStartupMetrics.HsgFilesOpened);
                    Assert.True(store.TryGetLocator(id, out _));
                    Assert.True(index.TryGetSegment(42, out var seg));
                    Assert.Equal(IndexedSegmentState.Published, seg.State);
                }
            }
            finally
            {
                TryDelete(root);
                TryDelete(indexDir);
            }
        }

        /// <summary>
        /// Creates a StorageSqliteIndex bound to the given directory for the test.
        /// </summary>
        /// <param name="directory">Directory that holds the temporary index or inventory.</param>
        /// <returns>Result used by the surrounding StorageService test.</returns>
        private static StorageSqliteIndex CreateIndex(string directory, string fileName = "ArticlesDB.sqlite") =>
            new(Options.Create(new StorageIndexOptions { Enabled = true, Synchronous = "NORMAL", BusyTimeoutMs = 5_000 }), Path.Join(directory, fileName));

        /// <summary>
        /// Best-effort recursive delete that swallows cleanup failures.
        /// </summary>
        /// <param name="path">Filesystem path under test.</param>
        private static void TryDelete(string path)
        {
            try
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, recursive: true);
                }
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }
        }
    }
}

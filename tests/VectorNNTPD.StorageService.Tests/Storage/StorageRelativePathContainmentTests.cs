using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;
using VectorNNTPD.StorageService.Storage.Reconciliation;

namespace VectorNNTPD.StorageService.Tests.Storage
{
    /// <summary>
    /// Regresses containment of persisted storage relative paths and progress database file names.
    /// </summary>
    public sealed class StorageRelativePathContainmentTests
    {
        [Theory]
        [InlineData("seg-00000001.hsg")]
        [InlineData("00/seg-00000001.hsg")]
        [InlineData("00\\seg-00000001.hsg")]
        public void Contained_relative_paths_resolve_beneath_the_volume_root(string relative)
        {
            var root = NewDir("rel-ok");
            try
            {
                Assert.True(StorageRelativePath.TryResolveContainedRelative(root, relative, out var full));
                var expected = Path.GetFullPath(Path.Join(root, relative.Replace('\\', Path.DirectorySeparatorChar).Replace('/', Path.DirectorySeparatorChar)));
                Assert.Equal(expected, full);
                Assert.StartsWith(Path.GetFullPath(root) + Path.DirectorySeparatorChar, full, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                TryDelete(root);
            }
        }

        [Theory]
        [InlineData("../outside.hsg")]
        [InlineData("00/../../outside.hsg")]
        [InlineData("..\\outside.hsg")]
        [InlineData("./seg-00000001.hsg")]
        [InlineData("00//seg-00000001.hsg")]
        [InlineData("")]
        [InlineData("   ")]
        public void Escaping_or_ambiguous_relative_paths_are_rejected(string relative)
        {
            var root = NewDir("rel-bad");
            try
            {
                Assert.False(StorageRelativePath.TryResolveContainedRelative(root, relative, out var full));
                Assert.Equal(string.Empty, full);
            }
            finally
            {
                TryDelete(root);
            }
        }

        [Fact]
        public void Rooted_relative_paths_are_rejected()
        {
            var root = NewDir("rel-rooted");
            var outside = NewDir("rel-outside");
            try
            {
                var absolute = Path.Join(outside, "seg-00000001.hsg");
                Assert.False(StorageRelativePath.TryResolveContainedRelative(root, absolute, out _));
            }
            finally
            {
                TryDelete(root);
                TryDelete(outside);
            }
        }

        [Fact]
        public void Filesystem_root_base_accepts_a_contained_leaf()
        {
            var root = Path.GetPathRoot(Path.GetFullPath(Path.GetTempPath()))!;
            var combined = StorageRelativePath.CombineUnder(root, "vectornntp-leaf");
            Assert.Equal(Path.Join(root, "vectornntp-leaf"), combined);
            Assert.True(StorageRelativePath.TryResolveContainedRelative(root, "vectornntp-leaf", out var full));
            Assert.Equal(Path.GetFullPath(Path.Join(root, "vectornntp-leaf")), full);
        }

        [Fact]
        public async Task Reopen_does_not_follow_a_persisted_relative_path_outside_the_hot_root()
        {
            var parent = NewDir("rel-store");
            var root = Path.Join(parent, "hot");
            var outside = Path.Join(parent, "outside");
            var indexDir = Path.Join(parent, "index");
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(outside);
            Directory.CreateDirectory(indexDir);
            var id = HashedMessageId.FromMessageId("<escape-hot@example>"u8);
            var payload = new byte[4 * 1024];
            payload.AsSpan().Fill(0x3C);
            var dbPath = Path.Join(indexDir, "ArticlesDB.sqlite");

            try
            {
                await using (var index = CreateIndex(dbPath))
                {
                    await index.OpenAsync();
                    await using var store = OpenStore(root, index);
                    await store.OpenAsync();
                    await using (var input = new MemoryStream(payload))
                    {
                        Assert.Equal(
                            HotArticlePublishStatus.Published,
                            (await store.PublishAsync(id, input, payload.Length, CancellationToken.None)).Status);
                    }

                    await store.SealActiveAsync();
                    await store.WaitForIdleDumpAsync();
                }

                var published = Directory.GetFiles(root, "*.hsg", SearchOption.AllDirectories);
                Assert.Single(published);
                var escaped = Path.Join(outside, Path.GetFileName(published[0]));
                File.Move(published[0], escaped);
                RewriteRelativePath(dbPath, "../outside/" + Path.GetFileName(escaped));

                await using (var index = CreateIndex(dbPath))
                {
                    await index.OpenAsync();
                    await using var store = OpenStore(root, index);
                    var error = await Assert.ThrowsAsync<InvalidOperationException>(() => store.OpenAsync());
                    Assert.Contains("no resolved storage location", error.Message, StringComparison.Ordinal);
                }

                Assert.True(File.Exists(escaped));
            }
            finally
            {
                SqliteConnection.ClearAllPools();
                TryDelete(parent);
            }
        }

        [Fact]
        public async Task Reconciler_marks_an_escaping_relative_path_missing_without_using_the_outside_file()
        {
            var parent = NewDir("rel-reconcile");
            var root = Path.Join(parent, "hot");
            var outside = Path.Join(parent, "outside");
            var indexDir = Path.Join(parent, "index");
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(outside);
            Directory.CreateDirectory(indexDir);
            var dbPath = Path.Join(indexDir, "ArticlesDB.sqlite");
            var outsideFile = Path.Join(outside, "seg-00004242.hsg");
            await File.WriteAllBytesAsync(outsideFile, [1, 2, 3, 4]);

            try
            {
                await using var index = CreateIndex(dbPath);
                await index.OpenAsync();
                index.CommitRecoveredPublishedSegment(
                    new IndexedSegmentRow(
                        4242u,
                        StorageIndexConstants.HotVolumeId,
                        IndexedStorageTier.Hot,
                        "../outside/seg-00004242.hsg",
                        "seg-00004242.hsg",
                        4,
                        IndexedSegmentState.Published,
                        DateTimeOffset.UtcNow,
                        DateTimeOffset.UtcNow,
                        DateTimeOffset.UtcNow),
                    []);

                var report = StorageIndexReconciler.ReconcileAndLoad(
                    index,
                    new SegmentArticleIndex(),
                    root,
                    [],
                    DateTimeOffset.UtcNow);

                Assert.True(report.SegmentsMarkedMissing >= 1);
                Assert.True(index.TryGetSegment(4242u, out var row));
                Assert.Equal(IndexedSegmentState.Missing, row.State);
                Assert.Contains(report.Notes, static note => note.Contains("escapes its volume root", StringComparison.Ordinal));
                Assert.True(File.Exists(outsideFile));
            }
            finally
            {
                SqliteConnection.ClearAllPools();
                TryDelete(parent);
            }
        }

        [Fact]
        public async Task Comparer_reports_an_escaping_relative_path_as_corrupt_without_probing_outside()
        {
            var parent = NewDir("rel-compare");
            var jbod = Path.Join(parent, "jbod");
            var outside = Path.Join(parent, "outside");
            var indexDir = Path.Join(parent, "index");
            Directory.CreateDirectory(jbod);
            Directory.CreateDirectory(outside);
            Directory.CreateDirectory(indexDir);
            var dbPath = Path.Join(indexDir, "ArticlesDB.sqlite");
            var outsideFile = Path.Join(outside, "seg-00000042.hsg");
            await File.WriteAllBytesAsync(outsideFile, [1, 2, 3, 4]);

            try
            {
                await using var index = CreateIndex(dbPath);
                await index.OpenAsync();
                var id = HashedMessageId.FromMessageId("<escape-cold@test>"u8);
                index.CommitHotSegmentPublished(
                    42,
                    "seg-00000042.hsg",
                    4,
                    [(id, new SegmentIndexEntry(42, 64, 4))],
                    DateTimeOffset.UtcNow);
                index.CommitColdSegmentLocation(42, "jbod-0000", "../outside/seg-00000042.hsg", 4, DateTimeOffset.UtcNow);

                var snap = new StorageReconciliationWorkerSnapshot();
                var findings = new List<StorageReconciliationDiscrepancy>();
                StorageReconciliationComparer.CompareIndexedSegments(
                    index,
                    "jbod-0000",
                    "key",
                    jbod,
                    volumeReadable: true,
                    snap,
                    findings.Add);

                Assert.Contains(
                    findings,
                    static f => f.Kind == StorageReconciliationDiscrepancyKind.CorruptOrIncompleteSegment
                        && f.Detail == "relative-path-escapes-root");
                Assert.DoesNotContain(findings, static f => f.Kind == StorageReconciliationDiscrepancyKind.MissingPhysicalSegment);
                Assert.Equal(1, snap.CorruptOrIncomplete);
                Assert.True(File.Exists(outsideFile));
            }
            finally
            {
                SqliteConnection.ClearAllPools();
                TryDelete(parent);
            }
        }

        [Theory]
        [InlineData("../escaped.db")]
        [InlineData("nested/escaped.db")]
        [InlineData("..")]
        public async Task Progress_store_rejects_a_file_name_that_leaves_the_progress_directory(string fileName)
        {
            var parent = NewDir("rel-progress");
            var directory = Path.Join(parent, "progress");
            Directory.CreateDirectory(directory);
            try
            {
                await using var progress = new StorageReconciliationProgressStore();
                await Assert.ThrowsAnyAsync<ArgumentException>(() => progress.OpenAsync(directory, fileName));
                Assert.False(File.Exists(Path.Join(parent, "escaped.db")));
                Assert.Empty(Directory.GetFiles(directory));

                var result = new StorageReconciliationOptionsValidator().Validate(
                    null,
                    new StorageReconciliationOptions { ProgressFileName = fileName });
                Assert.True(result.Failed);
            }
            finally
            {
                SqliteConnection.ClearAllPools();
                TryDelete(parent);
            }
        }

        [Fact]
        public async Task Progress_store_accepts_a_single_file_name()
        {
            var directory = NewDir("rel-progress-ok");
            try
            {
                await using var progress = new StorageReconciliationProgressStore();
                await progress.OpenAsync(directory, "reconcile-progress.db");
                Assert.Equal(
                    Path.GetFullPath(Path.Join(directory, "reconcile-progress.db")),
                    Path.GetFullPath(progress.DatabasePath!));
                Assert.True(File.Exists(progress.DatabasePath));

                var result = new StorageReconciliationOptionsValidator().Validate(
                    null,
                    new StorageReconciliationOptions { ProgressFileName = "reconcile-progress.db" });
                Assert.True(result.Succeeded);
            }
            finally
            {
                SqliteConnection.ClearAllPools();
                TryDelete(directory);
            }
        }

        private static MemoryDumpSegmentStore OpenStore(string root, StorageSqliteIndex index) =>
            new(
                new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 128 * 1024,
                    PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                },
                sqliteIndex: index);

        private static StorageSqliteIndex CreateIndex(string databasePath) =>
            new(
                Options.Create(new StorageIndexOptions { Enabled = true, Synchronous = "NORMAL", BusyTimeoutMs = 5_000 }),
                databasePath);

        private static void RewriteRelativePath(string databasePath, string relativePath)
        {
            using var connection = new SqliteConnection("Data Source=" + databasePath);
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = "UPDATE segments SET relative_path = $rel;";
            command.Parameters.AddWithValue("$rel", relativePath);
            Assert.True(command.ExecuteNonQuery() >= 1);
        }

        private static string NewDir(string prefix)
        {
            var path = Path.Join(Path.GetTempPath(), prefix + "-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(path);
            return path;
        }

        private static void TryDelete(string path)
        {
            try
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, recursive: true);
                }
            }
            catch (IOException ex)
            {
                _ = ex.HResult;
            }
            catch (UnauthorizedAccessException ex)
            {
                _ = ex.HResult;
            }
        }
    }
}

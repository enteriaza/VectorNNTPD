using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;
using VectorNNTPD.StorageService.Storage.Reconciliation;

namespace VectorNNTPD.StorageService.Tests.Storage.Index
{
    /// <summary>
    /// M2 operational orphan visibility: detect/dry-run, hot vs cold classification, dual-copy safety,
    /// physical vs logical accounting, and idempotent offline recovery without auto-import.
    /// </summary>
    public sealed class StorageOrphanOperationalVisibilityTests
    {
        /// <summary>Safety bound for dump/idle waits.</summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(30);

        /// <summary>
        /// Rename-before-SQLite failure leaves a final hot orphan; Detect finds it; OpenAsync does not import.
        /// </summary>
        [Fact]
        public async Task Hot_orphan_survives_restart_and_is_visible_to_detect_without_import()
        {
            await using var fx = await Fixture.CreateAsync();
            fx.PreserveDirectories();
            var hotRoot = fx.HotRoot;
            var indexDir = fx.IndexDir;
            var id = HashedMessageId.FromMessageId("<m2-hot-orphan@test>"u8);
            var payload = "m2-hot-orphan\r\n"u8.ToArray();
            try
            {
                fx.Store.TestAfterHotRenameBeforeSqliteAsync = () =>
                    throw new InvalidOperationException("injected-sqlite-commit-failure");
                await PublishAndSealAsync(fx.Store, id, payload);
                await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

                var orphanPath = SegmentPathLayout.EnumerateHotSegmentFiles(hotRoot).Single();
                var orphanBytes = new FileInfo(orphanPath).Length;
                Assert.False(fx.Index.TryGetArticle(id, out _));
                Assert.Empty(fx.Index.ListPublishedSegments());
                // Same-process dump fault may still retain sealed-buffer accounting; SQLite does not.

                await fx.Store.DisposeAsync();
                await fx.Index.DisposeAsync();

                await using (var indexForOpen = CreateIndex(indexDir))
                {
                    await indexForOpen.OpenAsync();
                    await using var store = CreateStore(hotRoot, indexForOpen);
                    await store.OpenAsync();
                    Assert.False(store.ContainsPublished(id));
                    Assert.Equal(0, store.LastStartupMetrics.HsgFilesOpened);
                    Assert.True(File.Exists(orphanPath));
                    Assert.Equal(0, store.HotRetainedBytes);
                }

                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                var inventory = StorageIndexRebuilder.Detect(index, hotRoot, []);
                Assert.True(inventory.InventoryComplete);
                Assert.Equal(1, inventory.FinalOrphans);
                Assert.Equal(1, inventory.HotOrphans);
                Assert.Equal(0, inventory.ColdOrphans);
                Assert.Equal(orphanBytes, inventory.FinalOrphanBytes);
                Assert.Equal(orphanBytes, inventory.HotOrphanBytes);
                Assert.Contains(
                    inventory.Candidates,
                    c => c.Kind == StorageIndexRebuilder.InventoryCandidateKind.FinalOrphanEligible
                        && c.Tier == IndexedStorageTier.Hot
                        && string.Equals(c.AbsolutePath, orphanPath, StringComparison.OrdinalIgnoreCase));
                Assert.False(index.TryGetArticle(id, out _));
            }
            finally
            {
                TryDelete(hotRoot);
                TryDelete(indexDir);
            }
        }

        /// <summary>
        /// Cold/JBOD final orphan is classified separately from published cold and is not imported on open.
        /// </summary>
        [Fact]
        public async Task Cold_orphan_is_distinguishable_and_not_imported_on_open()
        {
            var hot = NewDir("m2-cold-hot");
            var jbod = NewDir("m2-cold-jbod");
            var indexDir = NewDir("m2-cold-idx");
            try
            {
                SegmentPathLayout.EnsureColdShardDirectories(jbod);
                var id = HashedMessageId.FromMessageId("<m2-cold-orphan@test>"u8);
                var payload = "m2-cold-orphan\r\n"u8.ToArray();
                string coldPath;
                long coldBytes;
                await using (var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = hot,
                        SegmentCapacityBytes = 256 * 1024,
                        LogicalMaxBytes = 1L << 30,
                        PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                    }))
                {
                    await store.OpenAsync();
                    await PublishAndSealAsync(store, id, payload);
                    await store.WaitForIdleDumpAsync().WaitAsync(Safety);
                    var hotFile = SegmentPathLayout.EnumerateHotSegmentFiles(hot).Single();
                    var segmentId = ParseSegmentId(hotFile);
                    coldPath = SegmentPathLayout.GetColdSegmentPath(jbod, segmentId);
                    Directory.CreateDirectory(Path.GetDirectoryName(coldPath)!);
                    File.Copy(hotFile, coldPath);
                    coldBytes = new FileInfo(coldPath).Length;
                    File.Delete(hotFile);
                }

                await using (var indexForOpen = CreateIndex(indexDir))
                {
                    await indexForOpen.OpenAsync();
                    await using var store = new MemoryDumpSegmentStore(
                        new MemoryDumpSegmentOptions
                        {
                            RootDirectory = hot,
                            SegmentCapacityBytes = 256 * 1024,
                            LogicalMaxBytes = 1L << 30,
                            PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                        },
                        sqliteIndex: indexForOpen,
                        coldDestinations: [("jbod-0000", jbod)]);
                    await store.OpenAsync();
                    Assert.False(store.ContainsPublished(id));
                    Assert.Equal(0, store.LastStartupMetrics.HsgFilesOpened);
                }

                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                var inventory = StorageIndexRebuilder.Detect(
                    index,
                    hot,
                    [("jbod-0000", jbod)]);
                Assert.True(inventory.InventoryComplete);
                Assert.Equal(1, inventory.FinalOrphans);
                Assert.Equal(0, inventory.HotOrphans);
                Assert.Equal(1, inventory.ColdOrphans);
                Assert.Equal(coldBytes, inventory.ColdOrphanBytes);
                Assert.Contains(
                    inventory.Candidates,
                    c => c.Kind == StorageIndexRebuilder.InventoryCandidateKind.FinalOrphanEligible
                        && c.Tier == IndexedStorageTier.Cold
                        && string.Equals(c.AbsolutePath, coldPath, StringComparison.OrdinalIgnoreCase));

                var snap = new StorageReconciliationWorkerSnapshot
                {
                    VolumeId = "jbod-0000",
                    DurableVolumeKey = "jbod-0000",
                    JbodPath = jbod,
                };
                StorageReconciliationComparer.ComparePhysicalFile(
                    index,
                    "jbod-0000",
                    "jbod-0000",
                    jbod,
                    coldPath,
                    snap,
                    static _ => { });
                Assert.Equal(1, snap.OrphanPhysicalSegments);
                Assert.Equal(coldBytes, snap.OrphanPhysicalBytes);
            }
            finally
            {
                TryDelete(hot);
                TryDelete(jbod);
                TryDelete(indexDir);
            }
        }

        /// <summary>
        /// Temporary .hsg.tmp is classified separately from a final orphan.
        /// </summary>
        [Fact]
        public async Task Temporary_hsg_tmp_is_not_classified_as_final_orphan()
        {
            var hot = NewDir("m2-tmp-hot");
            var indexDir = NewDir("m2-tmp-idx");
            try
            {
                SegmentPathLayout.EnsureHotDirectory(hot);
                var tempPath = SegmentPathLayout.GetHotSegmentTempPath(hot, 42);
                await File.WriteAllBytesAsync(tempPath, new byte[SegmentRecordFormat.SegmentHeaderSize + 8]);

                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                var inventory = StorageIndexRebuilder.Detect(index, hot, []);
                Assert.Equal(0, inventory.FinalOrphans);
                Assert.Equal(1, inventory.TemporaryFiles);
                Assert.Contains(
                    inventory.Candidates,
                    c => c.Kind == StorageIndexRebuilder.InventoryCandidateKind.TemporaryNotOrphan
                        && string.Equals(c.AbsolutePath, tempPath, StringComparison.OrdinalIgnoreCase));
                Assert.True(File.Exists(tempPath));
            }
            finally
            {
                TryDelete(hot);
                TryDelete(indexDir);
            }
        }

        /// <summary>
        /// Legitimate Published dual-copy (cold indexed + leftover hot) is not reported as an orphan.
        /// </summary>
        [Fact]
        public async Task Migration_dual_copy_is_not_reported_as_orphan()
        {
            var hot = NewDir("m2-dual-hot");
            var jbod = NewDir("m2-dual-jbod");
            var indexDir = NewDir("m2-dual-idx");
            try
            {
                SegmentPathLayout.EnsureColdShardDirectories(jbod);
                var id = HashedMessageId.FromMessageId("<m2-dual@test>"u8);
                var payload = "m2-dual-body\r\n"u8.ToArray();
                uint segmentId;
                string hotPath;
                string coldPath;

                await using (var index = CreateIndex(indexDir))
                {
                    await index.OpenAsync();
                    await using var store = new MemoryDumpSegmentStore(
                        new MemoryDumpSegmentOptions
                        {
                            RootDirectory = hot,
                            SegmentCapacityBytes = 256 * 1024,
                            LogicalMaxBytes = 1L << 30,
                            PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                        },
                        sqliteIndex: index,
                        coldDestinations: [("jbod-0000", jbod)]);
                    await store.OpenAsync();
                    await PublishAndSealAsync(store, id, payload);
                    await store.WaitForIdleDumpAsync().WaitAsync(Safety);
                    Assert.True(index.TryGetArticle(id, out var article));
                    segmentId = article.SegmentId;
                    hotPath = SegmentPathLayout.GetHotSegmentPath(hot, segmentId);
                    coldPath = SegmentPathLayout.GetColdSegmentPath(jbod, segmentId);
                    Directory.CreateDirectory(Path.GetDirectoryName(coldPath)!);
                    File.Copy(hotPath, coldPath);

                    var utc = DateTimeOffset.UtcNow;
                    Assert.True(index.TryGetSegment(segmentId, out _));
                    index.CommitColdSegmentLocation(
                        segmentId,
                        "jbod-0000",
                        Path.GetRelativePath(jbod, coldPath).Replace('\\', '/'),
                        new FileInfo(coldPath).Length,
                        utc);
                }

                await using var reopen = CreateIndex(indexDir);
                await reopen.OpenAsync();
                Assert.True(reopen.TryGetSegment(segmentId, out var coldRow));
                Assert.Equal(IndexedStorageTier.Cold, coldRow.Tier);
                Assert.True(File.Exists(hotPath));
                Assert.True(File.Exists(coldPath));

                var inventory = StorageIndexRebuilder.Detect(
                    reopen,
                    hot,
                    [("jbod-0000", jbod)]);
                Assert.Equal(0, inventory.FinalOrphans);
                Assert.True(inventory.AlreadyPublished >= 2);
                Assert.DoesNotContain(
                    inventory.Candidates,
                    static c => c.Kind == StorageIndexRebuilder.InventoryCandidateKind.FinalOrphanEligible);

                var hotSnap = new StorageReconciliationWorkerSnapshot
                {
                    VolumeId = StorageIndexConstants.HotVolumeId,
                    DurableVolumeKey = StorageIndexConstants.HotVolumeId,
                    JbodPath = hot,
                };
                StorageReconciliationComparer.ComparePhysicalFile(
                    reopen,
                    StorageIndexConstants.HotVolumeId,
                    StorageIndexConstants.HotVolumeId,
                    hot,
                    hotPath,
                    hotSnap,
                    static _ => { });
                Assert.Equal(0, hotSnap.OrphanPhysicalSegments);

                var coldSnap = new StorageReconciliationWorkerSnapshot
                {
                    VolumeId = "jbod-0000",
                    DurableVolumeKey = "jbod-0000",
                    JbodPath = jbod,
                };
                StorageReconciliationComparer.ComparePhysicalFile(
                    reopen,
                    "jbod-0000",
                    "jbod-0000",
                    jbod,
                    coldPath,
                    coldSnap,
                    static _ => { });
                Assert.Equal(0, coldSnap.OrphanPhysicalSegments);
            }
            finally
            {
                TryDelete(hot);
                TryDelete(jbod);
                TryDelete(indexDir);
            }
        }

        /// <summary>
        /// Detect totals match scanned files; missing root is reported as incomplete inventory.
        /// </summary>
        [Fact]
        public async Task Detect_totals_and_partial_inventory_are_accurate()
        {
            var hot = NewDir("m2-partial-hot");
            var indexDir = NewDir("m2-partial-idx");
            var missingJbod = Path.Join(Path.GetTempPath(), "m2-missing-jbod-" + Guid.NewGuid().ToString("N"));
            try
            {
                SegmentPathLayout.EnsureHotDirectory(hot);
                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();

                var complete = StorageIndexRebuilder.Detect(index, hot, []);
                Assert.True(complete.InventoryComplete);
                Assert.Equal(0, complete.FinalOrphans);

                var partial = StorageIndexRebuilder.Detect(
                    index,
                    hot,
                    [("jbod-0000", missingJbod)]);
                Assert.False(partial.InventoryComplete);
                Assert.Contains(
                    partial.Notes,
                    static n => n.Contains("JBOD root inaccessible", StringComparison.Ordinal));
            }
            finally
            {
                TryDelete(hot);
                TryDelete(indexDir);
            }
        }

        /// <summary>
        /// Detect dry-run reports eligible/rejected candidates and does not mutate SQLite or delete files.
        /// </summary>
        [Fact]
        public async Task Detect_dry_run_does_not_mutate_sqlite_or_delete_files()
        {
            await using var fx = await Fixture.CreateAsync();
            fx.PreserveDirectories();
            var hotRoot = fx.HotRoot;
            var indexDir = fx.IndexDir;
            var id = HashedMessageId.FromMessageId("<m2-dry@test>"u8);
            try
            {
                fx.Store.TestAfterHotRenameBeforeSqliteAsync = () =>
                    throw new InvalidOperationException("injected-sqlite-commit-failure");
                await PublishAndSealAsync(fx.Store, id, "m2-dry\r\n"u8.ToArray());
                await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);
                var orphanPath = SegmentPathLayout.EnumerateHotSegmentFiles(hotRoot).Single();

                var corruptPath = SegmentPathLayout.GetHotSegmentPath(hotRoot, 8801);
                await File.WriteAllBytesAsync(corruptPath, [0xDE, 0xAD, 0xBE, 0xEF]);
                var tempPath = SegmentPathLayout.GetHotSegmentTempPath(hotRoot, 8802);
                await File.WriteAllBytesAsync(tempPath, new byte[64]);

                await fx.Store.DisposeAsync();
                await fx.Index.DisposeAsync();

                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                var beforeSegments = index.ListPublishedSegments().Count;
                var inventory = StorageIndexRebuilder.Detect(index, hotRoot, []);

                Assert.True(inventory.FinalOrphans >= 1);
                Assert.True(inventory.CorruptOrIncomplete >= 1);
                Assert.True(inventory.TemporaryFiles >= 1);
                Assert.Equal(beforeSegments, index.ListPublishedSegments().Count);
                Assert.False(index.TryGetArticle(id, out _));
                Assert.True(File.Exists(orphanPath));
                Assert.True(File.Exists(corruptPath));
                Assert.True(File.Exists(tempPath));
            }
            finally
            {
                TryDelete(hotRoot);
                TryDelete(indexDir);
            }
        }

        /// <summary>
        /// Explicit Rebuild imports a valid orphan; invalid/conflicting files are retained; repeat is idempotent.
        /// </summary>
        [Fact]
        public async Task Rebuild_imports_valid_orphan_retains_invalid_and_is_idempotent()
        {
            await using var fx = await Fixture.CreateAsync();
            fx.PreserveDirectories();
            var hotRoot = fx.HotRoot;
            var indexDir = fx.IndexDir;
            var id = HashedMessageId.FromMessageId("<m2-rebuild@test>"u8);
            var payload = "m2-rebuild-body\r\n"u8.ToArray();
            try
            {
                fx.Store.TestAfterHotRenameBeforeSqliteAsync = () =>
                    throw new InvalidOperationException("injected-sqlite-commit-failure");
                await PublishAndSealAsync(fx.Store, id, payload);
                await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);
                var orphanPath = SegmentPathLayout.EnumerateHotSegmentFiles(hotRoot).Single();
                var segmentId = ParseSegmentId(orphanPath);

                var corruptPath = SegmentPathLayout.GetHotSegmentPath(hotRoot, 9901);
                await File.WriteAllBytesAsync(corruptPath, [1, 2, 3, 4, 5, 6, 7, 8]);

                await fx.Store.DisposeAsync();
                await fx.Index.DisposeAsync();

                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();

                var detect = StorageIndexRebuilder.Detect(index, hotRoot, []);
                Assert.Contains(
                    detect.Candidates,
                    c => c.Kind == StorageIndexRebuilder.InventoryCandidateKind.FinalOrphanEligible
                        && c.SegmentId == segmentId);

                var report = StorageIndexRebuilder.Rebuild(index, hotRoot, []);
                Assert.True(report.OrphanSegmentsImported >= 1);
                Assert.True(index.TryGetArticle(id, out var article));
                Assert.Equal(segmentId, article.SegmentId);
                Assert.True(File.Exists(corruptPath));
                Assert.False(index.TryGetSegment(9901, out _));

                var again = StorageIndexRebuilder.Rebuild(index, hotRoot, []);
                Assert.Equal(0, again.OrphanSegmentsImported);
                Assert.True(index.TryGetArticle(id, out _));

                var after = StorageIndexRebuilder.Detect(index, hotRoot, []);
                Assert.DoesNotContain(
                    after.Candidates,
                    c => c.Kind == StorageIndexRebuilder.InventoryCandidateKind.FinalOrphanEligible
                        && c.SegmentId == segmentId);
            }
            finally
            {
                TryDelete(hotRoot);
                TryDelete(indexDir);
            }
        }

        /// <summary>
        /// Physical orphan bytes remain outside logical hot retention inventory.
        /// </summary>
        [Fact]
        public async Task Hot_orphan_physical_bytes_are_distinct_from_logical_retention()
        {
            await using var fx = await Fixture.CreateAsync();
            var id = HashedMessageId.FromMessageId("<m2-acct@test>"u8);
            fx.Store.TestAfterHotRenameBeforeSqliteAsync = () =>
                throw new InvalidOperationException("injected-sqlite-commit-failure");
            await PublishAndSealAsync(fx.Store, id, "m2-acct\r\n"u8.ToArray());
            await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

            var orphanPath = SegmentPathLayout.EnumerateHotSegmentFiles(fx.HotRoot).Single();
            var physical = new FileInfo(orphanPath).Length;
            Assert.True(physical > 0);
            Assert.Empty(fx.Index.ListPublishedSegments());
            Assert.Equal(0, fx.Index.ListPublishedSegments().Sum(static s => s.FileLengthBytes));

            var inventory = StorageIndexRebuilder.Detect(fx.Index, fx.HotRoot, []);
            Assert.Equal(physical, inventory.HotOrphanBytes);
            // Logical retention inventory is SQLite FileLengthBytes; orphan physical bytes are separate.
            Assert.NotEqual(inventory.HotOrphanBytes, fx.Index.ListPublishedSegments().Sum(static s => s.FileLengthBytes));
        }

        /// <summary>
        /// Publishes one article then seals the active segment to trigger dump.
        /// </summary>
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

        /// <summary>Parses segment id from <c>seg-NNNNNNNN.hsg</c>.</summary>
        private static uint ParseSegmentId(string path)
        {
            var name = Path.GetFileNameWithoutExtension(path);
            Assert.StartsWith("seg-", name, StringComparison.Ordinal);
            return uint.Parse(name.AsSpan(4));
        }

        /// <summary>Creates a StorageSqliteIndex for a temp directory.</summary>
        private static StorageSqliteIndex CreateIndex(string directory, string fileName = "ArticlesDB.sqlite") =>
            new(Options.Create(new StorageIndexOptions { Enabled = true, Synchronous = "NORMAL", BusyTimeoutMs = 5_000 }), Path.Join(directory, fileName));

        /// <summary>Creates a store bound to an existing index.</summary>
        private static MemoryDumpSegmentStore CreateStore(string hotRoot, IStorageSqliteIndex index) =>
            new(
                new MemoryDumpSegmentOptions
                {
                    RootDirectory = hotRoot,
                    SegmentCapacityBytes = 256 * 1024,
                    LogicalMaxBytes = 1L << 30,
                    PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                },
                sqliteIndex: index);

        /// <summary>Creates a unique temporary directory.</summary>
        private static string NewDir(string prefix)
        {
            var path = Path.Join(Path.GetTempPath(), prefix + "-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(path);
            return path;
        }

        /// <summary>Best-effort recursive delete.</summary>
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

        /// <summary>Temp hot root + SQLite + store harness.</summary>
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

            public void PreserveDirectories() => Volatile.Write(ref _deleteDirectories, 0);

            public static async Task<Fixture> CreateAsync()
            {
                var hotRoot = NewDir("m2-vis-hot");
                var indexDir = NewDir("m2-vis-idx");
                var index = CreateIndex(indexDir);
                await index.OpenAsync();
                var store = CreateStore(hotRoot, index);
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
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }

                try
                {
                    await Index.DisposeAsync();
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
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

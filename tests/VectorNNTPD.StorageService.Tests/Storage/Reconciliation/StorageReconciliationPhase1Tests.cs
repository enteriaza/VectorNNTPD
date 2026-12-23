using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;
using VectorNNTPD.StorageService.Storage.Reconciliation;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Storage.Reconciliation
{
    /// <summary>Regresses read-only reconciliation: discrepancy detection that must not mutate SQLite or delete segment files.</summary>
    public sealed class StorageReconciliationPhase1Tests
    {
        /// <summary>
        /// Upper bound for awaited operations in this fixture to fail closed on hangs.
        /// </summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(30);
        /// <summary>
        /// Verifies coordinator start does not wait for scan completion.
        /// </summary>
        [Fact]
        public async Task Coordinator_start_does_not_wait_for_scan_completion()
        {
            var root = NewDir("rec-start");
            var indexDir = NewDir("rec-start-idx");
            var inv = NewDir("rec-start-inv");
            try
            {
                SegmentPathLayout.EnsureColdShardDirectories(root);
                // Plant many decoy files so a blocking scan would be noticeable if awaited.
                for (var i = 0; i < 50; i++)
                {
                    var path = SegmentPathLayout.GetColdSegmentPath(root, (uint)(10_000 + i));
                    Directory.CreateDirectory(Path.GetDirectoryName(path)!);
                    await File.WriteAllBytesAsync(path, [1, 2, 3, 4]);
                }

                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                await using var store = await OpenStoreAsync(index, root);
                var spool = Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = NewDir("rec-start-hot") },
                    ROCache = [new StorageROCacheOptions { Path = root, VolumeId = "jbod-0000" }],
                });
                var reconcile = Options.Create(new StorageReconciliationOptions
                {
                    Enabled = true,
                    ProgressDirectory = inv,
                    PauseBetweenFiles = TimeSpan.FromMilliseconds(50),
                    MaxBytesPerSecond = 1,
                    UnavailableBackoff = TimeSpan.FromHours(1),
                });

                await using var coordinator = new StorageReconciliationCoordinatorService(
                    reconcile,
                    spool,
                    Options.Create(new StorageServerOptions { DbDir = inv }),
                    index,
                    store,
                    new UniquePathJbodPhysicalDiskIdentityResolver(),
                    NullLogger<StorageReconciliationCoordinatorService>.Instance);

                var started = System.Diagnostics.Stopwatch.StartNew();
                await coordinator.StartAsync(CancellationToken.None).WaitAsync(Safety);
                started.Stop();
                Assert.True(started.Elapsed < TimeSpan.FromSeconds(5), $"StartAsync took {started.Elapsed}");
                Assert.NotNull(coordinator.Execution);
                Assert.False(coordinator.Execution!.IsCompleted);
                Assert.True(coordinator.WorkerSnapshots.Count >= 1);

                await coordinator.StopAsync(CancellationToken.None).WaitAsync(Safety);
            }
            finally
            {
                TryDelete(root);
                TryDelete(indexDir);
                TryDelete(inv);
            }
        }
        /// <summary>
        /// Verifies orphan physical segment is reported without SQLite mutation.
        /// </summary>
        [Fact]
        public async Task Orphan_physical_segment_is_reported_without_sqlite_mutation()
        {
            var hot = NewDir("rec-orphan-hot");
            var jbod = NewDir("rec-orphan-jbod");
            var indexDir = NewDir("rec-orphan-idx");
            try
            {
                var id = HashedMessageId.FromMessageId("<orphan-rec@test>"u8);
                var payload = "orphan-rec-body\r\n"u8.ToArray();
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
                    await using var ms = new MemoryStream(payload);
                    await store.PublishAsync(id, ms, payload.Length, CancellationToken.None);
                    await store.SealActiveAsync();
                    await store.WaitForIdleDumpAsync().WaitAsync(Safety);
                }

                var hotFile = SegmentPathLayout.EnumerateHotSegmentFiles(hot).Single();
                var segmentId = uint.Parse(Path.GetFileNameWithoutExtension(hotFile).AsSpan(4));
                var coldPath = SegmentPathLayout.GetColdSegmentPath(jbod, segmentId);
                Directory.CreateDirectory(Path.GetDirectoryName(coldPath)!);
                File.Copy(hotFile, coldPath);

                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                Assert.False(index.TryGetArticle(id, out _));

                var snap = new StorageReconciliationWorkerSnapshot
                {
                    VolumeId = "jbod-0000",
                    DurableVolumeKey = "jbod-0000",
                    JbodPath = jbod,
                };
                var findings = new List<StorageReconciliationDiscrepancy>();
                StorageReconciliationComparer.ComparePhysicalFile(
                    index,
                    "jbod-0000",
                    "jbod-0000",
                    jbod,
                    coldPath,
                    snap,
                    findings.Add);

                Assert.Contains(findings, static f => f.Kind == StorageReconciliationDiscrepancyKind.OrphanPhysicalSegment);
                Assert.True(snap.OrphanPhysicalSegments >= 1);
                Assert.False(index.TryGetArticle(id, out _));
                Assert.Empty(index.ListPublishedSegments());
            }
            finally
            {
                TryDelete(hot);
                TryDelete(jbod);
                TryDelete(indexDir);
            }
        }
        /// <summary>
        /// Verifies missing physical segment is reported without deleting SQLite.
        /// </summary>
        [Fact]
        public async Task Missing_physical_segment_is_reported_without_deleting_sqlite()
        {
            var indexDir = NewDir("rec-missing-idx");
            var jbod = NewDir("rec-missing-jbod");
            try
            {
                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                var id = HashedMessageId.FromMessageId("<missing-rec@test>"u8);
                var entry = new SegmentIndexEntry(42, 64, 8);
                index.CommitHotSegmentPublished(
                    42,
                    "00/seg-00000042.hsg",
                    100,
                    [(id, entry)],
                    DateTimeOffset.UtcNow);
                // Force volume id to jbod for cold comparison.
                index.CommitColdSegmentLocation(42, "jbod-0000", "00/seg-00000042.hsg", 100, DateTimeOffset.UtcNow);

                Assert.True(index.TryGetArticle(id, out _));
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

                Assert.Contains(findings, static f => f.Kind == StorageReconciliationDiscrepancyKind.MissingPhysicalSegment);
                Assert.True(index.TryGetArticle(id, out _));
                Assert.True(index.TryGetSegment(42, out var row));
                Assert.Equal(IndexedSegmentState.Published, row.State);
            }
            finally
            {
                TryDelete(indexDir);
                TryDelete(jbod);
            }
        }
        /// <summary>
        /// Verifies missing and stale SQLite articles are detected.
        /// </summary>
        [Fact]
        public async Task Missing_and_stale_sqlite_articles_are_detected()
        {
            var hot = NewDir("rec-art-hot");
            var jbod = NewDir("rec-art-jbod");
            var indexDir = NewDir("rec-art-idx");
            try
            {
                var a = HashedMessageId.FromMessageId("<a-rec@test>"u8);
                var b = HashedMessageId.FromMessageId("<b-rec@test>"u8);
                var payloadA = "body-a\r\n"u8.ToArray();
                var payloadB = "body-b\r\n"u8.ToArray();

                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                await using var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = hot,
                        SegmentCapacityBytes = 256 * 1024,
                        LogicalMaxBytes = 1L << 30,
                        PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                    },
                    sqliteIndex: index);
                await store.OpenAsync();
                await using (var ms = new MemoryStream(payloadA))
                {
                    await store.PublishAsync(a, ms, payloadA.Length, CancellationToken.None);
                }

                await using (var ms = new MemoryStream(payloadB))
                {
                    await store.PublishAsync(b, ms, payloadB.Length, CancellationToken.None);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync().WaitAsync(Safety);

                var hotFile = SegmentPathLayout.EnumerateHotSegmentFiles(hot).Single();
                var segmentId = uint.Parse(Path.GetFileNameWithoutExtension(hotFile).AsSpan(4));
                var coldPath = SegmentPathLayout.GetColdSegmentPath(jbod, segmentId);
                Directory.CreateDirectory(Path.GetDirectoryName(coldPath)!);
                File.Copy(hotFile, coldPath);
                index.CommitColdSegmentLocation(
                    segmentId,
                    "jbod-0000",
                    Path.GetRelativePath(jbod, coldPath).Replace('\\', '/'),
                    new FileInfo(coldPath).Length,
                    DateTimeOffset.UtcNow);

                // Remove article B from SQLite while leaving physical intact: rebuild empty then re-add only A.
                var articles = index.ListArticlesForSegment(segmentId);
                Assert.True(articles.Count >= 2);
                // Mutate via delete cascade + recover only A (test setup only; production read-only reconciliation never mutates SQLite this way).
                var row = index.ListAllSegments().Single(s => s.SegmentId == segmentId);
                index.DeleteSegmentCascade(segmentId);
                var physical = SegmentFileArticleScanner.Scan(coldPath, out _, out var len, out var corrupt, out _);
                Assert.False(corrupt);
                var physicalA = physical.Where(p => p.Key.Equals(a)).ToArray();
                index.CommitRecoveredPublishedSegment(
                    row with
                    {
                        StorageVolumeId = "jbod-0000",
                        Tier = IndexedStorageTier.Cold,
                        RelativePath = Path.GetRelativePath(jbod, coldPath).Replace('\\', '/'),
                        FileLengthBytes = len,
                        State = IndexedSegmentState.Published,
                    },
                    physicalA);

                // Inject a stale SQLite-only article.
                var stale = HashedMessageId.FromMessageId("<stale-rec@test>"u8);
                index.CommitRecoveredPublishedSegment(
                    row with
                    {
                        StorageVolumeId = "jbod-0000",
                        Tier = IndexedStorageTier.Cold,
                        RelativePath = Path.GetRelativePath(jbod, coldPath).Replace('\\', '/'),
                        FileLengthBytes = len,
                        State = IndexedSegmentState.Published,
                    },
                    [(stale, new SegmentIndexEntry(segmentId, 9999, 4))]);

                var beforeCount = index.ListArticlesForSegment(segmentId).Count;
                var snap = new StorageReconciliationWorkerSnapshot();
                var findings = new List<StorageReconciliationDiscrepancy>();
                StorageReconciliationComparer.ComparePhysicalFile(
                    index,
                    "jbod-0000",
                    "key",
                    jbod,
                    coldPath,
                    snap,
                    findings.Add);

                Assert.True(snap.MissingSqliteArticles >= 1);
                Assert.True(snap.StaleSqliteArticles >= 1);
                Assert.Equal(beforeCount, index.ListArticlesForSegment(segmentId).Count);
            }
            finally
            {
                TryDelete(hot);
                TryDelete(jbod);
                TryDelete(indexDir);
            }
        }
        /// <summary>
        /// Verifies corrupt and incomplete files are reported and preserved.
        /// </summary>
        [Fact]
        public async Task Corrupt_and_incomplete_files_are_reported_and_preserved()
        {
            var jbod = NewDir("rec-corrupt-jbod");
            var indexDir = NewDir("rec-corrupt-idx");
            try
            {
                var corrupt = SegmentPathLayout.GetColdSegmentPath(jbod, 9001);
                Directory.CreateDirectory(Path.GetDirectoryName(corrupt)!);
                await File.WriteAllBytesAsync(corrupt, [0xDE, 0xAD, 0xBE, 0xEF]);
                var shortFile = SegmentPathLayout.GetColdSegmentPath(jbod, 9002);
                Directory.CreateDirectory(Path.GetDirectoryName(shortFile)!);
                await File.WriteAllBytesAsync(shortFile, [1, 2, 3]);

                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                var snap = new StorageReconciliationWorkerSnapshot();
                var findings = new List<StorageReconciliationDiscrepancy>();
                StorageReconciliationComparer.ComparePhysicalFile(
                    index, "jbod-0000", "key", jbod, corrupt, snap, findings.Add);
                StorageReconciliationComparer.ComparePhysicalFile(
                    index, "jbod-0000", "key", jbod, shortFile, snap, findings.Add);

                Assert.True(snap.CorruptOrIncomplete >= 2);
                Assert.True(File.Exists(corrupt));
                Assert.True(File.Exists(shortFile));
                Assert.Empty(index.ListPublishedSegments());
            }
            finally
            {
                TryDelete(jbod);
                TryDelete(indexDir);
            }
        }
        /// <summary>
        /// Verifies pending delete is skipped not reported as orphan or missing.
        /// </summary>
        [Fact]
        public async Task PendingDelete_is_skipped_not_reported_as_orphan_or_missing()
        {
            var indexDir = NewDir("rec-pd-idx");
            var jbod = NewDir("rec-pd-jbod");
            try
            {
                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                var id = HashedMessageId.FromMessageId("<pd-rec@test>"u8);
                index.CommitHotSegmentPublished(
                    7,
                    "00/seg-00000007.hsg",
                    50,
                    [(id, new SegmentIndexEntry(7, 64, 4))],
                    DateTimeOffset.UtcNow);
                index.CommitColdSegmentLocation(7, "jbod-0000", "00/seg-00000007.hsg", 50, DateTimeOffset.UtcNow);
                index.MarkSegmentPendingDelete(7, DateTimeOffset.UtcNow);

                var snap = new StorageReconciliationWorkerSnapshot();
                var findings = new List<StorageReconciliationDiscrepancy>();
                StorageReconciliationComparer.CompareIndexedSegments(
                    index, "jbod-0000", "key", jbod, true, snap, findings.Add);

                Assert.DoesNotContain(findings, static f => f.Kind == StorageReconciliationDiscrepancyKind.MissingPhysicalSegment);
                Assert.Contains(findings, static f => f.Kind == StorageReconciliationDiscrepancyKind.SkippedLifecycle);
            }
            finally
            {
                TryDelete(indexDir);
                TryDelete(jbod);
            }
        }
        /// <summary>
        /// Verifies progress store round trips checkpoint.
        /// </summary>
        [Fact]
        public async Task Progress_store_round_trips_checkpoint()
        {
            var dir = NewDir("rec-prog");
            try
            {
                await using var store = new StorageReconciliationProgressStore();
                await store.OpenAsync(dir, "reconcile-progress.db");
                store.Save(
                    new StorageReconciliationProgressStore.ProgressRow(
                        "durable-1",
                        "jbod-0000",
                        3,
                        "0a/seg-00000009.hsg",
                        null,
                        nameof(StorageReconciliationWorkerState.Running),
                        10,
                        9,
                        100,
                        1024,
                        1,
                        2,
                        3,
                        4,
                        5,
                        6,
                        7,
                        false,
                        null,
                        DateTimeOffset.UtcNow));

                var loaded = store.LoadOrCreate("durable-1", "jbod-0000");
                Assert.Equal(3, loaded.ScanGeneration);
                Assert.Equal("0a/seg-00000009.hsg", loaded.LastCompletedRelativePath);
                Assert.Equal(10, loaded.FilesDiscovered);
            }
            finally
            {
                TryDelete(dir);
            }
        }
        /// <summary>
        /// Verifies unavailable JBOD does not prevent other worker start.
        /// </summary>
        [Fact]
        public async Task Unavailable_jbod_does_not_prevent_other_worker_start()
        {
            var good = NewDir("rec-iso-good");
            var missing = Path.Join(Path.GetTempPath(), "rec-iso-missing-" + Guid.NewGuid().ToString("N"));
            var indexDir = NewDir("rec-iso-idx");
            var inv = NewDir("rec-iso-inv");
            try
            {
                SegmentPathLayout.EnsureColdShardDirectories(good);
                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                await using var store = await OpenStoreAsync(index, good);
                var spool = Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = NewDir("rec-iso-hot") },
                    ROCache =
                    [
                        new StorageROCacheOptions { Path = good, VolumeId = "jbod-0000" },
                        new StorageROCacheOptions { Path = missing, VolumeId = "jbod-0001" },
                    ],
                });
                var reconcile = Options.Create(new StorageReconciliationOptions
                {
                    Enabled = true,
                    ProgressDirectory = inv,
                    UnavailableBackoff = TimeSpan.FromMilliseconds(20),
                    PauseBetweenFiles = TimeSpan.Zero,
                });

                await using var coordinator = new StorageReconciliationCoordinatorService(
                    reconcile,
                    spool,
                    Options.Create(new StorageServerOptions { DbDir = inv }),
                    index,
                    store,
                    new UniquePathJbodPhysicalDiskIdentityResolver(),
                    NullLogger<StorageReconciliationCoordinatorService>.Instance);
                await coordinator.StartAsync(CancellationToken.None).WaitAsync(Safety);
                // Hot pool worker + two JBOD workers (one path missing).
                Assert.Equal(3, coordinator.WorkerSnapshots.Count);
                await coordinator.StopAsync(CancellationToken.None).WaitAsync(Safety);
            }
            finally
            {
                TryDelete(good);
                TryDelete(indexDir);
                TryDelete(inv);
            }
        }

        /// <summary>
        /// Opens a MemoryDumpSegmentStore wired to the given index and JBOD path.
        /// </summary>
        /// <param name="index">Opened SQLite article index for the scenario.</param>
        /// <param name="jbod">JBOD root directory for the scenario.</param>
        /// <returns>Completed task producing the helper result for the scenario.</returns>
        private static async Task<MemoryDumpSegmentStore> OpenStoreAsync(IStorageSqliteIndex index, string jbod)
        {
            var hot = NewDir("rec-store-hot");
            var store = new MemoryDumpSegmentStore(
                new MemoryDumpSegmentOptions
                {
                    RootDirectory = hot,
                    SegmentCapacityBytes = 64 * 1024,
                    LogicalMaxBytes = 1L << 30,
                },
                sqliteIndex: index,
                coldDestinations: [("jbod-0000", jbod)]);
            await store.OpenAsync();
            return store;
        }

        /// <summary>
        /// Creates a StorageSqliteIndex bound to the given directory for the test.
        /// </summary>
        /// <param name="directory">Directory that holds the temporary index or inventory.</param>
        /// <returns>Result used by the surrounding StorageService test.</returns>
        private static StorageSqliteIndex CreateIndex(string directory, string fileName = "ArticlesDB.sqlite") =>
            new(Options.Create(new StorageIndexOptions { Enabled = true, Synchronous = "NORMAL", BusyTimeoutMs = 5_000 }), Path.Join(directory, fileName));

        /// <summary>
        /// Creates a unique temporary directory and returns its absolute path.
        /// </summary>
        /// <param name="prefix">Short label embedded in a temporary path name.</param>
        /// <returns>Path or text produced for the scenario.</returns>
        private static string NewDir(string prefix)
        {
            var path = Path.Join(Path.GetTempPath(), prefix + "-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(path);
            return path;
        }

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

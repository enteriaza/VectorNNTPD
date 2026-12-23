using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Confirms H2 is covered by the C1 recovery path: after restart, Cold+Published with a leftover
    /// hot <c>.hsg</c> is restored as hot-delete-pending, accounted, protected, and reclaimable.
    /// </summary>
    public sealed class HotSegmentMigrationDualCopyRecoveryTests
    {
        /// <summary>
        /// Restart after cold publish leaves the hot file accounted, protected, and not eviction-eligible.
        /// </summary>
        [Fact]
        public async Task Restart_AfterColdPublish_RestoresAccountingAndProtection()
        {
            await using var scenario = await DualCopyScenario.CreateAsync();
            await using var store = await scenario.ReopenStoreAsync();
            store.RecoverMigrationState([("jbod-0000", scenario.Jbod)]);

            Assert.True(store.IsColdSegment(scenario.SegmentId));
            Assert.True(File.Exists(scenario.HotPath));
            Assert.True(File.Exists(scenario.ColdPath));
            Assert.True(store.IsMigrationProtected(scenario.SegmentId));
            Assert.Contains(scenario.SegmentId, store.GetRetainedSegmentIdsAscending());
            Assert.True(store.HotRetainedBytes >= scenario.HotLength);

            Assert.False(store.TryBeginEvictionForTests(
                new RetainedSegmentVictim(scenario.SegmentId, scenario.HotPath, scenario.HotLength),
                "h2-retention"));
            Assert.True(store.IsMigrationProtected(scenario.SegmentId));

            var row = Assert.Single(
                scenario.Index.ListPublishedSegments(),
                r => r.SegmentId == scenario.SegmentId);
            Assert.Equal(IndexedStorageTier.Cold, row.Tier);
            Assert.Equal(IndexedSegmentState.Published, row.State);
        }

        /// <summary>
        /// Pending-hot-delete worker entry point reclaims the hot copy after recovery.
        /// </summary>
        [Fact]
        public async Task AfterRecovery_PendingHotDeleteWorkerPath_ReclaimsHotOnly()
        {
            await using var scenario = await DualCopyScenario.CreateAsync();
            await using var store = await scenario.ReopenStoreAsync();
            store.RecoverMigrationState([("jbod-0000", scenario.Jbod)]);

            Assert.True(store.TryTakeColdPublishedHotDeletePending("jbod-0000", out var pending));
            Assert.Equal(scenario.SegmentId, pending.SegmentId);
            await store.CompleteHotSourceDeletionAfterMigrationAsync(pending, CancellationToken.None);

            Assert.False(File.Exists(scenario.HotPath));
            Assert.True(File.Exists(scenario.ColdPath));
            Assert.False(store.IsMigrationProtected(scenario.SegmentId));
            Assert.DoesNotContain(scenario.SegmentId, store.GetRetainedSegmentIdsAscending());
            Assert.False(store.TryTakeColdPublishedHotDeletePending("jbod-0000", out _));

            var row = Assert.Single(
                scenario.Index.ListPublishedSegments(),
                r => r.SegmentId == scenario.SegmentId);
            Assert.Equal(IndexedStorageTier.Cold, row.Tier);
            Assert.Equal(IndexedSegmentState.Published, row.State);

            var open = await store.OpenReadAsync(scenario.ArticleId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await open.Stream!.DisposeAsync();
        }

        /// <summary>
        /// RecoverMigrationState is idempotent against the same dual-copy state.
        /// </summary>
        [Fact]
        public async Task Recovery_IsIdempotent()
        {
            await using var scenario = await DualCopyScenario.CreateAsync();
            await using var store = await scenario.ReopenStoreAsync();

            store.RecoverMigrationState([("jbod-0000", scenario.Jbod)]);
            var retainedOnce = store.HotRetainedBytes;
            Assert.True(store.IsMigrationProtected(scenario.SegmentId));

            store.RecoverMigrationState([("jbod-0000", scenario.Jbod)]);
            Assert.True(store.IsMigrationProtected(scenario.SegmentId));
            Assert.Equal(retainedOnce, store.HotRetainedBytes);
            Assert.Equal(1, store.GetRetainedSegmentIdsAscending().Count(id => id == scenario.SegmentId));
            Assert.True(File.Exists(scenario.HotPath));
            Assert.True(store.TryTakeColdPublishedHotDeletePending("jbod-0000", out var pending));
            Assert.Equal(scenario.SegmentId, pending.SegmentId);
        }

        /// <summary>
        /// A second restart after recovery (before delete) still recognises and reclaims the hot copy.
        /// </summary>
        [Fact]
        public async Task CrashRestart_DuringPendingDeletion_StillReclaims()
        {
            await using var scenario = await DualCopyScenario.CreateAsync();

            await using (var store1 = await scenario.ReopenStoreAsync())
            {
                store1.RecoverMigrationState([("jbod-0000", scenario.Jbod)]);
                Assert.True(store1.IsMigrationProtected(scenario.SegmentId));
                Assert.True(store1.TryTakeColdPublishedHotDeletePending("jbod-0000", out _));
            }

            await using var store2 = await scenario.ReopenStoreAsync();
            store2.RecoverMigrationState([("jbod-0000", scenario.Jbod)]);
            Assert.True(store2.IsMigrationProtected(scenario.SegmentId));
            Assert.True(File.Exists(scenario.HotPath));
            Assert.True(store2.TryTakeColdPublishedHotDeletePending("jbod-0000", out var pending));
            await store2.CompleteHotSourceDeletionAfterMigrationAsync(pending, CancellationToken.None);
            Assert.False(File.Exists(scenario.HotPath));
            Assert.True(File.Exists(scenario.ColdPath));
        }

        /// <summary>
        /// When the hot source is already gone, recovery does not invent a pending-delete entry.
        /// </summary>
        [Fact]
        public async Task HotSourceAlreadyMissing_NoPermanentPendingDelete()
        {
            await using var scenario = await DualCopyScenario.CreateAsync();
            File.Delete(scenario.HotPath);
            Assert.False(File.Exists(scenario.HotPath));

            await using var store = await scenario.ReopenStoreAsync();
            store.RecoverMigrationState([("jbod-0000", scenario.Jbod)]);

            Assert.True(store.IsColdSegment(scenario.SegmentId));
            Assert.False(store.IsMigrationProtected(scenario.SegmentId));
            Assert.DoesNotContain(scenario.SegmentId, store.GetRetainedSegmentIdsAscending());
            Assert.False(store.TryTakeColdPublishedHotDeletePending("jbod-0000", out _));
            Assert.True(File.Exists(scenario.ColdPath));

            var row = Assert.Single(
                scenario.Index.ListPublishedSegments(),
                r => r.SegmentId == scenario.SegmentId);
            Assert.Equal(IndexedStorageTier.Cold, row.Tier);
            Assert.Equal(IndexedSegmentState.Published, row.State);
        }

        /// <summary>
        /// SQLite Cold+Published alone is enough when the migration JSON index is missing.
        /// </summary>
        [Fact]
        public async Task MissingMigrationIndex_ReconstructsFromSqliteAndHotFile()
        {
            await using var scenario = await DualCopyScenario.CreateAsync();
            var migIndexPath = Path.Join(scenario.HotRoot, "hot-segment-migration-index.json");
            Assert.True(File.Exists(migIndexPath));
            File.Delete(migIndexPath);

            await using var store = await scenario.ReopenStoreAsync();
            store.RecoverMigrationState([("jbod-0000", scenario.Jbod)]);

            Assert.True(store.IsColdSegment(scenario.SegmentId));
            Assert.True(File.Exists(scenario.HotPath));
            Assert.True(store.IsMigrationProtected(scenario.SegmentId));
            Assert.Contains(scenario.SegmentId, store.GetRetainedSegmentIdsAscending());
            Assert.True(store.TryTakeColdPublishedHotDeletePending("jbod-0000", out var pending));
            Assert.Equal(scenario.SegmentId, pending.SegmentId);
            Assert.True(File.Exists(migIndexPath), "Recovery should rewrite migration index bookkeeping.");

            await store.CompleteHotSourceDeletionAfterMigrationAsync(pending, CancellationToken.None);
            Assert.False(File.Exists(scenario.HotPath));
            Assert.True(File.Exists(scenario.ColdPath));
        }

        /// <summary>
        /// Stale migration index HotPath=null still finds the canonical leftover hot file via SQLite.
        /// </summary>
        [Fact]
        public async Task StaleMigrationIndex_NullHotPath_StillFindsCanonicalHotFile()
        {
            await using var scenario = await DualCopyScenario.CreateAsync();
            var migIndexPath = Path.Join(scenario.HotRoot, "hot-segment-migration-index.json");
            var json = await File.ReadAllTextAsync(migIndexPath);
            using (JsonDocument.Parse(json))
            {
                var records = JsonSerializer.Deserialize<List<HotSegmentMigrationRecord>>(json);
                Assert.NotNull(records);
                Assert.NotEmpty(records!);
                using var loopEnumerator77 = (records!).GetEnumerator();
                while (loopEnumerator77.MoveNext())
                {
                    var rec = loopEnumerator77.Current;
                    if (rec.SegmentId == scenario.SegmentId)
                    {
                        rec.HotPath = null;
                        rec.Tier = HotSegmentTier.Cold;
                    }
                }

                await File.WriteAllTextAsync(
                    migIndexPath,
                    JsonSerializer.Serialize(records, new JsonSerializerOptions { WriteIndented = true }));
            }

            await using var store = await scenario.ReopenStoreAsync();
            store.RecoverMigrationState([("jbod-0000", scenario.Jbod)]);

            Assert.True(store.IsMigrationProtected(scenario.SegmentId));
            Assert.True(store.TryTakeColdPublishedHotDeletePending("jbod-0000", out var pending));
            Assert.Equal(scenario.HotPath, pending.Path, ignoreCase: OperatingSystem.IsWindows());
            await store.CompleteHotSourceDeletionAfterMigrationAsync(pending, CancellationToken.None);
            Assert.False(File.Exists(scenario.HotPath));
            Assert.True(File.Exists(scenario.ColdPath));
        }

        /// <summary>
        /// Durable dual-copy roots: SQLite Cold+Published with leftover hot file, ready for reopen.
        /// </summary>
        private sealed class DualCopyScenario : IAsyncDisposable
        {
            /// <summary>Live SQLite index; replaced on each <see cref="ReopenStoreAsync"/>.</summary>
            private StorageSqliteIndex _index;

            /// <summary>Creates the scenario after cold publish with hot file still present.</summary>
            private DualCopyScenario(
                string tempRoot,
                string hotRoot,
                string indexDir,
                string jbod,
                StorageSqliteIndex index,
                uint segmentId,
                string hotPath,
                string coldPath,
                long hotLength,
                HashedMessageId articleId)
            {
                TempRoot = tempRoot;
                HotRoot = hotRoot;
                IndexDir = indexDir;
                Jbod = jbod;
                _index = index;
                SegmentId = segmentId;
                HotPath = hotPath;
                ColdPath = coldPath;
                HotLength = hotLength;
                ArticleId = articleId;
            }

            /// <summary>Parent temp directory.</summary>
            public string TempRoot { get; }

            /// <summary>Hot root.</summary>
            public string HotRoot { get; }

            /// <summary>SQLite directory.</summary>
            public string IndexDir { get; }

            /// <summary>JBOD path.</summary>
            public string Jbod { get; }

            /// <summary>Opened SQLite index (replaced on reopen).</summary>
            public StorageSqliteIndex Index => _index;

            /// <summary>Segment under test.</summary>
            public uint SegmentId { get; }

            /// <summary>Leftover hot <c>.hsg</c> path.</summary>
            public string HotPath { get; }

            /// <summary>Authoritative cold <c>.hsg</c> path.</summary>
            public string ColdPath { get; }

            /// <summary>Hot file length at scenario creation.</summary>
            public long HotLength { get; }

            /// <summary>Article living on the segment.</summary>
            public HashedMessageId ArticleId { get; }

            /// <summary>
            /// Publishes one sealed segment, cold-publishes it, leaves the hot file, disposes the store.
            /// </summary>
            public static async Task<DualCopyScenario> CreateAsync()
            {
                var temp = Path.Join(Path.GetTempPath(), "h2-dual-" + Guid.NewGuid().ToString("N"));
                var hotRoot = Path.Join(temp, "hot");
                var indexDir = Path.Join(temp, "index");
                var jbod = Path.Join(temp, "jbod");
                Directory.CreateDirectory(hotRoot);
                Directory.CreateDirectory(indexDir);
                Directory.CreateDirectory(jbod);

                const int capacity = 4 * 1024 * 1024;
                var payload = new byte[96 * 1024];
                Random.Shared.NextBytes(payload);
                HashedMessageId articleId = default;

                var index = CreateIndex(indexDir);
                await index.OpenAsync();
                await using (var bootstrap = new MemoryDumpSegmentStore(
                                 new MemoryDumpSegmentOptions
                                 {
                                     RootDirectory = hotRoot,
                                     SegmentCapacityBytes = capacity,
                                     LogicalMaxBytes = 1L << 40,
                                     PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                                     DumpWriteChunkBytes = 256 * 1024,
                                 },
                                 sqliteIndex: index))
                {
                    await bootstrap.OpenAsync();
                    var i = 0;
                    while (CountFull(hotRoot, capacity) < 1)
                    {
                        var mid = HashedMessageId.FromMessageId(Encoding.ASCII.GetBytes("<h2-" + i + "@test>"));
                        if (i == 0)
                        {
                            articleId = mid;
                        }

                        i++;
                        var r = await bootstrap.PublishAsync(mid, payload, CancellationToken.None);
                        Assert.Equal(HotArticlePublishStatus.Published, r.Status);
                    }

                    await bootstrap.SealActiveAsync();
                    await bootstrap.WaitForIdleDumpAsync();
                }

                await index.DisposeAsync();
                index = CreateIndex(indexDir);
                await index.OpenAsync();
                await using (var store = new MemoryDumpSegmentStore(
                                 new MemoryDumpSegmentOptions
                                 {
                                     RootDirectory = hotRoot,
                                     SegmentCapacityBytes = capacity,
                                     LogicalMaxBytes = 1L << 40,
                                     PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                                 },
                                 sqliteIndex: index,
                                 coldDestinations: [("jbod-0000", jbod)]))
                {
                    await store.OpenAsync();
                    Assert.True(store.TryClaimOldestHotSegmentForMigration(out var victim));
                    var cold = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
                    Directory.CreateDirectory(Path.GetDirectoryName(cold)!);
                    await File.WriteAllBytesAsync(cold, await File.ReadAllBytesAsync(victim.Path));
                    store.PublishColdSegmentLocation(victim, cold, "jbod-0000");

                    // Crash window: cold published, hot still present (no CompleteHotSourceDeletion).
                    Assert.True(File.Exists(victim.Path));
                    Assert.True(store.IsColdSegment(victim.SegmentId));

                    var row = Assert.Single(index.ListPublishedSegments(), r => r.SegmentId == victim.SegmentId);
                    Assert.Equal(IndexedStorageTier.Cold, row.Tier);

                    return new DualCopyScenario(
                        temp,
                        hotRoot,
                        indexDir,
                        jbod,
                        index,
                        victim.SegmentId,
                        victim.Path,
                        cold,
                        victim.Length,
                        articleId);
                }
            }

            /// <summary>Opens a new store on the durable roots (caller must recover migration state).</summary>
            public async Task<MemoryDumpSegmentStore> ReopenStoreAsync()
            {
                await _index.DisposeAsync().ConfigureAwait(false);
                _index = CreateIndex(IndexDir);
                await _index.OpenAsync().ConfigureAwait(false);

                var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = HotRoot,
                        SegmentCapacityBytes = 4 * 1024 * 1024,
                        LogicalMaxBytes = 1L << 40,
                        PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                    },
                    sqliteIndex: _index,
                    coldDestinations: [("jbod-0000", Jbod)]);
                await store.OpenAsync().ConfigureAwait(false);
                return store;
            }

            /// <inheritdoc />
            public async ValueTask DisposeAsync()
            {
                try
                {
                    await _index.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }

                try
                {
                    Directory.Delete(TempRoot, recursive: true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }

            /// <summary>Creates a SQLite index.</summary>
            private static StorageSqliteIndex CreateIndex(string directory, string fileName = "ArticlesDB.sqlite") =>
                new(Options.Create(new StorageIndexOptions { Enabled = true, Synchronous = "NORMAL", BusyTimeoutMs = 5_000 }), Path.Join(directory, fileName));

            /// <summary>Counts near-full hot segment files.</summary>
            private static int CountFull(string root, int capacity)
            {
                var threshold = (long)(capacity * 0.85);
                return SegmentPathLayout.EnumerateHotSegmentFiles(root)
                    .Count(f => new FileInfo(f).Length >= threshold);
            }
        }
    }
}

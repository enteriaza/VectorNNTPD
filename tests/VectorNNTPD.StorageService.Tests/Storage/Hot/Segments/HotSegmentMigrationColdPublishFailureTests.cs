using System.Text;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Regresses C1: after cold publication succeeds, failed/timed-out hot-source deletion must not
    /// make the segment eligible for ordinary hot retention eviction or cascade-delete SQLite.
    /// </summary>
    public sealed class HotSegmentMigrationColdPublishFailureTests
    {
        /// <summary>
        /// Lease-drain timeout after cold publish preserves cold SQLite authority and retention protection.
        /// </summary>
        [Fact]
        public async Task Timeout_AfterColdPublish_PreservesColdSqlite_AndBlocksHotEviction()
        {
            await using var h = await SqliteHarness.CreateAsync(fullSegments: 2, logicalMaxBytes: 1L << 40);
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));

            var jbod = Path.Join(h.TempRoot, "jbod");
            var coldFinal = await PublishColdCopyAsync(h.Store, victim, jbod, "jbod-0000");

            await using (await OpenLeaseAsync(h.Store, h.FirstId))
            {
                var ex = await Assert.ThrowsAsync<TimeoutException>(() =>
                    h.Store.CompleteHotSourceDeletionAfterMigrationAsync(
                        victim,
                        CancellationToken.None,
                        leaseDrainTimeout: TimeSpan.FromMilliseconds(40)));
                Assert.Contains(victim.SegmentId.ToString(), ex.Message, StringComparison.Ordinal);
            }

            // Worker catch historically called ReleaseHotMigrationClaim here.
            h.Store.ReleaseHotMigrationClaim(victim.SegmentId);

            AssertColdAuthoritative(h, victim.SegmentId, coldFinal);
            Assert.True(h.Store.IsMigrationProtected(victim.SegmentId));
            Assert.True(File.Exists(victim.Path));

            await h.Store.WaitForRetentionConvergenceAsync(TimeSpan.FromSeconds(2));
            AssertColdAuthoritative(h, victim.SegmentId, coldFinal);
            Assert.True(File.Exists(coldFinal));
            Assert.True(File.Exists(victim.Path));
            Assert.True(h.Store.ContainsPublished(h.FirstId));
        }

        /// <summary>
        /// I/O failure deleting the hot source after cold publish preserves cold SQLite authority.
        /// </summary>
        [Fact]
        public async Task IoException_AfterColdPublish_PreservesColdSqlite_AndBlocksHotEviction()
        {
            await using var h = await SqliteHarness.CreateAsync(fullSegments: 2, logicalMaxBytes: 1L << 40);
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Join(h.TempRoot, "jbod-io");
            var coldFinal = await PublishColdCopyAsync(h.Store, victim, jbod, "jbod-0000");

            h.Store.HotSourceDeleteOverrideForTests = static path =>
                throw new IOException("injected-hot-source-delete-failure:" + path);

            var io = await Assert.ThrowsAsync<IOException>(() =>
                h.Store.CompleteHotSourceDeletionAfterMigrationAsync(victim, CancellationToken.None));
            Assert.Contains("injected-hot-source-delete-failure", io.Message, StringComparison.Ordinal);
            h.Store.HotSourceDeleteOverrideForTests = null;

            h.Store.ReleaseHotMigrationClaim(victim.SegmentId);
            AssertColdAuthoritative(h, victim.SegmentId, coldFinal);
            Assert.True(h.Store.IsMigrationProtected(victim.SegmentId));
            Assert.True(File.Exists(victim.Path));

            await h.Store.WaitForRetentionConvergenceAsync(TimeSpan.FromSeconds(2));
            AssertColdAuthoritative(h, victim.SegmentId, coldFinal);
            Assert.True(h.Store.ContainsPublished(h.FirstId));
        }

        /// <summary>
        /// Ordinary hot retention selection skips migration-protected segments; BeginEviction refuses cold.
        /// </summary>
        [Fact]
        public async Task Retention_CannotSelectColdPublishedSegment_NoSqliteCascade()
        {
            await using var h = await SqliteHarness.CreateAsync(fullSegments: 2, logicalMaxBytes: 1L << 40);
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Join(h.TempRoot, "jbod-ret");
            var coldFinal = await PublishColdCopyAsync(h.Store, victim, jbod, "jbod-0000");

            h.Store.ReleaseHotMigrationClaim(victim.SegmentId);
            Assert.True(h.Store.IsMigrationProtected(victim.SegmentId));

            // Under target: selection returns false. Force BeginEviction anyway — must refuse.
            Assert.False(h.Store.TryBeginEvictionForTests(victim, "c1-retention-race"));
            AssertColdAuthoritative(h, victim.SegmentId, coldFinal);
            Assert.True(h.Store.IsMigrationProtected(victim.SegmentId));
            Assert.True(h.Store.ContainsPublished(h.FirstId));

            // Inventory-level: protected id is never chosen while a peer is eligible.
            var retention = new HotSegmentRetention(100);
            retention.AddPublished(victim.SegmentId, victim.Path, 80);
            retention.AddPublished(victim.SegmentId + 1, victim.Path + ".peer", 80);
            retention.EnsureMigrationProtected(victim.SegmentId);
            Assert.True(retention.TrySelectOldestVictim(out var selected));
            Assert.NotEqual(victim.SegmentId, selected.SegmentId);
        }

        /// <summary>
        /// After a failed hot delete, a later retry removes the hot copy and keeps cold SQLite intact.
        /// </summary>
        [Fact]
        public async Task Retry_AfterFailedHotDelete_RemovesHot_KeepsColdSqlite()
        {
            await using var h = await SqliteHarness.CreateAsync(fullSegments: 1, logicalMaxBytes: 1L << 40);
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Join(h.TempRoot, "jbod-retry");
            var coldFinal = await PublishColdCopyAsync(h.Store, victim, jbod, "jbod-0000");

            await using (await OpenLeaseAsync(h.Store, h.FirstId))
            {
                await Assert.ThrowsAsync<TimeoutException>(() =>
                    h.Store.CompleteHotSourceDeletionAfterMigrationAsync(
                        victim,
                        CancellationToken.None,
                        leaseDrainTimeout: TimeSpan.FromMilliseconds(40)));
            }

            h.Store.ReleaseHotMigrationClaim(victim.SegmentId);
            Assert.True(h.Store.TryTakeColdPublishedHotDeletePending("jbod-0000", out var pending));
            Assert.Equal(victim.SegmentId, pending.SegmentId);

            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(pending, CancellationToken.None);

            Assert.False(File.Exists(victim.Path));
            Assert.True(File.Exists(coldFinal));
            AssertColdAuthoritative(h, victim.SegmentId, coldFinal);
            Assert.False(h.Store.IsHotDiskSegment(victim.SegmentId));
            Assert.False(h.Store.IsMigrationProtected(victim.SegmentId));
            Assert.False(h.Store.TryTakeColdPublishedHotDeletePending("jbod-0000", out _));

            var openCold = await h.Store.OpenReadAsync(h.FirstId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, openCold.Status);
            Assert.NotNull(openCold.Stream);
            await openCold.Stream!.DisposeAsync();
        }

        /// <summary>
        /// Restart recovery keeps cold-published/hot-delete-pending protected and allows later delete.
        /// </summary>
        [Fact]
        public async Task Restart_RestoresPendingHotDelete_WithoutDamagingCold()
        {
            var h = await SqliteHarness.CreateAsync(fullSegments: 1, logicalMaxBytes: 1L << 40);
            var tempRoot = h.TempRoot;
            try
            {
                Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
                var segmentId = victim.SegmentId;
                var hotPath = victim.Path;
                var firstId = h.FirstId;
                var jbod = Path.Join(h.TempRoot, "jbod-restart");
                var coldFinal = await PublishColdCopyAsync(h.Store, victim, jbod, "jbod-0000");

                await using (await OpenLeaseAsync(h.Store, firstId))
                {
                    await Assert.ThrowsAsync<TimeoutException>(() =>
                        h.Store.CompleteHotSourceDeletionAfterMigrationAsync(
                            victim,
                            CancellationToken.None,
                            leaseDrainTimeout: TimeSpan.FromMilliseconds(40)));
                }

                h.Store.ReleaseHotMigrationClaim(victim.SegmentId);
                Assert.True(File.Exists(hotPath));
                AssertColdAuthoritative(h, segmentId, coldFinal);

                var hotRoot = h.HotRoot;
                var indexDir = h.IndexDir;
                await h.Store.DisposeAsync();
                await h.Index.DisposeAsync();

                // Re-open on the same durable roots (SQLite + migration recovery).
                await using var index = CreateIndex(indexDir);
                await index.OpenAsync();
                await using var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = hotRoot,
                        SegmentCapacityBytes = 4 * 1024 * 1024,
                        LogicalMaxBytes = 1L << 40,
                        PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                    },
                    sqliteIndex: index,
                    coldDestinations: [("jbod-0000", jbod)]);
                await store.OpenAsync();
                store.RecoverMigrationState([("jbod-0000", jbod)]);

                Assert.True(store.IsColdSegment(segmentId));
                Assert.True(File.Exists(hotPath));
                Assert.True(File.Exists(coldFinal));
                Assert.True(store.IsMigrationProtected(segmentId));

                var row = Assert.Single(index.ListPublishedSegments(), r => r.SegmentId == segmentId);
                Assert.Equal(IndexedStorageTier.Cold, row.Tier);
                Assert.Equal(IndexedSegmentState.Published, row.State);

                Assert.True(store.TryTakeColdPublishedHotDeletePending("jbod-0000", out var pending));
                Assert.Equal(segmentId, pending.SegmentId);
                await store.CompleteHotSourceDeletionAfterMigrationAsync(pending, CancellationToken.None);

                Assert.False(File.Exists(hotPath));
                Assert.True(File.Exists(coldFinal));
                row = Assert.Single(index.ListPublishedSegments(), r => r.SegmentId == segmentId);
                Assert.Equal(IndexedStorageTier.Cold, row.Tier);
                Assert.Equal(IndexedSegmentState.Published, row.State);

                var reopened = await store.OpenReadAsync(firstId, CancellationToken.None);
                Assert.Equal(HotArticleOpenStatus.Found, reopened.Status);
                await reopened.Stream!.DisposeAsync();
            }
            finally
            {
                try
                {
                    Directory.Delete(tempRoot, recursive: true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }

        /// <summary>
        /// SQLite cold-location failure must not flip in-memory cold/hot maps (durable commit first).
        /// </summary>
        [Fact]
        public async Task SqliteCommitFailure_DoesNotMutateInMemoryColdMaps()
        {
            var temp = Path.Join(Path.GetTempPath(), "c1-sqlite-fail-" + Guid.NewGuid().ToString("N"));
            var hotRoot = Path.Join(temp, "hot");
            var indexDir = Path.Join(temp, "index");
            var jbod = Path.Join(temp, "jbod");
            Directory.CreateDirectory(hotRoot);
            Directory.CreateDirectory(indexDir);
            const int capacity = 4 * 1024 * 1024;
            try
            {
                var index = CreateIndex(indexDir);
                await index.OpenAsync();
                var payload = new byte[96 * 1024];
                Random.Shared.NextBytes(payload);
                await using (var bootstrap = new MemoryDumpSegmentStore(
                                 new MemoryDumpSegmentOptions
                                 {
                                     RootDirectory = hotRoot,
                                     SegmentCapacityBytes = capacity,
                                     LogicalMaxBytes = 1L << 40,
                                     PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                                 },
                                 sqliteIndex: index))
                {
                    await bootstrap.OpenAsync();
                    var mid = HashedMessageId.FromMessageId("<sqlite-fail@test>"u8);
                    Assert.Equal(
                        HotArticlePublishStatus.Published,
                        (await bootstrap.PublishAsync(mid, payload, CancellationToken.None)).Status);
                    await bootstrap.SealActiveAsync();
                    await bootstrap.WaitForIdleDumpAsync();
                }

                // Bootstrap DisposeAsync closes the shared index; reopen for the failure scenario.
                await index.OpenAsync();
                await using var wrapped = new ThrowingColdCommitIndex(index);
                await using var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = hotRoot,
                        SegmentCapacityBytes = capacity,
                        LogicalMaxBytes = 1L << 40,
                        PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                    },
                    sqliteIndex: wrapped,
                    coldDestinations: [("jbod-0000", jbod)]);
                await store.OpenAsync();

                Assert.True(store.TryClaimOldestHotSegmentForMigration(out var victim));
                var coldFinal = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
                Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
                await File.WriteAllBytesAsync(coldFinal, await File.ReadAllBytesAsync(victim.Path));

                var ex = Assert.Throws<InvalidOperationException>(() =>
                    store.PublishColdSegmentLocation(victim, coldFinal, "jbod-0000"));
                Assert.Contains("injected-cold-sqlite-failure", ex.Message, StringComparison.Ordinal);

                Assert.False(store.IsColdSegment(victim.SegmentId));
                Assert.True(store.IsHotDiskSegment(victim.SegmentId));
                Assert.True(index.TryGetSegment(victim.SegmentId, out var row));
                Assert.Equal(IndexedStorageTier.Hot, row.Tier);
            }
            finally
            {
                try
                {
                    Directory.Delete(temp, recursive: true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }

        /// <summary>
        /// Failure before cold publication still releases the ordinary migration claim.
        /// </summary>
        [Fact]
        public async Task PrePublishFailure_ReleasesClaim_AllowsRetryOrRetention()
        {
            await using var h = await SqliteHarness.CreateAsync(fullSegments: 2, logicalMaxBytes: 1L << 40);
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            Assert.False(h.Store.IsColdSegment(victim.SegmentId));

            h.Store.ReleaseHotMigrationClaim(victim.SegmentId);
            Assert.False(h.Store.IsMigrationProtected(victim.SegmentId));
            Assert.True(h.Store.IsHotDiskSegment(victim.SegmentId));

            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var again));
            Assert.Equal(victim.SegmentId, again.SegmentId);
            h.Store.ReleaseHotMigrationClaim(again.SegmentId);

            var hotRows = h.Index.ListPublishedSegments()
                .Where(r => r.SegmentId == victim.SegmentId)
                .ToArray();
            Assert.Single(hotRows);
            Assert.Equal(IndexedStorageTier.Hot, hotRows[0].Tier);
            Assert.Equal(IndexedSegmentState.Published, hotRows[0].State);
        }

        /// <summary>Asserts SQLite + store treat the cold location as authoritative Published.</summary>
        private static void AssertColdAuthoritative(SqliteHarness h, uint segmentId, string coldFinal)
        {
            Assert.True(h.Store.IsColdSegment(segmentId));
            var row = Assert.Single(h.Index.ListPublishedSegments(), r => r.SegmentId == segmentId);
            Assert.Equal(IndexedStorageTier.Cold, row.Tier);
            Assert.Equal(IndexedSegmentState.Published, row.State);
            Assert.Equal("jbod-0000", row.StorageVolumeId);
            Assert.True(File.Exists(coldFinal));
        }

        /// <summary>Copies the hot segment to the cold path and publishes the cold location.</summary>
        private static async Task<string> PublishColdCopyAsync(
            MemoryDumpSegmentStore store,
            RetainedSegmentVictim victim,
            string jbodRoot,
            string volumeId)
        {
            var coldFinal = SegmentPathLayout.GetColdSegmentPath(jbodRoot, victim.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
            await File.WriteAllBytesAsync(coldFinal, await File.ReadAllBytesAsync(victim.Path));
            store.PublishColdSegmentLocation(victim, coldFinal, volumeId);
            Assert.True(store.IsColdSegment(victim.SegmentId));
            return coldFinal;
        }

        /// <summary>Opens an ARTICLE lease stream that holds a disk reader ref until disposed.</summary>
        private static async Task<Stream> OpenLeaseAsync(MemoryDumpSegmentStore store, HashedMessageId id)
        {
            var open = await store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            Assert.NotNull(open.Stream);
            return open.Stream!;
        }

        /// <summary>Creates a StorageSqliteIndex bound to <paramref name="directory"/>.</summary>
        private static StorageSqliteIndex CreateIndex(string directory, string fileName = "ArticlesDB.sqlite") =>
            new(Options.Create(new StorageIndexOptions { Enabled = true, Synchronous = "NORMAL", BusyTimeoutMs = 5_000 }), Path.Join(directory, fileName));

        /// <summary>
        /// Delegates to an inner index but fails <see cref="IStorageSqliteIndex.CommitColdSegmentLocation"/>.
        /// </summary>
        private sealed class ThrowingColdCommitIndex : IStorageSqliteIndex
        {
            /// <summary>Creates a wrapper around <paramref name="inner"/>.</summary>
            public ThrowingColdCommitIndex(IStorageSqliteIndex inner)
            {
                Inner = inner;
            }

            /// <summary>Underlying index used for all non-throwing members.</summary>
            public IStorageSqliteIndex Inner { get; }

            /// <inheritdoc />
            public bool IsOpen => Inner.IsOpen;

            /// <inheritdoc />
            public string? DatabasePath => Inner.DatabasePath;

            /// <inheritdoc />
            public Task OpenAsync(CancellationToken cancellationToken = default) =>
                Inner.OpenAsync(cancellationToken);

            /// <inheritdoc />
            public void CommitHotSegmentPublished(
                uint segmentId,
                string relativePath,
                long fileLengthBytes,
                IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> articles,
                DateTimeOffset utcNow) =>
                Inner.CommitHotSegmentPublished(segmentId, relativePath, fileLengthBytes, articles, utcNow);

            /// <inheritdoc />
            public void CommitColdSegmentLocation(
                uint segmentId,
                string jbodVolumeId,
                string relativePath,
                long fileLengthBytes,
                DateTimeOffset utcNow) =>
                throw new InvalidOperationException("injected-cold-sqlite-failure");

            /// <inheritdoc />
            public void MarkSegmentPendingDelete(uint segmentId, DateTimeOffset utcNow) =>
                Inner.MarkSegmentPendingDelete(segmentId, utcNow);

            /// <inheritdoc />
            public void DeleteSegmentCascade(uint segmentId) => Inner.DeleteSegmentCascade(segmentId);

            /// <inheritdoc />
            public void MarkSegmentMissing(uint segmentId, DateTimeOffset utcNow) =>
                Inner.MarkSegmentMissing(segmentId, utcNow);

            /// <inheritdoc />
            public IReadOnlyList<IndexedSegmentRow> ListPublishedSegments() => Inner.ListPublishedSegments();

            /// <inheritdoc />
            public IReadOnlyList<IndexedSegmentRow> ListAllSegments() => Inner.ListAllSegments();

            /// <inheritdoc />
            public uint GetMaxSegmentId() => Inner.GetMaxSegmentId();

            /// <inheritdoc />
            public bool TryGetSegment(uint segmentId, out IndexedSegmentRow row) =>
                Inner.TryGetSegment(segmentId, out row);

            /// <inheritdoc />
            public bool TryGetArticle(HashedMessageId key, out IndexedArticleRow row) =>
                Inner.TryGetArticle(key, out row);

            /// <inheritdoc />
            public IReadOnlyList<IndexedArticleRow> ListArticlesForSegment(uint segmentId) =>
                Inner.ListArticlesForSegment(segmentId);

            /// <inheritdoc />
            public IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> ListPublishedArticleEntries() =>
                Inner.ListPublishedArticleEntries();

            /// <inheritdoc />
            public long CountPublishedArticles() => Inner.CountPublishedArticles();

            /// <inheritdoc />
            public long ForEachPublishedArticle(Action<HashedMessageId, uint, long, int> visitor) =>
                Inner.ForEachPublishedArticle(visitor);

            /// <inheritdoc />
            public void CommitRecoveredPublishedSegment(
                IndexedSegmentRow segment,
                IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> articles) =>
                Inner.CommitRecoveredPublishedSegment(segment, articles);

            /// <inheritdoc />
            public ValueTask DisposeAsync() => Inner.DisposeAsync();
        }

        /// <summary>Temp hot root + SQLite index + store with optional tight retention target.</summary>
        private sealed class SqliteHarness : IAsyncDisposable
        {
            /// <summary>Creates the harness owning the given roots and opened resources.</summary>
            private SqliteHarness(
                string tempRoot,
                string hotRoot,
                string indexDir,
                StorageSqliteIndex index,
                MemoryDumpSegmentStore store,
                HashedMessageId firstId)
            {
                TempRoot = tempRoot;
                HotRoot = hotRoot;
                IndexDir = indexDir;
                Index = index;
                Store = store;
                FirstId = firstId;
            }

            /// <summary>Parent temp directory for hot/index/jbod.</summary>
            public string TempRoot { get; }

            /// <summary>Hot segment root.</summary>
            public string HotRoot { get; }

            /// <summary>SQLite index directory.</summary>
            public string IndexDir { get; }

            /// <summary>Opened SQLite index.</summary>
            public StorageSqliteIndex Index { get; }

            /// <summary>Opened segment store.</summary>
            public MemoryDumpSegmentStore Store { get; }

            /// <summary>First published article key.</summary>
            public HashedMessageId FirstId { get; }

            /// <summary>
            /// Publishes sealed segments into a SQLite-backed store under a unique temp root.
            /// </summary>
            public static async Task<SqliteHarness> CreateAsync(int fullSegments, long logicalMaxBytes)
            {
                var temp = Path.Join(Path.GetTempPath(), "c1-mig-" + Guid.NewGuid().ToString("N"));
                var hotRoot = Path.Join(temp, "hot");
                var indexDir = Path.Join(temp, "index");
                Directory.CreateDirectory(hotRoot);
                Directory.CreateDirectory(indexDir);

                var payload = new byte[96 * 1024];
                Random.Shared.NextBytes(payload);
                HashedMessageId firstId = default;
                const int capacity = 4 * 1024 * 1024;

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
                    while (CountFull(hotRoot, capacity) < fullSegments)
                    {
                        var mid = HashedMessageId.FromMessageId(Encoding.ASCII.GetBytes("<c1-" + i + "@test>"));
                        if (i == 0)
                        {
                            firstId = mid;
                        }

                        i++;
                        var r = await bootstrap.PublishAsync(mid, payload, CancellationToken.None);
                        Assert.Equal(HotArticlePublishStatus.Published, r.Status);
                    }

                    await bootstrap.SealActiveAsync();
                    await bootstrap.WaitForIdleDumpAsync();
                }

                // Re-open index + store so startup loads SQLite-published locations.
                await index.DisposeAsync();
                index = CreateIndex(indexDir);
                await index.OpenAsync();
                var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = hotRoot,
                        SegmentCapacityBytes = capacity,
                        LogicalMaxBytes = logicalMaxBytes,
                        PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                    },
                    sqliteIndex: index);
                await store.OpenAsync();
                return new SqliteHarness(temp, hotRoot, indexDir, index, store, firstId);
            }

            /// <inheritdoc />
            public async ValueTask DisposeAsync()
            {
                await Store.DisposeAsync().ConfigureAwait(false);
                await Index.DisposeAsync().ConfigureAwait(false);
                try
                {
                    Directory.Delete(TempRoot, recursive: true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }

            /// <summary>Counts hot segment files at or above the soft-full threshold.</summary>
            private static int CountFull(string root, int capacity)
            {
                var threshold = (long)(capacity * 0.85);
                return SegmentPathLayout.EnumerateHotSegmentFiles(root)
                    .Count(f => new FileInfo(f).Length >= threshold);
            }
        }
    }
}

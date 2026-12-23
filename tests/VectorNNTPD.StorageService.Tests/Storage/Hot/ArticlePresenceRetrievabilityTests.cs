using System.Text;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot
{
    /// <summary>
    /// Locks the intentional RAM-first presence contract: <see cref="IHotArticleStore.ContainsPublished"/>
    /// / <c>cache.requests</c> advertise RAM-index presence, not guaranteed ARTICLE retrievability.
    /// </summary>
    public sealed class ArticlePresenceRetrievabilityTests
    {
        /// <summary>
        /// RAM-resident article stays present and retrievable while an unrelated Failed IoGate exists.
        /// </summary>
        [Fact]
        public async Task RamResident_PresenceAndArticle_IndependentOfFailedJbodGate()
        {
            await using var h = await StoreHarness.CreateAsync();
            var ramId = HashedMessageId.FromMessageId("<h3-ram@example>"u8);
            var article = "Message-ID: <h3-ram@example>\r\n\r\nram\r\n"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(ramId, article, CancellationToken.None)).Status);

            var failedGate = new StorageVolumeIoGate(maxOutstanding: 2, recoveringMaxOutstanding: 1);
            failedGate.SetState(StorageVolumeState.Failed);
            Assert.Equal(StorageVolumeIoAdmissionResult.RejectedState, failedGate.TryAdmit(out _));

            Assert.True(h.Store.ContainsPublished(ramId));
            var open = await h.Store.OpenReadAsync(ramId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }

            Assert.Equal(0, h.Store.Metrics.SegmentOpenFaultUnindexed);
        }

        /// <summary>
        /// Healthy cold-only article: presence positive and ARTICLE Found.
        /// </summary>
        [Fact]
        public async Task ColdOnHealthyVolume_PresenceAndArticleSucceed()
        {
            await using var h = await StoreHarness.CreateAsync();
            var (id, article, _) = await PublishToColdAsync(h, "<h3-cold-ok@example>", "jbod-0000");

            Assert.True(h.Store.ContainsPublished(id));
            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }
        }

        /// <summary>
        /// Failed IoGate on the cold volume id does not suppress presence or successful ARTICLE when the file exists.
        /// </summary>
        [Fact]
        public async Task ColdFilePresent_FailedIoGate_DoesNotSuppressPresenceOrArticle()
        {
            await using var h = await StoreHarness.CreateAsync();
            var (id, article, _) = await PublishToColdAsync(h, "<h3-cold-failed-gate@example>", "jbod-0000");

            var gate = new StorageVolumeIoGate(maxOutstanding: 2, recoveringMaxOutstanding: 1);
            gate.SetState(StorageVolumeState.Failed);
            Assert.Equal(StorageVolumeIoAdmissionResult.RejectedState, gate.TryAdmit(out _));

            Assert.True(h.Store.ContainsPublished(id));
            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }
        }

        /// <summary>
        /// Missing cold file: presence was positive, first open is Unavailable, then presence clears and metric increments.
        /// </summary>
        [Fact]
        public async Task MissingColdFile_FirstOpenUnindexes_SubsequentPresenceFalse()
        {
            await using var h = await StoreHarness.CreateWithSqliteAsync();
            var (id, _, coldPath, segmentId) = await PublishToColdWithSqliteAsync(
                h,
                "<h3-cold-missing@example>",
                "jbod-0000");
            Assert.True(h.Store.ContainsPublished(id));
            Assert.Equal(0, h.Store.Metrics.SegmentOpenFaultUnindexed);

            File.Delete(coldPath);

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Unavailable, open.Status);
            Assert.Null(open.Stream);
            Assert.Equal(1, h.Store.Metrics.SegmentOpenFaultUnindexed);
            Assert.False(h.Store.ContainsPublished(id));

            Assert.NotNull(h.Index);
            Assert.True(h.Index!.TryGetSegment(segmentId, out var row));
            Assert.Equal(IndexedSegmentState.Missing, row.State);

            var again = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.NotFound, again.Status);
            Assert.Equal(1, h.Store.Metrics.SegmentOpenFaultUnindexed);
        }

        /// <summary>
        /// Missing hot file: presence positive → StorageError → presence cleared (not Unavailable).
        /// </summary>
        [Fact]
        public async Task MissingHotFile_FirstOpenStorageError_ThenPresenceFalse()
        {
            await using var h = await StoreHarness.CreateAsync();
            var id = HashedMessageId.FromMessageId("<h3-hot-missing@example>"u8);
            var article = "Message-ID: <h3-hot-missing@example>\r\n\r\nhot\r\n"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, article, CancellationToken.None)).Status);
            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();
            Assert.True(h.Store.ContainsPublished(id));

            var hotFile = SegmentPathLayout.EnumerateHotSegmentFiles(h.Root).Single();
            File.Delete(hotFile);

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.StorageError, open.Status);
            Assert.Equal(1, h.Store.Metrics.SegmentOpenFaultUnindexed);
            Assert.False(h.Store.ContainsPublished(id));
        }

        /// <summary>
        /// Restoring a deleted cold file after open-fault unindex does not revive RAM presence without reindex.
        /// </summary>
        [Fact]
        public async Task VolumeFileRestoredAfterUnindex_DoesNotAutoRevivePresence()
        {
            await using var h = await StoreHarness.CreateWithSqliteAsync();
            var (id, _, coldPath, segmentId) = await PublishToColdWithSqliteAsync(
                h,
                "<h3-cold-restore@example>",
                "jbod-0000");
            var bytes = await File.ReadAllBytesAsync(coldPath);
            File.Delete(coldPath);

            Assert.Equal(HotArticleOpenStatus.Unavailable, (await h.Store.OpenReadAsync(id, CancellationToken.None)).Status);
            Assert.False(h.Store.ContainsPublished(id));
            Assert.NotNull(h.Index);
            Assert.True(h.Index!.TryGetSegment(segmentId, out var missing));
            Assert.Equal(IndexedSegmentState.Missing, missing.State);

            await File.WriteAllBytesAsync(coldPath, bytes);
            Assert.True(File.Exists(coldPath));

            // Registry Healthy again would not matter: Missing SQLite + unindexed RAM stay miss.
            Assert.False(h.Store.ContainsPublished(id));
            Assert.Equal(HotArticleOpenStatus.NotFound, (await h.Store.OpenReadAsync(id, CancellationToken.None)).Status);
        }

        /// <summary>
        /// Failing one cold copy does not clear presence or ARTICLE for a healthy sibling cold article or RAM.
        /// </summary>
        [Fact]
        public async Task SiblingColdFailure_DoesNotSuppressHealthyColdOrRamPresence()
        {
            await using var h = await StoreHarness.CreateAsync();
            var (okId, okArticle, _) = await PublishToColdAsync(h, "<h3-ok@example>", "jbod-0000");
            var (badId, _, badPath) = await PublishToColdAsync(h, "<h3-bad@example>", "jbod-0001");
            var ramId = HashedMessageId.FromMessageId("<h3-ram-sib@example>"u8);
            var ramArticle = "Message-ID: <h3-ram-sib@example>\r\n\r\nsib\r\n"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(ramId, ramArticle, CancellationToken.None)).Status);

            File.Delete(badPath);
            Assert.Equal(HotArticleOpenStatus.Unavailable, (await h.Store.OpenReadAsync(badId, CancellationToken.None)).Status);
            Assert.False(h.Store.ContainsPublished(badId));

            Assert.True(h.Store.ContainsPublished(okId));
            Assert.True(h.Store.ContainsPublished(ramId));

            var okOpen = await h.Store.OpenReadAsync(okId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, okOpen.Status);
            await using (okOpen.Stream)
            {
                using var ms = new MemoryStream();
                await okOpen.Stream!.CopyToAsync(ms);
                Assert.Equal(okArticle, ms.ToArray());
            }

            var ramOpen = await h.Store.OpenReadAsync(ramId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, ramOpen.Status);
            await using (ramOpen.Stream)
            {
                using var ms = new MemoryStream();
                await ramOpen.Stream!.CopyToAsync(ms);
                Assert.Equal(ramArticle, ms.ToArray());
            }
        }

        /// <summary>
        /// Presence-to-ARTICLE race: positive presence, then file removed before open — Unavailable without corrupting leases.
        /// </summary>
        [Fact]
        public async Task PresenceThenFileRemoved_OpenClassifiesAndClearsPresence()
        {
            await using var h = await StoreHarness.CreateAsync();
            var (id, _, coldPath) = await PublishToColdAsync(h, "<h3-race@example>", "jbod-0000");
            Assert.True(h.Store.ContainsPublished(id));

            File.Delete(coldPath);

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Unavailable, open.Status);
            Assert.False(h.Store.ContainsPublished(id));
            Assert.Equal(1, h.Store.Metrics.SegmentOpenFaultUnindexed);
        }

        /// <summary>
        /// Publishes, migrates to cold, and deletes the hot source (single authoritative cold copy).
        /// </summary>
        private static async Task<(HashedMessageId Id, byte[] Article, string ColdPath)> PublishToColdAsync(
            StoreHarness h,
            string messageIdText,
            string volumeId)
        {
            var messageId = Encoding.ASCII.GetBytes(messageIdText);
            var id = HashedMessageId.FromMessageId(messageId);
            var article = Encoding.ASCII.GetBytes(
                "Message-ID: " + messageIdText + "\r\nSubject: h3\r\n\r\nbody\r\n");
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, article, CancellationToken.None)).Status);
            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();

            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Join(h.TempRoot, volumeId);
            var coldFinal = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
            File.Copy(victim.Path, coldFinal);
            h.Store.PublishColdSegmentLocation(victim, coldFinal, volumeId);
            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(victim, CancellationToken.None);
            Assert.True(h.Store.IsColdSegment(victim.SegmentId));
            return (id, article, coldFinal);
        }

        /// <summary>
        /// SQLite-backed cold publish returning segment id for Missing-state assertions.
        /// </summary>
        private static async Task<(HashedMessageId Id, byte[] Article, string ColdPath, uint SegmentId)> PublishToColdWithSqliteAsync(
            StoreHarness h,
            string messageIdText,
            string volumeId)
        {
            var (id, article, coldPath) = await PublishToColdAsync(h, messageIdText, volumeId);
            Assert.NotNull(h.Index);
            Assert.True(h.Index!.TryGetArticle(id, out var art));
            Assert.True(h.Index.TryGetSegment(art.SegmentId, out var row));
            Assert.Equal(IndexedStorageTier.Cold, row.Tier);
            Assert.Equal(IndexedSegmentState.Published, row.State);
            return (id, article, coldPath, art.SegmentId);
        }

        /// <summary>Temp multi-tier store harness for presence/retrievability tests.</summary>
        private sealed class StoreHarness : IAsyncDisposable
        {
            /// <summary>Creates the harness.</summary>
            private StoreHarness(
                string tempRoot,
                string root,
                MemoryDumpSegmentStore store,
                StorageSqliteIndex? index)
            {
                TempRoot = tempRoot;
                Root = root;
                Store = store;
                Index = index;
            }

            /// <summary>Parent temp directory.</summary>
            public string TempRoot { get; }

            /// <summary>Hot root.</summary>
            public string Root { get; }

            /// <summary>Opened store.</summary>
            public MemoryDumpSegmentStore Store { get; }

            /// <summary>SQLite index when created with SQLite; otherwise null.</summary>
            public StorageSqliteIndex? Index { get; }

            /// <summary>Opens a store without SQLite.</summary>
            public static async Task<StoreHarness> CreateAsync(int capacityBytes = 4 * 1024 * 1024)
            {
                var temp = Path.Join(Path.GetTempPath(), "h3-presence-" + Guid.NewGuid().ToString("N"));
                var root = Path.Join(temp, "hot");
                Directory.CreateDirectory(root);
                var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = capacityBytes,
                    LogicalMaxBytes = 1L << 30,
                    PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                });
                await store.OpenAsync();
                return new StoreHarness(temp, root, store, index: null);
            }

            /// <summary>Opens a SQLite-backed store for Missing-state assertions.</summary>
            public static async Task<StoreHarness> CreateWithSqliteAsync(int capacityBytes = 4 * 1024 * 1024)
            {
                var temp = Path.Join(Path.GetTempPath(), "h3-presence-sqlite-" + Guid.NewGuid().ToString("N"));
                var root = Path.Join(temp, "hot");
                var indexDir = Path.Join(temp, "index");
                Directory.CreateDirectory(root);
                Directory.CreateDirectory(indexDir);
                var index = new StorageSqliteIndex(Options.Create(new StorageIndexOptions { Enabled = true, Synchronous = "NORMAL", BusyTimeoutMs = 5_000 }), Path.Join(indexDir, "ArticlesDB.sqlite"));
                await index.OpenAsync();
                var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = root,
                        SegmentCapacityBytes = capacityBytes,
                        LogicalMaxBytes = 1L << 30,
                        PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                    },
                    sqliteIndex: index);
                await store.OpenAsync();
                return new StoreHarness(temp, root, store, index);
            }

            /// <inheritdoc />
            public async ValueTask DisposeAsync()
            {
                await Store.DisposeAsync();
                try
                {
                    Directory.Delete(TempRoot, recursive: true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }
    }
}

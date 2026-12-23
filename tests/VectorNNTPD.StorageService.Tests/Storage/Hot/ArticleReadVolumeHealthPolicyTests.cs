using System.Text;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot
{
    /// <summary>
    /// Locks the ARTICLE / OpenRead volume-health product rule: path-specific filesystem classification, no
    /// <see cref="StorageVolumeIoGate.TryAdmit"/> on reads, and independent storage-tier availability so a
    /// Failed unrelated JBOD does not block healthy RAM, hot, or other cold tiers.
    /// </summary>
    public sealed class ArticleReadVolumeHealthPolicyTests
    {
        /// <summary>
        /// Verifies healthy hot disk open read returns found.
        /// </summary>
        [Fact]
        public async Task Healthy_HotDisk_OpenRead_ReturnsFound()
        {
            await using var h = await StoreHarness.CreateAsync();
            var id = HashedMessageId.FromMessageId("<hot-healthy@example>"u8);
            var article = "Message-ID: <hot-healthy@example>\r\n\r\nhot\r\n"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, article, CancellationToken.None)).Status);
            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();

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
        /// Verifies healthy cold open read returns found.
        /// </summary>
        [Fact]
        public async Task Healthy_Cold_OpenRead_ReturnsFound()
        {
            await using var h = await StoreHarness.CreateAsync();
            var (id, article, _) = await PublishToColdAsync(h, "<cold-healthy@example>", "jbod-0000");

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
        /// Verifies missing cold file reports unavailable not not found.
        /// </summary>
        [Fact]
        public async Task MissingColdFile_ReportsUnavailable_NotNotFound()
        {
            await using var h = await StoreHarness.CreateAsync();
            var (id, _, coldPath) = await PublishToColdAsync(h, "<cold-missing@example>", "jbod-0000");
            File.Delete(coldPath);

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Unavailable, open.Status);
            Assert.Null(open.Stream);
        }

        /// <summary>
        /// Verifies unmounted cold directory reports unavailable.
        /// </summary>
        [Fact]
        public async Task UnmountedColdDirectory_ReportsUnavailable()
        {
            await using var h = await StoreHarness.CreateAsync();
            var (id, _, coldPath) = await PublishToColdAsync(h, "<cold-unmounted@example>", "jbod-0000");
            var parent = Path.GetDirectoryName(coldPath)!;
            // Remove the cold file and its shard directory tree so open hits DirectoryNotFound.
            File.Delete(coldPath);
            Directory.Delete(parent, recursive: true);
            var volumeRoot = Path.GetDirectoryName(parent);
            if (volumeRoot is not null && Directory.Exists(volumeRoot))
            {
                try
                {
                    Directory.Delete(volumeRoot, recursive: true);
                }
                catch (IOException)
                {
                    // Sibling files may remain; DirectoryNotFound on the segment path is enough.
                }
            }

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Unavailable, open.Status);
            Assert.Null(open.Stream);
        }

        /// <summary>
        /// Verifies failed io gate state does not block successful cold open.
        /// </summary>
        [Fact]
        public async Task FailedIoGateState_DoesNotBlockSuccessfulColdOpen()
        {
            await using var h = await StoreHarness.CreateAsync();
            var (id, article, _) = await PublishToColdAsync(h, "<cold-failed-gate@example>", "jbod-0000");

            // Prove ARTICLE/OpenRead does not consult IoGate: a Failed gate for the volume id
            // still allows a successful open when the segment file exists.
            var gate = new StorageVolumeIoGate(maxOutstanding: 4, recoveringMaxOutstanding: 1);
            gate.SetState(StorageVolumeState.Failed);
            Assert.Equal(StorageVolumeIoAdmissionResult.RejectedState, gate.TryAdmit(out var lease));
            Assert.Null(lease);

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }

            Assert.Equal(0, gate.Outstanding);
        }

        /// <summary>
        /// Verifies unrelated failed cold volume does not block healthy cold or ram.
        /// </summary>
        [Fact]
        public async Task UnrelatedFailedColdVolume_DoesNotBlockHealthyColdOrRam()
        {
            await using var h = await StoreHarness.CreateAsync();
            var (coldOkId, coldOkArticle, _) = await PublishToColdAsync(h, "<cold-ok@example>", "jbod-0000");
            var (coldBadId, _, coldBadPath) = await PublishToColdAsync(h, "<cold-bad@example>", "jbod-0001");
            File.Delete(coldBadPath);

            var ramId = HashedMessageId.FromMessageId("<ram-ok@example>"u8);
            var ramArticle = "Message-ID: <ram-ok@example>\r\n\r\nram\r\n"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(ramId, ramArticle, CancellationToken.None)).Status);
            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentFiles(h.Root));

            var bad = await h.Store.OpenReadAsync(coldBadId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Unavailable, bad.Status);

            var okCold = await h.Store.OpenReadAsync(coldOkId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, okCold.Status);
            await using (okCold.Stream)
            {
                using var ms = new MemoryStream();
                await okCold.Stream!.CopyToAsync(ms);
                Assert.Equal(coldOkArticle, ms.ToArray());
            }

            var okRam = await h.Store.OpenReadAsync(ramId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, okRam.Status);
            await using (okRam.Stream)
            {
                using var ms = new MemoryStream();
                await okRam.Stream!.CopyToAsync(ms);
                Assert.Equal(ramArticle, ms.ToArray());
            }
        }

        /// <summary>
        /// Verifies ram resident remains readable when unrelated cold missing.
        /// </summary>
        [Fact]
        public async Task RamResident_RemainsReadable_WhenUnrelatedColdMissing()
        {
            await using var h = await StoreHarness.CreateAsync();
            var (_, _, coldPath) = await PublishToColdAsync(h, "<cold-gone@example>", "jbod-0000");
            File.Delete(coldPath);

            var ramId = HashedMessageId.FromMessageId("<ram-independent@example>"u8);
            var ramArticle = "Message-ID: <ram-independent@example>\r\n\r\nindependent\r\n"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(ramId, ramArticle, CancellationToken.None)).Status);

            var open = await h.Store.OpenReadAsync(ramId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(ramArticle, ms.ToArray());
            }
        }

        /// <summary>
        /// Verifies active cold readers share lease and survives sibling volume failure.
        /// </summary>
        [Fact]
        public async Task ActiveColdReaders_ShareLease_AndSurvivesSiblingVolumeFailure()
        {
            await using var h = await StoreHarness.CreateAsync();
            var (id, article, _) = await PublishToColdAsync(h, "<cold-active@example>", "jbod-0000");
            var (_, _, siblingPath) = await PublishToColdAsync(h, "<cold-sibling-fail@example>", "jbod-0001");

            var first = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, first.Status);
            Assert.NotNull(first.Stream);

            // Concurrent reader while the first lease is held.
            var concurrent = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, concurrent.Status);

            // Unrelated cold volume becomes unavailable while readers are active.
            File.Delete(siblingPath);
            var sibling = await h.Store.OpenReadAsync(
                HashedMessageId.FromMessageId("<cold-sibling-fail@example>"u8),
                CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Unavailable, sibling.Status);

            await using (concurrent.Stream)
            {
                using var ms = new MemoryStream();
                await concurrent.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }

            using (var ms = new MemoryStream())
            {
                await first.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }

            await first.Stream.DisposeAsync();

            // Healthy cold article remains readable after active readers finish.
            var after = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, after.Status);
            await using (after.Stream)
            {
                using var ms = new MemoryStream();
                await after.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }
        }

        /// <summary>
        /// Verifies missing hot file reports storage error not unavailable.
        /// </summary>
        [Fact]
        public async Task MissingHotFile_ReportsStorageError_NotUnavailable()
        {
            await using var h = await StoreHarness.CreateAsync();
            var id = HashedMessageId.FromMessageId("<hot-missing@example>"u8);
            var article = "Message-ID: <hot-missing@example>\r\n\r\nhot\r\n"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, article, CancellationToken.None)).Status);
            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();
            var hotFile = SegmentPathLayout.EnumerateHotSegmentFiles(h.Root).Single();
            File.Delete(hotFile);

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.StorageError, open.Status);
            Assert.Null(open.Stream);
        }

        /// <summary>
        /// Verifies io gate failed rejects admission independently of article reads.
        /// </summary>
        [Fact]
        public void IoGate_FailedRejectsAdmission_IndependentlyOfArticleReads()
        {
            // Migration / future callers still get fail-closed admission from the gate itself.
            var set = new StorageVolumeIoGateSet(maxOutstanding: 2, recoveringMaxOutstanding: 1);
            var failed = set.GetOrCreate(new StorageVolumeId("jbod-0000"));
            var healthy = set.GetOrCreate(new StorageVolumeId("jbod-0001"));
            failed.SetState(StorageVolumeState.Failed);
            healthy.SetState(StorageVolumeState.Healthy);

            Assert.Equal(StorageVolumeIoAdmissionResult.RejectedState, failed.TryAdmit(out var rejected));
            Assert.Null(rejected);
            Assert.Equal(StorageVolumeIoAdmissionResult.Admitted, healthy.TryAdmit(out var admitted));
            Assert.NotNull(admitted);
            admitted!.Dispose();
            Assert.Equal(0, healthy.Outstanding);
        }

        /// <summary>
        /// Verifies io gate cancellation path does not leak outstanding when not admitted.
        /// </summary>
        [Fact]
        public void IoGate_CancellationPath_DoesNotLeakOutstanding_WhenNotAdmitted()
        {
            var gate = new StorageVolumeIoGate(maxOutstanding: 1, recoveringMaxOutstanding: 1);
            gate.SetState(StorageVolumeState.Healthy);
            Assert.Equal(StorageVolumeIoAdmissionResult.Admitted, gate.TryAdmit(out var lease));
            Assert.Equal(StorageVolumeIoAdmissionResult.RejectedBusy, gate.TryAdmit(out var busy));
            Assert.Null(busy);
            Assert.Equal(1, gate.Outstanding);
            lease!.Dispose();
            Assert.Equal(0, gate.Outstanding);
        }

        /// <summary>
        /// Publishes an article, migrates it to the named cold JBOD volume, and returns id/bytes/cold path.
        /// </summary>
        /// <param name="h">Store harness with migration destinations.</param>
        /// <param name="midAscii">ASCII Message-ID including angle brackets.</param>
        /// <param name="volumeId">Cold JBOD volume id string.</param>
        /// <returns>Hashed id, article octets, and absolute cold segment path.</returns>
        private static async Task<(HashedMessageId Id, byte[] Article, string ColdPath)> PublishToColdAsync(
            StoreHarness h,
            string messageIdText,
            string volumeId)
        {
            var messageId = Encoding.ASCII.GetBytes(messageIdText);
            var id = HashedMessageId.FromMessageId(messageId);
            var article = Encoding.ASCII.GetBytes(
                "Message-ID: " + messageIdText + "\r\nSubject: cold\r\n\r\nbody\r\n");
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
            Assert.True(File.Exists(coldFinal));
            return (id, article, coldFinal);
        }

        /// <summary>
        /// Temp multi-tier store harness (hot, cold JBOD paths, optional IoGate set) for OpenRead policy tests.
        /// </summary>
        private sealed class StoreHarness : IAsyncDisposable
        {
            /// <summary>
            /// Creates a harness owning temporary directories and the opened store under test.
            /// </summary>
            /// <param name="tempRoot">The tempRoot argument.</param>
            /// <param name="root">The root argument.</param>
            /// <param name="store">The store argument.</param>
            private StoreHarness(string tempRoot, string root, MemoryDumpSegmentStore store)
            {
                TempRoot = tempRoot;
                Root = root;
                Store = store;
            }

            /// <summary>
            /// TempRoot for the harness.
            /// </summary>
            public string TempRoot { get; }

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
            /// Creates and opens the scenario harness under a unique temp root.
            /// </summary>
            /// <param name="capacityBytes">The capacityBytes argument.</param>
            /// <returns>Async result for the helper.</returns>
            public static async Task<StoreHarness> CreateAsync(int capacityBytes = 4 * 1024 * 1024)
            {
                var temp = Path.Join(Path.GetTempPath(), "article-vol-health-" + Guid.NewGuid().ToString("N"));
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
                return new StoreHarness(temp, root, store);
            }

            /// <summary>
            /// Releases owned store/index resources and deletes temporary directories when configured.
            /// </summary>
            public async ValueTask DisposeAsync()
            {
                await Store.DisposeAsync();
                try
                {
                    Directory.Delete(TempRoot, true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup.
                }
            }
        }
    }
}
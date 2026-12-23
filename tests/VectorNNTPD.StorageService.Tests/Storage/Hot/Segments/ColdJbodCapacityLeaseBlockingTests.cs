using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Regresses H1: cold capacity admission must not cascade-unindex further segments while the
    /// oldest victim remains lease-blocked (pending-delete bytes still accounted).
    /// </summary>
    public sealed class ColdJbodCapacityLeaseBlockingTests
    {
        /// <summary>
        /// Lease-blocked oldest victim stops the eviction chain; peers stay available.
        /// </summary>
        [Fact]
        public async Task LeaseBlockedOldest_DoesNotUnindexSubsequentVictims()
        {
            await using var h = await Harness.CreateAsync(segmentCount: 3);
            var ids = h.SegmentIds;
            Assert.Equal(3, ids.Length);

            var open = await h.Store.OpenReadAsync(h.ArticleIds[0], CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            Assert.NotNull(open.Stream);

            var coordinator = CreateCoordinator(h, CeilingFor(h, extraRequired: ids[0].Length));
            var result = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: ids[0].Length);

            Assert.False(result.Succeeded);
            Assert.Equal("cold-capacity-blocked-leases", result.Reason);

            Assert.True(h.Store.IsColdPendingDelete(ids[0].SegmentId));
            Assert.False(h.Store.IsColdSegment(ids[0].SegmentId));
            Assert.False(h.Store.ContainsPublished(h.ArticleIds[0]));

            // Peers must remain available — the cascade defect unindexed these.
            Assert.False(h.Store.IsColdPendingDelete(ids[1].SegmentId));
            Assert.False(h.Store.IsColdPendingDelete(ids[2].SegmentId));
            Assert.True(h.Store.IsColdSegment(ids[1].SegmentId));
            Assert.True(h.Store.IsColdSegment(ids[2].SegmentId));
            Assert.True(h.Store.ContainsPublished(h.ArticleIds[1]));
            Assert.True(h.Store.ContainsPublished(h.ArticleIds[2]));

            var usage = h.Store.MeasureColdUsage("jbod-0000", h.Jbod);
            Assert.Equal(ids[0].Length, usage.PendingDeleteBytes);
            Assert.Equal(3, usage.SegmentCount);

            // PendingDelete rows are excluded from ListPublishedSegments; peers stay Published.
            Assert.DoesNotContain(
                h.Index.ListPublishedSegments(),
                r => r.SegmentId == ids[0].SegmentId);
            Assert.All(
                h.Index.ListPublishedSegments().Where(r => r.SegmentId == ids[1].SegmentId || r.SegmentId == ids[2].SegmentId),
                r =>
                {
                    Assert.Equal(IndexedSegmentState.Published, r.State);
                    Assert.Equal(IndexedStorageTier.Cold, r.Tier);
                });

            await open.Stream!.DisposeAsync();
        }

        /// <summary>
        /// Immediate physical deletion frees accounted bytes so acquisition can succeed without a lease.
        /// </summary>
        [Fact]
        public async Task ImmediateDeletion_FreesAccountedBytes_AndMayContinue()
        {
            await using var h = await Harness.CreateAsync(segmentCount: 2);
            var first = h.SegmentIds[0];
            var second = h.SegmentIds[1];

            var coordinator = CreateCoordinator(h, CeilingFor(h, extraRequired: first.Length));
            var result = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: first.Length);
            Assert.True(result.Succeeded, result.Reason + ": " + result.Detail);
            Assert.False(h.Store.IsColdPendingDelete(first.SegmentId));
            Assert.False(File.Exists(SegmentPathLayout.GetColdSegmentPath(h.Jbod, first.SegmentId)));
            Assert.True(h.Store.IsColdSegment(second.SegmentId));
            Assert.True(h.Store.ContainsPublished(h.ArticleIds[1]));
            Assert.False(h.Store.ContainsPublished(h.ArticleIds[0]));
            coordinator.Complete(result.Reservation!.Value);
        }

        /// <summary>
        /// After lease release, pending delete completes and a retry can reserve capacity.
        /// </summary>
        [Fact]
        public async Task LeaseRelease_CompletesPendingDelete_RetrySucceeds()
        {
            await using var h = await Harness.CreateAsync(segmentCount: 2);
            var first = h.SegmentIds[0];
            var second = h.SegmentIds[1];

            var open = await h.Store.OpenReadAsync(h.ArticleIds[0], CancellationToken.None);
            Assert.NotNull(open.Stream);

            var coordinator = CreateCoordinator(h, CeilingFor(h, extraRequired: first.Length));
            var blocked = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: first.Length);
            Assert.False(blocked.Succeeded);
            Assert.Equal("cold-capacity-blocked-leases", blocked.Reason);
            Assert.True(h.Store.IsColdPendingDelete(first.SegmentId));
            Assert.True(h.Store.IsColdSegment(second.SegmentId));

            await open.Stream!.DisposeAsync();

            // Tombstone drain callback deletes synchronously when the last lease releases.
            Assert.False(h.Store.IsColdPendingDelete(first.SegmentId));
            Assert.False(File.Exists(SegmentPathLayout.GetColdSegmentPath(h.Jbod, first.SegmentId)));

            var retry = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: first.Length);
            Assert.True(retry.Succeeded, retry.Reason + ": " + retry.Detail);
            Assert.True(h.Store.IsColdSegment(second.SegmentId));
            coordinator.Complete(retry.Reservation!.Value);
        }

        /// <summary>
        /// Physical delete failure does not free accounted bytes and does not cascade-unindex peers.
        /// </summary>
        [Fact]
        public async Task DeleteFailure_DoesNotFreeBytes_OrCascadeUnindex()
        {
            await using var h = await Harness.CreateAsync(segmentCount: 3);
            var first = h.SegmentIds[0];

            h.Store.ColdSourceDeleteOverrideForTests = static path =>
                throw new IOException("injected-cold-delete-failure:" + path);

            var coordinator = CreateCoordinator(h, CeilingFor(h, extraRequired: first.Length));
            var result = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: first.Length);

            Assert.False(result.Succeeded);
            Assert.Equal("cold-capacity-blocked-leases", result.Reason);
            Assert.True(h.Store.IsColdPendingDelete(first.SegmentId));
            Assert.True(File.Exists(SegmentPathLayout.GetColdSegmentPath(h.Jbod, first.SegmentId)));

            Assert.False(h.Store.IsColdPendingDelete(h.SegmentIds[1].SegmentId));
            Assert.False(h.Store.IsColdPendingDelete(h.SegmentIds[2].SegmentId));
            Assert.True(h.Store.IsColdSegment(h.SegmentIds[1].SegmentId));
            Assert.True(h.Store.IsColdSegment(h.SegmentIds[2].SegmentId));
            Assert.True(h.Store.ContainsPublished(h.ArticleIds[1]));
            Assert.True(h.Store.ContainsPublished(h.ArticleIds[2]));

            var usage = h.Store.MeasureColdUsage("jbod-0000", h.Jbod);
            Assert.Equal(first.Length, usage.PendingDeleteBytes);
            Assert.Equal(3, usage.SegmentCount);

            h.Store.ColdSourceDeleteOverrideForTests = null;
        }

        /// <summary>
        /// Concurrent acquisitions on one JBOD cannot independently cascade while the oldest is lease-blocked.
        /// </summary>
        [Fact]
        public async Task ConcurrentAcquisitions_DoNotCascadeWhileLeaseBlocked()
        {
            await using var h = await Harness.CreateAsync(segmentCount: 3);
            var first = h.SegmentIds[0];

            var open = await h.Store.OpenReadAsync(h.ArticleIds[0], CancellationToken.None);
            Assert.NotNull(open.Stream);

            var coordinator = CreateCoordinator(h, CeilingFor(h, extraRequired: first.Length));
            var results = new ColdCapacityAcquireResult[4];
            Parallel.For(0, results.Length, i =>
            {
                results[i] = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: first.Length);
            });

            Assert.All(results, r =>
            {
                Assert.False(r.Succeeded);
                Assert.Equal("cold-capacity-blocked-leases", r.Reason);
            });

            Assert.True(h.Store.IsColdPendingDelete(first.SegmentId));
            Assert.False(h.Store.IsColdPendingDelete(h.SegmentIds[1].SegmentId));
            Assert.False(h.Store.IsColdPendingDelete(h.SegmentIds[2].SegmentId));
            Assert.True(h.Store.ContainsPublished(h.ArticleIds[1]));
            Assert.True(h.Store.ContainsPublished(h.ArticleIds[2]));

            var usage = h.Store.MeasureColdUsage("jbod-0000", h.Jbod);
            Assert.Equal(first.Length, usage.PendingDeleteBytes);
            Assert.Equal(3, usage.SegmentCount);

            await open.Stream!.DisposeAsync();
        }

        /// <summary>
        /// TryAcquire is synchronous and does not wait on leases; a blocked call returns without
        /// unindexing further victims, and the pending delete remains tracked for later completion.
        /// </summary>
        [Fact]
        public async Task BlockedAcquire_ReturnsWithoutWaiting_PendingDeleteRemainsTracked()
        {
            await using var h = await Harness.CreateAsync(segmentCount: 2);
            var first = h.SegmentIds[0];
            var open = await h.Store.OpenReadAsync(h.ArticleIds[0], CancellationToken.None);
            Assert.NotNull(open.Stream);

            var coordinator = CreateCoordinator(h, CeilingFor(h, extraRequired: first.Length));
            var result = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: first.Length);
            Assert.False(result.Succeeded);
            Assert.Equal("cold-capacity-blocked-leases", result.Reason);

            // Still leased: pending tracked, peer intact.
            Assert.True(h.Store.IsColdPendingDelete(first.SegmentId));
            Assert.True(File.Exists(SegmentPathLayout.GetColdSegmentPath(h.Jbod, first.SegmentId)));
            Assert.True(h.Store.IsColdSegment(h.SegmentIds[1].SegmentId));

            await open.Stream!.DisposeAsync();
            Assert.False(h.Store.IsColdPendingDelete(first.SegmentId));
        }

        /// <summary>Builds a probe whose 80% ceiling equals current cold usage (any new write needs eviction).</summary>
        private static ScriptableFileSystemCapacityProbe CeilingFor(Harness h, long extraRequired)
        {
            var usage = h.Store.MeasureColdUsage("jbod-0000", h.Jbod);
            var targetMax = usage.ColdSegmentBytes;
            var total = targetMax;
            while (ColdJbodCapacityPolicy.MaximumColdBytes(total) < targetMax)
            {
                total++;
            }

            Assert.True(ColdJbodCapacityPolicy.WouldExceed(total, usage.ColdSegmentBytes, extraRequired));
            return new ScriptableFileSystemCapacityProbe { TotalBytes = total, AvailableBytes = total };
        }

        /// <summary>Creates a coordinator with the given probe.</summary>
        private static ColdJbodCapacityCoordinator CreateCoordinator(
            Harness h,
            ScriptableFileSystemCapacityProbe probe) =>
            new(h.Store, probe, NullLogger<ColdJbodCapacityCoordinator>.Instance);

        /// <summary>SQLite-backed multi-segment cold inventory harness.</summary>
        private sealed class Harness : IAsyncDisposable
        {
            /// <summary>Creates the harness.</summary>
            private Harness(
                string tempRoot,
                string hotRoot,
                string jbod,
                string indexDir,
                StorageSqliteIndex index,
                MemoryDumpSegmentStore store,
                RetainedSegmentVictim[] segmentIds,
                HashedMessageId[] articleIds)
            {
                TempRoot = tempRoot;
                HotRoot = hotRoot;
                Jbod = jbod;
                IndexDir = indexDir;
                Index = index;
                Store = store;
                SegmentIds = segmentIds;
                ArticleIds = articleIds;
            }

            /// <summary>Parent temp directory.</summary>
            public string TempRoot { get; }

            /// <summary>Hot root.</summary>
            public string HotRoot { get; }

            /// <summary>JBOD path.</summary>
            public string Jbod { get; }

            /// <summary>SQLite directory.</summary>
            public string IndexDir { get; }

            /// <summary>Opened index.</summary>
            public StorageSqliteIndex Index { get; }

            /// <summary>Opened store.</summary>
            public MemoryDumpSegmentStore Store { get; }

            /// <summary>Cold-published victims oldest-first.</summary>
            public RetainedSegmentVictim[] SegmentIds { get; }

            /// <summary>One article Message-ID hash per segment (same order).</summary>
            public HashedMessageId[] ArticleIds { get; }

            /// <summary>Publishes <paramref name="segmentCount"/> sealed hot segments, migrates each to cold.</summary>
            public static async Task<Harness> CreateAsync(int segmentCount)
            {
                var temp = Path.Join(Path.GetTempPath(), "h1-cold-" + Guid.NewGuid().ToString("N"));
                var hotRoot = Path.Join(temp, "hot");
                var jbod = Path.Join(temp, "jbod");
                var indexDir = Path.Join(temp, "index");
                Directory.CreateDirectory(hotRoot);
                Directory.CreateDirectory(jbod);
                Directory.CreateDirectory(indexDir);

                const int capacity = 2 * 1024 * 1024;
                var payload = new byte[96 * 1024];
                Random.Shared.NextBytes(payload);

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
                    while (CountFull(hotRoot, capacity) < segmentCount)
                    {
                        var mid = HashedMessageId.FromMessageId(
                            Encoding.ASCII.GetBytes("<h1-" + i + "@test>"));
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
                var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = hotRoot,
                        SegmentCapacityBytes = capacity,
                        LogicalMaxBytes = 1L << 40,
                        PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                    },
                    sqliteIndex: index,
                    coldDestinations: [("jbod-0000", jbod)]);
                await store.OpenAsync();

                var victims = new RetainedSegmentVictim[segmentCount];
                for (var s = 0; s < segmentCount; s++)
                {
                    Assert.True(store.TryClaimOldestHotSegmentForMigration(out var victim));
                    var cold = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
                    Directory.CreateDirectory(Path.GetDirectoryName(cold)!);
                    File.Copy(victim.Path, cold);
                    store.PublishColdSegmentLocation(victim, cold, "jbod-0000");
                    await store.CompleteHotSourceDeletionAfterMigrationAsync(victim, CancellationToken.None);
                    victims[s] = victim;
                }

                // One article per segment from the durable SQLite published index.
                var bySegment = new Dictionary<uint, HashedMessageId>();
                foreach (var (key, entry) in index.ListPublishedArticleEntries())
                {
                    bySegment.TryAdd(entry.SegmentId, key);
                }

                var orderedArticles = new HashedMessageId[segmentCount];
                for (var s = 0; s < segmentCount; s++)
                {
                    Assert.True(
                        bySegment.TryGetValue(victims[s].SegmentId, out var articleId),
                        "Missing article for segment " + victims[s].SegmentId);
                    orderedArticles[s] = articleId;
                    Assert.True(store.ContainsPublished(articleId));
                }

                return new Harness(temp, hotRoot, jbod, indexDir, index, store, victims, orderedArticles);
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

            /// <summary>Creates a SQLite index in <paramref name="directory"/>.</summary>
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

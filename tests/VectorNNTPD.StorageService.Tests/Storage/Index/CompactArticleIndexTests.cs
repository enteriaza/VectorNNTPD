using System.Diagnostics;
using System.Runtime.CompilerServices;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Tests.Storage.Index
{
    /// <summary>
    /// Regresses CompactArticleIndex packing, first-wins inserts, atomic PublishFrom, and SQLite-backed load.
    /// </summary>
    public sealed class CompactArticleIndexTests
    {
        /// <summary>
        /// Verifies slot size is48 bytes packed.
        /// </summary>
        [Fact]
        public void SlotSize_Is48Bytes_Packed()
        {
            Assert.Equal(48, CompactArticleIndex.SlotSizeBytes);
            Assert.Equal(48, Unsafe.SizeOf<CompactArticleIndex.Slot>());
        }
        /// <summary>
        /// Verifies try add try get first wins.
        /// </summary>
        [Fact]
        public void TryAdd_TryGet_FirstWins()
        {
            var index = new CompactArticleIndex(64);
            var id = HashedMessageId.FromMessageId("<compact-fw@example>"u8);
            Assert.True(index.TryAdd(id, new SegmentIndexEntry(1, 64, 10)));
            Assert.False(index.TryAdd(id, new SegmentIndexEntry(2, 128, 20)));
            Assert.True(index.TryGet(id, out var entry));
            Assert.Equal(1u, entry.SegmentId);
            Assert.Equal(64, entry.RecordOffset);
            Assert.Equal(10, entry.PayloadLength);
            Assert.Equal(1, index.Count);
        }
        /// <summary>
        /// Verifies remove keys removes only listed.
        /// </summary>
        [Fact]
        public void RemoveKeys_RemovesOnlyListed()
        {
            var index = new CompactArticleIndex(64);
            var a = HashedMessageId.FromMessageId("<a@example>"u8);
            var b = HashedMessageId.FromMessageId("<b@example>"u8);
            Assert.True(index.TryAdd(a, new SegmentIndexEntry(1, 64, 5)));
            Assert.True(index.TryAdd(b, new SegmentIndexEntry(1, 128, 7)));
            Assert.Equal(1, index.RemoveKeys([a], out var payload));
            Assert.Equal(5, payload);
            Assert.False(index.Contains(a));
            Assert.True(index.Contains(b));
        }
        /// <summary>
        /// Verifies publish from transfers table atomically.
        /// </summary>
        [Fact]
        public void PublishFrom_TransfersTableAtomically()
        {
            var builder = new CompactArticleIndex(32);
            var id = HashedMessageId.FromMessageId("<pub@example>"u8);
            Assert.True(builder.TryAdd(id, new SegmentIndexEntry(9, 100, 3)));
            var dest = new SegmentArticleIndex();
            dest.PublishFrom(builder);
            Assert.True(dest.TryGet(id, out var entry));
            Assert.Equal(9u, entry.SegmentId);
            Assert.Equal(0, builder.Count);
        }
        /// <summary>
        /// Verifies store loads complete index from SQLite without partial visibility.
        /// </summary>
        [Fact]
        public async Task Store_LoadsCompleteIndexFromSqlite_WithoutPartialVisibility()
        {
            var root = Path.Combine(Path.GetTempPath(), "full-load-" + Guid.NewGuid().ToString("N"));
            var indexDir = Path.Combine(Path.GetTempPath(), "full-load-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(indexDir);
            try
            {
                var ids = new List<HashedMessageId>();
                await using (var sqlite = CreateSqlite(indexDir))
                {
                    await sqlite.OpenAsync();
                    await using var store = new MemoryDumpSegmentStore(
                        new MemoryDumpSegmentOptions
                        {
                            RootDirectory = root,
                            SegmentCapacityBytes = 256 * 1024,
                            PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                        },
                        sqliteIndex: sqlite);
                    await store.OpenAsync();
                    var payload = new byte[1024];
                    for (var i = 0; i < 40; i++)
                    {
                        var id = HashedMessageId.FromMessageId(
                            System.Text.Encoding.ASCII.GetBytes("<full-" + i + "@example>"));
                        ids.Add(id);
                        await using var input = new MemoryStream(payload);
                        Assert.Equal(
                            HotArticlePublishStatus.Published,
                            (await store.PublishAsync(id, input, payload.Length, CancellationToken.None)).Status);
                    }

                    await store.SealActiveAsync();
                    await store.WaitForIdleDumpAsync();
                    Assert.True(sqlite.CountPublishedArticles() >= 40);
                }

                await using (var sqlite = CreateSqlite(indexDir))
                {
                    await sqlite.OpenAsync();
                    await using var store = new MemoryDumpSegmentStore(
                        new MemoryDumpSegmentOptions
                        {
                            RootDirectory = root,
                            SegmentCapacityBytes = 256 * 1024,
                        },
                        sqliteIndex: sqlite);
                    Assert.False(store.IsReady);
                    await store.OpenAsync();
                    Assert.True(store.IsReady);
                    Assert.True(store.LastStartupMetrics.LoadedFromSqlite);
                    Assert.True(store.LastStartupMetrics.ArticleRowsLoaded >= 40);
                    Assert.Equal(0, store.LastStartupMetrics.HsgFilesOpened);
                    foreach (var id in ids)
                    {
                        Assert.True(store.TryGetLocator(id, out _));
                    }
                }
            }
            finally
            {
                TryDelete(root);
                TryDelete(indexDir);
            }
        }
        /// <summary>
        /// Verifies multi volume hot and cold load into memory.
        /// </summary>
        [Fact]
        public async Task MultiVolume_HotAndCold_LoadIntoMemory()
        {
            var root = Path.Combine(Path.GetTempPath(), "mv-hot-" + Guid.NewGuid().ToString("N"));
            var jbod = Path.Combine(Path.GetTempPath(), "mv-jbod-" + Guid.NewGuid().ToString("N"));
            var indexDir = Path.Combine(Path.GetTempPath(), "mv-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(jbod);
            Directory.CreateDirectory(indexDir);
            try
            {
                await using var sqlite = CreateSqlite(indexDir);
                await sqlite.OpenAsync();
                await using var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = root,
                        SegmentCapacityBytes = 64 * 1024,
                        LogicalMaxBytes = 32 * 1024,
                        PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                    },
                    sqliteIndex: sqlite,
                    coldDestinations: [("jbod-0000", jbod)]);
                await store.OpenAsync();
                var payload = new byte[8 * 1024];
                var first = HashedMessageId.FromMessageId("<mv0@example>"u8);
                for (var i = 0; i < 4; i++)
                {
                    var id = i == 0
                        ? first
                        : HashedMessageId.FromMessageId(
                            System.Text.Encoding.ASCII.GetBytes("<mv" + i + "@example>"));
                    await using var input = new MemoryStream(payload);
                    await store.PublishAsync(id, input, payload.Length, CancellationToken.None);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();
                Assert.True(store.TryClaimOldestHotSegmentForMigration(out var victim));
                var cold = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
                Directory.CreateDirectory(Path.GetDirectoryName(cold)!);
                File.Copy(victim.Path, cold);
                store.PublishColdSegmentLocation(victim, cold, "jbod-0000");

                Assert.True(sqlite.TryGetSegment(victim.SegmentId, out var seg));
                Assert.Equal(IndexedStorageTier.Cold, seg.Tier);
                Assert.True(store.TryGetLocator(first, out _));
            }
            finally
            {
                TryDelete(root);
                TryDelete(jbod);
                TryDelete(indexDir);
            }
        }
        /// <summary>
        /// Verifies measure allocated bytes per article at100k.
        /// </summary>
        [Fact]
        public void Measure_AllocatedBytesPerArticle_At100k()
        {
            const int n = 100_000;
            GC.Collect(2, GCCollectionMode.Aggressive, blocking: true, compacting: true);
            GC.WaitForPendingFinalizers();
            GC.Collect(2, GCCollectionMode.Aggressive, blocking: true, compacting: true);
            var before = GC.GetTotalMemory(forceFullCollection: true);

            var index = new CompactArticleIndex(n);
            var sw = Stopwatch.StartNew();
            for (var i = 0; i < n; i++)
            {
                var id = HashedMessageId.FromDigest(CreateDigest(i));
                Assert.True(index.TryAdd(id, new SegmentIndexEntry((uint)(i % 1000), (uint)(64 + (i % 1000)), 100)));
            }

            sw.Stop();
            GC.Collect(2, GCCollectionMode.Aggressive, blocking: true, compacting: true);
            var after = GC.GetTotalMemory(forceFullCollection: true);
            var delta = after - before;
            var perArticle = delta / (double)n;
            var bucketBytes = index.BucketArrayBytes;
            var theoretical = CompactArticleIndex.EstimateBucketArrayBytes(n);

            Assert.Equal(n, index.Count);
            Assert.True(bucketBytes >= theoretical * 0.9);
            // Bucket array is the structural cost (~48 B/slot at ≤0.70 load). GC.GetTotalMemory
            // includes allocator slack; keep well below ConcurrentDictionary (~100+ B/entry objects).
            Assert.True(
                bucketBytes / (double)n < 80,
                "Bucket bytes/article " + (bucketBytes / (double)n).ToString("F1"));
            Assert.True(perArticle < 200, "Observed managed growth " + perArticle.ToString("F1") + " B/article");
            Assert.True(sw.Elapsed < TimeSpan.FromSeconds(30));

            // Lookup smoke
            var probe = HashedMessageId.FromDigest(CreateDigest(42));
            Assert.True(index.TryGet(probe, out _));
            _ = perArticle;
            _ = bucketBytes;
        }

        /// <summary>
        /// Builds a deterministic 32-byte digest from the seed for compact-index tests.
        /// </summary>
        /// <param name="seed">Deterministic seed for synthetic digests.</param>
        /// <returns>Result used by the surrounding StorageService test.</returns>
        private static byte[] CreateDigest(int seed)
        {
            var bytes = new byte[32];
            BitConverter.TryWriteBytes(bytes.AsSpan(0, 4), seed);
            BitConverter.TryWriteBytes(bytes.AsSpan(4, 4), seed * 17);
            BitConverter.TryWriteBytes(bytes.AsSpan(8, 4), seed * 31);
            BitConverter.TryWriteBytes(bytes.AsSpan(12, 4), ~seed);
            return bytes;
        }

        /// <summary>
        /// Creates a StorageSqliteIndex bound to the given directory.
        /// </summary>
        /// <param name="directory">Directory that holds the temporary index or inventory.</param>
        /// <returns>Result used by the surrounding StorageService test.</returns>
        private static StorageSqliteIndex CreateSqlite(string directory) =>
            new(Options.Create(new StorageIndexOptions
            {
                Directory = directory,
                FileName = "articles.db",
                Enabled = true,
            }));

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
            catch (Exception)
            {
            }
        }
    }
}

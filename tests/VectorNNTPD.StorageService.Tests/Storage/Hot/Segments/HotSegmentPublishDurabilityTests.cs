using System.Collections.Concurrent;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Locks hot-segment publication durability: default page-cache path, opt-in forced flush
    /// ordering, and fail-closed flush faults (N15). Does not claim power-loss survival.
    /// </summary>
    public sealed class HotSegmentPublishDurabilityTests
    {
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(30);

        [Fact]
        public void HotArticleStoreOptions_Default_IsFalse_NoForcedFlush()
        {
            Assert.False(new HotArticleStoreOptions().FlushToDiskOnPublish);
        }

        [Fact]
        public void Configuration_Maps_FlushToDiskOnPublish_True_And_False()
        {
            Assert.False(BindArticleStore("false").FlushToDiskOnPublish);
            Assert.True(BindArticleStore("true").FlushToDiskOnPublish);
        }

        [Fact]
        public void HostPersistenceMapping_MatchesBoolean()
        {
            Assert.Equal(
                MemoryDumpPersistenceMode.NoForcedFlush,
                MapPersistence(flushToDiskOnPublish: false));
            Assert.Equal(
                MemoryDumpPersistenceMode.FlushBeforePublish,
                MapPersistence(flushToDiskOnPublish: true));
        }

        [Fact]
        public async Task NoForcedFlush_DoesNotInvokeForceFlushSeam()
        {
            await using var fx = await Fixture.CreateAsync(MemoryDumpPersistenceMode.NoForcedFlush);
            var forceFlushCalls = 0;
            fx.Store.TestForceFlushToDisk = _ => Interlocked.Increment(ref forceFlushCalls);

            await PublishAndSealAsync(fx.Store, "<dur-nf@test>"u8.ToArray(), "nf-body\r\n"u8.ToArray());
            await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

            Assert.Equal(0, forceFlushCalls);
            Assert.False(fx.Store.HasDumpFault);
            Assert.True(fx.Store.Metrics.SegmentsDumped >= 1);
            Assert.Equal(0, fx.Store.Metrics.DumpFlushToDiskTicks);
            Assert.NotEmpty(SegmentPathLayout.EnumerateHotSegmentFiles(fx.HotRoot));
            Assert.True(fx.Index.TryGetArticle(HashedMessageId.FromMessageId("<dur-nf@test>"u8), out _));
        }

        [Fact]
        public async Task FlushBeforePublish_InvokesForceFlush_BeforeRenameAndSqlite()
        {
            await using var fx = await Fixture.CreateAsync(MemoryDumpPersistenceMode.FlushBeforePublish);
            var steps = new ConcurrentQueue<string>();
            fx.Store.TestForceFlushToDisk = _ => steps.Enqueue("force-flush");
            fx.Store.TestAfterHotRenameBeforeSqliteAsync = () =>
            {
                steps.Enqueue("rename-before-sqlite");
                return Task.CompletedTask;
            };
            fx.Store.TestAfterSqliteCommitAsync = () =>
            {
                steps.Enqueue("sqlite-committed");
                return Task.CompletedTask;
            };

            await PublishAndSealAsync(fx.Store, "<dur-ff@test>"u8.ToArray(), "ff-body\r\n"u8.ToArray());
            await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

            Assert.False(fx.Store.HasDumpFault);
            Assert.Equal(
                ["force-flush", "rename-before-sqlite", "sqlite-committed"],
                steps.ToArray());
            Assert.True(fx.Index.TryGetArticle(HashedMessageId.FromMessageId("<dur-ff@test>"u8), out _));
        }

        [Fact]
        public async Task ForceFlushFailure_PreventsRenameAndSqlite_AndLatchesDumpFault()
        {
            await using var fx = await Fixture.CreateAsync(MemoryDumpPersistenceMode.FlushBeforePublish);
            var renameReached = 0;
            fx.Store.TestForceFlushToDisk = _ =>
                throw new IOException("injected-force-flush-failure");
            fx.Store.TestAfterHotRenameBeforeSqliteAsync = () =>
            {
                Interlocked.Increment(ref renameReached);
                return Task.CompletedTask;
            };

            var id = HashedMessageId.FromMessageId("<dur-fail@test>"u8);
            await PublishAndSealAsync(fx.Store, "<dur-fail@test>"u8.ToArray(), "fail-body\r\n"u8.ToArray());
            await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

            Assert.True(fx.Store.HasDumpFault);
            Assert.True(fx.Store.Metrics.DumpFailures >= 1);
            Assert.Equal(0, renameReached);
            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentFiles(fx.HotRoot));
            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentTempFiles(fx.HotRoot));
            Assert.False(fx.Index.TryGetArticle(id, out _));
            Assert.Empty(fx.Index.ListPublishedSegments());

            // TAKETHIS already installed the RAM index entry; durable publication did not succeed.
            Assert.True(fx.Store.ContainsPublished(id));
        }

        [Fact]
        public async Task ForceFlushCancellation_DoesNotReportDurablePublication()
        {
            await using var fx = await Fixture.CreateAsync(MemoryDumpPersistenceMode.FlushBeforePublish);
            fx.Store.TestForceFlushToDisk = _ =>
                throw new OperationCanceledException("injected-flush-cancelled");

            var id = HashedMessageId.FromMessageId("<dur-cancel@test>"u8);
            await PublishAndSealAsync(fx.Store, "<dur-cancel@test>"u8.ToArray(), "cancel-body\r\n"u8.ToArray());
            await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

            Assert.True(fx.Store.HasDumpFault);
            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentFiles(fx.HotRoot));
            Assert.False(fx.Index.TryGetArticle(id, out _));
        }

        [Fact]
        public async Task SqliteFailureAfterRename_RetainsOrphan_ExistingContract()
        {
            await using var fx = await Fixture.CreateAsync(MemoryDumpPersistenceMode.FlushBeforePublish);
            var flushCalls = 0;
            fx.Store.TestForceFlushToDisk = _ => Interlocked.Increment(ref flushCalls);
            fx.Store.TestAfterHotRenameBeforeSqliteAsync = () =>
                throw new InvalidOperationException("injected-sqlite-commit-failure");

            var id = HashedMessageId.FromMessageId("<dur-orphan@test>"u8);
            await PublishAndSealAsync(fx.Store, "<dur-orphan@test>"u8.ToArray(), "orphan-body\r\n"u8.ToArray());
            await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

            Assert.Equal(1, flushCalls);
            Assert.True(fx.Store.HasDumpFault);
            Assert.Single(SegmentPathLayout.EnumerateHotSegmentFiles(fx.HotRoot));
            Assert.False(fx.Index.TryGetArticle(id, out _));
        }

        private static MemoryDumpPersistenceMode MapPersistence(bool flushToDiskOnPublish) =>
            flushToDiskOnPublish
                ? MemoryDumpPersistenceMode.FlushBeforePublish
                : MemoryDumpPersistenceMode.NoForcedFlush;

        private static HotArticleStoreOptions BindArticleStore(string value)
        {
            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(
                [
                    new KeyValuePair<string, string?>("StorageSpool:Hot:ArticleStore:FlushToDiskOnPublish", value),
                ])
                .Build();
            var spool = new StorageSpoolOptions();
            configuration.GetSection(StorageSpoolOptions.SectionName).Bind(spool);
            return spool.Hot.ArticleStore;
        }

        private static async Task PublishAndSealAsync(
            MemoryDumpSegmentStore store,
            byte[] messageId,
            byte[] payload)
        {
            var id = HashedMessageId.FromMessageId(messageId);
            await using var input = new MemoryStream(payload);
            var result = await store.PublishAsync(id, input, payload.Length, CancellationToken.None);
            Assert.Equal(HotArticlePublishStatus.Published, result.Status);
            await store.SealActiveAsync();
        }

        private static StorageSqliteIndex CreateIndex(string directory) =>
            new(Options.Create(new StorageIndexOptions
            {
                Directory = directory,
                FileName = "articles.db",
                Enabled = true,
            }));

        private sealed class Fixture : IAsyncDisposable
        {
            private int _disposed;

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

            public static async Task<Fixture> CreateAsync(MemoryDumpPersistenceMode mode)
            {
                var hotRoot = Path.Combine(Path.GetTempPath(), "dur-hot-" + Guid.NewGuid().ToString("N"));
                var indexDir = Path.Combine(Path.GetTempPath(), "dur-idx-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(hotRoot);
                Directory.CreateDirectory(indexDir);
                var index = CreateIndex(indexDir);
                await index.OpenAsync();
                var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = hotRoot,
                        SegmentCapacityBytes = 256 * 1024,
                        LogicalMaxBytes = 1L << 30,
                        PersistenceMode = mode,
                    },
                    sqliteIndex: index);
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
                catch (Exception)
                {
                }

                try
                {
                    await Index.DisposeAsync();
                }
                catch (Exception)
                {
                }

                TryDelete(HotRoot);
                TryDelete(IndexDir);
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
                catch (Exception)
                {
                }
            }
        }
    }
}

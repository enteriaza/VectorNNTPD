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
    /// Locks hot-segment publication durability for <see
    /// cref="StorageRWCacheOptions.FlushToDiskOnPublish"/>: default page-cache path (<see
    /// cref="MemoryDumpPersistenceMode.NoForcedFlush"/>), opt-in <see
    /// cref="MemoryDumpPersistenceMode.FlushBeforePublish"/> ordering (force-flush before rename and
    /// SQLite), and fail-closed flush faults that prevent rename/SQLite. Does not claim power-loss
    /// survival.
    /// </summary>
    public sealed class HotSegmentPublishDurabilityTests
    {
        /// <summary>
        /// Upper bound for WaitAsync on dump/idle waits in this fixture.
        /// </summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(30);
        /// <summary>
        /// Default <see cref="StorageRWCacheOptions.FlushToDiskOnPublish"/> is false (page-cache / NoForcedFlush).
        /// </summary>
        [Fact]
        public void StorageRWCacheOptions_Default_IsFalse_NoForcedFlush()
        {
            Assert.False(new StorageRWCacheOptions().FlushToDiskOnPublish);
        }

        /// <summary>
        /// Direct <see cref="MemoryDumpSegmentOptions"/> construction defaults to NoForcedFlush,
        /// matching the host mapping when <see cref="StorageRWCacheOptions.FlushToDiskOnPublish"/> is false.
        /// </summary>
        [Fact]
        public void MemoryDumpSegmentOptions_Default_PersistenceMode_IsNoForcedFlush()
        {
            var options = new MemoryDumpSegmentOptions { RootDirectory = "." };
            Assert.Equal(MemoryDumpPersistenceMode.NoForcedFlush, options.PersistenceMode);
            Assert.False(options.FlushSegmentToDiskBeforePublish);
            Assert.Equal(
                MapPersistence(flushToDiskOnPublish: false),
                options.PersistenceMode);
        }

        /// <summary>
        /// Configuration binding maps <c>StorageServer:StorageSpool:RWCache:FlushToDiskOnPublish</c> true/false onto options.
        /// </summary>
        [Fact]
        public void Configuration_Maps_FlushToDiskOnPublish_True_And_False()
        {
            Assert.False(BindArticleStore("false").FlushToDiskOnPublish);
            Assert.True(BindArticleStore("true").FlushToDiskOnPublish);
        }

        /// <summary>
        /// Host maps FlushToDiskOnPublish false→NoForcedFlush and true→FlushBeforePublish.
        /// </summary>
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

        /// <summary>
        /// NoForcedFlush dump path never calls the force-flush seam; SQLite still indexes the renamed .hsg.
        /// </summary>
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

        /// <summary>
        /// FlushBeforePublish invokes force-flush before hot rename and before SQLite commit.
        /// </summary>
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

        /// <summary>
        /// Force-flush failure fails closed: no rename, no SQLite row, dump fault latched; RAM presence may still exist.
        /// </summary>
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

        /// <summary>
        /// Force-flush cancellation latches dump fault without creating .hsg or SQLite rows.
        /// </summary>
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

        /// <summary>
        /// SQLite failure after successful rename leaves an orphan .hsg and latches dump fault (existing orphan contract).
        /// </summary>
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

        /// <summary>
        /// Maps FlushToDiskOnPublish boolean to MemoryDumpPersistenceMode.
        /// </summary>
        /// <param name="flushToDiskOnPublish">When true, maps to FlushBeforePublish; otherwise NoForcedFlush.</param>
        /// <returns>Mapped persistence mode.</returns>
        private static MemoryDumpPersistenceMode MapPersistence(bool flushToDiskOnPublish) =>
            flushToDiskOnPublish
                ? MemoryDumpPersistenceMode.FlushBeforePublish
                : MemoryDumpPersistenceMode.NoForcedFlush;

        /// <summary>
        /// Binds StorageServer:StorageSpool:RWCache:FlushToDiskOnPublish from an in-memory value.
        /// </summary>
        /// <param name="value">Configuration string for FlushToDiskOnPublish.</param>
        /// <returns>Bound article-store options.</returns>
        private static StorageRWCacheOptions BindArticleStore(string value)
        {
            var configuration = new ConfigurationBuilder()
                .AddInMemoryCollection(
                [
                    new KeyValuePair<string, string?>("StorageServer:StorageSpool:RWCache:FlushToDiskOnPublish", value),
                ])
                .Build();
            var spool = new StorageSpoolOptions();
            configuration.GetSection(StorageSpoolOptions.SectionName).Bind(spool);
            return spool.RWCache;
        }

        /// <summary>
        /// Publishes one article then seals the active segment to trigger dump.
        /// </summary>
        /// <param name="store">Store under test.</param>
        /// <param name="messageId">Message-ID octets or text.</param>
        /// <param name="payload">Article payload octets.</param>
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

        /// <summary>
        /// Creates a StorageSqliteIndex bound to the given directory.
        /// </summary>
        /// <param name="directory">SQLite index directory.</param>
        /// <returns>Opened or constructed index.</returns>
        private static StorageSqliteIndex CreateIndex(string directory, string fileName = "ArticlesDB.sqlite") =>
            new(Options.Create(new StorageIndexOptions { Enabled = true, Synchronous = "NORMAL", BusyTimeoutMs = 5_000 }), Path.Join(directory, fileName));

        /// <summary>
        /// Temp hot root + SQLite index + MemoryDumpSegmentStore harness with async dispose cleanup.
        /// </summary>
        private sealed class Fixture : IAsyncDisposable
        {
            /// <summary>
            /// 0/1 dispose guard so DisposeAsync is idempotent.
            /// </summary>
            private int _disposed;

            /// <summary>
            /// Creates a fixture owning the given hot root, index directory, SQLite index, and store.
            /// </summary>
            /// <param name="hotRoot">The hotRoot argument.</param>
            /// <param name="indexDir">The indexDir argument.</param>
            /// <param name="index">The index argument.</param>
            /// <param name="store">The store argument.</param>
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

            /// <summary>
            /// Temporary hot segment directory for this fixture.
            /// </summary>
            /// <value>Temporary hot segment directory for this fixture.</value>
            public string HotRoot { get; }

            /// <summary>
            /// Temporary SQLite index directory for this fixture.
            /// </summary>
            /// <value>Temporary SQLite index directory for this fixture.</value>
            public string IndexDir { get; }

            /// <summary>
            /// Opened StorageSqliteIndex owned by the fixture.
            /// </summary>
            /// <value>Opened StorageSqliteIndex owned by the fixture.</value>
            public StorageSqliteIndex Index { get; }

            /// <summary>
            /// Opened MemoryDumpSegmentStore under test.
            /// </summary>
            /// <value>Opened MemoryDumpSegmentStore under test.</value>
            public MemoryDumpSegmentStore Store { get; }

            /// <summary>
            /// Creates and opens the scenario harness under a unique temp root.
            /// </summary>
            /// <param name="mode">Dump persistence mode.</param>
            /// <returns>Async result for the helper.</returns>
            public static async Task<Fixture> CreateAsync(MemoryDumpPersistenceMode mode)
            {
                var hotRoot = Path.Join(Path.GetTempPath(), "dur-hot-" + Guid.NewGuid().ToString("N"));
                var indexDir = Path.Join(Path.GetTempPath(), "dur-idx-" + Guid.NewGuid().ToString("N"));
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

            /// <summary>
            /// Releases owned store/index resources and deletes temporary directories when configured.
            /// </summary>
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

                TryDelete(HotRoot);
                TryDelete(IndexDir);
            }

            /// <summary>
            /// Best-effort recursive delete of a temporary directory.
            /// </summary>
            /// <param name="path">Hot segment file path.</param>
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
}

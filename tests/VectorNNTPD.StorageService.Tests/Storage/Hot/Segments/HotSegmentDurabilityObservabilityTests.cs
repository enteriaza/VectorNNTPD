using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Index;
using VectorNNTPD.StorageService.Storage.Reconciliation;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Observability for RAM-first durability exposure: dump-fault latch, sealed backlog, force-flush
    /// counters, and detect-only orphan reporting — without redefining TAKETHIS <c>239</c>.
    /// </summary>
    public sealed class HotSegmentDurabilityObservabilityTests
    {
        /// <summary>Safety bound for dump idle waits (coordination is explicit; bound is not the pass condition).</summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(30);

        /// <summary>
        /// Injected dump failure latches fault context and retains sealed undumped exposure.
        /// </summary>
        [Fact]
        public async Task DumpFault_Activation_ExposesLatchContextAndBacklog()
        {
            await using var fx = await Fixture.CreateAsync(MemoryDumpPersistenceMode.FlushBeforePublish);
            fx.Store.TestForceFlushToDisk = _ => throw new IOException("h4-injected-dump-fault");

            var id = HashedMessageId.FromMessageId("<h4-fault@test>"u8);
            await PublishAndSealAsync(fx.Store, "<h4-fault@test>"u8.ToArray(), "fault-body\r\n"u8.ToArray());
            await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

            Assert.True(fx.Store.HasDumpFault);
            var exposure = fx.Store.GetDurabilityExposure();
            Assert.True(exposure.DumpFaultActive);
            Assert.NotNull(exposure.DumpFaultUtc);
            Assert.Equal(nameof(IOException), exposure.DumpFaultErrorType);
            Assert.NotNull(exposure.DumpFaultSegmentId);
            Assert.True(exposure.DumpFailures >= 1);
            Assert.True(exposure.SealedUndumpedCount >= 1);
            Assert.True(exposure.ForceFlushConfigured);
            Assert.Equal(0, exposure.OsForceFlushCompletions);
            Assert.True(fx.Store.ContainsPublished(id));
        }

        /// <summary>
        /// Dump-fault recovery is process restart: a new store has a clear latch (no in-process clear).
        /// </summary>
        [Fact]
        public async Task DumpFault_Recovery_IsProcessRestartOnly()
        {
            string hotRoot;
            string indexDir;
            await using (var fx = await Fixture.CreateAsync(MemoryDumpPersistenceMode.FlushBeforePublish))
            {
                hotRoot = fx.HotRoot;
                indexDir = fx.IndexDir;
                fx.Store.TestForceFlushToDisk = _ => throw new IOException("h4-latch");
                await PublishAndSealAsync(fx.Store, "<h4-restart@test>"u8.ToArray(), "body\r\n"u8.ToArray());
                await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);
                Assert.True(fx.Store.GetDurabilityExposure().DumpFaultActive);
                // Prevent fixture from deleting roots — transfer ownership by creating sibling reopen.
                fx.RetainDirectoriesOnDispose = true;
            }

            try
            {
                var index = CreateIndex(indexDir);
                await index.OpenAsync();
                await using var store = new MemoryDumpSegmentStore(
                    new MemoryDumpSegmentOptions
                    {
                        RootDirectory = hotRoot,
                        SegmentCapacityBytes = 256 * 1024,
                        LogicalMaxBytes = 1L << 30,
                        PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
                    },
                    sqliteIndex: index);
                await store.OpenAsync();
                var exposure = store.GetDurabilityExposure();
                Assert.False(exposure.DumpFaultActive);
                Assert.Null(exposure.DumpFaultErrorType);
                Assert.Equal(0, exposure.SealedUndumpedCount);
            }
            finally
            {
                TryDelete(hotRoot);
                TryDelete(indexDir);
            }
        }

        /// <summary>
        /// Held dump shows in-progress work; a second seal while held appears as awaiting (not double-counted).
        /// </summary>
        [Fact]
        public async Task SealedBacklog_AwaitingAndInProgress_AreDistinct()
        {
            await using var fx = await Fixture.CreateAsync(MemoryDumpPersistenceMode.NoForcedFlush);
            var dumpEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseDump = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            fx.Store.TestDumpBeforeWriteAsync = async () =>
            {
                dumpEntered.TrySetResult();
                await releaseDump.Task.ConfigureAwait(false);
            };

            await PublishAndSealAsync(fx.Store, "<h4-backlog-1@test>"u8.ToArray(), "one\r\n"u8.ToArray());
            await dumpEntered.Task.WaitAsync(Safety);

            var mid = fx.Store.GetDurabilityExposure();
            Assert.Equal(1, mid.DumpInProgressCount);
            Assert.Equal(0, mid.SealedAwaitingDumpCount);
            Assert.Equal(1, mid.SealedUndumpedCount);
            Assert.True(mid.DumpInProgressBytes > 0);
            Assert.NotNull(mid.OldestSealedUndumpedUtc);

            // Second seal blocks on the dump slot after registering awaiting — run it concurrently.
            var secondSeal = PublishAndSealAsync(
                fx.Store,
                "<h4-backlog-2@test>"u8.ToArray(),
                "two\r\n"u8.ToArray());

            await WaitForAsync(
                () => fx.Store.GetDurabilityExposure().SealedAwaitingDumpCount >= 1
                    && fx.Store.GetDurabilityExposure().SealedUndumpedCount >= 2,
                Safety);

            var blocked = fx.Store.GetDurabilityExposure();
            Assert.Equal(1, blocked.DumpInProgressCount);
            Assert.True(blocked.SealedAwaitingDumpCount >= 1);
            Assert.True(blocked.SealedUndumpedCount >= 2);
            Assert.True(blocked.SealedUndumpedBytes > blocked.DumpInProgressBytes);
            Assert.NotNull(blocked.OldestSealedUndumpedUtc);

            releaseDump.TrySetResult();
            await secondSeal.WaitAsync(Safety);
            await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

            var drained = fx.Store.GetDurabilityExposure();
            Assert.Equal(0, drained.SealedUndumpedCount);
            Assert.Equal(0, drained.SealedAwaitingDumpCount);
            Assert.Equal(0, drained.DumpInProgressCount);
            Assert.Null(drained.OldestSealedUndumpedUtc);
            Assert.True(drained.SegmentsDumped >= 2);
        }

        /// <summary>
        /// Default NoForcedFlush never increments OS force-flush completions.
        /// </summary>
        [Fact]
        public async Task DefaultFlush_DoesNotReportOsForceFlushCompletion()
        {
            await using var fx = await Fixture.CreateAsync(MemoryDumpPersistenceMode.NoForcedFlush);
            var forceCalls = 0;
            fx.Store.TestForceFlushToDisk = _ => Interlocked.Increment(ref forceCalls);

            await PublishAndSealAsync(fx.Store, "<h4-noforce@test>"u8.ToArray(), "nf\r\n"u8.ToArray());
            await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

            var exposure = fx.Store.GetDurabilityExposure();
            Assert.False(exposure.ForceFlushConfigured);
            Assert.Equal(0, forceCalls);
            Assert.Equal(0, exposure.OsForceFlushCompletions);
            Assert.Equal(0, exposure.SealedUndumpedCount);
            Assert.True(fx.Store.ContainsPublished(HashedMessageId.FromMessageId("<h4-noforce@test>"u8)));
        }

        /// <summary>
        /// Opt-in FlushBeforePublish increments OsForceFlushCompletions only after a successful flush.
        /// </summary>
        [Fact]
        public async Task OptInFlush_ReportsOsForceFlushCompletion_NotHardwareDurability()
        {
            await using var fx = await Fixture.CreateAsync(MemoryDumpPersistenceMode.FlushBeforePublish);
            fx.Store.TestForceFlushToDisk = _ => { /* success */ };

            await PublishAndSealAsync(fx.Store, "<h4-force@test>"u8.ToArray(), "ff\r\n"u8.ToArray());
            await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);

            var exposure = fx.Store.GetDurabilityExposure();
            Assert.True(exposure.ForceFlushConfigured);
            Assert.Equal(1, exposure.OsForceFlushCompletions);
            Assert.False(exposure.DumpFaultActive);
            Assert.Equal(0, exposure.SealedUndumpedCount);
        }

        /// <summary>
        /// Detect-only reconciliation reports a physical orphan and does not import into SQLite.
        /// </summary>
        [Fact]
        public async Task OrphanDetection_ReportsKnownOrphans_WithoutRepair()
        {
            var hot = Path.Join(Path.GetTempPath(), "h4-orphan-hot-" + Guid.NewGuid().ToString("N"));
            var jbod = Path.Join(Path.GetTempPath(), "h4-orphan-jbod-" + Guid.NewGuid().ToString("N"));
            var indexDir = Path.Join(Path.GetTempPath(), "h4-orphan-idx-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(hot);
            Directory.CreateDirectory(jbod);
            Directory.CreateDirectory(indexDir);

            try
            {
                var id = HashedMessageId.FromMessageId("<h4-orphan@test>"u8);
                var payload = "orphan-body\r\n"u8.ToArray();
                await using (var store = new MemoryDumpSegmentStore(
                                 new MemoryDumpSegmentOptions
                                 {
                                     RootDirectory = hot,
                                     SegmentCapacityBytes = 256 * 1024,
                                     LogicalMaxBytes = 1L << 30,
                                     PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                                 }))
                {
                    await store.OpenAsync();
                    Assert.Equal(
                        HotArticlePublishStatus.Published,
                        (await store.PublishAsync(id, payload, CancellationToken.None)).Status);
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
                Assert.True(File.Exists(coldPath));
            }
            finally
            {
                TryDelete(hot);
                TryDelete(jbod);
                TryDelete(indexDir);
            }
        }

        /// <summary>
        /// TAKETHIS publish still returns Published (239 path) under default durability before dump completes.
        /// </summary>
        [Fact]
        public async Task RamFirstContract_PublishSucceedsBeforeDumpCompletes()
        {
            await using var fx = await Fixture.CreateAsync(MemoryDumpPersistenceMode.NoForcedFlush);
            var dumpEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseDump = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            fx.Store.TestDumpBeforeWriteAsync = async () =>
            {
                dumpEntered.TrySetResult();
                await releaseDump.Task.ConfigureAwait(false);
            };

            var id = HashedMessageId.FromMessageId("<h4-239@test>"u8);
            var payload = "early\r\n"u8.ToArray();
            var result = await fx.Store.PublishAsync(id, payload, CancellationToken.None);
            Assert.Equal(HotArticlePublishStatus.Published, result.Status);
            Assert.True(fx.Store.ContainsPublished(id));

            await fx.Store.SealActiveAsync();
            await dumpEntered.Task.WaitAsync(Safety);
            Assert.True(fx.Store.GetDurabilityExposure().SealedUndumpedCount >= 1);
            Assert.True(fx.Store.ContainsPublished(id));

            releaseDump.TrySetResult();
            await fx.Store.WaitForIdleDumpAsync().WaitAsync(Safety);
            Assert.Equal(0, fx.Store.GetDurabilityExposure().SealedUndumpedCount);
        }

        /// <summary>Publishes one article then seals to trigger dump.</summary>
        private static async Task PublishAndSealAsync(
            MemoryDumpSegmentStore store,
            byte[] messageId,
            byte[] payload)
        {
            var id = HashedMessageId.FromMessageId(messageId);
            var result = await store.PublishAsync(id, payload, CancellationToken.None);
            Assert.Equal(HotArticlePublishStatus.Published, result.Status);
            await store.SealActiveAsync();
        }

        /// <summary>Polls until <paramref name="condition"/> is true or <paramref name="timeout"/> elapses.</summary>
        private static async Task WaitForAsync(Func<bool> condition, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (DateTime.UtcNow < deadline)
            {
                if (condition())
                {
                    return;
                }

                await Task.Yield();
            }

            Assert.Fail("Condition not met within timeout.");
        }

        /// <summary>Creates a SQLite index bound to <paramref name="directory"/>.</summary>
        private static StorageSqliteIndex CreateIndex(string directory, string fileName = "ArticlesDB.sqlite") =>
            new(Options.Create(new StorageIndexOptions { Enabled = true, Synchronous = "NORMAL", BusyTimeoutMs = 5_000 }), Path.Join(directory, fileName));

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

        /// <summary>Temp hot + SQLite harness.</summary>
        private sealed class Fixture : IAsyncDisposable
        {
            /// <summary>Dispose guard.</summary>
            private int _disposed;

            /// <summary>Creates the fixture.</summary>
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

            /// <summary>Hot root.</summary>
            public string HotRoot { get; }

            /// <summary>Index directory.</summary>
            public string IndexDir { get; }

            /// <summary>SQLite index.</summary>
            public StorageSqliteIndex Index { get; }

            /// <summary>Store under test.</summary>
            public MemoryDumpSegmentStore Store { get; }

            /// <summary>When true, dispose does not delete HotRoot/IndexDir (reopen scenarios).</summary>
            public bool RetainDirectoriesOnDispose { get; set; }

            /// <summary>Opens a store with the given persistence mode.</summary>
            public static async Task<Fixture> CreateAsync(MemoryDumpPersistenceMode mode)
            {
                var hotRoot = Path.Join(Path.GetTempPath(), "h4-dur-hot-" + Guid.NewGuid().ToString("N"));
                var indexDir = Path.Join(Path.GetTempPath(), "h4-dur-idx-" + Guid.NewGuid().ToString("N"));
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

            /// <inheritdoc />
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

                if (!RetainDirectoriesOnDispose)
                {
                    TryDelete(HotRoot);
                    TryDelete(IndexDir);
                }
            }
        }
    }
}

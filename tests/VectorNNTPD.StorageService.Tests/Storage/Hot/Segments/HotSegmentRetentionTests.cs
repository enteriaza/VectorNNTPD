using System.Text;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Retention target semantics: publish first, oldest-first eviction afterwards, temporary overage allowed.
    /// </summary>
    public sealed class HotSegmentRetentionTests
    {
        /// <summary>
        /// Verifies accounting selects oldest and keeps single oversized.
        /// </summary>
        [Fact]
        public void Accounting_SelectsOldest_AndKeepsSingleOversized()
        {
            var retention = new HotSegmentRetention(500);
            retention.ReplaceInventory(
            [
                (1, "/a", 400),
                (2, "/b", 400),
            ]);
            Assert.True(retention.IsOverTarget);
            Assert.True(retention.TrySelectOldestVictim(out var v1));
            Assert.Equal(1u, v1.SegmentId);
            retention.CompleteDeletion(v1);
            Assert.Equal(400, retention.RetainedBytes);
            Assert.False(retention.TrySelectOldestVictim(out _), "Sole remaining segment must be retained.");
        }

        /// <summary>
        /// Verifies accounting add published allows overage.
        /// </summary>
        [Fact]
        public void Accounting_AddPublished_AllowsOverage()
        {
            var retention = new HotSegmentRetention(100);
            retention.AddPublished(1, "/a", 80);
            retention.AddPublished(2, "/b", 80);
            Assert.Equal(160, retention.RetainedBytes);
            Assert.True(retention.IsOverTarget);
        }

        /// <summary>
        /// Verifies dump succeeds when already over target.
        /// </summary>
        [Fact]
        public async Task Dump_Succeeds_WhenAlreadyOverTarget()
        {
            await using var h = await CreateAsync(maxBytes: 200 * 1024, capacity: 256 * 1024);
            for (var round = 0; round < 3; round++)
            {
                for (var i = 0; i < 8; i++)
                {
                    await PublishAsync(h.Store, "over-" + round + "-" + i, 24 * 1024);
                }

                await h.Store.SealActiveAsync();
                await h.Store.WaitForIdleDumpAsync();
                Assert.Equal(0, h.Store.Metrics.DumpFailures);
            }

            Assert.True(h.Store.Metrics.SegmentsDumped >= 2);
        }

        /// <summary>
        /// Verifies dump succeeds when incoming exceeds max bytes then keeps newest.
        /// </summary>
        [Fact]
        public async Task Dump_Succeeds_WhenIncomingExceedsMaxBytes_ThenKeepsNewest()
        {
            var root = NewRoot("oversized");
            try
            {
                await using var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 256 * 1024,
                    LogicalMaxBytes = 8 * 1024,
                    PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                });
                await store.OpenAsync();
                for (var i = 0; i < 8; i++)
                {
                    await PublishAsync(store, "big-" + i, 24 * 1024);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();
                Assert.Equal(0, store.Metrics.DumpFailures);
                Assert.True(store.Metrics.SegmentsDumped >= 1);
                Assert.True(store.RetainedBytes > store.RetentionMaxBytes);
                await store.WaitForRetentionConvergenceAsync(TimeSpan.FromSeconds(2));
                // Single oversized newest segment remains.
                Assert.Equal(1, store.RetainedSegmentCount);
                Assert.True(store.RetainedBytes > store.RetentionMaxBytes);
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies eviction oldest first newest retained.
        /// </summary>
        [Fact]
        public async Task Eviction_OldestFirst_NewestRetained()
        {
            await using var h = await CreateAsync(maxBytes: 300 * 1024, capacity: 256 * 1024);
            for (var i = 0; i < 8; i++)
            {
                await PublishAsync(h.Store, "old-" + i, 24 * 1024);
            }

            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();
            var afterFirst = h.Store.GetRetainedSegmentIdsAscending();
            Assert.NotEmpty(afterFirst);
            var oldest = afterFirst[0];

            for (var round = 0; round < 3; round++)
            {
                for (var i = 0; i < 8; i++)
                {
                    await PublishAsync(h.Store, "new-" + round + "-" + i, 24 * 1024);
                }

                await h.Store.SealActiveAsync();
                await h.Store.WaitForIdleDumpAsync();
                Assert.Equal(0, h.Store.Metrics.DumpFailures);
            }

            await h.Store.WaitForRetentionConvergenceAsync(TimeSpan.FromSeconds(3));
            var retained = h.Store.GetRetainedSegmentIdsAscending();
            Assert.DoesNotContain(oldest, retained);
            Assert.True(h.Store.RetainedBytes <= h.Store.RetentionMaxBytes
                        || retained.Length == 1);
        }

        /// <summary>
        /// Verifies reader lease does not block dump and deletion waits for release.
        /// </summary>
        [Fact]
        public async Task ReaderLease_DoesNotBlockDump_AndDeletionWaitsForRelease()
        {
            await using var h = await CreateAsync(maxBytes: 300 * 1024, capacity: 256 * 1024);
            var id = default(HashedMessageId);
            for (var i = 0; i < 8; i++)
            {
                var published = await PublishAsync(h.Store, "hold-" + i, 24 * 1024);
                if (i == 0)
                {
                    id = published;
                }
            }

            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            Assert.NotNull(open.Stream);

            for (var i = 0; i < 8; i++)
            {
                await PublishAsync(h.Store, "late-" + i, 24 * 1024);
            }

            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();
            Assert.True(h.Store.Metrics.DumpFailures == 0, "Dump must not wait on reader leases.");

            var deadline = DateTime.UtcNow.AddSeconds(2);
            HotArticleOpenStatus lateStatus = HotArticleOpenStatus.Found;
            while (DateTime.UtcNow < deadline)
            {
                var probe = await h.Store.OpenReadAsync(id, CancellationToken.None);
                lateStatus = probe.Status;
                if (probe.Stream is not null)
                {
                    await probe.Stream.DisposeAsync();
                }

                if (lateStatus == HotArticleOpenStatus.NotFound)
                {
                    break;
                }

                await Task.Yield();
            }

            Assert.Equal(HotArticleOpenStatus.NotFound, lateStatus);

            var buf = new byte[24 * 1024];
            Assert.Equal(buf.Length, await open.Stream!.ReadAsync(buf));
            await open.Stream.DisposeAsync();
            await h.Store.WaitForRetentionConvergenceAsync(TimeSpan.FromSeconds(3));
        }

        /// <summary>
        /// Verifies startup schedules eviction without blocking open.
        /// </summary>
        [Fact]
        public async Task Startup_SchedulesEviction_WithoutBlockingOpen()
        {
            var root = NewRoot("startup");
            try
            {
                long diskBytes;
                await using (var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 256 * 1024,
                    LogicalMaxBytes = 10L << 20,
                    PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                }))
                {
                    await store.OpenAsync();
                    for (var round = 0; round < 3; round++)
                    {
                        for (var i = 0; i < 8; i++)
                        {
                            await PublishAsync(store, "pre-" + round + "-" + i, 24 * 1024);
                        }

                        await store.SealActiveAsync();
                        await store.WaitForIdleDumpAsync();
                    }

                    diskBytes = SumHsgBytes(root);
                }

                await using var tight = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 256 * 1024,
                    LogicalMaxBytes = Math.Max(64 * 1024, diskBytes / 2),
                    PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                });
                await tight.OpenAsync();
                Assert.True(tight.IsReady);
                await tight.WaitForRetentionConvergenceAsync(TimeSpan.FromSeconds(3));
                Assert.True(tight.RetainedBytes <= tight.RetentionMaxBytes
                            || tight.RetainedSegmentCount == 1);
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies deferred deletion eventually reduces physical .hsg bytes.
        /// </summary>
        [Fact]
        public async Task DeferredDeletion_EventuallyReducesPhysicalHsgBytes()
        {
            // MaxBytes below one sealed segment: after next-oldest is evicted, the leased sole
            // victim remains over target until the reader drains (Count<=1 stops further selection).
            await using var h = await CreateAsync(maxBytes: 100 * 1024, capacity: 256 * 1024);
            var firstId = await PublishAsync(h.Store, "phys-first-0", 24 * 1024);
            for (var i = 1; i < 8; i++)
            {
                await PublishAsync(h.Store, "phys-first-" + i, 24 * 1024);
            }

            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();
            Assert.True(h.Store.RetainedBytes > h.Store.RetentionMaxBytes);

            var open = await h.Store.OpenReadAsync(firstId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            Assert.NotNull(open.Stream);

            for (var i = 0; i < 8; i++)
            {
                await PublishAsync(h.Store, "phys-second-" + i, 24 * 1024);
            }

            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();
            Assert.Equal(0, h.Store.Metrics.DumpFailures);

            // Give the sweep time to evict the non-leased newer segment.
            var deadline = DateTime.UtcNow.AddSeconds(2);
            while (DateTime.UtcNow < deadline && h.Store.RetainedSegmentCount > 1)
            {
                await Task.Delay(5);
            }

            var heldDisk = SumHsgBytes(h.Root);
            Assert.Equal(1, h.Store.RetainedSegmentCount);
            Assert.True(
                h.Store.RetainedBytes > h.Store.RetentionMaxBytes,
                $"Leased sole segment must keep logical overage: retained={h.Store.RetainedBytes} max={h.Store.RetentionMaxBytes}");
            Assert.Equal(h.Store.RetainedBytes, heldDisk);

            await open.Stream!.DisposeAsync();
            await h.Store.WaitForRetentionConvergenceAsync(TimeSpan.FromSeconds(5));

            var diskAfter = SumHsgBytes(h.Root);
            Assert.Equal(0, h.Store.RetainedSegmentCount);
            Assert.Equal(0, h.Store.RetainedBytes);
            Assert.Equal(0, diskAfter);
            Assert.True(diskAfter < heldDisk, "Deferred deletion must remove the leased segment file after drain.");
        }

        /// <summary>
        /// Verifies pending delete cleared on delete failure still counts until retry.
        /// </summary>
        [Fact]
        public void PendingDelete_ClearedOnDeleteFailure_StillCountsUntilRetry()
        {
            var retention = new HotSegmentRetention(100);
            retention.AddPublished(1, "/a", 80);
            retention.AddPublished(2, "/b", 80);
            Assert.True(retention.TrySelectOldestVictim(out var victim));
            Assert.Equal(1u, victim.SegmentId);
            Assert.True(retention.IsPendingDelete(1u));
            Assert.Equal(160, retention.RetainedBytes);

            // Simulate transient delete failure: clear pending so a later sweep can retry.
            retention.ClearPendingDelete(1u);
            Assert.False(retention.IsPendingDelete(1u));
            Assert.Equal(160, retention.RetainedBytes);

            Assert.True(retention.TrySelectOldestVictim(out var again));
            Assert.Equal(1u, again.SegmentId);
            retention.CompleteDeletion(again);
            Assert.Equal(80, retention.RetainedBytes);
        }

        /// <summary>
        /// A transient retention delete failure after async lease drain must re-arm the single-flight
        /// sweep so convergence does not wait for the next publish.
        /// </summary>
        [Fact]
        public async Task RetentionDeleteFailure_AfterLeaseDrain_RearmsSweep_WithoutNextPublish()
        {
            await using var h = await CreateAsync(maxBytes: 280 * 1024, capacity: 256 * 1024);
            var firstId = await PublishAsync(h.Store, "rearm-first-0", 24 * 1024);
            for (var i = 1; i < 8; i++)
            {
                await PublishAsync(h.Store, "rearm-first-" + i, 24 * 1024);
            }

            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();

            var open = await h.Store.OpenReadAsync(firstId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            Assert.NotNull(open.Stream);

            for (var i = 0; i < 8; i++)
            {
                await PublishAsync(h.Store, "rearm-second-" + i, 24 * 1024);
            }

            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();

            // Sweep should have tombstoned the leased oldest segment; inject one delete failure
            // for the async onDrained path after the sweep task has likely exited.
            h.Store.TestRetentionDeleteFailuresRemaining = 1;
            await open.Stream!.DisposeAsync();

            // Do not publish again — re-arm alone must finish convergence.
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (DateTime.UtcNow < deadline
                   && (h.Store.IsRetentionOverTarget || h.Store.TestRetentionDeleteFailuresRemaining > 0))
            {
                await Task.Delay(5);
            }

            Assert.Equal(0, h.Store.TestRetentionDeleteFailuresRemaining);
            Assert.False(h.Store.IsRetentionOverTarget);
        }

        /// <summary>
        /// Verifies publish then evict order incoming visible before oldest gone.
        /// </summary>
        [Fact]
        public async Task PublishThenEvict_Order_IncomingVisibleBeforeOldestGone()
        {
            await using var h = await CreateAsync(maxBytes: 280 * 1024, capacity: 256 * 1024);
            var firstId = await PublishAsync(h.Store, "first-0", 24 * 1024);
            for (var i = 1; i < 8; i++)
            {
                await PublishAsync(h.Store, "first-" + i, 24 * 1024);
            }

            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();

            var secondId = await PublishAsync(h.Store, "second-0", 24 * 1024);
            for (var i = 1; i < 8; i++)
            {
                await PublishAsync(h.Store, "second-" + i, 24 * 1024);
            }

            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();
            Assert.Equal(0, h.Store.Metrics.DumpFailures);

            var secondOpen = await h.Store.OpenReadAsync(secondId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, secondOpen.Status);
            await secondOpen.Stream!.DisposeAsync();

            await h.Store.WaitForRetentionConvergenceAsync(TimeSpan.FromSeconds(3));
            var firstOpen = await h.Store.OpenReadAsync(firstId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.NotFound, firstOpen.Status);
        }

        /// <summary>
        /// Publishes the given Message-ID and payload through stream PublishAsync.
        /// </summary>
        /// <param name="store">Store under test.</param>
        /// <param name="tag">The tag argument.</param>
        /// <param name="payloadBytes">The payloadBytes argument.</param>
        /// <returns>Async result for the helper.</returns>
        private static async Task<HashedMessageId> PublishAsync(
            MemoryDumpSegmentStore store,
            string tag,
            int payloadBytes)
        {
            var id = HashedMessageId.FromMessageId(Encoding.ASCII.GetBytes("<" + tag + "@example>"));
            var payload = new byte[payloadBytes];
            payload.AsSpan().Fill(0x5A);
            await using var input = new MemoryStream(payload);
            var result = await store.PublishAsync(id, input, payload.Length, CancellationToken.None);
            Assert.Equal(HotArticlePublishStatus.Published, result.Status);
            return id;
        }

        /// <summary>
        /// Creates and opens the scenario harness under a unique temp root.
        /// </summary>
        /// <param name="maxBytes">The maxBytes argument.</param>
        /// <param name="capacity">SegmentCapacityBytes.</param>
        /// <returns>Async result for the helper.</returns>
        private static async Task<Harness> CreateAsync(long maxBytes, int capacity)
        {
            var root = NewRoot("ret");
            var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
            {
                RootDirectory = root,
                SegmentCapacityBytes = capacity,
                LogicalMaxBytes = maxBytes,
                PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                DumpWriteChunkBytes = 64 * 1024,
            });
            await store.OpenAsync();
            return new Harness(root, store);
        }

        /// <summary>
        /// Allocates a unique temporary directory for the scenario label.
        /// </summary>
        /// <param name="prefix">The prefix argument.</param>
        /// <returns>Computed string.</returns>
        private static string NewRoot(string prefix) =>
            Path.Join(Path.GetTempPath(), "memdump-" + prefix + "-" + Guid.NewGuid().ToString("N"));

        /// <summary>
        /// Supports SumHsgBytes.
        /// </summary>
        /// <param name="root">Filesystem root directory.</param>
        private static long SumHsgBytes(string root)
        {
            long total = 0;
            foreach (var file in SegmentPathLayout.EnumerateHotSegmentFiles(root))
            {
                total += new FileInfo(file).Length;
            }

            return total;
        }

        /// <summary>
        /// Best-effort recursive delete of a temporary directory.
        /// </summary>
        /// <param name="root">Filesystem root directory.</param>
        private static void TryDelete(string root)
        {
            try
            {
                Directory.Delete(root, true);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }
        }

        /// <summary>
        /// Temp root + store harness that deletes the directory on dispose.
        /// </summary>
        private sealed class Harness : IAsyncDisposable
        {
            /// <summary>
            /// Creates a harness owning the temporary root and opened store.
            /// </summary>
            /// <param name="root">The root argument.</param>
            /// <param name="store">The store argument.</param>
            public Harness(string root, MemoryDumpSegmentStore store)
            {
                Root = root;
                Store = store;
            }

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
            /// Releases owned store/index resources and deletes temporary directories when configured.
            /// </summary>
            public async ValueTask DisposeAsync()
            {
                await Store.DisposeAsync().ConfigureAwait(false);
                TryDelete(Root);
            }
        }
    }
}
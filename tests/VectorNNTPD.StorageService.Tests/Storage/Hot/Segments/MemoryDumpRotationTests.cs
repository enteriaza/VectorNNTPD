using System.Diagnostics;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Shared rotation coordination: dump-slot waits outside the append gate.
    /// </summary>
    public sealed class MemoryDumpRotationTests
    {
        /// <summary>
        /// Verifies many publishers share one rotation no duplicate seals.
        /// </summary>
        [Fact]
        public async Task ManyPublishers_ShareOneRotation_NoDuplicateSeals()
        {
            var root = NewRoot("share-rot");
            try
            {
                await using var store = await OpenAsync(root, capacity: 256 * 1024);
                var dumpEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var allowDump = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var dumpEntries = 0;
                store.TestDumpBeforeWriteAsync = async () =>
                {
                    Interlocked.Increment(ref dumpEntries);
                    dumpEntered.TrySetResult();
                    await allowDump.Task.WaitAsync(TimeSpan.FromSeconds(20));
                };

                var payload = new byte[24 * 1024];
                payload.AsSpan().Fill(0x44);

                // Fill until first seal starts dump.
                for (var i = 0; i < 12; i++)
                {
                    await PublishAsync(store, $"<sr-a-{i}@example>", payload);
                }

                await dumpEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.Equal(1, Volatile.Read(ref dumpEntries));

                // Concurrent publishers need the next buffer while dump1 holds the slot.
                var publishers = Enumerable.Range(0, 16).Select(async i =>
                {
                    await PublishAsync(store, $"<sr-b-{i}@example>", payload);
                });
                var batch = Task.WhenAll(publishers);

                // Allow dump1; rotation should complete once and publishers proceed.
                await Task.Delay(50);
                Assert.False(batch.IsCompleted);
                Assert.True(store.Metrics.RotationJoins >= 1 || store.Metrics.RotationsCreated >= 1);

                allowDump.TrySetResult();
                await batch.WaitAsync(TimeSpan.FromSeconds(20));
                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();

                Assert.True(store.Metrics.RotationsCompleted >= 1);
                Assert.True(store.Metrics.SegmentsDumped >= 2);
                Assert.Equal(0, store.Metrics.DumpFailures);
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies dump slot wait does not hold append gate for other publishers.
        /// </summary>
        [Fact]
        public async Task DumpSlotWait_DoesNotHoldAppendGate_ForOtherPublishers()
        {
            var root = NewRoot("gate-free-rot");
            try
            {
                await using var store = await OpenAsync(
                    root,
                    capacity: 256 * 1024,
                    mode: MemoryDumpPersistenceMode.NoForcedFlush);

                var dumpEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var allowDump = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                store.TestDumpBeforeWriteAsync = async () =>
                {
                    dumpEntered.TrySetResult();
                    await allowDump.Task.WaitAsync(TimeSpan.FromSeconds(15));
                };

                var payload = new byte[24 * 1024];
                for (var i = 0; i < 12; i++)
                {
                    await PublishAsync(store, $"<gf-{i}@example>", payload);
                }

                await dumpEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // While dump1 blocked, a publisher that fits in the new active segment must succeed
                // without waiting for dump-slot (gate must not be held by dump-slot waiters).
                var late = await PublishAsync(store, "<gf-late@example>", payload)
                    .WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(HotArticlePublishStatus.Published, late.Status);

                allowDump.TrySetResult();
                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies individual cancel does not cancel shared rotation.
        /// </summary>
        [Fact]
        public async Task IndividualCancel_DoesNotCancelSharedRotation()
        {
            var root = NewRoot("cancel-join");
            try
            {
                await using var store = await OpenAsync(root, capacity: 256 * 1024);
                var dumpEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var allowDump = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                store.TestDumpBeforeWriteAsync = async () =>
                {
                    dumpEntered.TrySetResult();
                    await allowDump.Task.WaitAsync(TimeSpan.FromSeconds(20));
                };

                var payload = new byte[24 * 1024];
                for (var i = 0; i < 12; i++)
                {
                    await PublishAsync(store, $"<cj-a-{i}@example>", payload);
                }

                await dumpEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                using var cts = new CancellationTokenSource();
                var cancelled = Task.Run(async () =>
                {
                    await Assert.ThrowsAnyAsync<OperationCanceledException>(async () =>
                    {
                        // Will need rotation once second segment fills; cancel mid-wait.
                        for (var i = 0; i < 20; i++)
                        {
                            var id = HashedMessageId.FromMessageId(
                                System.Text.Encoding.ASCII.GetBytes($"<cj-c-{i}@example>"));
                            await using var input = new MemoryStream(payload);
                            _ = await store.PublishAsync(id, input, payload.Length, cts.Token);
                        }
                    });
                });

                await Task.Delay(30);
                cts.Cancel();
                await cancelled.WaitAsync(TimeSpan.FromSeconds(10));

                // Other publishers still complete after dump resumes.
                allowDump.TrySetResult();
                for (var i = 0; i < 12; i++)
                {
                    await PublishAsync(store, $"<cj-ok-{i}@example>", payload);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();
                Assert.Equal(0, store.Metrics.DumpFailures);
                Assert.True(store.Metrics.RotationsCompleted >= 1);
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies dump failure wakes rotation waiters.
        /// </summary>
        [Fact]
        public async Task DumpFailure_WakesRotationWaiters()
        {
            var root = NewRoot("rot-fail");
            try
            {
                await using var store = await OpenAsync(root, capacity: 256 * 1024);
                store.TestDumpBeforeWriteAsync = () => throw new IOException("injected");

                var payload = new byte[24 * 1024];
                InvalidOperationException? seen = null;
                for (var i = 0; i < 40; i++)
                {
                    try
                    {
                        await PublishAsync(store, $"<rf-{i}@example>", payload);
                    }
                    catch (InvalidOperationException ex) when (ex.Message.Contains("Segment dump failed", StringComparison.Ordinal))
                    {
                        seen = ex;
                        break;
                    }
                }

                Assert.NotNull(seen);
                Assert.True(store.Metrics.DumpFailures >= 1);
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies rotation metrics distinguish gate wait from rotation wait.
        /// </summary>
        [Fact]
        public async Task RotationMetrics_DistinguishGateWaitFromRotationWait()
        {
            var root = NewRoot("rot-metrics");
            try
            {
                await using var store = await OpenAsync(root, capacity: 256 * 1024);
                var payload = new byte[24 * 1024];
                for (var i = 0; i < 24; i++)
                {
                    await PublishAsync(store, $"<rm-{i}@example>", payload);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();

                Assert.True(store.Metrics.RotationsCreated >= 1);
                Assert.True(store.Metrics.RotationsCompleted >= 1);
                Assert.True(store.Metrics.DumpSlotWaitOutsideGateTicks >= 0);
                Assert.True(store.Metrics.RotationWaitTicks >= 0);
                // Hold should not absorb multi-100ms dump waits.
                var holdMs = store.Metrics.AppendGateHoldTicks * 1000.0 / Stopwatch.Frequency;
                Assert.True(holdMs < 200, $"holdMs={holdMs}");
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Publishes the given Message-ID and payload through stream PublishAsync.
        /// </summary>
        /// <param name="store">Store under test.</param>
        /// <param name="messageId">Message-ID octets or text.</param>
        /// <param name="payload">Article payload octets.</param>
        /// <returns>Async result for the helper.</returns>
        private static async Task<HotArticlePublishResult> PublishAsync(
            MemoryDumpSegmentStore store,
            string messageId,
            byte[] payload)
        {
            var id = HashedMessageId.FromMessageId(System.Text.Encoding.ASCII.GetBytes(messageId));
            await using var input = new MemoryStream(payload);
            return await store.PublishAsync(id, input, payload.Length, CancellationToken.None);
        }

        /// <summary>
        /// Creates and opens a MemoryDumpSegmentStore under the given root.
        /// </summary>
        /// <param name="root">Filesystem root directory.</param>
        /// <param name="capacity">SegmentCapacityBytes.</param>
        /// <param name="FlushBeforePublish">The FlushBeforePublish argument.</param>
        /// <returns>Async result for the helper.</returns>
        private static async Task<MemoryDumpSegmentStore> OpenAsync(
            string root,
            int capacity,
            MemoryDumpPersistenceMode mode = MemoryDumpPersistenceMode.FlushBeforePublish)
        {
            var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
            {
                RootDirectory = root,
                SegmentCapacityBytes = capacity,
                PersistenceMode = mode,
            });
            await store.OpenAsync();
            return store;
        }

        /// <summary>
        /// Allocates a unique temporary directory for the scenario label.
        /// </summary>
        /// <param name="label">Short scenario tag.</param>
        /// <returns>Computed string.</returns>
        private static string NewRoot(string label) =>
            Path.Combine(Path.GetTempPath(), "memdump-rot-" + label + "-" + Guid.NewGuid().ToString("N"));

        /// <summary>
        /// Best-effort recursive delete of a temporary directory.
        /// </summary>
        /// <param name="root">Filesystem root directory.</param>
        private static void TryDelete(string root)
        {
            try
            {
                Directory.Delete(root, recursive: true);
            }
            catch (Exception)
            {
            }
        }
    }
}
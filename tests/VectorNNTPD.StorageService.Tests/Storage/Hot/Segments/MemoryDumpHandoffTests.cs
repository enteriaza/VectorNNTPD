using System.Diagnostics;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Regression coverage for single-slot dump handoff outside the append gate.
    /// </summary>
    public sealed class MemoryDumpHandoffTests
    {
        /// <summary>
        /// Verifies dump worker does not run under append gate publish continues while dump blocked.
        /// </summary>
        [Fact]
        public async Task DumpWorker_DoesNotRunUnderAppendGate_PublishContinuesWhileDumpBlocked()
        {
            var root = NewRoot("gate-free");
            try
            {
                await using var store = await OpenAsync(
                    root,
                    capacity: 256 * 1024,
                    mode: MemoryDumpPersistenceMode.NoForcedFlush);

                var dumpEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var allowDumpWrite = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                store.TestDumpBeforeWriteAsync = async () =>
                {
                    dumpEntered.TrySetResult();
                    await allowDumpWrite.Task.WaitAsync(TimeSpan.FromSeconds(10));
                };

                var payload = new byte[24 * 1024];
                payload.AsSpan().Fill(0x11);

                // Fill until seal + handoff; dump worker blocks before WriteAsync.
                for (var i = 0; i < 12; i++)
                {
                    await PublishAsync(store, $"<hf-block-{i}@example>", payload);
                }

                await dumpEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Append gate must be free: another publish into the new active segment succeeds
                // while the dump worker is still blocked on disk I/O.
                var late = await PublishAsync(store, "<hf-late@example>", payload);
                Assert.Equal(HotArticlePublishStatus.Published, late.Status);

                allowDumpWrite.TrySetResult();
                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();
                Assert.True(store.Metrics.SegmentsDumped >= 1);
                Assert.Equal(0, store.Metrics.DumpFailures);
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies handoff is single slot second seal waits for dump completion.
        /// </summary>
        [Fact]
        public async Task Handoff_IsSingleSlot_SecondSealWaitsForDumpCompletion()
        {
            var root = NewRoot("single-slot");
            try
            {
                await using var store = await OpenAsync(root, capacity: 256 * 1024);

                var firstDumpEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var allowFirstDump = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                var dumpEntries = 0;
                store.TestDumpBeforeWriteAsync = async () =>
                {
                    var n = Interlocked.Increment(ref dumpEntries);
                    if (n == 1)
                    {
                        firstDumpEntered.TrySetResult();
                        await allowFirstDump.Task.WaitAsync(TimeSpan.FromSeconds(15));
                    }
                };

                var payload = new byte[24 * 1024];
                payload.AsSpan().Fill(0x22);

                for (var i = 0; i < 12; i++)
                {
                    await PublishAsync(store, $"<slot-a-{i}@example>", payload);
                }

                await firstDumpEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                // Second segment fill while first dump is blocked → backpressure on dump slot.
                var secondSeal = Task.Run(async () =>
                {
                    for (var i = 0; i < 12; i++)
                    {
                        await PublishAsync(store, $"<slot-b-{i}@example>", payload);
                    }
                });

                // Second seal must not complete dump #2 while dump #1 holds the slot.
                await Task.Delay(100);
                Assert.Equal(1, Volatile.Read(ref dumpEntries));
                Assert.False(secondSeal.IsCompleted);

                allowFirstDump.TrySetResult();
                await secondSeal.WaitAsync(TimeSpan.FromSeconds(15));
                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();

                Assert.True(store.Metrics.SegmentsDumped >= 2);
                Assert.True(store.Metrics.BackpressureEvents >= 1);
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies dump failure propagates and rejects further publish.
        /// </summary>
        [Fact]
        public async Task DumpFailure_PropagatesAndRejectsFurtherPublish()
        {
            var root = NewRoot("dump-fail");
            try
            {
                await using var store = await OpenAsync(root, capacity: 256 * 1024);
                store.TestDumpBeforeWriteAsync = () =>
                    throw new IOException("injected dump failure");

                var payload = new byte[24 * 1024];
                InvalidOperationException? publishFault = null;
                for (var i = 0; i < 24; i++)
                {
                    try
                    {
                        await PublishAsync(store, $"<fail-{i}@example>", payload);
                    }
                    catch (InvalidOperationException ex) when (ex.Message.Contains("Segment dump failed", StringComparison.Ordinal))
                    {
                        publishFault = ex;
                        break;
                    }
                }

                await store.WaitForIdleDumpAsync();
                Assert.True(store.Metrics.DumpFailures >= 1);
                Assert.NotNull(publishFault);

                var afterFault = await Assert.ThrowsAsync<InvalidOperationException>(async () =>
                    await PublishAsync(store, "<fail-after@example>", payload));
                Assert.Contains("Segment dump failed", afterFault.Message, StringComparison.Ordinal);
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies dispose seals active and drains pending dump.
        /// </summary>
        [Fact]
        public async Task Dispose_SealsActiveAndDrainsPendingDump()
        {
            var root = NewRoot("dispose-drain");
            try
            {
                var store = await OpenAsync(root, capacity: 256 * 1024);
                var payload = new byte[24 * 1024];
                for (var i = 0; i < 12; i++)
                {
                    await PublishAsync(store, $"<disp-{i}@example>", payload);
                }

                // Do not SealActive explicitly; Dispose must seal + drain.
                await store.DisposeAsync();

                var segments = SegmentPathLayout.EnumerateHotSegmentFiles(root).ToArray();
                Assert.NotEmpty(segments);
                var hotRoot = Path.GetFullPath(root);
                Assert.All(
                    segments,
                    p => Assert.Equal(
                        hotRoot,
                        Path.GetFullPath(Path.GetDirectoryName(p)!),
                        StringComparer.OrdinalIgnoreCase));
                Assert.DoesNotContain(segments, static p => p.EndsWith(".tmp", StringComparison.OrdinalIgnoreCase));
                Assert.Empty(Directory.GetDirectories(root));
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies dispose with dump in progress completes without losing segment.
        /// </summary>
        [Fact]
        public async Task Dispose_WithDumpInProgress_CompletesWithoutLosingSegment()
        {
            var root = NewRoot("dispose-inflight");
            try
            {
                var store = await OpenAsync(root, capacity: 256 * 1024);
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
                    await PublishAsync(store, $"<inf-{i}@example>", payload);
                }

                await dumpEntered.Task.WaitAsync(TimeSpan.FromSeconds(10));

                var disposeTask = store.DisposeAsync().AsTask();
                Assert.False(disposeTask.IsCompleted);

                allowDump.TrySetResult();
                await disposeTask.WaitAsync(TimeSpan.FromSeconds(15));

                var segments = SegmentPathLayout.EnumerateHotSegmentFiles(root).ToArray();
                Assert.NotEmpty(segments);
                Assert.Empty(Directory.GetDirectories(root));
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies reader refs prevent premature buffer reuse.
        /// </summary>
        [Fact]
        public async Task ReaderRefs_PreventPrematureBufferReuse()
        {
            var root = NewRoot("reader-hold");
            try
            {
                // Large capacity so the article stays in the active buffer until SealActive.
                await using var store = await OpenAsync(root, capacity: 4 * 1024 * 1024);
                var payload = new byte[24 * 1024];
                payload.AsSpan().Fill(0x33);
                var id = HashedMessageId.FromMessageId("<rh-0@example>"u8);
                await PublishAsync(store, id, payload);

                var open = await store.OpenReadAsync(id, CancellationToken.None);
                Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                Assert.NotNull(open.Stream);

                await store.SealActiveAsync();

                // Dump write/rename can finish, but buffer reuse waits for the reader lease.
                var idle = store.WaitForIdleDumpAsync();
                var completedEarly = await Task.WhenAny(idle, Task.Delay(150)) == idle;
                Assert.False(completedEarly);

                var buf = new byte[payload.Length];
                Assert.Equal(payload.Length, await open.Stream!.ReadAsync(buf));
                Assert.Equal(payload, buf);
                await open.Stream.DisposeAsync();

                await idle.WaitAsync(TimeSpan.FromSeconds(10));
                Assert.True(store.Metrics.SegmentsDumped >= 1);
                Assert.Equal(0, store.Metrics.DumpFailures);

                await PublishAsync(store, "<rh-after@example>", payload);
                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies concurrent publishers first wins and all distinct succeed.
        /// </summary>
        [Fact]
        public async Task ConcurrentPublishers_FirstWins_AndAllDistinctSucceed()
        {
            var root = NewRoot("conc");
            try
            {
                await using var store = await OpenAsync(root, capacity: 8 * 1024 * 1024);
                var payload = new byte[4096];
                Random.Shared.NextBytes(payload);

                var sameId = HashedMessageId.FromMessageId("<conc-same@example>"u8);
                var sameResults = await Task.WhenAll(Enumerable.Range(0, 16).Select(async _ =>
                {
                    return await store.PublishAsync(sameId, payload, CancellationToken.None);
                }));
                Assert.Equal(1, sameResults.Count(static r => r.Status == HotArticlePublishStatus.Published));

                var distinct = await Task.WhenAll(Enumerable.Range(0, 32).Select(async i =>
                {
                    var id = HashedMessageId.FromMessageId(
                        System.Text.Encoding.ASCII.GetBytes($"<conc-d-{i}@example>"));
                    return await store.PublishAsync(id, payload, CancellationToken.None);
                }));
                Assert.All(distinct, static r => Assert.Equal(HotArticlePublishStatus.Published, r.Status));
            }
            finally
            {
                TryDelete(root);
            }
        }

        /// <summary>
        /// Verifies handoff metrics record schedule delay separate from gate hold.
        /// </summary>
        [Fact]
        public async Task HandoffMetrics_RecordScheduleDelaySeparateFromGateHold()
        {
            var root = NewRoot("metrics");
            try
            {
                await using var store = await OpenAsync(root, capacity: 256 * 1024);
                var payload = new byte[24 * 1024];
                for (var i = 0; i < 12; i++)
                {
                    await PublishAsync(store, $"<met-{i}@example>", payload);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();

                Assert.True(store.Metrics.SegmentsDumped >= 1);
                Assert.True(store.Metrics.HandoffPublishTicks >= 0);
                Assert.True(store.Metrics.DumpScheduleDelayTicks >= 0);
                Assert.True(store.Metrics.DumpWriteTicks > 0);

                var samples = store.Metrics.GetSegmentSamples();
                Assert.NotEmpty(samples);
                var s = samples[^1];
                Assert.True(s.HandoffPublishedUtcTicks > 0);
                Assert.True(s.DumpWorkerClaimedUtcTicks >= s.HandoffPublishedUtcTicks);
                Assert.True(s.WriteStartedUtcTicks >= s.DumpWorkerClaimedUtcTicks);
                // Gate hold must not absorb dump WriteAsync duration for this small case.
                var holdMs = store.Metrics.AppendGateHoldTicks * 1000.0 / Stopwatch.Frequency;
                var writeMs = store.Metrics.DumpWriteTicks * 1000.0 / Stopwatch.Frequency;
                Assert.True(holdMs < writeMs + 50, $"holdMs={holdMs} writeMs={writeMs}");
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
            return await PublishAsync(store, id, payload);
        }

        /// <summary>
        /// Publishes the given Message-ID and payload through stream PublishAsync.
        /// </summary>
        /// <param name="store">Store under test.</param>
        /// <param name="id">Hashed Message-ID.</param>
        /// <param name="payload">Article payload octets.</param>
        /// <returns>Async result for the helper.</returns>
        private static async Task<HotArticlePublishResult> PublishAsync(
            MemoryDumpSegmentStore store,
            HashedMessageId id,
            byte[] payload)
        {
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
            Path.Join(Path.GetTempPath(), "memdump-hf-" + label + "-" + Guid.NewGuid().ToString("N"));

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
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }
        }
    }
}
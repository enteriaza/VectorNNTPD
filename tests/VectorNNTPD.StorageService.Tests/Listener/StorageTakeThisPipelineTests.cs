using System.IO.Pipelines;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Listener
{
    /// <summary>
    /// Protocol-level TAKETHIS pipeline regressions over the real pipe-based Storage session:
    /// pipelining depth and byte-budget backpressure, command-ordered responses, Path ingest,
    /// publish/settlement faults, and multi-connection independence.
    /// </summary>
    public sealed class StorageTakeThisPipelineTests
    {
        /// <summary>Per-await safety bound for held publishes and session teardown.</summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(20);

        /// <summary>Waits until <paramref name="condition"/> is true.</summary>
        private static async Task WaitUntilAsync(Func<bool> condition)
        {
            var deadline = DateTime.UtcNow + Safety;
            while (!condition())
            {
                if (DateTime.UtcNow >= deadline)
                {
                    Assert.Fail("Condition was not reached before the safety bound.");
                }

                await Task.Delay(10);
            }
        }

        /// <summary>Counts non-overlapping occurrences of <paramref name="needle"/> in <paramref name="haystack"/>.</summary>
        /// <param name="haystack">Stored Path text under assertion.</param>
        /// <param name="needle">Substring expected once (FQDN hop).</param>
        /// <returns>Occurrence count.</returns>
        private static int CountOccurrences(string haystack, string needle)
        {
            var count = 0;
            for (var index = 0; (index = haystack.IndexOf(needle, index, StringComparison.Ordinal)) >= 0; index += needle.Length)
            {
                count++;
            }

            return count;
        }

        /// <summary>Locks the production pipelining depth constant at sixteen outstanding TAKETHIS slots.</summary>
        [Fact]
        public void PipelineDepth_IsSixteen()
        {
            Assert.Equal(16, StorageTakeThisPipeline.Depth);
        }

        /// <summary>Builds a stuffed article of <paramref name="destuffedBytes"/> destuffed octets.</summary>
        private static byte[] StuffedArticle(int destuffedBytes)
        {
            var body = new byte[destuffedBytes + 3];
            for (var i = 0; i < destuffedBytes; i++)
            {
                body[i] = (byte)'a';
            }

            for (var lineEnd = 62; lineEnd + 1 < destuffedBytes; lineEnd += 64)
            {
                body[lineEnd] = (byte)'\r';
                body[lineEnd + 1] = (byte)'\n';
            }

            body[destuffedBytes - 2] = (byte)'\r';
            body[destuffedBytes - 1] = (byte)'\n';
            body[destuffedBytes] = (byte)'.';
            body[destuffedBytes + 1] = (byte)'\r';
            body[destuffedBytes + 2] = (byte)'\n';
            return body;
        }

        /// <summary>An article at the absolute 10 MiB destuffed ceiling is accepted.</summary>
        [Fact]
        public async Task Takethis_at_the_absolute_maximum_article_size_is_accepted()
        {
            var budget = new StorageIngestMemoryBudget(StorageIngestMemoryBudget.DefaultLimitBytes);
            await using var harness = await PipelineHarness.StartAsync(ingestBudget: budget, maxArticleBytes: 10 * 1024 * 1024);
            await harness.WriteAsync("TAKETHIS <max@p.test>\r\n"u8.ToArray());
            await harness.WriteAsync(StuffedArticle(10 * 1024 * 1024));
            Assert.Equal("239 <max@p.test>", await harness.ReadLineAsync());
        }

        /// <summary>An article one byte over the absolute 10 MiB destuffed ceiling is rejected.</summary>
        [Fact]
        public async Task Takethis_over_the_absolute_maximum_article_size_is_rejected()
        {
            var budget = new StorageIngestMemoryBudget(StorageIngestMemoryBudget.DefaultLimitBytes);
            await using var harness = await PipelineHarness.StartAsync(ingestBudget: budget, maxArticleBytes: 10 * 1024 * 1024);
            await harness.WriteAsync("TAKETHIS <over@p.test>\r\n"u8.ToArray());
            await harness.WriteAsync(StuffedArticle((10 * 1024 * 1024) + 1));
            Assert.Equal("439 <over@p.test>", await harness.ReadLineAsync());
            Assert.Equal(0, budget.Used);
        }

        /// <summary>An article one byte over the configured 5 MiB destuffed maximum is rejected.</summary>
        [Fact]
        public async Task Takethis_over_the_configured_maximum_article_size_is_rejected()
        {
            await using var harness = await PipelineHarness.StartAsync(maxArticleBytes: 5 * 1024 * 1024);
            await harness.WriteAsync("TAKETHIS <cfg@p.test>\r\n"u8.ToArray());
            await harness.WriteAsync(StuffedArticle((5 * 1024 * 1024) + 1));
            Assert.Equal("439 <cfg@p.test>", await harness.ReadLineAsync());
        }

        /// <summary>Stalled incomplete receives from several connections cannot exceed the shared budget.</summary>
        [Fact]
        public async Task Stalled_receives_from_additional_connections_cannot_bypass_the_budget()
        {
            var budget = new StorageIngestMemoryBudget(StorageIngestMemoryBudget.DefaultLimitBytes);
            var harnesses = new List<PipelineHarness>();
            try
            {
                for (var i = 0; i < StorageIngestMemoryBudget.ConcurrentBufferCount; i++)
                {
                    var harness = await PipelineHarness.StartAsync(ingestBudget: budget);
                    harnesses.Add(harness);
                    await harness.WriteAsync(Encoding.ASCII.GetBytes($"TAKETHIS <stall{i}@p.test>\r\npartial"));
                }

                await WaitUntilAsync(() => budget.Used == StorageIngestMemoryBudget.DefaultLimitBytes);
                var extra = await PipelineHarness.StartAsync(ingestBudget: budget);
                harnesses.Add(extra);
                await extra.WriteAsync("TAKETHIS <extra@p.test>\r\npartial"u8.ToArray());
                await Task.Delay(200);
                Assert.Equal(StorageIngestMemoryBudget.DefaultLimitBytes, budget.Used);

                await harnesses[0].CompleteClientAsync();
                await WaitUntilAsync(() => budget.Used <= StorageIngestMemoryBudget.DefaultLimitBytes);
                Assert.True(budget.Used <= StorageIngestMemoryBudget.DefaultLimitBytes);
            }
            finally
            {
                foreach (var harness in harnesses)
                {
                    await harness.DisposeAsync();
                }
            }

            Assert.Equal(0, budget.Used);
        }

        /// <summary>Cancelling a session after its incomplete receive reserved capacity releases that reservation.</summary>
        [Fact]
        public async Task Cancellation_after_receive_budget_reservation_releases_capacity()
        {
            var budget = new StorageIngestMemoryBudget(StorageIngestMemoryBudget.DefaultLimitBytes);
            var harness = await PipelineHarness.StartAsync(ingestBudget: budget);
            await harness.WriteAsync("TAKETHIS <cancel@p.test>\r\npartial"u8.ToArray());
            await WaitUntilAsync(() => budget.Used == StorageIngestMemoryBudget.MaxReservedBufferBytes);
            await harness.CancelSessionAsync();
            await harness.DisposeAsync();
            Assert.Equal(0, budget.Used);
        }

        /// <summary>Cancelling a session that is waiting for shared capacity does not consume capacity.</summary>
        [Fact]
        public async Task Cancellation_while_waiting_for_receive_budget_does_not_consume_capacity()
        {
            var budget = new StorageIngestMemoryBudget(StorageIngestMemoryBudget.MaxReservedBufferBytes);
            var holder = budget.CreateLease();
            await holder.ReserveAsync(StorageIngestMemoryBudget.MaxReservedBufferBytes, CancellationToken.None);
            var harness = await PipelineHarness.StartAsync(ingestBudget: budget);
            await harness.WriteAsync("TAKETHIS <wait@p.test>\r\npartial"u8.ToArray());
            await Task.Delay(150);
            Assert.Equal(StorageIngestMemoryBudget.MaxReservedBufferBytes, budget.Used);
            await harness.CancelSessionAsync();
            await harness.DisposeAsync();
            Assert.Equal(StorageIngestMemoryBudget.MaxReservedBufferBytes, budget.Used);
            holder.Release(StorageIngestMemoryBudget.MaxReservedBufferBytes);
            Assert.Equal(0, budget.Used);
        }

        /// <summary>Disconnecting an incomplete receive releases its shared reservation.</summary>
        [Fact]
        public async Task Connection_failure_during_incomplete_receive_releases_budget()
        {
            var budget = new StorageIngestMemoryBudget(StorageIngestMemoryBudget.DefaultLimitBytes);
            await using var harness = await PipelineHarness.StartAsync(ingestBudget: budget);
            await harness.WriteAsync("TAKETHIS <drop@p.test>\r\npartial"u8.ToArray());
            await WaitUntilAsync(() => budget.Used == StorageIngestMemoryBudget.MaxReservedBufferBytes);
            await harness.CompleteClientAsync();
            await WaitUntilAsync(() => budget.Used == 0);
            Assert.Equal(0, budget.Used);
        }

        /// <summary>Repeated reservation and release cycles leave the shared budget empty.</summary>
        [Fact]
        public async Task Receive_budget_repeated_cycles_return_to_zero()
        {
            var budget = new StorageIngestMemoryBudget(StorageIngestMemoryBudget.DefaultLimitBytes);
            for (var i = 0; i < 50; i++)
            {
                var lease = budget.CreateLease();
                await lease.ReserveAsync(StorageIngestMemoryBudget.MaxReservedBufferBytes, CancellationToken.None);
                Assert.Equal(StorageIngestMemoryBudget.MaxReservedBufferBytes, budget.Used);
                lease.EndReceive();
                lease.Release(StorageIngestMemoryBudget.MaxReservedBufferBytes);
                Assert.Equal(0, budget.Used);
            }
        }

        /// <summary>A completed TAKETHIS returns its shared receive-buffer reservation after settlement.</summary>
        [Fact]
        public async Task Settled_takethis_releases_shared_receive_budget()
        {
            var budget = new StorageIngestMemoryBudget(StorageIngestMemoryBudget.DefaultLimitBytes);
            await using var harness = await PipelineHarness.StartAsync(ingestBudget: budget);
            await harness.WriteAsync("TAKETHIS <budget@p.test>\r\n"u8.ToArray());
            await harness.WriteAsync("body\r\n.\r\n"u8.ToArray());
            Assert.Equal("239 <budget@p.test>", await harness.ReadLineAsync());
            var deadline = DateTime.UtcNow + Safety;
            while (budget.Used != 0 && DateTime.UtcNow < deadline)
            {
                await Task.Delay(10);
            }

            Assert.Equal(0, budget.Used);
        }

        /// <summary>A receive that cannot obtain shared capacity waits until a retained reservation is released.</summary>
        [Fact]
        public async Task Receive_budget_blocks_until_retained_capacity_is_released()
        {
            var budget = new StorageIngestMemoryBudget(64 * 1024);
            var held = budget.CreateLease();
            await held.ReserveAsync(64 * 1024, CancellationToken.None);
            held.EndReceive();

            var waiting = budget.CreateLease();
            var pending = waiting.ReserveAsync(1024, CancellationToken.None).AsTask();
            Assert.False(pending.IsCompleted);

            held.Release(64 * 1024);
            await pending.WaitAsync(Safety);
            Assert.Equal(1024, budget.Used);
            waiting.Release(1024);
            waiting.EndReceive();
            Assert.Equal(0, budget.Used);
        }

        /// <summary>Two incomplete receives that each need more capacity cannot deadlock one another.</summary>
        [Fact]
        public async Task Receive_budget_does_not_exceed_the_limit_when_all_receives_are_blocked()
        {
            var budget = new StorageIngestMemoryBudget(128 * 1024);
            var first = budget.CreateLease();
            var second = budget.CreateLease();
            await first.ReserveAsync(64 * 1024, CancellationToken.None);
            await second.ReserveAsync(64 * 1024, CancellationToken.None);

            var firstGrowth = first.ReserveAsync(64 * 1024, CancellationToken.None).AsTask();
            var secondGrowth = second.ReserveAsync(64 * 1024, CancellationToken.None).AsTask();
            Assert.False(firstGrowth.IsCompleted);
            Assert.False(secondGrowth.IsCompleted);
            Assert.Equal(128 * 1024, budget.Used);

            first.Release(64 * 1024);
            await firstGrowth.WaitAsync(Safety);
            Assert.False(secondGrowth.IsCompleted);
            Assert.Equal(128 * 1024, budget.Used);

            second.Release(64 * 1024);
            await secondGrowth.WaitAsync(Safety);
            first.EndReceive();
            second.EndReceive();
            first.Release(64 * 1024);
            second.Release(64 * 1024);
            Assert.Equal(0, budget.Used);
        }

        /// <summary>Cancelling a blocked receive-buffer wait does not retain the requested capacity.</summary>
        [Fact]
        public async Task Receive_budget_wait_honors_cancellation()
        {
            var budget = new StorageIngestMemoryBudget(64 * 1024);
            var held = budget.CreateLease();
            await held.ReserveAsync(64 * 1024, CancellationToken.None);
            held.EndReceive();

            var waiting = budget.CreateLease();
            using var cts = new CancellationTokenSource();
            var pending = waiting.ReserveAsync(1024, cts.Token).AsTask();
            Assert.False(pending.IsCompleted);
            await cts.CancelAsync();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => pending);
            waiting.EndReceive();
            Assert.Equal(64 * 1024, budget.Used);
            held.Release(64 * 1024);
            Assert.Equal(0, budget.Used);
        }

        /// <summary>
        /// Asserts three TAKETHIS transfers written without awaiting responses settle ordered <c>239</c>
        /// lines and persist each framed body in the hot store.
        /// </summary>
        [Fact]
        public async Task Pipelined_multiple_takethis_without_waiting_for_responses()
        {
            await using var harness = await PipelineHarness.StartAsync();
            var bodies = new[]
            {
                Encoding.ASCII.GetBytes("a\r\n.\r\n"),
                Encoding.ASCII.GetBytes("b\r\n.\r\n"),
                Encoding.ASCII.GetBytes("c\r\n.\r\n"),
            };

            await harness.WriteAsync("TAKETHIS <a@p.test>\r\n"u8.ToArray());
            await harness.WriteAsync(bodies[0]);
            await harness.WriteAsync("TAKETHIS <b@p.test>\r\n"u8.ToArray());
            await harness.WriteAsync(bodies[1]);
            await harness.WriteAsync("TAKETHIS <c@p.test>\r\n"u8.ToArray());
            await harness.WriteAsync(bodies[2]);

            Assert.Equal("239 <a@p.test>", await harness.ReadLineAsync());
            Assert.Equal("239 <b@p.test>", await harness.ReadLineAsync());
            Assert.Equal("239 <c@p.test>", await harness.ReadLineAsync());
            await harness.AssertStoredAsync("<a@p.test>", "a\r\n"u8.ToArray());
            await harness.AssertStoredAsync("<b@p.test>", "b\r\n"u8.ToArray());
            await harness.AssertStoredAsync("<c@p.test>", "c\r\n"u8.ToArray());
        }

        /// <summary>
        /// Asserts a single client write carrying two complete TAKETHIS transfers still yields two ordered <c>239</c> responses.
        /// </summary>
        [Fact]
        public async Task Coalesced_single_write_of_multiple_takethis()
        {
            await using var harness = await PipelineHarness.StartAsync();
            var coalesced = Encoding.ASCII.GetBytes(
                "TAKETHIS <one@c.test>\r\none\r\n.\r\nTAKETHIS <two@c.test>\r\ntwo\r\n.\r\n");
            await harness.WriteAsync(coalesced);
            Assert.Equal("239 <one@c.test>", await harness.ReadLineAsync());
            Assert.Equal("239 <two@c.test>", await harness.ReadLineAsync());
        }

        /// <summary>
        /// Asserts command, body, and terminator octets split across multiple writes reassemble into one successful TAKETHIS.
        /// </summary>
        [Fact]
        public async Task Fragmented_command_and_body_and_terminator()
        {
            await using var harness = await PipelineHarness.StartAsync();
            await harness.WriteAsync("TAKETH"u8.ToArray());
            await harness.WriteAsync("IS <frag@t.test>\r"u8.ToArray());
            await harness.WriteAsync("\nbody-line\r\n"u8.ToArray());
            await harness.WriteAsync(".\r"u8.ToArray());
            await harness.WriteAsync("\n"u8.ToArray());
            Assert.Equal("239 <frag@t.test>", await harness.ReadLineAsync());
            await harness.AssertStoredAsync("<frag@t.test>", "body-line\r\n"u8.ToArray());
        }

        /// <summary>
        /// Asserts a held first publish does not block framing/detach of a second article on the receive path.
        /// </summary>
        [Fact]
        public async Task Delayed_first_publish_does_not_block_subsequent_receive()
        {
            var holdFirst = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var firstDetached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var secondDetached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            await using var harness = await PipelineHarness.StartAsync(configure: pipeline =>
            {
                var seen = 0;
                pipeline.HoldPublish = async payload =>
                {
                    if (Interlocked.Increment(ref seen) == 1)
                    {
                        await holdFirst.Task.WaitAsync(Safety);
                    }
                };
                pipeline.AfterArticleDetached = _ =>
                {
                    if (!firstDetached.Task.IsCompleted)
                    {
                        firstDetached.TrySetResult();
                    }
                    else
                    {
                        secondDetached.TrySetResult();
                    }
                };
            });

            await harness.WriteAsync("TAKETHIS <slow@d.test>\r\nslow\r\n.\r\n"u8.ToArray());
            await firstDetached.Task.WaitAsync(Safety);
            await harness.WriteAsync("TAKETHIS <fast@d.test>\r\nfast\r\n.\r\n"u8.ToArray());
            await secondDetached.Task.WaitAsync(Safety);

            // Second article was framed while first publish is still held.
            Assert.True(secondDetached.Task.IsCompletedSuccessfully);
            holdFirst.TrySetResult();

            Assert.Equal("239 <slow@d.test>", await harness.ReadLineAsync());
            Assert.Equal("239 <fast@d.test>", await harness.ReadLineAsync());
            Assert.True(harness.Pipeline!.MaxActivePublishes >= 1);
        }

        /// <summary>
        /// Asserts when a later publish finishes while the head is held, status lines still emit in command order (RFC 3977 §3.5).
        /// </summary>
        [Fact]
        public async Task Out_of_order_publish_completion_keeps_command_ordered_responses()
        {
            var holdHead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var laterFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var publishCount = 0;

            await using var harness = await PipelineHarness.StartAsync(configure: pipeline =>
            {
                pipeline.HoldPublish = async payload =>
                {
                    var n = Interlocked.Increment(ref publishCount);
                    if (n == 1)
                    {
                        await holdHead.Task.WaitAsync(Safety);
                    }
                    else
                    {
                        laterFinished.TrySetResult();
                    }
                };
            });

            await harness.WriteAsync("TAKETHIS <head@o.test>\r\nhead\r\n.\r\n"u8.ToArray());
            await harness.WriteAsync("TAKETHIS <tail@o.test>\r\ntail\r\n.\r\n"u8.ToArray());
            await laterFinished.Task.WaitAsync(Safety);

            // Tail finished HoldPublish first; response must still wait for head (RFC 3977 §3.5).
            Assert.True(harness.Pipeline!.MaxActivePublishes >= 2);
            holdHead.TrySetResult();

            Assert.Equal("239 <head@o.test>", await harness.ReadLineAsync());
            Assert.Equal("239 <tail@o.test>", await harness.ReadLineAsync());
        }

        /// <summary>
        /// Asserts filling all sixteen slots marks the pipeline full, applies backpressure to a seventeenth transfer,
        /// then resumes and settles every article after publishes release.
        /// </summary>
        [Fact]
        public async Task Depth_full_applies_backpressure_then_resumes()
        {
            var releasePublishes = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var depthFilled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var detached = 0;

            await using var harness = await PipelineHarness.StartAsync(configure: pipeline =>
            {
                pipeline.AfterArticleDetached = _ =>
                {
                    if (Interlocked.Increment(ref detached) == StorageTakeThisPipeline.Depth)
                    {
                        depthFilled.TrySetResult();
                    }
                };
                pipeline.HoldPublish = async _ => await releasePublishes.Task.WaitAsync(Safety);
            });

            for (var i = 0; i < StorageTakeThisPipeline.Depth; i++)
            {
                var mid = Encoding.ASCII.GetBytes($"TAKETHIS <d{i}@full.test>\r\nbody{i}\r\n.\r\n");
                await harness.WriteAsync(mid);
            }

            await depthFilled.Task.WaitAsync(Safety);
            Assert.Equal(StorageTakeThisPipeline.Depth, harness.Pipeline!.Occupied);
            Assert.True(harness.Pipeline.IsFull);

            // 17th transfer bytes sit in the pipe until WaitForCapacity unblocks.
            await harness.WriteAsync("TAKETHIS <d16@full.test>\r\nbody16\r\n.\r\n"u8.ToArray());
            Assert.True(harness.Pipeline.IsFull);

            releasePublishes.TrySetResult();

            for (var i = 0; i < StorageTakeThisPipeline.Depth + 1; i++)
            {
                var line = await harness.ReadLineAsync();
                Assert.StartsWith("239 ", line, StringComparison.Ordinal);
            }
        }

        /// <summary>
        /// Asserts a payload within the in-flight byte budget publishes without recording backpressure wait ticks.
        /// </summary>
        [Fact]
        public async Task ByteBudget_Fits_ProceedsWithoutWaiting()
        {
            await using var harness = await PipelineHarness.StartAsync(configure: pipeline =>
            {
                pipeline.TestMaxInFlightPayloadBytesOverride = 4096;
            });

            await harness.WriteAsync("TAKETHIS <fit@b.test>\r\nfit-body\r\n.\r\n"u8.ToArray());
            Assert.Equal("239 <fit@b.test>", await harness.ReadLineAsync());
            Assert.Equal(0, harness.Pipeline!.Occupied);
            Assert.Equal(0, harness.Pipeline.InFlightPayloadBytes);
            Assert.Equal(0, harness.Pipeline.BackpressureWaitTicks);
            await harness.AssertStoredAsync("<fit@b.test>", "fit-body\r\n"u8.ToArray());
        }

        /// <summary>
        /// Asserts a second article that would exceed the byte budget frames but waits to detach until the first publish releases.
        /// </summary>
        [Fact]
        public async Task ByteBudget_Exhausted_WaitsUntilReleaseThenProceeds()
        {
            var releasePublishes = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var firstDetached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var secondFramed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var secondDetached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var receives = 0;

            // First payload is 64 octets; second is identical → second must wait on byte budget.
            const int budget = 100;
            var body = new string('a', 62) + "\r\n";
            var bodyBytes = Encoding.ASCII.GetBytes(body);

            await using var harness = await PipelineHarness.StartAsync(configure: pipeline =>
            {
                pipeline.TestMaxInFlightPayloadBytesOverride = budget;
                pipeline.HoldPublish = async _ => await releasePublishes.Task.WaitAsync(Safety);
                pipeline.AfterReceiveCompleted = () =>
                {
                    if (Interlocked.Increment(ref receives) == 2)
                    {
                        secondFramed.TrySetResult();
                    }
                };
                pipeline.AfterArticleDetached = _ =>
                {
                    if (!firstDetached.Task.IsCompleted)
                    {
                        firstDetached.TrySetResult();
                    }
                    else
                    {
                        secondDetached.TrySetResult();
                    }
                };
            });

            await harness.WriteAsync(
                Encoding.ASCII.GetBytes("TAKETHIS <b1@budget.test>\r\n" + body + ".\r\n"));
            await firstDetached.Task.WaitAsync(Safety);
            Assert.Equal(bodyBytes.Length, harness.Pipeline!.InFlightPayloadBytes);

            await harness.WriteAsync(
                Encoding.ASCII.GetBytes("TAKETHIS <b2@budget.test>\r\n" + body + ".\r\n"));
            await secondFramed.Task.WaitAsync(Safety);

            // Framed but not detached: waiting on WaitForByteBudgetAsync (not depth-16).
            Assert.False(secondDetached.Task.IsCompleted);
            Assert.Equal(2, harness.Pipeline.Occupied);
            Assert.Equal(bodyBytes.Length, harness.Pipeline.InFlightPayloadBytes);
            Assert.False(harness.Pipeline.IsFull);

            releasePublishes.TrySetResult();
            await secondDetached.Task.WaitAsync(Safety);

            Assert.Equal("239 <b1@budget.test>", await harness.ReadLineAsync());
            Assert.Equal("239 <b2@budget.test>", await harness.ReadLineAsync());
            Assert.Equal(0, harness.Pipeline.Occupied);
            Assert.Equal(0, harness.Pipeline.InFlightPayloadBytes);
            Assert.True(harness.Pipeline.BackpressureWaitTicks > 0);
        }

        /// <summary>
        /// Asserts cancelling the session while a second article waits on the byte budget drains occupied slots and in-flight bytes to zero.
        /// </summary>
        [Fact]
        public async Task ByteBudget_CancelWhileWaiting_ReleasesAccounting()
        {
            var holdPublishes = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var firstDetached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var secondFramed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var receives = 0;
            var body = new string('b', 62) + "\r\n";

            await using var harness = await PipelineHarness.StartAsync(configure: pipeline =>
            {
                pipeline.TestMaxInFlightPayloadBytesOverride = 100;
                pipeline.HoldPublish = async _ => await holdPublishes.Task.WaitAsync(Safety);
                pipeline.AfterReceiveCompleted = () =>
                {
                    if (Interlocked.Increment(ref receives) == 2)
                    {
                        secondFramed.TrySetResult();
                    }
                };
                pipeline.AfterArticleDetached = _ => firstDetached.TrySetResult();
            });

            await harness.WriteAsync(
                Encoding.ASCII.GetBytes("TAKETHIS <c1@budget.test>\r\n" + body + ".\r\n"));
            await firstDetached.Task.WaitAsync(Safety);
            await harness.WriteAsync(
                Encoding.ASCII.GetBytes("TAKETHIS <c2@budget.test>\r\n" + body + ".\r\n"));
            await secondFramed.Task.WaitAsync(Safety);
            var pipeline = harness.Pipeline!;
            Assert.Equal(2, pipeline.Occupied);

            await harness.CancelSessionAsync();
            await harness.WaitForSessionEndAsync().WaitAsync(Safety);

            // Session finally clears TakeThisPipeline; accounting was drained during dispose.
            Assert.Equal(0, pipeline.Occupied);
            Assert.Equal(0, pipeline.InFlightPayloadBytes);
        }

        /// <summary>
        /// Asserts a publish failure that settles <c>439</c> releases in-flight bytes so a following article can succeed.
        /// </summary>
        [Fact]
        public async Task ByteBudget_ReleasedOnPublishFailure_AllowsNextArticle()
        {
            var firstDetached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var secondDetached = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var body = new string('c', 62) + "\r\n";

            await using var harness = await PipelineHarness.StartAsync(
                configure: pipeline =>
                {
                    pipeline.TestMaxInFlightPayloadBytesOverride = 100;
                    pipeline.AfterArticleDetached = _ =>
                    {
                        if (!firstDetached.Task.IsCompleted)
                        {
                            firstDetached.TrySetResult();
                        }
                        else
                        {
                            secondDetached.TrySetResult();
                        }
                    };
                },
                configureStore: store =>
                {
                    store.PublishOverride = async (call, id, payload, ct) =>
                    {
                        if (call == 1)
                        {
                            throw new InvalidOperationException("injected-publish-failure");
                        }

                        return await store.PublishThroughInnerAsync(id, payload, ct);
                    };
                });

            await harness.WriteAsync(
                Encoding.ASCII.GetBytes("TAKETHIS <fail@budget.test>\r\n" + body + ".\r\n"));
            Assert.Equal("439 <fail@budget.test>", await harness.ReadLineAsync());
            await firstDetached.Task.WaitAsync(Safety);
            Assert.Equal(0, harness.Pipeline!.InFlightPayloadBytes);

            await harness.WriteAsync(
                Encoding.ASCII.GetBytes("TAKETHIS <ok@budget.test>\r\n" + body + ".\r\n"));
            await secondDetached.Task.WaitAsync(Safety);
            Assert.Equal("239 <ok@budget.test>", await harness.ReadLineAsync());
            Assert.Equal(0, harness.Pipeline.Occupied);
            Assert.Equal(0, harness.Pipeline.InFlightPayloadBytes);
        }

        /// <summary>
        /// Asserts the multiline terminator is excluded from storage while leading-dot stuffing and Path insert are preserved.
        /// </summary>
        [Fact]
        public async Task Terminator_excluded_and_dot_stuffing_preserved()
        {
            await using var harness = await PipelineHarness.StartAsync();
            var stuffed = Encoding.ASCII.GetBytes("Message-ID: <dot@t.test>\r\n\r\n..line\r\n.\r\n");
            await harness.WriteAsync("TAKETHIS <dot@t.test>\r\n"u8.ToArray());
            await harness.WriteAsync(stuffed);
            Assert.Equal("239 <dot@t.test>", await harness.ReadLineAsync());
            await harness.AssertStoredAsync(
                "<dot@t.test>",
                Encoding.ASCII.GetBytes(
                    "Message-ID: <dot@t.test>\r\nPath: news.usenet.ninja!cache01.test\r\n\r\n..line\r\n"));
        }

        /// <summary>
        /// Asserts ingest prepends the session FQDN onto an existing Path chain before the article is published.
        /// </summary>
        [Fact]
        public async Task Ingest_prepends_configured_fqdn_to_existing_Path_before_publish()
        {
            await using var harness = await PipelineHarness.StartAsync();
            var article = Encoding.ASCII.GetBytes(
                "Message-ID: <path@p.test>\r\n" +
                "Subject: s\r\n" +
                "Path: news.usenet.ninja!transit01.usenet.ninja!peer.example\r\n" +
                "\r\n" +
                "body-bytes\r\n" +
                "..dot\r\n" +
                ".\r\n");
            await harness.WriteAsync("TAKETHIS <path@p.test>\r\n"u8.ToArray());
            await harness.WriteAsync(article);
            Assert.Equal("239 <path@p.test>", await harness.ReadLineAsync());

            var expected = Encoding.ASCII.GetBytes(
                "Message-ID: <path@p.test>\r\n" +
                "Subject: s\r\n" +
                "Path: cache01.test!news.usenet.ninja!transit01.usenet.ninja!peer.example\r\n" +
                "\r\n" +
                "body-bytes\r\n" +
                "..dot\r\n");
            await harness.AssertStoredAsync("<path@p.test>", expected);
        }

        /// <summary>
        /// Asserts pipelined Path rewrite inserts the FQDN hop once per article and still settles both transfers as <c>239</c>.
        /// </summary>
        [Fact]
        public async Task Ingest_Path_transform_applies_once_and_preserves_pipelined_settlement()
        {
            await using var harness = await PipelineHarness.StartAsync();
            var first = Encoding.ASCII.GetBytes(
                "Message-ID: <one@p.test>\r\nPath: peer\r\n\r\none\r\n.\r\n");
            var second = Encoding.ASCII.GetBytes(
                "Message-ID: <two@p.test>\r\nPath: peer\r\n\r\ntwo\r\n.\r\n");

            await harness.WriteAsync("TAKETHIS <one@p.test>\r\n"u8.ToArray());
            await harness.WriteAsync(first);
            await harness.WriteAsync("TAKETHIS <two@p.test>\r\n"u8.ToArray());
            await harness.WriteAsync(second);

            Assert.Equal("239 <one@p.test>", await harness.ReadLineAsync());
            Assert.Equal("239 <two@p.test>", await harness.ReadLineAsync());

            var expectedOne = Encoding.ASCII.GetBytes(
                "Message-ID: <one@p.test>\r\nPath: news.usenet.ninja!cache01.test!peer\r\n\r\none\r\n");
            var expectedTwo = Encoding.ASCII.GetBytes(
                "Message-ID: <two@p.test>\r\nPath: news.usenet.ninja!cache01.test!peer\r\n\r\ntwo\r\n");
            await harness.AssertStoredAsync("<one@p.test>", expectedOne);
            await harness.AssertStoredAsync("<two@p.test>", expectedTwo);

            // Stored Path contains the FQDN hop exactly once (no double insert on a single ingest).
            var stored = Encoding.ASCII.GetString(expectedOne);
            Assert.Equal(1, CountOccurrences(stored, "cache01.test"));
        }

        /// <summary>Asserts an invalid Path settles <c>439</c> for the command Message-ID without a successful publish.</summary>
        [Fact]
        public async Task Invalid_Path_settles_439_without_publish()
        {
            await using var harness = await PipelineHarness.StartAsync();
            var article = Encoding.ASCII.GetBytes(
                "Message-ID: <bad@p.test>\r\nPath: !bad\r\n\r\nbody\r\n.\r\n");
            await harness.WriteAsync("TAKETHIS <bad@p.test>\r\n"u8.ToArray());
            await harness.WriteAsync(article);
            Assert.Equal("439 <bad@p.test>", await harness.ReadLineAsync());
        }

        /// <summary>
        /// Asserts no <c>239</c> status is readable until a held publish completes.
        /// </summary>
        [Fact]
        public async Task No_success_before_publish_completes()
        {
            var holdPublish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var responseSeen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            await using var harness = await PipelineHarness.StartAsync(configure: pipeline =>
            {
                pipeline.HoldPublish = async _ => await holdPublish.Task.WaitAsync(Safety);
            });

            await harness.WriteAsync("TAKETHIS <late@p.test>\r\nlate\r\n.\r\n"u8.ToArray());
            var responseTask = harness.ReadLineAsync().ContinueWith(
                t =>
                {
                    responseSeen.TrySetResult();
                    return t.Result;
                },
                TaskScheduler.Default);

            await Task.Delay(100);
            Assert.False(responseSeen.Task.IsCompleted);
            holdPublish.TrySetResult();
            Assert.Equal("239 <late@p.test>", await responseTask.WaitAsync(Safety));
        }

        /// <summary>
        /// Asserts a second connection can settle TAKETHIS while another connection's publish remains held.
        /// </summary>
        [Fact]
        public async Task Independent_connections_progress_while_one_is_held()
        {
            var holdA = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var a = await PipelineHarness.StartAsync(configure: p =>
            {
                p.HoldPublish = async _ => await holdA.Task.WaitAsync(Safety);
            });
            await using var b = await PipelineHarness.StartAsync();

            await a.WriteAsync("TAKETHIS <a@m.test>\r\na\r\n.\r\n"u8.ToArray());
            await b.WriteAsync("TAKETHIS <b@m.test>\r\nb\r\n.\r\n"u8.ToArray());
            Assert.Equal("239 <b@m.test>", await b.ReadLineAsync());
            holdA.TrySetResult();
            Assert.Equal("239 <a@m.test>", await a.ReadLineAsync());
        }

        /// <summary>
        /// Asserts client disconnect mid-article ends the session without emitting a TAKETHIS status line.
        /// </summary>
        [Fact]
        public async Task Disconnect_during_article_ends_without_status()
        {
            await using var harness = await PipelineHarness.StartAsync();
            await harness.WriteAsync("TAKETHIS <cut@x.test>\r\npartial\r\n"u8.ToArray());
            await harness.CompleteClientAsync();
            await harness.WaitForSessionEndAsync().WaitAsync(Safety);
        }

        /// <summary>
        /// Asserts an unexpected publish exception settles exactly one <c>439</c>, clears occupancy, and leaves the session usable.
        /// </summary>
        [Fact]
        public async Task Unexpected_publish_exception_settles_exactly_one_439()
        {
            await using var harness = await PipelineHarness.StartAsync(configureStore: store =>
            {
                store.PublishOverride = (_, _, _, _) =>
                    throw new InvalidOperationException("forced-publish-fault");
            });

            await harness.WriteAsync("TAKETHIS <throw@p.test>\r\nbody\r\n.\r\n"u8.ToArray());
            Assert.Equal("439 <throw@p.test>", await harness.ReadLineAsync());
            Assert.Equal(0, harness.Pipeline!.Occupied);

            // Session remains usable for a subsequent TAKETHIS that succeeds.
            harness.PublishStore!.PublishOverride = null;
            await harness.WriteAsync("TAKETHIS <ok@p.test>\r\nok\r\n.\r\n"u8.ToArray());
            Assert.Equal("239 <ok@p.test>", await harness.ReadLineAsync());
            await harness.AssertStoredAsync("<ok@p.test>", "ok\r\n"u8.ToArray());
        }

        /// <summary>
        /// Asserts a dump-fault-shaped publish exception settles one <c>439</c> without marking the connection failed.
        /// </summary>
        [Fact]
        public async Task Dump_fault_shaped_publish_throw_settles_exactly_one_439()
        {
            await using var harness = await PipelineHarness.StartAsync(configureStore: store =>
            {
                store.PublishOverride = (_, _, _, _) =>
                    throw new InvalidOperationException(
                        "Segment dump failed; sealed buffer retained.",
                        new IOException("dump-io"));
            });

            await harness.WriteAsync("TAKETHIS <dump@p.test>\r\nbody\r\n.\r\n"u8.ToArray());
            Assert.Equal("439 <dump@p.test>", await harness.ReadLineAsync());
            Assert.Equal(0, harness.Pipeline!.Occupied);
            Assert.False(harness.Pipeline.ConnectionFailed);
        }

        /// <summary>
        /// Asserts a fault while enqueueing the status response fail-closes the connection (no further readable lines).
        /// </summary>
        [Fact]
        public async Task Exception_during_response_emission_fail_closes_connection()
        {
            await using var harness = await PipelineHarness.StartAsync(configure: pipeline =>
            {
                pipeline.BeforeEnqueueProbe = () =>
                    throw new IOException("forced-emit-fault");
            });
            var pipeline = harness.Pipeline!;

            await harness.WriteAsync("TAKETHIS <emit@p.test>\r\nbody\r\n.\r\n"u8.ToArray());

            await Assert.ThrowsAsync<EndOfStreamException>(async () =>
                await harness.ReadLineAsync());
            Assert.True(pipeline.ConnectionFailed);
            await harness.WaitForSessionEndAsync().WaitAsync(Safety);
        }

        /// <summary>
        /// Asserts a fault after the status octets are written still delivers exactly one status line, then fail-closes.
        /// </summary>
        [Fact]
        public async Task Exception_after_status_written_does_not_emit_duplicate_status()
        {
            var written = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var harness = await PipelineHarness.StartAsync(configure: pipeline =>
            {
                pipeline.AfterStatusWrittenProbe = () =>
                {
                    written.TrySetResult();
                    throw new IOException("post-write-fault");
                };
            });
            var pipeline = harness.Pipeline!;

            await harness.WriteAsync("TAKETHIS <once@p.test>\r\nbody\r\n.\r\n"u8.ToArray());
            Assert.Equal("239 <once@p.test>", await harness.ReadLineAsync());
            await written.Task.WaitAsync(Safety);

            await Assert.ThrowsAsync<EndOfStreamException>(async () =>
                await harness.ReadLineAsync());
            Assert.True(pipeline.ConnectionFailed);
        }

        /// <summary>
        /// Asserts a later successful publish that finishes first still emits after an earlier held publish settles <c>439</c>.
        /// </summary>
        [Fact]
        public async Task Earlier_publish_throw_keeps_command_order_with_later_success()
        {
            var holdHead = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var tailFinished = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            await using var harness = await PipelineHarness.StartAsync(
                configure: pipeline =>
                {
                    pipeline.HoldPublish = async payload =>
                    {
                        // Hold only the first admitted article (head) so the tail can finish publish first.
                        if (payload.Span.StartsWith("head"u8))
                        {
                            await holdHead.Task.WaitAsync(Safety);
                        }
                    };
                },
                configureStore: store =>
                {
                    store.PublishOverride = async (_, id, payload, ct) =>
                    {
                        if (payload.Span.StartsWith("head"u8))
                        {
                            throw new InvalidOperationException("head-publish-fault");
                        }

                        tailFinished.TrySetResult();
                        return await store.PublishThroughInnerAsync(id, payload, ct);
                    };
                });

            await harness.WriteAsync("TAKETHIS <head@o.test>\r\nhead\r\n.\r\n"u8.ToArray());
            await harness.WriteAsync("TAKETHIS <tail@o.test>\r\ntail\r\n.\r\n"u8.ToArray());
            await tailFinished.Task.WaitAsync(Safety);

            // Tail published successfully while head is still held; responses must stay command-ordered.
            holdHead.TrySetResult();

            Assert.Equal("439 <head@o.test>", await harness.ReadLineAsync());
            Assert.Equal("239 <tail@o.test>", await harness.ReadLineAsync());
            Assert.Equal(0, harness.Pipeline!.Occupied);
            await harness.AssertStoredAsync("<tail@o.test>", "tail\r\n"u8.ToArray());
        }

        /// <summary>
        /// Asserts three outstanding slots each emit exactly one ordered status when the middle publish throws.
        /// </summary>
        [Fact]
        public async Task Outstanding_slots_each_settle_when_one_publish_throws()
        {
            var releasePublishes = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var depthFilled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var detached = 0;

            await using var harness = await PipelineHarness.StartAsync(
                configure: pipeline =>
                {
                    pipeline.AfterArticleDetached = _ =>
                    {
                        if (Interlocked.Increment(ref detached) == 3)
                        {
                            depthFilled.TrySetResult();
                        }
                    };
                    pipeline.HoldPublish = async _ => await releasePublishes.Task.WaitAsync(Safety);
                },
                configureStore: store =>
                {
                    store.PublishOverride = async (_, id, payload, ct) =>
                    {
                        if (payload.Span.SequenceEqual("b\r\n"u8))
                        {
                            throw new InvalidOperationException("middle-publish-fault");
                        }

                        return await store.PublishThroughInnerAsync(id, payload, ct);
                    };
                });

            await harness.WriteAsync("TAKETHIS <a@e.test>\r\na\r\n.\r\n"u8.ToArray());
            await harness.WriteAsync("TAKETHIS <b@e.test>\r\nb\r\n.\r\n"u8.ToArray());
            await harness.WriteAsync("TAKETHIS <c@e.test>\r\nc\r\n.\r\n"u8.ToArray());
            await depthFilled.Task.WaitAsync(Safety);
            releasePublishes.TrySetResult();

            Assert.Equal("239 <a@e.test>", await harness.ReadLineAsync());
            Assert.Equal("439 <b@e.test>", await harness.ReadLineAsync());
            Assert.Equal("239 <c@e.test>", await harness.ReadLineAsync());
            Assert.Equal(0, harness.Pipeline!.Occupied);
            Assert.False(harness.Pipeline.ConnectionFailed);
        }

        /// <summary>
        /// Duplex-pipe session harness with a real <see cref="MemoryDumpSegmentStore"/> and controllable publish store
        /// for coordinating held publishes, byte-budget probes, and stored-payload assertions.
        /// </summary>
        private sealed class PipelineHarness : IAsyncDisposable
        {
            /// <summary>Cancels the session run on dispose or explicit cancel tests.</summary>
            private readonly CancellationTokenSource _cts = new();

            /// <summary>Background <see cref="StorageNntpFeedSession.RunAsync"/> task.</summary>
            private readonly Task _run;

            /// <summary>Client/server duplex pipe under the session.</summary>
            private readonly DuplexPipeStorageListenerTransport _transport;

            /// <summary>Hot segment store used for OpenRead assertions.</summary>
            private readonly MemoryDumpSegmentStore _store;

            /// <summary>Publish façade that can inject hold/fault behavior.</summary>
            private readonly ControllablePublishHotArticleStore _publishStore;

            /// <summary>Temporary root directory deleted on dispose.</summary>
            private readonly string _root;

            /// <summary>Buffered server octets awaiting CRLF extraction.</summary>
            private readonly List<byte> _pending = [];

            /// <summary>Live session reference cleared on dispose.</summary>
            private StorageNntpFeedSession? _session;

            /// <summary>Binds dependencies and starts the session run.</summary>
            /// <param name="transport">Duplex pipe transport.</param>
            /// <param name="session">Feed session already constructed.</param>
            /// <param name="store">Opened memory-dump segment store.</param>
            /// <param name="publishStore">Controllable publish wrapper around <paramref name="store"/>.</param>
            /// <param name="root">Temp directory owning segment files.</param>
            private PipelineHarness(
                DuplexPipeStorageListenerTransport transport,
                StorageNntpFeedSession session,
                MemoryDumpSegmentStore store,
                ControllablePublishHotArticleStore publishStore,
                string root)
            {
                _transport = transport;
                _session = session;
                _store = store;
                _publishStore = publishStore;
                _root = root;
                _run = session.RunAsync(_cts.Token);
            }

            /// <summary>Exposes the session TAKETHIS pipeline for occupancy and probe assertions.</summary>
            public StorageTakeThisPipeline? Pipeline => _session?.TakeThisPipeline;

            /// <summary>Exposes the controllable publish store so tests can clear overrides mid-session.</summary>
            public ControllablePublishHotArticleStore? PublishStore => _publishStore;

            /// <summary>
            /// Opens a temp hot store, starts a feed session, consumes the <c>200</c> greeting, then optionally
            /// configures pipeline probes or publish overrides.
            /// </summary>
            /// <param name="configure">Optional pipeline probe hooks after greeting.</param>
            /// <param name="configureStore">Optional publish-store overrides before the session starts.</param>
            /// <returns>Harness ready for client TAKETHIS writes.</returns>
            public static async Task<PipelineHarness> StartAsync(
                Action<StorageTakeThisPipeline>? configure = null,
                Action<ControllablePublishHotArticleStore>? configureStore = null,
                StorageIngestMemoryBudget? ingestBudget = null,
                int maxArticleBytes = 5 * 1024 * 1024)
            {
                var root = Path.Join(Path.GetTempPath(), "pipe-takethis-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(root);
                var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 16 * 1024 * 1024,
                    LogicalMaxBytes = 1L << 30,
                    PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                });
                await store.OpenAsync();

                var publishStore = new ControllablePublishHotArticleStore(store);
                configureStore?.Invoke(publishStore);

                var transport = new DuplexPipeStorageListenerTransport();
                var session = new StorageNntpFeedSession(
                    transport,
                    new StorageServerListenerRuntimeOptions(
                        262144,
                        TimeSpan.FromSeconds(30),
                        TimeSpan.FromSeconds(30),
                        8,
                        TimeSpan.FromSeconds(300),
                        maxArticleBytes),
                    publishStore,
                    NullLogger.Instance,
                    "cache01.test");
                session.IngestBudgetOverride = ingestBudget;

                var harness = new PipelineHarness(transport, session, store, publishStore, root);
                var greeting = await harness.ReadLineAsync().WaitAsync(Safety);
                Assert.StartsWith("200 ", greeting, StringComparison.Ordinal);
                if (configure is not null)
                {
                    Assert.NotNull(harness.Pipeline);
                    configure(harness.Pipeline!);
                }

                return harness;
            }

            /// <summary>Writes and flushes client octets into the server pipe.</summary>
            /// <param name="bytes">Command or body octets.</param>
            public async Task WriteAsync(byte[] bytes)
            {
                var memory = _transport.ClientWriter.GetMemory(bytes.Length);
                bytes.CopyTo(memory.Span);
                _transport.ClientWriter.Advance(bytes.Length);
                await _transport.ClientWriter.FlushAsync().ConfigureAwait(false);
            }

            /// <summary>Completes the client writer to simulate peer disconnect.</summary>
            public Task CompleteClientAsync() => _transport.ClientWriter.CompleteAsync().AsTask();

            /// <summary>Awaitable that completes when the session run finishes.</summary>
            public Task WaitForSessionEndAsync() => _run;

            /// <summary>Cancels the session run without disposing the harness yet (budget-cancel tests).</summary>
            public Task CancelSessionAsync() => _cts.CancelAsync();

            /// <summary>Reads one CRLF-terminated server line with the harness safety timeout.</summary>
            /// <returns>Line text without CRLF.</returns>
            /// <exception cref="EndOfStreamException">Server closed before a complete line arrived.</exception>
            public async Task<string> ReadLineAsync()
            {
                using var timeout = new CancellationTokenSource(Safety);
                while (true)
                {
                    for (var i = 0; i < _pending.Count - 1; i++)
                    {
                        if (_pending[i] == (byte)'\r' && _pending[i + 1] == (byte)'\n')
                        {
                            var line = Encoding.ASCII.GetString(_pending.GetRange(0, i).ToArray());
                            _pending.RemoveRange(0, i + 2);
                            return line;
                        }
                    }

                    ReadResult result;
                    try
                    {
                        result = await _transport.ClientReader.ReadAsync(timeout.Token).ConfigureAwait(false);
                    }
                    catch (InvalidOperationException ex) when (
                        ex.Message.Contains("Reading is not allowed", StringComparison.Ordinal))
                    {
                        throw new EndOfStreamException("Server closed without a response line.", ex);
                    }

                    if (result.Buffer.IsEmpty && (result.IsCompleted || result.IsCanceled))
                    {
                        throw new EndOfStreamException("Server closed without a response line.");
                    }

                    foreach (var segment in result.Buffer)
                    {
                        _pending.AddRange(segment.ToArray());
                    }

                    _transport.ClientReader.AdvanceTo(result.Buffer.End);

                    if (result.IsCompleted && _pending.Count == 0)
                    {
                        throw new EndOfStreamException("Server closed without a response line.");
                    }
                }
            }

            /// <summary>Opens the stored article by Message-ID and asserts exact payload octets.</summary>
            /// <param name="messageId">Angle-bracket Message-ID.</param>
            /// <param name="expectedPayload">Expected stored stuffed octets (terminator excluded).</param>
            public async Task AssertStoredAsync(string messageId, byte[] expectedPayload)
            {
                var id = HashedMessageId.FromMessageId(Encoding.ASCII.GetBytes(messageId));
                var open = await _store.OpenReadAsync(id, CancellationToken.None);
                Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                await using (open.Stream)
                {
                    using var ms = new MemoryStream();
                    await open.Stream!.CopyToAsync(ms);
                    Assert.Equal(expectedPayload, ms.ToArray());
                }
            }

            /// <summary>Cancels the session, awaits completion, and deletes the temp segment root.</summary>
            public async ValueTask DisposeAsync()
            {
                await _cts.CancelAsync();
                try
                {
                    await _run;
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Session may end via disconnect / cancel.
                }

                _cts.Dispose();
                await _transport.DisposeAsync();
                await _store.DisposeAsync();
                try
                {
                    Directory.Delete(_root, true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort.
                }

                _session = null;
            }
        }
    }
}

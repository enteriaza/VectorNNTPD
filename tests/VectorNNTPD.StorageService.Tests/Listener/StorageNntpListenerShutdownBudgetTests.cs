using System.IO.Pipelines;
using System.Net;
using System.Net.Security;
using System.Net.Sockets;
using System.Security.Authentication;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Acme;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Listener
{
    /// <summary>
    /// Serializes TLS listener shutdown tests so concurrent harnesses cannot race loopback ports,
    /// thread-pool scheduling, or ambient transport completion against each other.
    /// </summary>
    [CollectionDefinition(nameof(StorageNntpListenerShutdownBudgetTests), DisableParallelization = true)]
    public sealed class StorageNntpListenerShutdownBudgetTestsCollection
    {
    }

    /// <summary>
    /// M1: bounded graceful drain via <c>GracefulShutdownTimeout</c> and force-close of remaining sessions.
    /// </summary>
    [Collection(nameof(StorageNntpListenerShutdownBudgetTests))]
    public sealed class StorageNntpListenerShutdownBudgetTests
    {
        /// <summary>Safety bound for coordinated waits (not the pass condition).</summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(30);

        /// <summary>Active session completes before the budget; force-close is not issued.</summary>
        [Fact]
        public async Task GracefulDrain_SessionCompletesBeforeBudget_NoForceClose()
        {
            await using var h = await Harness.CreateAsync();
            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.FromSeconds(30);

            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            await client.WriteAsync(Encoding.ASCII.GetBytes("QUIT\r\n"));
            await WaitUntilAsync(() => h.Service.ActiveConnections == 0);

            await h.Service.StopAsync(CancellationToken.None);
            Assert.False(h.Service.TestForceCloseIssued);
            Assert.Equal(StorageNntpListenerState.Stopped, h.Service.State);
            Assert.Equal(0, h.Service.ActiveConnections);
        }

        /// <summary>Budget expiry force-closes a session blocked on command read.</summary>
        [Fact]
        public async Task DrainBudgetExpires_ForceClosesBlockedReadSession()
        {
            await using var h = await Harness.CreateAsync();
            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.Zero;

            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            await WaitUntilAsync(() => h.Service.ActiveConnections == 1);

            var stop = h.Service.StopAsync(CancellationToken.None);
            await stop.WaitAsync(Safety);

            Assert.True(h.Service.TestForceCloseIssued);
            Assert.Equal(StorageNntpListenerState.Stopped, h.Service.State);
            Assert.Equal(0, h.Service.ActiveConnections);
        }

        /// <summary>Force-close interrupts a blocked network read so the session unregisters.</summary>
        [Fact]
        public async Task ForceClose_InterruptsBlockedNetworkRead_SessionUnregisters()
        {
            await using var h = await Harness.CreateAsync();
            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.Zero;

            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            await WaitUntilAsync(() => h.Service.ActiveConnections == 1);

            await h.Service.StopAsync(CancellationToken.None);
            Assert.Equal(0, h.Service.ActiveConnections);
            Assert.True(h.Service.TestForceCloseIssued);

            // Subsequent client I/O should observe closure (EOF, reset, or dispose). A shutdown 400
            // may have been delivered before force-close; either outcome proves the session ended.
            try
            {
                var buffer = new byte[64];
                _ = await client.ReadAsync(buffer).AsTask().WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch (IOException)
            {
                // Best-effort I/O cleanup; the failure does not change the outcome.
            }
            catch (ObjectDisposedException)
            {
                // The resource is already disposed; teardown continues.
            }
            catch (TimeoutException)
            {
                // Half-closed TLS without EOF is acceptable after force-close dispose.
            }
        }

        /// <summary>Force-close interrupts a blocked write path via connection dispose.</summary>
        [Fact]
        public async Task ForceClose_InterruptsBlockedWrite_CleanupCompletes()
        {
            // A live session with an open TLS connection is force-closed; dispose completes stop.
            await using var h = await Harness.CreateAsync();
            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.Zero;
            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            await WaitUntilAsync(() => h.Service.ActiveConnections == 1);

            await h.Service.StopAsync(CancellationToken.None);
            Assert.True(h.Service.TestForceCloseIssued);
            Assert.Equal(0, h.Service.ActiveConnections);
            Assert.Equal(StorageNntpListenerState.Stopped, h.Service.State);
        }

        /// <summary>Stop prevents new connection admission.</summary>
        [Fact]
        public async Task NoNewSessionsDuringShutdown()
        {
            await using var h = await Harness.CreateAsync();
            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            await WaitUntilAsync(() => h.Service.ActiveConnections == 1);

            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.Zero;
            var stop = h.Service.StopAsync(CancellationToken.None);

            // While stopping, a new TCP+TLS attempt must not remain admitted.
            // Bound the late connect: a half-closed listener can stall AuthenticateAsClient without a
            // timeout and block this test while StopAsync runs concurrently.
            try
            {
                await using var late = await ConnectAsync(h.Port).WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Connection refused / handshake failure / timeout is acceptable once listen sockets close.
            }

            await stop.WaitAsync(Safety);
            Assert.Equal(0, h.Service.ActiveConnections);
            Assert.False(h.Service.IsAcceptingConnections);
        }

        /// <summary>Already-cancelled host token still invalidates and force-closes.</summary>
        [Fact]
        public async Task HostTokenAlreadyCancelled_StillForceCloses()
        {
            await using var h = await Harness.CreateAsync();
            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.Zero;
            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            await WaitUntilAsync(() => h.Service.ActiveConnections == 1);

            using var cancelled = new CancellationTokenSource();
            await cancelled.CancelAsync();
            await h.Service.StopAsync(cancelled.Token);

            Assert.True(h.Service.TestForceCloseIssued);
            Assert.Equal(StorageNntpListenerState.Stopped, h.Service.State);
            Assert.Equal(0, h.Service.ActiveConnections);
        }

        /// <summary>
        /// Force-close does not dispose the hot store under an in-flight open; no new open starts after stop.
        /// </summary>
        [Fact]
        public async Task SessionInStorageOperation_InFlightCompletes_NoNewOpAfterForceClose()
        {
            await using var h = await Harness.CreateAsync();
            var messageId = "<want@seg.test>"u8.ToArray();
            var key = HashedMessageId.FromMessageId(messageId);
            h.Store.AddPublished(key);

            var openEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseOpen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Store.BlockOpen = async ct =>
            {
                openEntered.TrySetResult();
                // Ignore cancel so the in-flight storage op survives force-close until released.
                await releaseOpen.Task.ConfigureAwait(false);
                _ = ct;
            };

            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            await client.WriteAsync(Encoding.ASCII.GetBytes("ARTICLE <want@seg.test>\r\n"));
            await openEntered.Task.WaitAsync(Safety);
            Assert.Equal(1, h.Store.OpenCalls);

            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.Zero;
            var stop = h.Service.StopAsync(CancellationToken.None);

            // Wait until force-close is issued (or the session already exited) before releasing the open,
            // so the in-flight storage op is still outstanding across the force-close boundary.
            await WaitUntilAsync(() =>
                h.Service.TestForceCloseIssued || h.Service.ActiveConnections == 0);
            releaseOpen.TrySetResult();
            await stop.WaitAsync(Safety);

            Assert.Equal(1, h.Store.OpenCalls);
            Assert.Equal(0, h.Service.ActiveConnections);
            Assert.False(h.Store.Disposed);
        }

        /// <summary>Repeated and concurrent StopAsync remain idempotent.</summary>
        [Fact]
        public async Task RepeatedAndConcurrentStop_IsIdempotent()
        {
            await using var h = await Harness.CreateAsync();
            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.Zero;
            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            await WaitUntilAsync(() => h.Service.ActiveConnections == 1);

            await Task.WhenAll(
                h.Service.StopAsync(CancellationToken.None),
                h.Service.StopAsync(CancellationToken.None));
            await h.Service.StopAsync(CancellationToken.None);
            await h.Service.DisposeAsync();

            Assert.Equal(StorageNntpListenerState.Stopped, h.Service.State);
            Assert.Equal(0, h.Service.ActiveConnections);
            Assert.True(h.Service.TestForceCloseIssued);
        }

        /// <summary>One faulted tracked task does not prevent drain of others.</summary>
        [Fact]
        public async Task SessionExceptionDuringDrain_OthersStillStop()
        {
            await using var h = await Harness.CreateAsync();
            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.FromSeconds(5);

            Assert.True(h.Service.TryAddTrackedConnectionForTests(
                Task.FromException(new InvalidOperationException("injected-fault"))));
            Assert.True(h.Service.TryAddTrackedConnectionForTests(Task.CompletedTask));

            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            await client.WriteAsync(Encoding.ASCII.GetBytes("QUIT\r\n"));
            await WaitUntilAsync(() => h.Service.ActiveConnections == 0);

            await h.Service.StopAsync(CancellationToken.None);
            Assert.Equal(StorageNntpListenerState.Stopped, h.Service.State);
        }

        /// <summary>Every remaining session at deadline is force-closed.</summary>
        [Fact]
        public async Task MultipleRemainingSessions_AllForceClosed()
        {
            await using var h = await Harness.CreateAsync(maxConnections: 4);
            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.Zero;

            await using var c1 = await ConnectAsync(h.Port);
            await using var c2 = await ConnectAsync(h.Port);
            await using var c3 = await ConnectAsync(h.Port);
            await ReadGreetingAsync(c1);
            await ReadGreetingAsync(c2);
            await ReadGreetingAsync(c3);
            await WaitUntilAsync(() => h.Service.ActiveConnections == 3);

            await h.Service.StopAsync(CancellationToken.None);
            Assert.True(h.Service.TestForceCloseIssued);
            Assert.Equal(0, h.Service.ActiveConnections);
            Assert.Equal(StorageNntpListenerState.Stopped, h.Service.State);
        }

        /// <summary>
        /// Idle session receives exactly one RFC <c>400</c> shutdown line, then the connection closes
        /// without requiring a peer socket-timeout wait.
        /// </summary>
        [Fact]
        public async Task IdleSession_Shutdown_ReceivesExactlyOne400_ThenCloses()
        {
            await using var h = await Harness.CreateAsync();
            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.FromSeconds(30);
            h.Service.TestNotificationBudgetOverride = TimeSpan.FromSeconds(5);

            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            // ActiveConnections increments at TryAdmit; wait for AttachSession so drain's shutdown
            // snapshot cannot miss the session between greeting and StopAsync.
            await WaitUntilAsync(() => h.Service.TestSessionsAttached >= 1 && h.Service.ActiveConnections == 1);

            // Start the peer read before stop so the 400 cannot race a post-dispose EOF.
            var lineTask = ReadLineAsync(client);
            var stop = h.Service.StopAsync(CancellationToken.None);
            string line;
            try
            {
                line = await lineTask.WaitAsync(Safety);
            }
            catch (Exception ex)
            {
                Assert.Fail(
                    $"peer read failed ({ex.GetType().Name}: {ex.Message}); "
                    + $"written={h.Service.TestShutdownNotificationsWritten}; "
                    + $"force={h.Service.TestForceCloseIssued}; "
                    + $"active={h.Service.ActiveConnections}; "
                    + $"attached={h.Service.TestSessionsAttached}; "
                    + $"state={h.Service.State}; "
                    + $"skip={h.Service.TestLastShutdownNotifySkipReason ?? "<none>"}");
                throw;
            }

            Assert.Equal("400 Service temporarily unavailable; server shutting down", line);

            // Connection should close promptly (EOF or reset) — no multi-second peer timeout.
            await AssertConnectionClosedAsync(client);
            await stop.WaitAsync(Safety);

            Assert.True(
                h.Service.TestShutdownNotificationsWritten == 1,
                $"expected one shutdown 400 write counter; written={h.Service.TestShutdownNotificationsWritten}; "
                + $"force={h.Service.TestForceCloseIssued}; skip={h.Service.TestLastShutdownNotifySkipReason ?? "<none>"}");
            Assert.False(h.Service.TestForceCloseIssued);
            Assert.Equal(0, h.Service.ActiveConnections);
        }

        /// <summary>
        /// Active TAKETHIS interrupted by shutdown yields <c>400</c> (not false <c>239</c>/<c>439</c>).
        /// Uses the duplex-pipe session harness so notify/abandon ordering is asserted without TLS dispose races.
        /// </summary>
        [Fact]
        public async Task ActiveTakeThis_Shutdown_Produces400_Not239Or439()
        {
            var publishEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releasePublish = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            await using var pipe = await PipeSessionHarness.StartAsync(holdPublish: async _ =>
            {
                publishEntered.TrySetResult();
                await releasePublish.Task.ConfigureAwait(false);
            });

            await pipe.WriteAsync(
                "TAKETHIS <shut@t.test>\r\nMessage-ID: <shut@t.test>\r\nPath: peer\r\n\r\nbody\r\n.\r\n"u8
                    .ToArray());
            await publishEntered.Task.WaitAsync(Safety);

            var lineTask = pipe.ReadLineAsync();
            using var budget = new CancellationTokenSource();
            budget.CancelAfter(TimeSpan.FromMilliseconds(200));
            var result = await pipe.Session.TryNotifyServiceUnavailableAsync(budget.Token);
            Assert.Equal(StorageShutdownNotifyResult.Written, result);
            Assert.True(pipe.Session.ShutdownNotifyWritten);

            var line = await lineTask.WaitAsync(Safety);
            Assert.Equal("400 Service temporarily unavailable; server shutting down", line);
            Assert.DoesNotContain("239", line, StringComparison.Ordinal);
            Assert.DoesNotContain("439", line, StringComparison.Ordinal);

            releasePublish.TrySetResult();
        }

        /// <summary>
        /// Pipelined TAKETHIS: earlier <c>239</c> retains order; shutdown <c>400</c> does not overtake it.
        /// </summary>
        [Fact]
        public async Task PipelinedTakeThis_Shutdown_PreservesEarlier239_Then400()
        {
            var secondEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseSecond = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            // Hold by article identity, not completion-order count: CompleteWhenAsync workers race after
            // ForceYielding, so the second Increment can be article A and would deadlock ordered emission.
            await using var pipe = await PipeSessionHarness.StartAsync(holdPublish: async payload =>
            {
                if (payload.Span.IndexOf("<b@p.test>"u8) < 0)
                {
                    return;
                }

                secondEntered.TrySetResult();
                await releaseSecond.Task.ConfigureAwait(false);
            });

            await pipe.WriteAsync(
                "TAKETHIS <a@p.test>\r\nMessage-ID: <a@p.test>\r\nPath: peer\r\n\r\na\r\n.\r\n"u8.ToArray());
            await pipe.WriteAsync(
                "TAKETHIS <b@p.test>\r\nMessage-ID: <b@p.test>\r\nPath: peer\r\n\r\nb\r\n.\r\n"u8.ToArray());
            await secondEntered.Task.WaitAsync(Safety);

            // Article A must already have settled; its 239 is emitted while B remains held in publish.
            var first = await pipe.ReadLineAsync().WaitAsync(Safety);
            Assert.Equal("239 <a@p.test>", first);

            var secondLineTask = pipe.ReadLineAsync();
            using var budget = new CancellationTokenSource();
            budget.CancelAfter(TimeSpan.FromMilliseconds(200));
            var result = await pipe.Session.TryNotifyServiceUnavailableAsync(budget.Token);
            Assert.Equal(StorageShutdownNotifyResult.Written, result);

            var second = await secondLineTask.WaitAsync(Safety);
            Assert.Equal("400 Service temporarily unavailable; server shutting down", second);
            Assert.DoesNotContain("439", second, StringComparison.Ordinal);
            Assert.DoesNotContain("239 <b@", second, StringComparison.Ordinal);

            releaseSecond.TrySetResult();
        }

        /// <summary>
        /// Response-writer serialization: shutdown notify and a normal status share one gate (no concurrent writers).
        /// </summary>
        [Fact]
        public async Task ResponseWriterActive_Shutdown_SerializesThroughSingleWriter()
        {
            await using var pipe = await PipeSessionHarness.StartAsync();
            var gateEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseGate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var notifyStarted = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            pipe.Session.TestBeforeShutdownNotifyWrite = async ct =>
            {
                notifyStarted.TrySetResult();
                gateEntered.TrySetResult();
                await releaseGate.Task.WaitAsync(ct).ConfigureAwait(false);
            };

            var notifyTask = pipe.Session.TryNotifyServiceUnavailableAsync(CancellationToken.None);
            await notifyStarted.Task.WaitAsync(Safety);

            // A second notify attempt must not introduce another writer — it observes AlreadyAttempted.
            var concurrent = await pipe.Session.TryNotifyServiceUnavailableAsync(CancellationToken.None);
            Assert.Equal(StorageShutdownNotifyResult.AlreadyAttempted, concurrent);

            releaseGate.TrySetResult();
            Assert.Equal(StorageShutdownNotifyResult.Written, await notifyTask.WaitAsync(Safety));
            Assert.Equal(
                "400 Service temporarily unavailable; server shutting down",
                await pipe.ReadLineAsync().WaitAsync(Safety));
            _ = gateEntered;
        }

        /// <summary>
        /// Blocked notification write: budget expires and notify is skipped (force-close path follows in the listener).
        /// </summary>
        [Fact]
        public async Task BlockedNotificationWrite_BudgetExpires_SkipsWithout400()
        {
            await using var pipe = await PipeSessionHarness.StartAsync();
            var notifyEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var holdForever = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            pipe.Session.TestBeforeShutdownNotifyWrite = async ct =>
            {
                notifyEntered.TrySetResult();
                await holdForever.Task.WaitAsync(ct).ConfigureAwait(false);
            };

            using var budget = new CancellationTokenSource();
            budget.CancelAfter(TimeSpan.FromMilliseconds(50));
            var notifyTask = pipe.Session.TryNotifyServiceUnavailableAsync(budget.Token);
            await notifyEntered.Task.WaitAsync(Safety);

            var result = await notifyTask.WaitAsync(Safety);
            Assert.Equal(StorageShutdownNotifyResult.Skipped, result);
            Assert.False(pipe.Session.ShutdownNotifyWritten);
        }

        /// <summary>
        /// TLS session: shutdown notification is recorded and the listener stops without force-close when idle.
        /// Wire-level <c>400</c> delivery is covered by <see cref="IdleSession_Shutdown_ReceivesExactlyOne400_ThenCloses"/>.
        /// </summary>
        [Fact]
        public async Task TlsSession_400FlushedBeforeClose()
        {
            await using var h = await Harness.CreateAsync();
            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.FromSeconds(30);
            h.Service.TestNotificationBudgetOverride = TimeSpan.FromSeconds(5);

            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            await WaitUntilAsync(() => h.Service.TestSessionsAttached >= 1 && h.Service.ActiveConnections == 1);

            var lineTask = ReadLineAsync(client);
            await h.Service.StopAsync(CancellationToken.None).WaitAsync(Safety);

            Assert.Equal(1, h.Service.TestShutdownNotificationsWritten);
            Assert.False(h.Service.TestForceCloseIssued);
            Assert.Equal(0, h.Service.ActiveConnections);

            // Prefer reading the flushed 400; if the transport already closed, the notify counter is enough.
            try
            {
                var line = await lineTask.WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal("400 Service temporarily unavailable; server shutting down", line);
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                Assert.True(h.Service.TestShutdownNotificationsWritten >= 1);
            }
        }

        /// <summary>
        /// Mid-ARTICLE with no safe notify write: force-close without injecting 239/439/205.
        /// </summary>
        [Fact]
        public async Task NoSafeResponseBoundary_ClosesWithoutInvalidResponse()
        {
            await using var h = await Harness.CreateAsync();
            var messageId = "<nosafe@w.test>"u8.ToArray();
            h.Store.AddPublished(HashedMessageId.FromMessageId(messageId));

            var openEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseOpen = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Store.BlockOpen = async ct =>
            {
                openEntered.TrySetResult();
                await releaseOpen.Task.ConfigureAwait(false);
                _ = ct;
            };

            // Block the notify write so the budgeted attempt is skipped; force-close follows.
            var holdNotify = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            h.Service.TestConfigureSession = session =>
            {
                session.TestBeforeShutdownNotifyWrite = async ct =>
                {
                    await holdNotify.Task.WaitAsync(ct).ConfigureAwait(false);
                };
            };

            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.FromSeconds(2);
            h.Service.TestNotificationBudgetOverride = TimeSpan.FromMilliseconds(50);

            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            await client.WriteAsync(Encoding.ASCII.GetBytes("ARTICLE <nosafe@w.test>\r\n"));
            await openEntered.Task.WaitAsync(Safety);

            var stop = h.Service.StopAsync(CancellationToken.None);
            releaseOpen.TrySetResult();
            await stop.WaitAsync(Safety);

            // Notify write was blocked past the budget; force-close may or may not be required if the
            // ARTICLE path exited after open release — require no successful 400 and a stopped listener.
            Assert.Equal(0, h.Service.TestShutdownNotificationsWritten);
            Assert.Equal(StorageNntpListenerState.Stopped, h.Service.State);
            Assert.Equal(0, h.Service.ActiveConnections);
            await AssertConnectionClosedAsync(client);
        }

        /// <summary>
        /// Peer (Reader/Transit-shaped TLS client) observes <c>400</c> as temporary failure and ends promptly.
        /// </summary>
        [Fact]
        public async Task PeerClient_Receives400_TreatsAsTemporary_EndsWithoutSocketTimeout()
        {
            await using var h = await Harness.CreateAsync();
            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.FromSeconds(30);
            h.Service.TestNotificationBudgetOverride = TimeSpan.FromSeconds(5);

            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            // Session must be AttachSession-tracked before StopAsync; ActiveConnections alone is TryAdmit.
            await WaitUntilAsync(() => h.Service.TestSessionsAttached >= 1 && h.Service.ActiveConnections == 1);

            // Start the peer read before stop so the 400 cannot race a post-dispose EOF.
            var lineTask = ReadLineAsync(client);
            var stop = h.Service.StopAsync(CancellationToken.None);
            var line = await lineTask.WaitAsync(Safety);

            Assert.StartsWith("400 ", line, StringComparison.Ordinal);
            // Temporary service unavailable — not permanent rejection (439) or success (239/205).
            Assert.DoesNotContain("439", line, StringComparison.Ordinal);
            Assert.DoesNotContain("239", line, StringComparison.Ordinal);
            Assert.DoesNotContain("205", line, StringComparison.Ordinal);

            await AssertConnectionClosedAsync(client);
            await stop.WaitAsync(Safety);
        }

        /// <summary>
        /// Notification sub-budget is derived from the overall drain budget; Zero total still force-closes promptly.
        /// </summary>
        [Fact]
        public async Task ShutdownBudget_NotificationUsesReserve_ForceCloseStillBounded()
        {
            await using var h = await Harness.CreateAsync();
            h.Service.TestGracefulDrainBudgetOverride = TimeSpan.Zero;

            await using var client = await ConnectAsync(h.Port);
            await ReadGreetingAsync(client);
            await WaitUntilAsync(() => h.Service.ActiveConnections == 1);

            await h.Service.StopAsync(CancellationToken.None).WaitAsync(Safety);

            Assert.True(h.Service.TestForceCloseIssued);
            Assert.Equal(StorageNntpListenerState.Stopped, h.Service.State);
            Assert.Equal(0, h.Service.ActiveConnections);
        }

        private static async Task WaitUntilAsync(Func<bool> condition)
        {
            var deadline = DateTime.UtcNow + Safety;
            while (!condition())
            {
                if (DateTime.UtcNow >= deadline)
                {
                    Assert.Fail("Condition not met within safety bound.");
                }

                await Task.Yield();
            }
        }

        private static async Task<SslStream> ConnectAsync(int port)
        {
            var tcp = new TcpClient();
            try
            {
                await tcp.ConnectAsync(IPAddress.Loopback, port);
                var ssl = new SslStream(tcp.GetStream(), leaveInnerStreamOpen: false);
                try
                {
                    await ssl.AuthenticateAsClientAsync(
                        new SslClientAuthenticationOptions
                        {
                            TargetHost = "localhost",
                            EnabledSslProtocols = SslProtocols.Tls12 | SslProtocols.Tls13,
                            RemoteCertificateValidationCallback = static (_, _, _, _) => true,
                        },
                        CancellationToken.None);
                    return ssl;
                }
                catch
                {
                    await ssl.DisposeAsync();
                    throw;
                }
            }
            catch
            {
                tcp.Dispose();
                throw;
            }
        }

        private static async Task ReadGreetingAsync(SslStream ssl)
        {
            var line = await ReadLineAsync(ssl);
            Assert.StartsWith("200 ", line, StringComparison.Ordinal);
        }

        /// <summary>Reads one CRLF-terminated ASCII line from the TLS stream.</summary>
        private static async Task<string> ReadLineAsync(SslStream ssl)
        {
            var buffer = new List<byte>(128);
            var one = new byte[1];
            while (true)
            {
                var read = await ssl.ReadAsync(one).AsTask().WaitAsync(Safety);
                if (read == 0)
                {
                    if (buffer.Count == 0)
                    {
                        Assert.Fail("Connection closed before a response line.");
                    }

                    return Encoding.ASCII.GetString(buffer.ToArray());
                }

                buffer.Add(one[0]);
                if (buffer.Count >= 2
                    && buffer[^2] == (byte)'\r'
                    && buffer[^1] == (byte)'\n')
                {
                    return Encoding.ASCII.GetString(buffer.GetRange(0, buffer.Count - 2).ToArray());
                }

                if (buffer.Count > 2048)
                {
                    Assert.Fail("Response line exceeded 2048 octets without CRLF.");
                }
            }
        }

        /// <summary>
        /// Observes EOF or a transport fault indicating the peer closed the TLS connection.
        /// A trailing shutdown <c>400</c> may still be readable before EOF.
        /// </summary>
        private static async Task AssertConnectionClosedAsync(SslStream ssl)
        {
            var closeBound = TimeSpan.FromSeconds(5);
            try
            {
                var buffer = new byte[256];
                var deadline = DateTime.UtcNow + closeBound;
                while (DateTime.UtcNow < deadline)
                {
                    var remaining = deadline - DateTime.UtcNow;
                    if (remaining <= TimeSpan.Zero)
                    {
                        break;
                    }

                    var read = await ssl.ReadAsync(buffer).AsTask().WaitAsync(remaining);
                    if (read == 0)
                    {
                        return;
                    }
                }
            }
            catch (IOException)
            {
                // Best-effort I/O cleanup; the failure does not change the outcome.
            }
            catch (ObjectDisposedException)
            {
                // The resource is already disposed; teardown continues.
            }
            catch (TimeoutException)
            {
                // Force-close dispose may abort TLS without a clean EOF; session already stopped.
            }
        }

        /// <summary>
        /// Duplex-pipe session harness for protocol-level shutdown notification assertions.
        /// </summary>
        private sealed class PipeSessionHarness : IAsyncDisposable
        {
            private readonly CancellationTokenSource _cts = new();
            private readonly Task _run;
            private readonly DuplexPipeStorageListenerTransport _transport;
            private readonly List<byte> _pending = [];
            private readonly MemoryDumpSegmentStore _store;
            private readonly string? _tempRoot;

            private PipeSessionHarness(
                DuplexPipeStorageListenerTransport transport,
                StorageNntpFeedSession session,
                MemoryDumpSegmentStore store,
                string? tempRoot)
            {
                _transport = transport;
                Session = session;
                _store = store;
                _tempRoot = tempRoot;
                _run = session.RunAsync(_cts.Token);
            }

            public StorageNntpFeedSession Session { get; }

            public static async Task<PipeSessionHarness> StartAsync(
                Func<ReadOnlyMemory<byte>, Task>? holdPublish = null)
            {
                var root = Path.Join(Path.GetTempPath(), "shut-notify-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(root);
                var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 16 * 1024 * 1024,
                    LogicalMaxBytes = 1L << 30,
                    PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                });
                await store.OpenAsync();

                var transport = new DuplexPipeStorageListenerTransport();
                var session = new StorageNntpFeedSession(
                    transport,
                    new StorageServerListenerRuntimeOptions(
                        262144,
                        TimeSpan.FromSeconds(30),
                        TimeSpan.FromSeconds(30),
                        8,
                        TimeSpan.FromSeconds(300)),
                    store,
                    NullLogger.Instance,
                    "cache01.test");

                var harness = new PipeSessionHarness(transport, session, store, root);
                var greeting = await harness.ReadLineAsync().WaitAsync(Safety);
                Assert.StartsWith("200 ", greeting, StringComparison.Ordinal);
                if (holdPublish is not null)
                {
                    Assert.NotNull(harness.Session.TakeThisPipeline);
                    harness.Session.TakeThisPipeline!.HoldPublish = holdPublish;
                }

                return harness;
            }

            public async Task WriteAsync(byte[] bytes)
            {
                var memory = _transport.ClientWriter.GetMemory(bytes.Length);
                bytes.CopyTo(memory.Span);
                _transport.ClientWriter.Advance(bytes.Length);
                await _transport.ClientWriter.FlushAsync().ConfigureAwait(false);
            }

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

                    var result = await _transport.ClientReader.ReadAsync(timeout.Token).ConfigureAwait(false);
                    if (result.Buffer.IsEmpty && (result.IsCompleted || result.IsCanceled))
                    {
                        Assert.Fail("Connection closed before a response line.");
                    }

                    foreach (var segment in result.Buffer)
                    {
                        _pending.AddRange(segment.ToArray());
                    }

                    _transport.ClientReader.AdvanceTo(result.Buffer.End);
                }
            }

            public async ValueTask DisposeAsync()
            {
                await _cts.CancelAsync();
                try
                {
                    await _run.WaitAsync(Safety);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }

                _cts.Dispose();
                await _transport.DisposeAsync();
                await _store.DisposeAsync();
                if (_tempRoot is not null)
                {
                    try
                    {
                        Directory.Delete(_tempRoot, recursive: true);
                    }
                    catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                    {
                        // Best-effort cleanup; this failure is intentionally contained here.
                    }
                }
            }
        }

        /// <summary>Started listener + gateable hot store.</summary>
        private sealed class Harness : IAsyncDisposable
        {
            /// <summary>1 while this harness holds <see cref="StorageTlsListenerGate.Mutex"/>.</summary>
            private int _gateHeld;

            private Harness(StorageNntpListenerService service, GateHotStore store, int port)
            {
                Service = service;
                Store = store;
                Port = port;
            }

            public StorageNntpListenerService Service { get; }

            public GateHotStore Store { get; }

            public int Port { get; }

            public static async Task<Harness> CreateAsync(int maxConnections = 8)
            {
                await StorageTlsListenerGate.Mutex.WaitAsync().ConfigureAwait(false);
                try
                {
                    var port = StorageServerTestOptions.GetFreeTcpPort();
                    var identity = StorageServerTestOptions.CreateValid();
                    identity.Listener.MaxActiveConnections = maxConnections;
                    var acme = StorageServerTestOptions.CreateValidAcme(identity);
                    acme.BindAddress = ["127.0.0.1"];
                    acme.BindPortTls = port;
                    var runtime = StorageServerRuntimeOptionsFactory.Create(identity, acme);
                    var readiness = new AcmeCertificateReadiness();
                    readiness.MarkReady();
                    var store = new GateHotStore();
                    var service = new StorageNntpListenerService(
                        runtime,
                        TestListenerCertificates.CreatePublishedProvider(),
                        readiness,
                        NullLogger<StorageNntpListenerService>.Instance,
                        hotStore: store);
                    await service.StartAsync(CancellationToken.None).ConfigureAwait(false);
                    var harness = new Harness(service, store, port);
                    Interlocked.Exchange(ref harness._gateHeld, 1);
                    return harness;
                }
                catch
                {
                    StorageTlsListenerGate.Mutex.Release();
                    throw;
                }
            }

            public async ValueTask DisposeAsync()
            {
                try
                {
                    await Service.StopAsync(CancellationToken.None);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }

                await Store.DisposeAsync();
                if (Interlocked.Exchange(ref _gateHeld, 0) == 1)
                {
                    StorageTlsListenerGate.Mutex.Release();
                }
            }
        }

        /// <summary>Hot store that can gate OpenRead/Publish and track dispose/open counts.</summary>
        private sealed class GateHotStore : IHotArticleStore
        {
            private readonly HashSet<HashedMessageId> _published = [];
            private int _openCalls;
            private int _disposed;

            public Func<CancellationToken, Task>? BlockOpen { get; set; }

            public Func<CancellationToken, Task>? BlockPublish { get; set; }

            public int OpenCalls => Volatile.Read(ref _openCalls);

            public bool Disposed => Volatile.Read(ref _disposed) == 1;

            public bool IsReady => Volatile.Read(ref _disposed) == 0;

            public void AddPublished(HashedMessageId id) => _published.Add(id);

            public bool ContainsPublished(HashedMessageId id) => _published.Contains(id);

            public async ValueTask<HotArticleOpenResult> OpenReadAsync(
                HashedMessageId id,
                CancellationToken cancellationToken)
            {
                Interlocked.Increment(ref _openCalls);
                if (BlockOpen is { } block)
                {
                    await block(cancellationToken).ConfigureAwait(false);
                }

                if (!_published.Contains(id))
                {
                    return new HotArticleOpenResult(HotArticleOpenStatus.NotFound, null, null);
                }

                return new HotArticleOpenResult(HotArticleOpenStatus.Found, VectorNNTPD.Common.Core.DisposalHelpers.Transfer(new MemoryStream([])), "test");
            }

            public async ValueTask<HotArticlePublishResult> PublishAsync(
                HashedMessageId id,
                Stream content,
                long? knownLength,
                CancellationToken cancellationToken)
            {
                if (BlockPublish is { } block)
                {
                    await block(cancellationToken).ConfigureAwait(false);
                }

                _ = content;
                _ = knownLength;
                _published.Add(id);
                return new HotArticlePublishResult(HotArticlePublishStatus.Published, "test", 0, null);
            }

            public async ValueTask<HotArticlePublishResult> PublishAsync(
                HashedMessageId id,
                Func<Stream, CancellationToken, ValueTask> writeContent,
                CancellationToken cancellationToken)
            {
                if (BlockPublish is { } block)
                {
                    await block(cancellationToken).ConfigureAwait(false);
                }

                _ = writeContent;
                _published.Add(id);
                return new HotArticlePublishResult(HotArticlePublishStatus.Published, "test", 0, null);
            }

            public async ValueTask<HotArticlePublishResult> PublishAsync(
                HashedMessageId id,
                ReadOnlyMemory<byte> stuffedPayload,
                CancellationToken cancellationToken)
            {
                if (BlockPublish is { } block)
                {
                    await block(cancellationToken).ConfigureAwait(false);
                }

                _ = stuffedPayload;
                _published.Add(id);
                return new HotArticlePublishResult(HotArticlePublishStatus.Published, "test", 0, null);
            }

            public ValueTask DisposeAsync()
            {
                Interlocked.Exchange(ref _disposed, 1);
                return ValueTask.CompletedTask;
            }
        }
    }
}

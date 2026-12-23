using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.BackFillerService.Configuration;
using VectorNNTPD.BackFillerService.Listener;
using VectorNNTPD.BackFillerService.Retention;
using VectorNNTPD.BackFillerService.Tests.Fixtures;
using VectorNNTPD.BackFillerService.Tests.Retention;
using VectorNNTPD.BackFillerService.Tests.TestDoubles;
using VectorNNTPD.Common.Networking.Certificates;

namespace VectorNNTPD.BackFillerService.Tests.Listener
{
    /// <summary>
    /// H2: cache listener stop observes the host/manager deadline, force-closes stuck connections, and remains idempotent.
    /// </summary>
    public sealed class CacheListenerShutdownTests
    {
        /// <summary>
        /// A cooperative connection observes cancellation, completes, and allows StopAsync to finish without force-close.
        /// </summary>
        [Fact]
        public async Task StopAsync_cooperative_connection_drains_within_budget()
        {
            await using var harness = await ShutdownHarness.StartAsync();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var canceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var forceCloseCount = 0;
            harness.Service.ProcessConnectionAsyncOverride = async (socket, _, ct, lifetime) =>
            {
                lifetime.RegisterForceClose(() =>
                {
                    Interlocked.Increment(ref forceCloseCount);
                    try
                    {
                        socket.Dispose();
                    }
                    catch (ObjectDisposedException)
                    {
                        // The resource is already disposed; teardown continues.
                    }

                    return ValueTask.CompletedTask;
                });

                entered.TrySetResult();
                try
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (ct.IsCancellationRequested)
                {
                    canceled.TrySetResult();
                }
                finally
                {
                    try
                    {
                        VectorNNTPD.Common.Core.DisposalHelpers.Release(socket);
                    }
                    catch (ObjectDisposedException)
                    {
                        // The resource is already disposed; teardown continues.
                    }
                }
            };

            using var client = await ConnectAsync(harness.Port);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            using var budget = new CancellationTokenSource(TimeSpan.FromSeconds(2));
            await harness.Service.StopAsync(budget.Token);

            Assert.Equal(CacheListenerState.Stopped, harness.Service.State);
            Assert.Equal(0, harness.Service.ActiveConnections);
            Assert.Equal(0, forceCloseCount);
            Assert.True(canceled.Task.IsCompletedSuccessfully);
        }

        /// <summary>
        /// A cancellation-ignoring connection is force-closed when the shutdown budget expires; StopAsync does not hang.
        /// </summary>
        [Fact]
        public async Task StopAsync_force_closes_cancellation_ignoring_connection_when_budget_expires()
        {
            await using var harness = await ShutdownHarness.StartAsync();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var forceClosed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var forceCloseCount = 0;
            harness.Service.ProcessConnectionAsyncOverride = async (socket, _, _, lifetime) =>
            {
                lifetime.RegisterForceClose(() =>
                {
                    Interlocked.Increment(ref forceCloseCount);
                    forceClosed.TrySetResult();
                    try
                    {
                        socket.Dispose();
                    }
                    catch (ObjectDisposedException)
                    {
                        // The resource is already disposed; teardown continues.
                    }

                    return ValueTask.CompletedTask;
                });

                entered.TrySetResult();
                // Ignore cancellation until force-close signals completion.
                await forceClosed.Task.ConfigureAwait(false);
                try
                {
                    socket.Dispose();
                }
                catch (ObjectDisposedException)
                {
                    // The resource is already disposed; teardown continues.
                }
            };

            using var client = await ConnectAsync(harness.Port);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            using var budget = new CancellationTokenSource(TimeSpan.FromMilliseconds(50));
            var stopTask = harness.Service.StopAsync(budget.Token);
            var completed = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.Same(stopTask, completed);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stopTask);

            Assert.Equal(CacheListenerState.Stopped, harness.Service.State);
            Assert.True(forceCloseCount >= 1);
            await forceClosed.Task.WaitAsync(TimeSpan.FromSeconds(2));
        }

        /// <summary>
        /// An already-canceled stop token force-closes immediately and does not wait for a fresh grace period.
        /// </summary>
        [Fact]
        public async Task StopAsync_already_canceled_token_force_closes_promptly()
        {
            await using var harness = await ShutdownHarness.StartAsync();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var forceClosed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            harness.Service.ProcessConnectionAsyncOverride = async (socket, _, _, lifetime) =>
            {
                lifetime.RegisterForceClose(() =>
                {
                    forceClosed.TrySetResult();
                    try
                    {
                        socket.Dispose();
                    }
                    catch (ObjectDisposedException)
                    {
                        // The resource is already disposed; teardown continues.
                    }

                    return ValueTask.CompletedTask;
                });
                entered.TrySetResult();
                await forceClosed.Task.ConfigureAwait(false);
                try
                {
                    socket.Dispose();
                }
                catch (ObjectDisposedException)
                {
                    // The resource is already disposed; teardown continues.
                }
            };

            using var client = await ConnectAsync(harness.Port);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            using var canceled = new CancellationTokenSource();
            canceled.Cancel();
            var stopTask = harness.Service.StopAsync(canceled.Token);
            var completed = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.Same(stopTask, completed);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stopTask);
            Assert.True(forceClosed.Task.IsCompletedSuccessfully);
            Assert.Equal(CacheListenerState.Stopped, harness.Service.State);
        }

        /// <summary>
        /// Host cancellation during cooperative drain still completes stop without hanging.
        /// </summary>
        [Fact]
        public async Task StopAsync_host_cancellation_during_drain_force_closes_remaining()
        {
            await using var harness = await ShutdownHarness.StartAsync();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var forceClosed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            harness.Service.ProcessConnectionAsyncOverride = async (socket, _, _, lifetime) =>
            {
                lifetime.RegisterForceClose(() =>
                {
                    forceClosed.TrySetResult();
                    try
                    {
                        socket.Dispose();
                    }
                    catch (ObjectDisposedException)
                    {
                        // The resource is already disposed; teardown continues.
                    }

                    return ValueTask.CompletedTask;
                });
                entered.TrySetResult();
                // Ignore cancel; only force-close unblocks.
                await forceClosed.Task.ConfigureAwait(false);
                try
                {
                    socket.Dispose();
                }
                catch (ObjectDisposedException)
                {
                    // The resource is already disposed; teardown continues.
                }
            };

            using var client = await ConnectAsync(harness.Port);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            using var host = new CancellationTokenSource();
            var stopTask = harness.Service.StopAsync(host.Token);
            host.Cancel();
            var completed = await Task.WhenAny(stopTask, Task.Delay(TimeSpan.FromSeconds(2)));
            Assert.Same(stopTask, completed);
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => stopTask);
            Assert.True(forceClosed.Task.IsCompletedSuccessfully);
        }

        /// <summary>
        /// One stuck connection cannot prevent force-close of others; mixed outcomes still stop the listener.
        /// </summary>
        [Fact]
        public async Task StopAsync_multiple_connections_force_closes_stuck_without_blocking_others()
        {
            await using var harness = await ShutdownHarness.StartAsync(maxConnections: 4);
            var cooperativeCanceled = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var stuckForceClosed = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            using var admitted = new CountdownEvent(2);
            var gate = new object();
            var assignStuck = true;

            harness.Service.ProcessConnectionAsyncOverride = async (socket, _, ct, lifetime) =>
            {
                bool stuck;
                lock (gate)
                {
                    stuck = assignStuck;
                    assignStuck = false;
                }

                if (stuck)
                {
                    lifetime.RegisterForceClose(() =>
                    {
                        stuckForceClosed.TrySetResult();
                        try
                        {
                            socket.Dispose();
                        }
                        catch (ObjectDisposedException)
                        {
                            // The resource is already disposed; teardown continues.
                        }

                        return ValueTask.CompletedTask;
                    });
                    admitted.Signal();
                    await stuckForceClosed.Task.ConfigureAwait(false);
                }
                else
                {
                    admitted.Signal();
                    try
                    {
                        await Task.Delay(Timeout.InfiniteTimeSpan, ct).ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (ct.IsCancellationRequested)
                    {
                        cooperativeCanceled.TrySetResult();
                    }
                }

                try
                {
                    socket.Dispose();
                }
                catch (ObjectDisposedException)
                {
                    // The resource is already disposed; teardown continues.
                }
            };

            using var stuckClient = await ConnectAsync(harness.Port);
            using var cooperativeClient = await ConnectAsync(harness.Port);
            Assert.True(admitted.Wait(TimeSpan.FromSeconds(2)));

            using var budget = new CancellationTokenSource(TimeSpan.FromMilliseconds(80));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => harness.Service.StopAsync(budget.Token));

            Assert.True(stuckForceClosed.Task.IsCompletedSuccessfully);
            Assert.True(cooperativeCanceled.Task.IsCompletedSuccessfully);
            Assert.Equal(CacheListenerState.Stopped, harness.Service.State);
        }

        /// <summary>
        /// Force-close is idempotent across repeated StopAsync/DisposeAsync after the first shutdown.
        /// </summary>
        [Fact]
        public async Task Repeated_stop_and_dispose_are_idempotent_after_forced_shutdown()
        {
            await using var harness = await ShutdownHarness.StartAsync();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var forceCloseCount = 0;
            var released = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            harness.Service.ProcessConnectionAsyncOverride = async (socket, _, _, lifetime) =>
            {
                lifetime.RegisterForceClose(() =>
                {
                    Interlocked.Increment(ref forceCloseCount);
                    released.TrySetResult();
                    try
                    {
                        socket.Dispose();
                    }
                    catch (ObjectDisposedException)
                    {
                        // The resource is already disposed; teardown continues.
                    }

                    return ValueTask.CompletedTask;
                });
                entered.TrySetResult();
                await released.Task.ConfigureAwait(false);
                try
                {
                    socket.Dispose();
                }
                catch (ObjectDisposedException)
                {
                    // The resource is already disposed; teardown continues.
                }
            };

            using var client = await ConnectAsync(harness.Port);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            using var budget = new CancellationTokenSource(TimeSpan.FromMilliseconds(40));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => harness.Service.StopAsync(budget.Token));

            await harness.Service.StopAsync(CancellationToken.None);
            await harness.Service.DisposeAsync();
            Assert.Equal(1, forceCloseCount);
            Assert.Equal(CacheListenerState.Stopped, harness.Service.State);
        }

        /// <summary>
        /// Force-close that throws still allows shutdown to reach Stopped and surface deadline cancellation.
        /// </summary>
        [Fact]
        public async Task StopAsync_continues_when_force_close_throws()
        {
            await using var harness = await ShutdownHarness.StartAsync();
            var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var unblock = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            harness.Service.ProcessConnectionAsyncOverride = async (socket, _, _, lifetime) =>
            {
                lifetime.RegisterForceClose(() =>
                {
                    unblock.TrySetResult();
                    throw new InvalidOperationException("force-close boom");
                });
                entered.TrySetResult();
                await unblock.Task.ConfigureAwait(false);
                try
                {
                    socket.Dispose();
                }
                catch (ObjectDisposedException)
                {
                    // The resource is already disposed; teardown continues.
                }
            };

            using var client = await ConnectAsync(harness.Port);
            await entered.Task.WaitAsync(TimeSpan.FromSeconds(2));

            using var budget = new CancellationTokenSource(TimeSpan.FromMilliseconds(40));
            await Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => harness.Service.StopAsync(budget.Token));
            Assert.Equal(CacheListenerState.Stopped, harness.Service.State);
        }

        private static async Task<TcpClient> ConnectAsync(int port)
        {
            var client = new TcpClient();
            await client.ConnectAsync(IPAddress.Loopback, port);
            return client;
        }

        /// <summary>Starts a loopback listener with optional capacity for shutdown tests.</summary>
        private sealed class ShutdownHarness : IAsyncDisposable
        {
            private ShutdownHarness(
                CacheListenerService service,
                ArticleRetentionAuthority authority,
                TlsCertificateContextProvider certificates,
                int port)
            {
                Service = service;
                Authority = authority;
                Certificates = certificates;
                Port = port;
            }

            public CacheListenerService Service { get; }

            public ArticleRetentionAuthority Authority { get; }

            public TlsCertificateContextProvider Certificates { get; }

            public int Port { get; }

            public static async Task<ShutdownHarness> StartAsync(int maxConnections = 8)
            {
                var port = GetFreePort();
                var options = BackFillerTestOptions.CreateValid();
                options.BindAddress = ["127.0.0.1"];
                options.BindPortTls = port;
                var runtime = BackFillerRuntimeOptionsFactory.Create(
                    options,
                    BackFillerTestOptions.CreateValidNntpDb());
                runtime = runtime with
                {
                    Listener = runtime.Listener with { MaxActiveConnections = maxConnections },
                };
                var authority = ArticleRetentionAuthorityTests.Create(TimeProvider.System, 1024 * 1024);
                var certificates = TestListenerCertificates.CreatePublishedProvider();
                var service = new CacheListenerService(
                    runtime,
                    certificates,
                    authority,
                    NullLogger<CacheListenerService>.Instance);
                await service.StartAsync(CancellationToken.None);
                return new ShutdownHarness(service, authority, certificates, port);
            }

            public async ValueTask DisposeAsync()
            {
                await Service.DisposeAsync();
                await Authority.DisposeAsync();
                await Certificates.DisposeAsync();
            }
        }

        private static int GetFreePort()
        {
            using var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            return ((IPEndPoint)listener.LocalEndpoint).Port;
        }
    }
}

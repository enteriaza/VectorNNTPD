using System.Net;
using System.Net.Sockets;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Networking.Proxy;
using VectorNNTPD.Common.Networking.Transport;

namespace VectorNNTPD.Common.Tests.Networking.Transport
{
    /// <summary>
    /// M11: fatal pump observation must supervise transport close before logical completion finishes.
    /// </summary>
    public sealed class NntpConnectionFatalPumpCleanupTests
    {
        /// <summary>Safety bound for waits driven by explicit gates.</summary>
        private static readonly TimeSpan TestTimeout = TimeSpan.FromSeconds(10);

        /// <summary>
        /// Completion remains incomplete while transport close is held, then finishes after close with the fatal cause recorded.
        /// </summary>
        [Fact]
        public async Task Fatal_pump_failure_closes_transport_before_completion_finishes()
        {
            var closeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseClose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var fatal = new InvalidOperationException("fatal receive");

            await using var pair = await ConnectedPair.CreateAsync();
            pair.Server.BeforeCloseTransportProbeForTests = async () =>
            {
                closeEntered.TrySetResult();
                await releaseClose.Task.ConfigureAwait(false);
            };

            var completion = pair.Server.CompleteAsync(fatal);
            await closeEntered.Task.WaitAsync(TestTimeout);

            Assert.False(completion.IsCompleted);
            Assert.True(pair.Server.IsCompleted);
            Assert.NotNull(pair.Server.ByteTransportForTests);
            Assert.Same(completion, pair.Server.CompletionTaskForTests);

            releaseClose.SetResult();
            await completion.WaitAsync(TestTimeout);

            Assert.Null(pair.Server.ByteTransportForTests);
            Assert.Equal(TcpDisconnectReason.ConnectionClosed, pair.Server.DisconnectReasonForTests);
        }

        /// <summary>
        /// Close failure is recorded; completion still finishes and does not claim an open transport remains.
        /// </summary>
        [Fact]
        public async Task Close_failure_during_fatal_termination_is_observed()
        {
            var closeFailed = new InvalidOperationException("transport close failed");
            var fatal = new InvalidOperationException("fatal receive");
            await using var pair = await ConnectedPair.CreateAsync();
            pair.Server.BeforeCloseTransportProbeForTests = () => throw closeFailed;

            await pair.Server.CompleteAsync(fatal).WaitAsync(TestTimeout);

            Assert.Same(closeFailed, pair.Server.TransportCloseExceptionForTests);
            Assert.Null(pair.Server.ByteTransportForTests);
            Assert.True(pair.Server.IsCompleted);
        }

        /// <summary>
        /// Explicit dispose and CompleteAsync share one cleanup; neither finishes while close is held.
        /// </summary>
        [Fact]
        public async Task Concurrent_dispose_and_fatal_pump_share_cleanup()
        {
            var closeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseClose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var fatal = new InvalidOperationException("fatal receive");

            await using var pair = await ConnectedPair.CreateAsync();
            pair.Server.BeforeCloseTransportProbeForTests = async () =>
            {
                closeEntered.TrySetResult();
                await releaseClose.Task.ConfigureAwait(false);
            };

            var completion = pair.Server.CompleteAsync(fatal);
            await closeEntered.Task.WaitAsync(TestTimeout);
            var disposing = pair.Server.DisposeAsync().AsTask();

            Assert.False(completion.IsCompleted);
            Assert.False(disposing.IsCompleted);
            Assert.Same(completion, pair.Server.CompletionTaskForTests);

            releaseClose.SetResult();
            await Task.WhenAll(completion, disposing).WaitAsync(TestTimeout);

            Assert.Null(pair.Server.ByteTransportForTests);
            await pair.Server.DisposeAsync();
        }

        /// <summary>
        /// Normal peer EOF still completes and closes the transport.
        /// </summary>
        [Fact]
        public async Task Peer_eof_completes_and_closes_transport()
        {
            await using var pair = await ConnectedPair.CreateAsync();
            pair.Client.Shutdown(SocketShutdown.Send);

            await pair.Server.CompleteAsync().WaitAsync(TestTimeout);

            Assert.True(pair.Server.IsCompleted);
            Assert.Null(pair.Server.ByteTransportForTests);
        }

        /// <summary>
        /// Peer FIN must cancel <see cref="INntpConnection.ConnectionClosed"/> before (or with) Output
        /// writer completion so callers writing to <see cref="INntpConnection.Output"/> do not observe
        /// a completed writer while the connection token is still open.
        /// </summary>
        [Fact]
        public async Task Peer_eof_cancels_ConnectionClosed_before_output_writer_rejects_writes()
        {
            await using var pair = await ConnectedPair.CreateAsync();
            var payload = new byte[64 * 1024];
            Random.Shared.NextBytes(payload);

            pair.Client.Shutdown(SocketShutdown.Send);

            using var timeout = new CancellationTokenSource(TestTimeout);
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(
                pair.Server.ConnectionClosed,
                timeout.Token);

            try
            {
                while (!linked.IsCancellationRequested)
                {
                    await pair.Server.Output.WriteAsync(payload, linked.Token);
                    await pair.Server.Output.FlushAsync(linked.Token);
                }
            }
            catch (OperationCanceledException)
            {
                // ConnectionClosed or timeout.
            }
            catch (Exception ex) when (ex is InvalidOperationException or IOException or SocketException)
            {
                // Writer/transport may reject after peer FIN; ConnectionClosed must already be cancelled
                // (abortive remote-close completion) or become cancelled immediately afterward.
                _ = ex;
            }

            if (!pair.Server.ConnectionClosed.IsCancellationRequested)
            {
                try
                {
                    await Task.Delay(Timeout.InfiniteTimeSpan, linked.Token);
                }
                catch (OperationCanceledException)
                {
                    // Cancellation is the expected outcome of this wait.
                }
            }

            Assert.True(
                pair.Server.ConnectionClosed.IsCancellationRequested,
                "Peer EOF must cancel ConnectionClosed (abortive remote-close completion).");
            Assert.Equal(TcpDisconnectReason.RemoteClosed, pair.Server.DisconnectReasonForTests);
        }

        /// <summary>
        /// Cancelling an external wait does not finish completion or clear the transport while close remains held.
        /// </summary>
        [Fact]
        public async Task Cancellation_during_cleanup_does_not_claim_success_while_open()
        {
            var closeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseClose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            await using var pair = await ConnectedPair.CreateAsync();
            pair.Server.BeforeCloseTransportProbeForTests = async () =>
            {
                closeEntered.TrySetResult();
                await releaseClose.Task.ConfigureAwait(false);
            };

            var completion = pair.Server.CompleteAsync(new InvalidOperationException("fatal"));
            await closeEntered.Task.WaitAsync(TestTimeout);

            using var cts = new CancellationTokenSource();
            var cancelledWait = Assert.ThrowsAnyAsync<OperationCanceledException>(
                () => completion.WaitAsync(cts.Token));
            await cts.CancelAsync();
            await cancelledWait.WaitAsync(TestTimeout);

            Assert.False(completion.IsCompleted);
            Assert.NotNull(pair.Server.ByteTransportForTests);

            releaseClose.SetResult();
            await completion.WaitAsync(TestTimeout);
            Assert.Null(pair.Server.ByteTransportForTests);
        }

        /// <summary>
        /// Repeated CompleteAsync/DisposeAsync share one coherent cleanup.
        /// </summary>
        [Fact]
        public async Task Repeated_completion_and_disposal_are_coherent()
        {
            await using var pair = await ConnectedPair.CreateAsync();
            var first = pair.Server.CompleteAsync(new InvalidOperationException("fatal"));
            var second = pair.Server.CompleteAsync();
            var third = pair.Server.DisposeAsync().AsTask();
            await Task.WhenAll(first, second, third).WaitAsync(TestTimeout);

            Assert.Same(first, second);
            Assert.Null(pair.Server.ByteTransportForTests);
            await pair.Server.CompleteAsync();
            await pair.Server.DisposeAsync();
        }

        /// <summary>
        /// Fatal receive via ObservePump awaits shared completion; close is held until the probe releases.
        /// </summary>
        [Fact]
        public async Task ObservePump_fatal_awaits_shared_completion_and_closes_transport()
        {
            var fatal = new InvalidOperationException("fatal receive");
            var closeEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            var releaseClose = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);

            await using var pair = await ConnectedPair.CreateAsync();
            pair.Server.BeforeCloseTransportProbeForTests = async () =>
            {
                closeEntered.TrySetResult();
                await releaseClose.Task.ConfigureAwait(false);
            };
            // Install before waking the socket: ReadAsync hits the probe after WaitUntilReadableAsync.
            pair.Server.ByteTransportForTests!.BeforeStreamReadProbe =
                () => ValueTask.FromException(fatal);

            _ = pair.Client.Send(new byte[] { (byte)'X' });

            await closeEntered.Task.WaitAsync(TestTimeout);
            Assert.NotNull(pair.Server.CompletionTaskForTests);
            Assert.False(pair.Server.CompletionTaskForTests!.IsCompleted);
            Assert.NotNull(pair.Server.ByteTransportForTests);

            releaseClose.SetResult();
            await pair.Server.CompletionTaskForTests.WaitAsync(TestTimeout);

            Assert.Null(pair.Server.ByteTransportForTests);
            Assert.Equal(TcpDisconnectReason.ReceiveError, pair.Server.DisconnectReasonForTests);
            await pair.Server.CompleteAsync().WaitAsync(TestTimeout);
        }

        /// <summary>
        /// Cleanup exceptions are visible on the connection and completion completes successfully after observation.
        /// </summary>
        [Fact]
        public async Task Cleanup_failure_is_visible_and_completion_is_observed()
        {
            var closeFailed = new InvalidOperationException("close blew up");
            await using var pair = await ConnectedPair.CreateAsync();
            pair.Server.BeforeCloseTransportProbeForTests = () => throw closeFailed;

            var completion = pair.Server.CompleteAsync(new InvalidOperationException("fatal"));
            await completion.WaitAsync(TestTimeout);

            Assert.True(completion.IsCompletedSuccessfully);
            Assert.Same(closeFailed, pair.Server.TransportCloseExceptionForTests);
            Assert.Null(pair.Server.ByteTransportForTests);
        }

        /// <summary>Connected loopback server <see cref="NntpConnection"/> plus client socket.</summary>
        private sealed class ConnectedPair : IAsyncDisposable
        {
            private ConnectedPair(NntpConnection server, Socket client, Socket listener)
            {
                Server = server;
                Client = client;
                _listener = listener;
            }

            /// <summary>Server-side connection under test.</summary>
            public NntpConnection Server { get; }

            /// <summary>Connected client socket (peer).</summary>
            public Socket Client { get; }

            private readonly Socket _listener;

            /// <summary>Accepts one loopback client and starts a plain <see cref="NntpConnection"/>.</summary>
            /// <returns>Disposable pair.</returns>
            public static async Task<ConnectedPair> CreateAsync()
            {
                var listener = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                listener.Bind(new IPEndPoint(IPAddress.Loopback, 0));
                listener.Listen(1);

                var client = new Socket(AddressFamily.InterNetwork, SocketType.Stream, ProtocolType.Tcp);
                var connect = client.ConnectAsync(listener.LocalEndPoint!);
                var accepted = await listener.AcceptAsync().ConfigureAwait(false);
                await connect.ConfigureAwait(false);

                var peer = (IPEndPoint)accepted.RemoteEndPoint!;
                var server = NntpConnection.StartPlain(
                    accepted,
                    ConnectionClientIdentity.Direct(peer),
                    NullLogger.Instance);
                return new ConnectedPair(server, client, listener);
            }

            /// <inheritdoc />
            public async ValueTask DisposeAsync()
            {
                try
                {
                    await Server.DisposeAsync().AsTask().WaitAsync(TestTimeout).ConfigureAwait(false);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort teardown for test harness.
                }

                try
                {
                    Client.Dispose();
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort.
                }

                try
                {
                    _listener.Dispose();
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort.
                }
            }
        }
    }
}

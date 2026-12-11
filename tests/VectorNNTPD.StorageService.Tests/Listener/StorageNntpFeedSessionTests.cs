using System.Text;
using System.Threading.Channels;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.Storage.Hot;

namespace VectorNNTPD.StorageService.Tests.Listener
{
    public sealed class StorageNntpFeedSessionTests
    {
        private const string CacheFqdn = "cache01.usenet.ninja";
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(10);

        [Fact]
        public async Task Article_returns_storage_unavailable()
        {
            await using var harness = await Harness.StartAsync();
            var status = await harness.CommandAsync("ARTICLE <want@seg.test>\r\n").WaitAsync(Safety);
            Assert.Equal("500 Storage unavailable", status);
        }

        [Fact]
        public async Task TakeThis_returns_439_when_hot_store_not_ready()
        {
            await using var harness = await Harness.StartAsync();
            var status = await harness.TakeThisAsync(
                "<take-shell@seg.test>",
                Encoding.ASCII.GetBytes("Subject: x\r\n\r\nbody\r\n.\r\n")).WaitAsync(Safety);
            Assert.Equal("439 <take-shell@seg.test>", status);
        }

        [Fact]
        public async Task TakeThis_drains_body_so_the_next_command_is_framed()
        {
            await using var harness = await Harness.StartAsync();
            var takeStatus = await harness.TakeThisAsync(
                "<take-drain@seg.test>",
                Encoding.ASCII.GetBytes("line-one\r\nline-two\r\n.\r\n")).WaitAsync(Safety);
            Assert.Equal("439 <take-drain@seg.test>", takeStatus);

            var quitStatus = await harness.CommandAsync("QUIT\r\n").WaitAsync(Safety);
            Assert.Equal("205 Connection closing", quitStatus);
        }

        [Fact]
        public async Task TakeThis_message_id_syntax_error_does_not_consume_following_bytes_as_body()
        {
            await using var harness = await Harness.StartAsync();
            // Missing Message-ID argument → 501; following ".\r\n" must not be required for framing.
            var status = await harness.CommandAsync("TAKETHIS\r\n").WaitAsync(Safety);
            Assert.Equal("501 Syntax error", status);

            var quitStatus = await harness.CommandAsync("QUIT\r\n").WaitAsync(Safety);
            Assert.Equal("205 Connection closing", quitStatus);
        }

        [Fact]
        public async Task Article_syntax_error_for_missing_message_id()
        {
            await using var harness = await Harness.StartAsync();
            var status = await harness.CommandAsync("ARTICLE\r\n").WaitAsync(Safety);
            Assert.Equal("501 Syntax error", status);
        }

        [Fact]
        public async Task Unsupported_commands_return_500_and_quit_still_closes()
        {
            await using var harness = await Harness.StartAsync();
            Assert.Equal(
                "500 Unknown command",
                await harness.CommandAsync("CAPABILITIES\r\n").WaitAsync(Safety));
            Assert.Equal(
                "500 Unknown command",
                await harness.CommandAsync("MODE STREAM\r\n").WaitAsync(Safety));
            Assert.Equal(
                "500 Unknown command",
                await harness.CommandAsync("CHECK <want@seg.test>\r\n").WaitAsync(Safety));
            Assert.Equal(
                "205 Connection closing",
                await harness.CommandAsync("QUIT\r\n").WaitAsync(Safety));
        }

        [Fact]
        public async Task Concurrent_sessions_each_get_439_when_hot_store_not_ready()
        {
            await using var a = await Harness.StartAsync();
            await using var b = await Harness.StartAsync();

            var leftTask = a.TakeThisAsync(
                "<take-left@seg.test>",
                Encoding.ASCII.GetBytes("left\r\n.\r\n"));
            var rightTask = b.TakeThisAsync(
                "<take-right@seg.test>",
                Encoding.ASCII.GetBytes("right\r\n.\r\n"));
            Assert.Equal("439 <take-left@seg.test>", await leftTask.WaitAsync(Safety));
            Assert.Equal("439 <take-right@seg.test>", await rightTask.WaitAsync(Safety));
        }

        [Fact]
        public async Task Disconnect_during_take_this_body_ends_without_status()
        {
            await using var harness = await Harness.StartAsync();
            await harness.WriteClientAsync(Encoding.ASCII.GetBytes("TAKETHIS <take-cut@seg.test>\r\n"));
            await harness.WriteClientAsync(Encoding.ASCII.GetBytes("partial-body\r\n"));
            await harness.DisposeTransportAsync();

            // Session must observe peer disconnect while draining; no further protocol status is owed.
            await harness.WaitForSessionEndAsync().WaitAsync(Safety);
        }

        private sealed class Harness : IAsyncDisposable
        {
            private readonly CancellationTokenSource _cts = new();
            private readonly Task _run;
            private readonly PipeTransport _transport;

            private Harness(PipeTransport transport, StorageNntpFeedSession session)
            {
                _transport = transport;
                _run = session.RunAsync(_cts.Token);
            }

            public static async Task<Harness> StartAsync()
            {
                var transport = new PipeTransport();
                var session = new StorageNntpFeedSession(
                    transport,
                    new StorageServerListenerRuntimeOptions(
                        262144,
                        TimeSpan.FromSeconds(30),
                        TimeSpan.FromSeconds(30),
                        8,
                        TimeSpan.FromSeconds(300)),
                    UnavailableHotArticleStore.Instance,
                    NullLogger.Instance,
                    CacheFqdn);
                var harness = new Harness(transport, session);
                var greeting = await harness.ReadLineAsync().WaitAsync(Safety);
                Assert.StartsWith("200 ", greeting, StringComparison.Ordinal);
                return harness;
            }

            public Task WriteClientAsync(byte[] bytes) => _transport.ClientWriteAsync(bytes);

            public async Task DisposeTransportAsync()
            {
                await _transport.DisposeAsync();
            }

            public Task WaitForSessionEndAsync() => _run;

            public async Task<string> CommandAsync(string command)
            {
                await _transport.ClientWriteAsync(Encoding.ASCII.GetBytes(command));
                return await ReadLineAsync();
            }

            public async Task<string> TakeThisAsync(string messageId, byte[] stuffedArticleIncludingTerminator)
            {
                await _transport.ClientWriteAsync(Encoding.ASCII.GetBytes($"TAKETHIS {messageId}\r\n"));
                await _transport.ClientWriteAsync(stuffedArticleIncludingTerminator);
                return await ReadLineAsync();
            }

            public async Task<string> ReadLineAsync()
            {
                using var timeout = new CancellationTokenSource(Safety);
                var buffer = new List<byte>();
                while (true)
                {
                    var chunk = await _transport.ReadServerAsync(timeout.Token);
                    buffer.AddRange(chunk);
                    for (var i = 0; i < buffer.Count - 1; i++)
                    {
                        if (buffer[i] == (byte)'\r' && buffer[i + 1] == (byte)'\n')
                        {
                            var line = Encoding.ASCII.GetString(buffer.GetRange(0, i).ToArray());
                            buffer.RemoveRange(0, i + 2);
                            return line;
                        }
                    }
                }
            }

            public async ValueTask DisposeAsync()
            {
                await _cts.CancelAsync();
                try
                {
                    await _run;
                }
                catch (OperationCanceledException ex)
                {
                    ExpectedException.Ignore(ex);
                }
                catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
                {
                    ExpectedException.Ignore(ex);
                }

                _cts.Dispose();
                await _transport.DisposeAsync();
            }
        }

        private sealed class PipeTransport : IStorageListenerTransport
        {
            private readonly Channel<byte[]> _toServer = Channel.CreateUnbounded<byte[]>();
            private readonly Channel<byte[]> _toClient = Channel.CreateUnbounded<byte[]>();
            private byte[] _pending = [];
            private int _pendingOffset;

            public async ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken)
            {
                if (_pendingOffset >= _pending.Length)
                {
                    while (await _toServer.Reader.WaitToReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        if (_toServer.Reader.TryRead(out _pending!))
                        {
                            _pendingOffset = 0;
                            break;
                        }
                    }

                    if (_pendingOffset >= _pending.Length)
                    {
                        return 0;
                    }
                }

                var count = Math.Min(buffer.Length, _pending.Length - _pendingOffset);
                _pending.AsSpan(_pendingOffset, count).CopyTo(buffer.Span);
                _pendingOffset += count;
                return count;
            }

            public async ValueTask<int> WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken)
            {
                await _toClient.Writer.WriteAsync(buffer.ToArray(), cancellationToken).ConfigureAwait(false);
                return buffer.Length;
            }

            public Task ClientWriteAsync(byte[] frame) => _toServer.Writer.WriteAsync(frame).AsTask();

            public Task<byte[]> ReadServerAsync(CancellationToken cancellationToken) =>
                _toClient.Reader.ReadAsync(cancellationToken).AsTask();

            public ValueTask DisposeAsync()
            {
                _toServer.Writer.TryComplete();
                _toClient.Writer.TryComplete();
                return ValueTask.CompletedTask;
            }
        }
    }
}

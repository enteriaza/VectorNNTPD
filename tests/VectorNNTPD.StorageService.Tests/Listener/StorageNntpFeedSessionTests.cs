using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Tests.TestDoubles;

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
        public async Task Article_OpenStatus_Unavailable_Returns500_WithoutBody()
        {
            var store = new ScriptableOpenHotArticleStore();
            store.SetOpenResult(new HotArticleOpenResult(HotArticleOpenStatus.Unavailable, null, null));
            await using var harness = await Harness.StartAsync(store);

            var status = await harness.CommandAsync("ARTICLE <unavail@map.test>\r\n").WaitAsync(Safety);
            Assert.Equal("500 Storage unavailable", status);
            Assert.Equal(1, store.OpenReadCalls);

            // No multiline body / terminator was emitted; next command must still frame.
            Assert.Equal(
                "205 Connection closing",
                await harness.CommandAsync("QUIT\r\n").WaitAsync(Safety));
        }

        [Fact]
        public async Task Article_OpenStatus_StorageError_Returns403_WithoutBody()
        {
            var store = new ScriptableOpenHotArticleStore();
            store.SetOpenResult(new HotArticleOpenResult(HotArticleOpenStatus.StorageError, null, null));
            await using var harness = await Harness.StartAsync(store);

            var status = await harness.CommandAsync("ARTICLE <storage-err@map.test>\r\n").WaitAsync(Safety);
            Assert.Equal("403 Article not available", status);
            Assert.Equal(1, store.OpenReadCalls);

            Assert.Equal(
                "205 Connection closing",
                await harness.CommandAsync("QUIT\r\n").WaitAsync(Safety));
        }

        [Fact]
        public async Task Article_OpenStatus_Unavailable_And_StorageError_AreDistinct()
        {
            var store = new ScriptableOpenHotArticleStore();
            await using var harness = await Harness.StartAsync(store);

            store.SetOpenResult(new HotArticleOpenResult(HotArticleOpenStatus.Unavailable, null, null));
            Assert.Equal(
                "500 Storage unavailable",
                await harness.CommandAsync("ARTICLE <a@map.test>\r\n").WaitAsync(Safety));

            store.SetOpenResult(new HotArticleOpenResult(HotArticleOpenStatus.StorageError, null, null));
            Assert.Equal(
                "403 Article not available",
                await harness.CommandAsync("ARTICLE <b@map.test>\r\n").WaitAsync(Safety));

            Assert.Equal(2, store.OpenReadCalls);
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
            await harness.CompleteClientAsync();

            // Session must observe peer disconnect while framing; no further protocol status is owed.
            await harness.WaitForSessionEndAsync().WaitAsync(Safety);
        }

        private sealed class Harness : IAsyncDisposable
        {
            private readonly CancellationTokenSource _cts = new();
            private readonly Task _run;
            private readonly DuplexPipeStorageListenerTransport _transport;
            private readonly byte[] _readScratch = new byte[4096];
            private readonly List<byte> _pendingServer = [];

            private Harness(DuplexPipeStorageListenerTransport transport, StorageNntpFeedSession session)
            {
                _transport = transport;
                _run = session.RunAsync(_cts.Token);
            }

            public static Task<Harness> StartAsync() =>
                StartAsync(UnavailableHotArticleStore.Instance);

            public static async Task<Harness> StartAsync(IHotArticleStore hotStore)
            {
                var transport = new DuplexPipeStorageListenerTransport();
                var session = new StorageNntpFeedSession(
                    transport,
                    new StorageServerListenerRuntimeOptions(
                        262144,
                        TimeSpan.FromSeconds(30),
                        TimeSpan.FromSeconds(30),
                        8,
                        TimeSpan.FromSeconds(300)),
                    hotStore,
                    NullLogger.Instance,
                    CacheFqdn);
                var harness = new Harness(transport, session);
                var greeting = await harness.ReadLineAsync().WaitAsync(Safety);
                Assert.StartsWith("200 ", greeting, StringComparison.Ordinal);
                return harness;
            }

            public Task WriteClientAsync(byte[] bytes) => WriteClientAsync(bytes.AsMemory());

            public async Task WriteClientAsync(ReadOnlyMemory<byte> bytes)
            {
                var memory = _transport.ClientWriter.GetMemory(bytes.Length);
                bytes.CopyTo(memory);
                _transport.ClientWriter.Advance(bytes.Length);
                await _transport.ClientWriter.FlushAsync().ConfigureAwait(false);
            }

            public async Task CompleteClientAsync()
            {
                await _transport.ClientWriter.CompleteAsync().ConfigureAwait(false);
            }

            public Task WaitForSessionEndAsync() => _run;

            public async Task<string> CommandAsync(string command)
            {
                await WriteClientAsync(Encoding.ASCII.GetBytes(command));
                return await ReadLineAsync();
            }

            public async Task<string> TakeThisAsync(string messageId, byte[] stuffedArticleIncludingTerminator)
            {
                await WriteClientAsync(Encoding.ASCII.GetBytes($"TAKETHIS {messageId}\r\n"));
                await WriteClientAsync(stuffedArticleIncludingTerminator);
                return await ReadLineAsync();
            }

            public async Task<string> ReadLineAsync()
            {
                using var timeout = new CancellationTokenSource(Safety);
                while (true)
                {
                    for (var i = 0; i < _pendingServer.Count - 1; i++)
                    {
                        if (_pendingServer[i] == (byte)'\r' && _pendingServer[i + 1] == (byte)'\n')
                        {
                            var line = Encoding.ASCII.GetString(_pendingServer.GetRange(0, i).ToArray());
                            _pendingServer.RemoveRange(0, i + 2);
                            return line;
                        }
                    }

                    var result = await _transport.ClientReader.ReadAsync(timeout.Token).ConfigureAwait(false);
                    if (result.Buffer.IsEmpty && result.IsCompleted)
                    {
                        throw new EndOfStreamException("Server closed without a response line.");
                    }

                    foreach (var segment in result.Buffer)
                    {
                        _pendingServer.AddRange(segment.ToArray());
                    }

                    _transport.ClientReader.AdvanceTo(result.Buffer.End);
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
    }
}

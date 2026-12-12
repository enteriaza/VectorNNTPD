using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Listener
{
    /// <summary>
    /// Protocol regressions for <see cref="StorageNntpFeedSession"/> over a duplex pipe: ARTICLE status
    /// mapping, TAKETHIS drain-on-reject, syntax errors, unsupported commands, concurrent sessions, and
    /// disconnect mid-body without a owed status line.
    /// </summary>
    public sealed class StorageNntpFeedSessionTests
    {
        /// <summary>FQDN hop injected into the session under test for Path rewrite context.</summary>
        private const string CacheFqdn = "cache01.usenet.ninja";

        /// <summary>Per-await safety bound so hung sessions fail the test instead of hanging the host.</summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(10);

        /// <summary>
        /// Asserts ARTICLE against the default unavailable hot store returns <c>500 Storage unavailable</c>.
        /// </summary>
        [Fact]
        public async Task Article_returns_storage_unavailable()
        {
            await using var harness = await Harness.StartAsync();
            var status = await harness.CommandAsync("ARTICLE <want@seg.test>\r\n").WaitAsync(Safety);
            Assert.Equal("500 Storage unavailable", status);
        }

        /// <summary>
        /// Asserts <see cref="HotArticleOpenStatus.Unavailable"/> maps to <c>500</c> with no multiline body
        /// so the next command (QUIT) still frames correctly.
        /// </summary>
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

        /// <summary>
        /// Asserts <see cref="HotArticleOpenStatus.StorageError"/> maps to <c>403 Article not available</c>
        /// without a body, leaving the session usable for QUIT.
        /// </summary>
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

        /// <summary>
        /// Asserts Unavailable and StorageError remain distinct status mappings across consecutive ARTICLE commands.
        /// </summary>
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

        /// <summary>
        /// Asserts TAKETHIS against a not-ready hot store settles <c>439</c> with the command Message-ID.
        /// </summary>
        [Fact]
        public async Task TakeThis_returns_439_when_hot_store_not_ready()
        {
            await using var harness = await Harness.StartAsync();
            var status = await harness.TakeThisAsync(
                "<take-shell@seg.test>",
                Encoding.ASCII.GetBytes("Subject: x\r\n\r\nbody\r\n.\r\n")).WaitAsync(Safety);
            Assert.Equal("439 <take-shell@seg.test>", status);
        }

        /// <summary>
        /// Asserts a rejected TAKETHIS still drains the stuffed body so the following QUIT command frames.
        /// </summary>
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

        /// <summary>
        /// Asserts TAKETHIS without a Message-ID argument returns <c>501</c> and does not require a following
        /// body terminator before the next command can be framed.
        /// </summary>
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

        /// <summary>Asserts ARTICLE without a Message-ID argument returns <c>501 Syntax error</c>.</summary>
        [Fact]
        public async Task Article_syntax_error_for_missing_message_id()
        {
            await using var harness = await Harness.StartAsync();
            var status = await harness.CommandAsync("ARTICLE\r\n").WaitAsync(Safety);
            Assert.Equal("501 Syntax error", status);
        }

        /// <summary>
        /// Asserts CAPABILITIES, MODE STREAM, and CHECK are unknown (<c>500</c>) while QUIT still closes cleanly.
        /// </summary>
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

        /// <summary>
        /// Asserts two independent sessions each receive their own <c>439</c> when the hot store is not ready.
        /// </summary>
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

        /// <summary>
        /// Asserts peer disconnect mid-TAKETHIS body ends the session without emitting a protocol status line.
        /// </summary>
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

        /// <summary>
        /// Duplex-pipe client harness that runs one <see cref="StorageNntpFeedSession"/> and exposes
        /// command/TAKETHIS helpers with CRLF line reads from the server pipe.
        /// </summary>
        private sealed class Harness : IAsyncDisposable
        {
            /// <summary>Cancels <see cref="_run"/> on dispose.</summary>
            private readonly CancellationTokenSource _cts = new();

            /// <summary>Background session task started in the constructor.</summary>
            private readonly Task _run;

            /// <summary>Client/server duplex pipe transport under the session.</summary>
            private readonly DuplexPipeStorageListenerTransport _transport;

            /// <summary>Reserved read scratch buffer (line assembly uses <see cref="_pendingServer"/>).</summary>
            private readonly byte[] _readScratch = new byte[4096];

            /// <summary>Buffered server octets awaiting CRLF line extraction.</summary>
            private readonly List<byte> _pendingServer = [];

            /// <summary>Binds transport and starts <paramref name="session"/> on <see cref="_cts"/>.</summary>
            /// <param name="transport">Duplex pipe owned by this harness.</param>
            /// <param name="session">Feed session already constructed against <paramref name="transport"/>.</param>
            private Harness(DuplexPipeStorageListenerTransport transport, StorageNntpFeedSession session)
            {
                _transport = transport;
                _run = session.RunAsync(_cts.Token);
            }

            /// <summary>Starts a session backed by <see cref="UnavailableHotArticleStore"/>.</summary>
            /// <returns>Harness past the <c>200</c> greeting.</returns>
            public static Task<Harness> StartAsync() =>
                StartAsync(UnavailableHotArticleStore.Instance);

            /// <summary>Starts a session against the supplied hot store and consumes the greeting line.</summary>
            /// <param name="hotStore">Store used for ARTICLE/TAKETHIS under test.</param>
            /// <returns>Harness ready for client commands.</returns>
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

            /// <summary>Writes ASCII command or body octets to the client pipe writer.</summary>
            /// <param name="bytes">Octets to flush.</param>
            public Task WriteClientAsync(byte[] bytes) => WriteClientAsync(bytes.AsMemory());

            /// <summary>Writes client octets and flushes the pipe writer.</summary>
            /// <param name="bytes">Octets to flush.</param>
            public async Task WriteClientAsync(ReadOnlyMemory<byte> bytes)
            {
                var memory = _transport.ClientWriter.GetMemory(bytes.Length);
                bytes.CopyTo(memory);
                _transport.ClientWriter.Advance(bytes.Length);
                await _transport.ClientWriter.FlushAsync().ConfigureAwait(false);
            }

            /// <summary>Completes the client writer to simulate peer disconnect.</summary>
            public async Task CompleteClientAsync()
            {
                await _transport.ClientWriter.CompleteAsync().ConfigureAwait(false);
            }

            /// <summary>Awaitable that completes when the session run finishes.</summary>
            /// <returns>The background session task.</returns>
            public Task WaitForSessionEndAsync() => _run;

            /// <summary>Writes one command line and reads the single-line status response.</summary>
            /// <param name="command">CRLF-terminated NNTP command text.</param>
            /// <returns>Server status line without CRLF.</returns>
            public async Task<string> CommandAsync(string command)
            {
                await WriteClientAsync(Encoding.ASCII.GetBytes(command));
                return await ReadLineAsync();
            }

            /// <summary>Sends TAKETHIS with Message-ID and stuffed article including terminator, then reads status.</summary>
            /// <param name="messageId">Angle-bracket Message-ID argument.</param>
            /// <param name="stuffedArticleIncludingTerminator">Body octets ending with <c>.\r\n</c>.</param>
            /// <returns>Server status line without CRLF.</returns>
            public async Task<string> TakeThisAsync(string messageId, byte[] stuffedArticleIncludingTerminator)
            {
                await WriteClientAsync(Encoding.ASCII.GetBytes($"TAKETHIS {messageId}\r\n"));
                await WriteClientAsync(stuffedArticleIncludingTerminator);
                return await ReadLineAsync();
            }

            /// <summary>Reads one CRLF-terminated server line with a safety timeout.</summary>
            /// <returns>Line text without the trailing CRLF.</returns>
            /// <exception cref="EndOfStreamException">Server closed before a complete line arrived.</exception>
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

            /// <summary>Cancels the session, awaits completion, and disposes the transport.</summary>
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

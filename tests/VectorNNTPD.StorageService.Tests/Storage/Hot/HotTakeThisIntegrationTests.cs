using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot
{
    /// <summary>
    /// End-to-end TLS TAKETHIS / ARTICLE against the Storage listener: <c>239</c> after memory publish
    /// (queue admission, not durability), command Message-ID identity, wire-stuffing preservation, and
    /// exact ARTICLE bytes.
    /// </summary>
    public sealed class HotTakeThisIntegrationTests
    {
        /// <summary>
        /// Upper bound for WaitAsync on dump/idle waits in this fixture.
        /// </summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(15);
        /// <summary>
        /// TAKETHIS publishes into RAM and returns <c>239</c> after memory publish (admission, not durability).
        /// </summary>
        [Fact]
        public async Task TakeThis_Publishes_AndReturns239_AfterMemoryPublish()
        {
            await using var harness = await StoreHarness.CreateAsync();
            var messageId = "<take@example>"u8.ToArray();
            var article = "Message-ID: <take@example>\r\nSubject: t\r\n\r\nhello\r\n"u8.ToArray();
            var expectedStored =
                "Message-ID: <take@example>\r\nSubject: t\r\nPath: news.usenet.ninja!cache01.test\r\n\r\nhello\r\n"u8.ToArray();
            await using var transport = new DuplexPipeStorageListenerTransport();
            var inbox = CreateInbox();
            var session = CreateSession(transport, harness.Store);
            var run = session.RunAsync(CancellationToken.None);

            await ExpectGreetingAsync(transport, inbox);
            await WriteTakeThisAsync(transport, messageId, article);
            Assert.Equal("239 <take@example>", await ReadLineAsync(transport, inbox));
            await WriteAsync(transport, "QUIT\r\n"u8.ToArray());
            Assert.Equal("205 Connection closing", await ReadLineAsync(transport, inbox));
            Assert.Equal(StorageNntpFeedSessionEndReason.Closed, await run.WaitAsync(Safety));

            var id = HashedMessageId.FromMessageId(messageId);
            var open = await harness.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(expectedStored, ms.ToArray());
            }

            Assert.True(harness.Store.TryGetLocator(id, out var locator));
            Assert.Equal(locator, open.AbsolutePath);
        }

        /// <summary>
        /// TAKETHIS uses the command-line Message-ID for identity; article headers are not compared for identity.
        /// </summary>
        [Fact]
        public async Task TakeThis_UsesCommandMessageId_WithoutHeaderComparison()
        {
            await using var harness = await StoreHarness.CreateAsync();
            var messageId = "<cmd@example>"u8.ToArray();
            var article = "Message-ID: <other@example>\r\n\r\nbody\r\n"u8.ToArray();
            var expectedStored =
                "Message-ID: <other@example>\r\nPath: news.usenet.ninja!cache01.test\r\n\r\nbody\r\n"u8.ToArray();
            await using var transport = new DuplexPipeStorageListenerTransport();
            var inbox = CreateInbox();
            var session = CreateSession(transport, harness.Store);
            var run = session.RunAsync(CancellationToken.None);

            await ExpectGreetingAsync(transport, inbox);
            await WriteTakeThisAsync(transport, messageId, article);
            Assert.Equal("239 <cmd@example>", await ReadLineAsync(transport, inbox));
            await WriteAsync(transport, "QUIT\r\n"u8.ToArray());
            Assert.Equal("205 Connection closing", await ReadLineAsync(transport, inbox));
            await run.WaitAsync(Safety);

            var open = await harness.Store.OpenReadAsync(HashedMessageId.FromMessageId(messageId), CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(expectedStored, ms.ToArray());
            }
        }

        /// <summary>
        /// Stored article retains NNTP wire-stuffed octets (including stuffed leading dots).
        /// </summary>
        [Fact]
        public async Task TakeThis_PreservesWireStuffing_InStoredArticle()
        {
            await using var harness = await StoreHarness.CreateAsync();
            var messageId = "<stuff@example>"u8.ToArray();
            var article = "Message-ID: <stuff@example>\r\n\r\n..dotted-line\r\n"u8.ToArray();
            var expectedStored =
                "Message-ID: <stuff@example>\r\nPath: news.usenet.ninja!cache01.test\r\n\r\n..dotted-line\r\n"u8.ToArray();
            await using var transport = new DuplexPipeStorageListenerTransport();
            var inbox = CreateInbox();
            var session = CreateSession(transport, harness.Store);
            var run = session.RunAsync(CancellationToken.None);

            await ExpectGreetingAsync(transport, inbox);
            await WriteTakeThisAsync(transport, messageId, article);
            Assert.Equal("239 <stuff@example>", await ReadLineAsync(transport, inbox));
            await WriteAsync(transport, "QUIT\r\n"u8.ToArray());
            Assert.Equal("205 Connection closing", await ReadLineAsync(transport, inbox));
            await run.WaitAsync(Safety);

            var open = await harness.Store.OpenReadAsync(HashedMessageId.FromMessageId(messageId), CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(expectedStored, ms.ToArray());
            }
        }

        /// <summary>
        /// Invalid Message-ID on TAKETHIS returns <c>501</c> and does not publish.
        /// </summary>
        [Fact]
        public async Task TakeThis_InvalidMessageId_Is501_WithoutPublish()
        {
            await using var harness = await StoreHarness.CreateAsync();
            await using var transport = new DuplexPipeStorageListenerTransport();
            var inbox = CreateInbox();
            var session = CreateSession(transport, harness.Store);
            var run = session.RunAsync(CancellationToken.None);

            await ExpectGreetingAsync(transport, inbox);
            await WriteAsync(transport, "TAKETHIS not-a-msgid\r\n"u8.ToArray());
            Assert.Equal("501 Syntax error", await ReadLineAsync(transport, inbox));
            await WriteAsync(transport, "QUIT\r\n"u8.ToArray());
            Assert.Equal("205 Connection closing", await ReadLineAsync(transport, inbox));
            await run.WaitAsync(Safety);
        }

        /// <summary>
        /// ARTICLE after TAKETHIS returns the exact stored wire octets.
        /// </summary>
        [Fact]
        public async Task TakeThis_ThenArticle_ReturnsExactStoredWireBytes()
        {
            await using var harness = await StoreHarness.CreateAsync();
            var messageId = "<roundtrip@example>"u8.ToArray();
            var article = "Message-ID: <roundtrip@example>\r\nSubject: rt\r\n\r\n..stuffed\r\nbody\r\n"u8.ToArray();
            var expectedStored =
                "Message-ID: <roundtrip@example>\r\nSubject: rt\r\nPath: news.usenet.ninja!cache01.test\r\n\r\n..stuffed\r\nbody\r\n"u8.ToArray();
            await using var transport = new DuplexPipeStorageListenerTransport();
            var inbox = CreateInbox();
            var session = CreateSession(transport, harness.Store);
            var run = session.RunAsync(CancellationToken.None);

            await ExpectGreetingAsync(transport, inbox);
            await WriteTakeThisAsync(transport, messageId, article);
            Assert.Equal("239 <roundtrip@example>", await ReadLineAsync(transport, inbox));

            await WriteAsync(transport, "ARTICLE <roundtrip@example>\r\n"u8.ToArray());
            Assert.Equal("220 0 <roundtrip@example> article follows", await ReadLineAsync(transport, inbox));
            var returned = await ReadMultilinePayloadAsync(transport, inbox);
            Assert.Equal(expectedStored, returned);

            await WriteAsync(transport, "QUIT\r\n"u8.ToArray());
            Assert.Equal("205 Connection closing", await ReadLineAsync(transport, inbox));
            await run.WaitAsync(Safety);
        }

        /// <summary>
        /// ARTICLE for an unknown Message-ID returns <c>430</c>.
        /// </summary>
        [Fact]
        public async Task Article_Miss_Returns430()
        {
            await using var harness = await StoreHarness.CreateAsync();
            await using var transport = new DuplexPipeStorageListenerTransport();
            var inbox = CreateInbox();
            var session = CreateSession(transport, harness.Store);
            var run = session.RunAsync(CancellationToken.None);

            await ExpectGreetingAsync(transport, inbox);
            await WriteAsync(transport, "ARTICLE <missing@example>\r\n"u8.ToArray());
            Assert.Equal("430 No Such Article Found", await ReadLineAsync(transport, inbox));
            await WriteAsync(transport, "QUIT\r\n"u8.ToArray());
            Assert.Equal("205 Connection closing", await ReadLineAsync(transport, inbox));
            await run.WaitAsync(Safety);
        }

        /// <summary>
        /// Verifies article when store not ready returns500.
        /// </summary>
        [Fact]
        public async Task Article_WhenStoreNotReady_Returns500()
        {
            await using var transport = new DuplexPipeStorageListenerTransport();
            var inbox = CreateInbox();
            var session = CreateSession(transport, UnavailableHotArticleStore.Instance);
            var run = session.RunAsync(CancellationToken.None);

            await ExpectGreetingAsync(transport, inbox);
            await WriteAsync(transport, "ARTICLE <want@example>\r\n"u8.ToArray());
            Assert.Equal("500 Storage unavailable", await ReadLineAsync(transport, inbox));
            await WriteAsync(transport, "QUIT\r\n"u8.ToArray());
            Assert.Equal("205 Connection closing", await ReadLineAsync(transport, inbox));
            await run.WaitAsync(Safety);
        }

        /// <summary>
        /// Supports CreateSession.
        /// </summary>
        /// <param name="transport">The transport argument.</param>
        /// <param name="store">Store under test.</param>
        private static StorageNntpFeedSession CreateSession(
            IStorageListenerTransport transport,
            IHotArticleStore store) =>
            new(
                transport,
                new StorageServerListenerRuntimeOptions(
                    ParserAccumulationMaxBytes: 64 * 1024,
                    TlsHandshakeTimeout: TimeSpan.FromSeconds(5),
                    IoProgressTimeout: TimeSpan.FromSeconds(5),
                    MaxActiveConnections: 8,
                    ArticleReceiveTimeout: TimeSpan.FromSeconds(5)),
                store,
                NullLogger.Instance,
                "cache01.test");

        /// <summary>
        /// Verifies expect greeting.
        /// </summary>
        /// <param name="transport">The transport argument.</param>
        /// <param name="inbox">The inbox argument.</param>
        private static async Task ExpectGreetingAsync(
            DuplexPipeStorageListenerTransport transport,
            ClientInbox inbox)
        {
            var greeting = await ReadLineAsync(transport, inbox).WaitAsync(Safety);
            Assert.StartsWith("200 ", greeting, StringComparison.Ordinal);
        }

        /// <summary>
        /// Verifies write take this.
        /// </summary>
        /// <param name="transport">The transport argument.</param>
        /// <param name="messageId">Message-ID octets or text.</param>
        /// <param name="articleWithoutTerminator">The articleWithoutTerminator argument.</param>
        private static async Task WriteTakeThisAsync(
            DuplexPipeStorageListenerTransport transport,
            byte[] messageId,
            byte[] articleWithoutTerminator)
        {
            var command = "TAKETHIS "u8.ToArray().Concat(messageId).Concat("\r\n"u8.ToArray()).ToArray();
            await WriteAsync(transport, command);
            await WriteAsync(transport, articleWithoutTerminator.Concat(".\r\n"u8.ToArray()).ToArray());
        }

        /// <summary>
        /// Verifies write.
        /// </summary>
        /// <param name="transport">The transport argument.</param>
        /// <param name="bytes">The bytes argument.</param>
        private static async Task WriteAsync(DuplexPipeStorageListenerTransport transport, byte[] bytes)
        {
            var memory = transport.ClientWriter.GetMemory(bytes.Length);
            bytes.CopyTo(memory.Span);
            transport.ClientWriter.Advance(bytes.Length);
            await transport.ClientWriter.FlushAsync().ConfigureAwait(false);
        }

        /// <summary>
        /// Shared receive scratch for one client connection so line and multiline framing
        /// do not discard bytes already pulled from the pipe.
        /// </summary>
        private sealed class ClientInbox
        {
            /// <summary>
            /// Pending for the harness.
            /// </summary>
            public List<byte> Pending { get; } = [];
        }

        /// <summary>
        /// Supports CreateInbox.
        /// </summary>
        /// <param name="new">The new argument.</param>
        private static ClientInbox CreateInbox() => new();

        /// <summary>
        /// Verifies read line.
        /// </summary>
        /// <param name="transport">The transport argument.</param>
        /// <param name="inbox">The inbox argument.</param>
        private static async Task<string> ReadLineAsync(
            DuplexPipeStorageListenerTransport transport,
            ClientInbox inbox)
        {
            var pending = inbox.Pending;
            using var timeout = new CancellationTokenSource(Safety);
            while (true)
            {
                for (var i = 0; i < pending.Count - 1; i++)
                {
                    if (pending[i] == (byte)'\r' && pending[i + 1] == (byte)'\n')
                    {
                        var line = Encoding.ASCII.GetString(pending.GetRange(0, i).ToArray());
                        pending.RemoveRange(0, i + 2);
                        return line;
                    }
                }

                await ReadMoreAsync(transport, pending, timeout.Token).ConfigureAwait(false);
            }
        }

        /// <summary>Reads multiline ARTICLE payload until a lone <c>.CRLF</c> terminator; returns body without terminator.</summary>
        private static async Task<byte[]> ReadMultilinePayloadAsync(
            DuplexPipeStorageListenerTransport transport,
            ClientInbox inbox)
        {
            var pending = inbox.Pending;
            using var timeout = new CancellationTokenSource(Safety);
            while (true)
            {
                for (var i = 0; i < pending.Count - 2; i++)
                {
                    if (pending[i] == (byte)'.'
                        && pending[i + 1] == (byte)'\r'
                        && pending[i + 2] == (byte)'\n'
                        && (i == 0 || pending[i - 1] == (byte)'\n'))
                    {
                        var payload = pending.GetRange(0, i).ToArray();
                        pending.RemoveRange(0, i + 3);
                        return payload;
                    }
                }

                await ReadMoreAsync(transport, pending, timeout.Token).ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Verifies read more.
        /// </summary>
        /// <param name="transport">The transport argument.</param>
        /// <param name="pending">The pending argument.</param>
        /// <param name="cancellationToken">The cancellationToken argument.</param>
        private static async Task ReadMoreAsync(
            DuplexPipeStorageListenerTransport transport,
            List<byte> pending,
            CancellationToken cancellationToken)
        {
            var result = await transport.ClientReader.ReadAsync(cancellationToken).ConfigureAwait(false);
            if (result.Buffer.IsEmpty && result.IsCompleted)
            {
                throw new EndOfStreamException("Server closed without completing the response.");
            }

            foreach (var segment in result.Buffer)
            {
                pending.AddRange(segment.ToArray());
            }

            transport.ClientReader.AdvanceTo(result.Buffer.End);
        }

        /// <summary>
        /// Temp multi-tier store harness (hot, cold JBOD paths, optional IoGate set) for OpenRead policy tests.
        /// </summary>
        private sealed class StoreHarness : IAsyncDisposable
        {
            /// <summary>
            /// Creates a harness owning temporary directories and the opened store under test.
            /// </summary>
            /// <param name="root">The root argument.</param>
            /// <param name="store">The store argument.</param>
            private StoreHarness(string root, MemoryDumpSegmentStore store)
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
            /// Creates and opens the scenario harness under a unique temp root.
            /// </summary>
            /// <returns>Async result for the helper.</returns>
            public static async Task<StoreHarness> CreateAsync()
            {
                var root = Path.Join(Path.GetTempPath(), "hot-takethis-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(root);
                var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = MemoryDumpSegmentOptions.DefaultSegmentCapacityBytes,
                    LogicalMaxBytes = 1L << 30,
                    PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                });
                await store.OpenAsync();
                return new StoreHarness(root, store);
            }

            /// <summary>
            /// Releases owned store/index resources and deletes temporary directories when configured.
            /// </summary>
            public async ValueTask DisposeAsync()
            {
                await Store.DisposeAsync();
                try
                {
                    Directory.Delete(Root, true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup.
                }
            }
        }
    }
}

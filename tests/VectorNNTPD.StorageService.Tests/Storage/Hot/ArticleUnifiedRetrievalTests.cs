using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Messaging.Cache;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.RabbitMq;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Tests.Fixtures;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot
{
    /// <summary>
    /// Unified ARTICLE / OpenRead / presence across live RAM, published hot <c>.hsg</c>, and published
    /// cold: exact stored wire octets, sequential ARTICLE body drain, and cache.requests hit while still
    /// RAM-only.
    /// </summary>
    public sealed class ArticleUnifiedRetrievalTests
    {
        /// <summary>
        /// Upper bound for WaitAsync on dump/idle waits in this fixture.
        /// </summary>
        private static readonly TimeSpan Safety = TimeSpan.FromSeconds(20);
        /// <summary>
        /// After PublishAsync, OpenRead and ContainsPublished succeed before any <c>.hsg</c> exists on disk.
        /// </summary>
        [Fact]
        public async Task Publish_ReadableAndPresent_BeforeAnyHsgFile()
        {
            await using var h = await StoreHarness.CreateAsync();
            var messageId = "<ram-immediate@example>"u8.ToArray();
            var id = HashedMessageId.FromMessageId(messageId);
            var article = "Message-ID: <ram-immediate@example>\r\n\r\nbody\r\n"u8.ToArray();

            var publish = await h.Store.PublishAsync(id, article, CancellationToken.None);
            Assert.Equal(HotArticlePublishStatus.Published, publish.Status);
            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentFiles(h.Root));
            Assert.True(h.Store.ContainsPublished(id));

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }

            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentFiles(h.Root));
        }

        /// <summary>
        /// Verifies take this then article before .hsg returns exact bytes.
        /// </summary>
        [Fact]
        public async Task TakeThis_ThenArticle_BeforeHsg_ReturnsExactBytes()
        {
            await using var h = await StoreHarness.CreateAsync();
            var messageId = "<nntp-ram@example>"u8.ToArray();
            var article = "Message-ID: <nntp-ram@example>\r\nSubject: r\r\n\r\n..stuffed\r\n"u8.ToArray();
            var expectedStored =
                "Message-ID: <nntp-ram@example>\r\nSubject: r\r\nPath: news.usenet.ninja!cache01.test\r\n\r\n..stuffed\r\n"u8.ToArray();
            await using var transport = new DuplexPipeStorageListenerTransport();
            var inbox = new ClientInbox();
            var session = CreateSession(transport, h.Store);
            var run = session.RunAsync(CancellationToken.None);

            await ExpectGreetingAsync(transport, inbox);
            await WriteTakeThisAsync(transport, messageId, article);
            Assert.Equal("239 <nntp-ram@example>", await ReadLineAsync(transport, inbox));
            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentFiles(h.Root));

            await WriteAsync(transport, "ARTICLE <nntp-ram@example>\r\n"u8.ToArray());
            Assert.Equal("220 0 <nntp-ram@example> article follows", await ReadLineAsync(transport, inbox));
            Assert.Equal(expectedStored, await ReadMultilinePayloadAsync(transport, inbox));
            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentFiles(h.Root));

            await WriteAsync(transport, "QUIT\r\n"u8.ToArray());
            Assert.Equal("205 Connection closing", await ReadLineAsync(transport, inbox));
            await run.WaitAsync(Safety);
        }

        /// <summary>
        /// Verifies after hot dump open read returns exact bytes from disk.
        /// </summary>
        [Fact]
        public async Task AfterHotDump_OpenRead_ReturnsExactBytesFromDisk()
        {
            await using var h = await StoreHarness.CreateAsync();
            var id = HashedMessageId.FromMessageId("<hot-disk@example>"u8);
            var article = "Message-ID: <hot-disk@example>\r\n\r\nhot\r\n"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, article, CancellationToken.None)).Status);

            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();
            var files = SegmentPathLayout.EnumerateHotSegmentFiles(h.Root).ToArray();
            Assert.NotEmpty(files);

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }
        }

        /// <summary>
        /// Verifies after cold publish open read and article return exact bytes.
        /// </summary>
        [Fact]
        public async Task AfterColdPublish_OpenReadAndArticle_ReturnExactBytes()
        {
            await using var h = await StoreHarness.CreateAsync();
            var messageId = "<cold-tier@example>"u8.ToArray();
            var id = HashedMessageId.FromMessageId(messageId);
            var article = "Message-ID: <cold-tier@example>\r\nSubject: cold\r\n\r\n..dotted\r\nbody\r\n"u8.ToArray();

            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, article, CancellationToken.None)).Status);
            await h.Store.SealActiveAsync();
            await h.Store.WaitForIdleDumpAsync();

            var hotFile = SegmentPathLayout.EnumerateHotSegmentFiles(h.Root).Single();
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            Assert.Equal(ParseSegmentId(hotFile), victim.SegmentId);

            var jbod = Path.Join(h.TempRoot, "jbod");
            var coldFinal = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
            File.Copy(hotFile, coldFinal);
            h.Store.PublishColdSegmentLocation(victim, coldFinal, "jbod-0000");
            Assert.True(h.Store.IsColdSegment(victim.SegmentId));
            Assert.True(File.Exists(coldFinal));

            var open = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }

            await using var transport = new DuplexPipeStorageListenerTransport();
            var inbox = new ClientInbox();
            var session = CreateSession(transport, h.Store);
            var run = session.RunAsync(CancellationToken.None);
            await ExpectGreetingAsync(transport, inbox);
            await WriteAsync(transport, "ARTICLE <cold-tier@example>\r\n"u8.ToArray());
            Assert.Equal("220 0 <cold-tier@example> article follows", await ReadLineAsync(transport, inbox));
            Assert.Equal(article, await ReadMultilinePayloadAsync(transport, inbox));
            await WriteAsync(transport, "QUIT\r\n"u8.ToArray());
            Assert.Equal("205 Connection closing", await ReadLineAsync(transport, inbox));
            await run.WaitAsync(Safety);
        }

        /// <summary>
        /// Verifies article commands are sequential second waits for first body.
        /// </summary>
        [Fact]
        public async Task Article_CommandsAreSequential_SecondWaitsForFirstBody()
        {
            await using var h = await StoreHarness.CreateAsync();
            var a = "Message-ID: <seq-a@example>\r\n\r\na\r\n"u8.ToArray();
            var b = "Message-ID: <seq-b@example>\r\n\r\nb\r\n"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(HashedMessageId.FromMessageId("<seq-a@example>"u8), a, CancellationToken.None)).Status);
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(HashedMessageId.FromMessageId("<seq-b@example>"u8), b, CancellationToken.None)).Status);

            await using var transport = new DuplexPipeStorageListenerTransport();
            var inbox = new ClientInbox();
            var session = CreateSession(transport, h.Store);
            var run = session.RunAsync(CancellationToken.None);
            await ExpectGreetingAsync(transport, inbox);

            await WriteAsync(transport, "ARTICLE <seq-a@example>\r\n"u8.ToArray());
            Assert.Equal("220 0 <seq-a@example> article follows", await ReadLineAsync(transport, inbox));
            Assert.Equal(a, await ReadMultilinePayloadAsync(transport, inbox));

            await WriteAsync(transport, "ARTICLE <seq-b@example>\r\n"u8.ToArray());
            Assert.Equal("220 0 <seq-b@example> article follows", await ReadLineAsync(transport, inbox));
            Assert.Equal(b, await ReadMultilinePayloadAsync(transport, inbox));

            await WriteAsync(transport, "QUIT\r\n"u8.ToArray());
            Assert.Equal("205 Connection closing", await ReadLineAsync(transport, inbox));
            await run.WaitAsync(Safety);
        }

        /// <summary>
        /// Verifies cache requests hit when article only in RAM before dump.
        /// </summary>
        [Fact]
        public async Task CacheRequests_Hit_WhenArticleOnlyInRam_BeforeDump()
        {
            await using var h = await StoreHarness.CreateAsync();
            var id = HashedMessageId.FromMessageId("<rpc-ram@example>"u8);
            var article = "x\r\n"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, article, CancellationToken.None)).Status);
            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentFiles(h.Root));
            Assert.True(h.Store.ContainsPublished(id));

            var articleId = ArticleId.ParseLowerHex(id.ToLowerHexString());
            var consume = new RecordingManualAckChannel(generation: 1);
            var publish = new RecordingPublishChannel(generation: 1);
            var runtime = StorageServerRuntimeOptionsFactory.Create(StorageServerTestOptions.CreateValid());
            var requestId = Guid.Parse("00000000-0000-0000-0000-0000000000aa");
            var correlationId = Guid.NewGuid().ToString("D");
            const string replyTo = "reader.reply.q";
            var body = StorageArticleLookupWireProtocol.SerializeRequestV1(
                new StorageArticleLookupRequest(
                    StorageArticleLookupWireProtocol.CurrentVersion,
                    requestId,
                    articleId));
            var delivery = new RabbitMqManualAckDelivery(
                9,
                body,
                correlationId,
                replyTo,
                StorageArticleLookupWireProtocol.JsonContentType,
                RequestIdHeader: null,
                Redelivered: false,
                RoutingKey: string.Empty,
                Exchange: CacheFleetTopology.RequestsExchangeName,
                ConsumerTag: "test",
                Generation: 1);

            var settlement = await StorageCacheRequestsProcessor.ProcessAsync(
                delivery,
                consume,
                publish,
                h.Store,
                runtime,
                static () => true,
                NullLogger.Instance,
                TimeSpan.FromSeconds(10),
                CancellationToken.None);

            Assert.Equal(StorageCacheRequestsProcessor.Settlement.Acknowledged, settlement);
            Assert.Equal([9UL], consume.Acks);
            var publication = Assert.Single(publish.Publications);
            Assert.True(
                StorageArticleLookupWireProtocol.TryParseResponseV1(
                    publication.Body.Span,
                    out var response,
                    out _));
            Assert.Equal(articleId, response!.ArticleId);
            Assert.Equal(runtime.BindPortTls, response.ListenerPort);
            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentFiles(h.Root));
        }

        /// <summary>
        /// Verifies readable while sealed buffer dumping then from hot.
        /// </summary>
        [Fact]
        public async Task Readable_WhileSealedBufferDumping_ThenFromHot()
        {
            await using var h = await StoreHarness.CreateAsync();
            var id = HashedMessageId.FromMessageId("<during-dump@example>"u8);
            var article = "Message-ID: <during-dump@example>\r\n\r\ndump\r\n"u8.ToArray();
            Assert.Equal(
                HotArticlePublishStatus.Published,
                (await h.Store.PublishAsync(id, article, CancellationToken.None)).Status);

            var openBefore = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, openBefore.Status);
            Assert.NotNull(openBefore.Stream);

            var seal = h.Store.SealActiveAsync();
            var openDuring = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, openDuring.Status);
            await using (openDuring.Stream)
            {
                using var ms = new MemoryStream();
                await openDuring.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }

            await using (openBefore.Stream)
            {
                using var ms = new MemoryStream();
                await openBefore.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }

            await seal;
            await h.Store.WaitForIdleDumpAsync();
            Assert.NotEmpty(SegmentPathLayout.EnumerateHotSegmentFiles(h.Root));

            var openAfter = await h.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, openAfter.Status);
            await using (openAfter.Stream)
            {
                using var ms = new MemoryStream();
                await openAfter.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }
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
        /// Parses the segment id from a hot .hsg file name.
        /// </summary>
        /// <param name="path">Hot segment file path.</param>
        /// <returns>Parsed segment id.</returns>
        private static uint ParseSegmentId(string path)
        {
            var name = Path.GetFileNameWithoutExtension(path);
            Assert.StartsWith("seg-", name, StringComparison.Ordinal);
            return uint.Parse(name.AsSpan(4));
        }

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
        /// ClientInbox test support type.
        /// </summary>
        private sealed class ClientInbox
        {
            /// <summary>
            /// Pending for the harness.
            /// </summary>
            public List<byte> Pending { get; } = [];
        }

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

        /// <summary>
        /// Verifies read multiline payload.
        /// </summary>
        /// <param name="transport">The transport argument.</param>
        /// <param name="inbox">The inbox argument.</param>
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
            /// <param name="tempRoot">The tempRoot argument.</param>
            /// <param name="root">The root argument.</param>
            /// <param name="store">The store argument.</param>
            private StoreHarness(string tempRoot, string root, MemoryDumpSegmentStore store)
            {
                TempRoot = tempRoot;
                Root = root;
                Store = store;
            }

            /// <summary>
            /// TempRoot for the harness.
            /// </summary>
            public string TempRoot { get; }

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
            /// <param name="capacityBytes">The capacityBytes argument.</param>
            /// <returns>Async result for the helper.</returns>
            public static async Task<StoreHarness> CreateAsync(int capacityBytes = 4 * 1024 * 1024)
            {
                var temp = Path.Join(Path.GetTempPath(), "article-unified-" + Guid.NewGuid().ToString("N"));
                var root = Path.Join(temp, "hot");
                Directory.CreateDirectory(root);
                var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = capacityBytes,
                    LogicalMaxBytes = 1L << 30,
                    PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                });
                await store.OpenAsync();
                return new StoreHarness(temp, root, store);
            }

            /// <summary>
            /// Releases owned store/index resources and deletes temporary directories when configured.
            /// </summary>
            public async ValueTask DisposeAsync()
            {
                await Store.DisposeAsync();
                try
                {
                    Directory.Delete(TempRoot, true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup.
                }
            }
        }
    }
}

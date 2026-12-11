using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Listener;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot
{
    public sealed class HotTakeThisIntegrationTests
    {
        [Fact]
        public async Task TakeThis_Publishes_AndReturns239_AfterMemoryPublish()
        {
            await using var harness = await StoreHarness.CreateAsync();
            var messageId = "<take@example>"u8.ToArray();
            var article = "Message-ID: <take@example>\r\nSubject: t\r\n\r\nhello\r\n"u8.ToArray();
            var transport = ScriptedTransport.ForTakeThis(messageId, article);
            var session = CreateSession(transport, harness.Store);

            var end = await session.RunAsync(CancellationToken.None);
            Assert.Equal(StorageNntpFeedSessionEndReason.Closed, end);
            Assert.Contains(transport.Writes, static w => StartsWith(w, "239 <take@example>"u8));

            var id = HashedMessageId.FromMessageId(messageId);
            var open = await harness.Store.OpenReadAsync(id, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }

            Assert.True(harness.Store.TryGetLocator(id, out var locator));
            Assert.Equal(locator, open.AbsolutePath);
        }

        [Fact]
        public async Task TakeThis_UsesCommandMessageId_WithoutHeaderComparison()
        {
            await using var harness = await StoreHarness.CreateAsync();
            var messageId = "<cmd@example>"u8.ToArray();
            var article = "Message-ID: <other@example>\r\n\r\nbody\r\n"u8.ToArray();
            var transport = ScriptedTransport.ForTakeThis(messageId, article);
            var session = CreateSession(transport, harness.Store);

            await session.RunAsync(CancellationToken.None);
            Assert.Contains(transport.Writes, static w => StartsWith(w, "239 <cmd@example>"u8));
            var open = await harness.Store.OpenReadAsync(HashedMessageId.FromMessageId(messageId), CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }
        }

        [Fact]
        public async Task TakeThis_PreservesWireStuffing_InStoredArticle()
        {
            await using var harness = await StoreHarness.CreateAsync();
            var messageId = "<stuff@example>"u8.ToArray();
            // Message-ID is the only header (regression: last-header CRLF must be included).
            // Body line begins with '.' on the logical article → wire shows "..".
            var article = "Message-ID: <stuff@example>\r\n\r\n..dotted-line\r\n"u8.ToArray();
            var transport = ScriptedTransport.ForTakeThis(messageId, article);
            var session = CreateSession(transport, harness.Store);

            await session.RunAsync(CancellationToken.None);
            Assert.Contains(transport.Writes, static w => StartsWith(w, "239 <stuff@example>"u8));

            var open = await harness.Store.OpenReadAsync(HashedMessageId.FromMessageId(messageId), CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            await using (open.Stream)
            {
                using var ms = new MemoryStream();
                await open.Stream!.CopyToAsync(ms);
                Assert.Equal(article, ms.ToArray());
            }
        }

        [Fact]
        public async Task TakeThis_InvalidMessageId_Is501_WithoutPublish()
        {
            await using var harness = await StoreHarness.CreateAsync();
            var transport = ScriptedTransport.RawCommands(
                "TAKETHIS not-a-msgid\r\n"u8.ToArray(),
                "QUIT\r\n"u8.ToArray());
            var session = CreateSession(transport, harness.Store);
            await session.RunAsync(CancellationToken.None);
            Assert.Contains(transport.Writes, static w => StartsWith(w, "501 "u8));
            Assert.DoesNotContain(transport.Writes, static w => StartsWith(w, "239 "u8));
        }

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

        private static bool StartsWith(byte[] buffer, ReadOnlySpan<byte> prefix) =>
            buffer.AsSpan().StartsWith(prefix);

        private sealed class StoreHarness : IAsyncDisposable
        {
            private StoreHarness(string root, MemoryDumpSegmentStore store)
            {
                Root = root;
                Store = store;
            }

            public string Root { get; }

            public MemoryDumpSegmentStore Store { get; }

            public static async Task<StoreHarness> CreateAsync()
            {
                var root = Path.Combine(Path.GetTempPath(), "hot-takethis-" + Guid.NewGuid().ToString("N"));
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

            public async ValueTask DisposeAsync()
            {
                await Store.DisposeAsync();
                try
                {
                    Directory.Delete(Root, true);
                }
                catch (Exception)
                {
                    // Best-effort cleanup.
                }
            }
        }

        private sealed class ScriptedTransport : IStorageListenerTransport
        {
            private readonly Queue<byte[]> _reads;
            public List<byte[]> Writes { get; } = [];

            private ScriptedTransport(IEnumerable<byte[]> reads) => _reads = new Queue<byte[]>(reads);

            public static ScriptedTransport ForTakeThis(byte[] messageId, byte[] article)
            {
                var command = "TAKETHIS "u8.ToArray().Concat(messageId).Concat("\r\n"u8.ToArray()).ToArray();
                var body = article.Concat(".\r\n"u8.ToArray()).ToArray();
                return new ScriptedTransport(
                [
                    command,
                    body,
                    "QUIT\r\n"u8.ToArray(),
                ]);
            }

            public static ScriptedTransport RawCommands(params byte[][] chunks) => new(chunks);

            public ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken)
            {
                if (_reads.Count == 0)
                {
                    return ValueTask.FromResult(0);
                }

                var next = _reads.Dequeue();
                next.AsSpan().CopyTo(buffer.Span);
                return ValueTask.FromResult(next.Length);
            }

            public ValueTask<int> WriteAsync(ReadOnlyMemory<byte> buffer, CancellationToken cancellationToken)
            {
                Writes.Add(buffer.ToArray());
                return ValueTask.FromResult(buffer.Length);
            }

            public ValueTask DisposeAsync() => ValueTask.CompletedTask;
        }
    }
}

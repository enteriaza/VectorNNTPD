using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>Dump WriteAsync chunking defaults and publication under NoForcedFlush.</summary>
    public sealed class DumpWriteChunkTests
    {
        /// <summary>
        /// Verifies default dump write chunk bytes is4 mi b.
        /// </summary>
        [Fact]
        public void DefaultDumpWriteChunkBytes_Is4MiB()
        {
            var options = new MemoryDumpSegmentOptions
            {
                RootDirectory = Path.Join(Path.GetTempPath(), "unused-" + Guid.NewGuid().ToString("N")),
            };
            Assert.Equal(4 * 1024 * 1024, options.DumpWriteChunkBytes);
            Assert.Equal(4 * 1024 * 1024, options.DumpBufferBytes);
        }

        /// <summary>
        /// Verifies chunked and single write publish dump and read.
        /// </summary>
        /// <param name="chunkBytes">Dump write chunk size under test (0 means single write).</param>
        [Theory]
        [InlineData(0)]
        [InlineData(64 * 1024)]
        [InlineData(4 * 1024 * 1024)]
        public async Task ChunkedAndSingleWrite_PublishDumpAndRead(int chunkBytes)
        {
            var root = Path.Join(Path.GetTempPath(), "memdump-chunk-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                var payload = new byte[24 * 1024];
                payload.AsSpan().Fill(0xAB);
                await using var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
                {
                    RootDirectory = root,
                    SegmentCapacityBytes = 256 * 1024,
                    DumpBufferBytes = 4 * 1024 * 1024,
                    DumpWriteChunkBytes = chunkBytes,
                    PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                });
                await store.OpenAsync();

                var id = HashedMessageId.FromMessageId("<dump-chunk@example>"u8);
                Assert.Equal(
                    HotArticlePublishStatus.Published,
                    (await store.PublishAsync(id, payload, CancellationToken.None)).Status);

                for (var i = 0; i < 16; i++)
                {
                    var mid = HashedMessageId.FromMessageId(
                        System.Text.Encoding.ASCII.GetBytes($"<dump-chunk-fill-{i}@example>"));
                    _ = await store.PublishAsync(mid, payload, CancellationToken.None);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();
                Assert.True(store.Metrics.SegmentsDumped >= 1);
                Assert.Equal(0, store.Metrics.DumpFailures);

                var open = await store.OpenReadAsync(id, CancellationToken.None);
                Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                await using (open.Stream)
                {
                    var got = new byte[payload.Length];
                    Assert.Equal(payload.Length, await open.Stream!.ReadAsync(got));
                    Assert.Equal(payload, got);
                }

                var samples = store.Metrics.GetSegmentSamples();
                Assert.NotEmpty(samples);
                Assert.True(samples[^1].OpenStopwatchTicks >= 0);
                Assert.True(samples[^1].WriteStopwatchTicks > 0);
                Assert.True(samples[^1].RenameStopwatchTicks >= 0);
            }
            finally
            {
                try { Directory.Delete(root, true); } catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex)) { /* Best-effort temporary-directory cleanup. */ }
            }
        }
    }
}
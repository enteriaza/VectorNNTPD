using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    public sealed class SegmentRecoveryTests
    {
        [Fact]
        public async Task Restart_RebuildsIndex_AndReadsPayload()
        {
            var root = Path.Combine(Path.GetTempPath(), "seg-rec-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                var id = HashedMessageId.FromMessageId("<seg-restart@example>"u8);
                var payload = "restart-body\r\n"u8.ToArray();

                await using (var store = CreateStore(root))
                {
                    await store.OpenAsync();
                    await using var input = new MemoryStream(payload);
                    Assert.Equal(
                        HotArticlePublishStatus.Published,
                        (await store.PublishAsync(id, input, payload.Length, CancellationToken.None)).Status);
                    await store.SealActiveAsync();
                    await WaitForDumpAsync(store);
                }

                await using (var store = CreateStore(root))
                {
                    var report = await store.OpenAsync();
                    Assert.True(report.RecordsAccepted >= 1);
                    Assert.Equal(0, report.IncompleteTrailingBytes);

                    var open = await store.OpenReadAsync(id, CancellationToken.None);
                    Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                    await using (open.Stream)
                    {
                        using var ms = new MemoryStream();
                        await open.Stream!.CopyToAsync(ms);
                        Assert.Equal(payload, ms.ToArray());
                    }
                }
            }
            finally
            {
                try { Directory.Delete(root, true); } catch (Exception) { }
            }
        }

        [Fact]
        public async Task IncompleteTrailingRecord_IsIgnored_NotFatal()
        {
            var root = Path.Combine(Path.GetTempPath(), "seg-trunc-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                var id = HashedMessageId.FromMessageId("<seg-trunc@example>"u8);
                var payload = "complete\r\n"u8.ToArray();

                string segmentPath;
                await using (var store = CreateStore(root))
                {
                    await store.OpenAsync();
                    await using var input = new MemoryStream(payload);
                    await store.PublishAsync(id, input, payload.Length, CancellationToken.None);
                    await store.SealActiveAsync();
                    await WaitForDumpAsync(store);
                    segmentPath = Directory.EnumerateFiles(
                        SegmentPathLayout.GetSegmentsRoot(root),
                        "seg-*.hsg",
                        SearchOption.AllDirectories).Single();
                }

                await using (var fs = new FileStream(segmentPath, FileMode.Append, FileAccess.Write, FileShare.Read))
                {
                    var partial = new byte[16];
                    await fs.WriteAsync(partial);
                }

                await using (var store = CreateStore(root))
                {
                    var report = await store.OpenAsync();
                    Assert.Equal(1, report.RecordsAccepted);
                    Assert.True(report.IncompleteTrailingBytes >= 16);
                    Assert.Empty(report.CorruptSegments);

                    var open = await store.OpenReadAsync(id, CancellationToken.None);
                    Assert.Equal(HotArticleOpenStatus.Found, open.Status);
                }
            }
            finally
            {
                try { Directory.Delete(root, true); } catch (Exception) { }
            }
        }

        [Fact]
        public async Task MidFileCrcCorruption_IsReported_AndDoesNotDeleteData()
        {
            var root = Path.Combine(Path.GetTempPath(), "seg-crc-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                var id = HashedMessageId.FromMessageId("<seg-crc@example>"u8);
                var payload = new byte[256];
                payload.AsSpan().Fill(0x5A);

                string segmentPath;
                await using (var store = CreateStore(root))
                {
                    await store.OpenAsync();
                    await using var input = new MemoryStream(payload);
                    await store.PublishAsync(id, input, payload.Length, CancellationToken.None);
                    await store.SealActiveAsync();
                    await WaitForDumpAsync(store);
                    segmentPath = Directory.EnumerateFiles(
                        SegmentPathLayout.GetSegmentsRoot(root),
                        "seg-*.hsg",
                        SearchOption.AllDirectories).Single();
                }

                var bytes = await File.ReadAllBytesAsync(segmentPath);
                var payloadOffset = SegmentRecordFormat.SegmentHeaderSize + SegmentRecordFormat.RecordHeaderSize;
                bytes[payloadOffset] ^= 0xFF;
                await File.WriteAllBytesAsync(segmentPath, bytes);

                await using (var store = CreateStore(root))
                {
                    var report = await store.OpenAsync();
                    Assert.NotEmpty(report.CorruptSegments);
                    Assert.Equal(0, report.RecordsAccepted);
                    Assert.True(File.Exists(segmentPath));
                }
            }
            finally
            {
                try { Directory.Delete(root, true); } catch (Exception) { }
            }
        }

        [Fact]
        public async Task DuplicateRecordsAcrossRestart_FirstWins()
        {
            var root = Path.Combine(Path.GetTempPath(), "seg-fw-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                var digest = HashedMessageId.FromMessageId("<seg-fw@example>"u8).ToByteArray();
                var firstPayload = "AAAA"u8.ToArray();
                var secondPayload = "BBBB"u8.ToArray();
                var partDir = SegmentPathLayout.GetPartitionDirectory(root, 0);
                Directory.CreateDirectory(partDir);
                var path = SegmentPathLayout.GetSegmentPath(root, 0, 1);
                await using (var fs = new FileStream(path, FileMode.CreateNew, FileAccess.Write))
                {
                    Span<byte> segHeader = stackalloc byte[SegmentRecordFormat.SegmentHeaderSize];
                    SegmentRecordFormat.WriteSegmentHeader(segHeader, 1, 0, 0);
                    fs.Write(segHeader);
                    WriteCompleteRecord(fs, digest, firstPayload);
                    WriteCompleteRecord(fs, digest, secondPayload);
                }

                await using var store = CreateStore(root);
                var report = await store.OpenAsync();
                Assert.Equal(1, report.RecordsAccepted);
                Assert.Equal(1, report.DuplicateRecordsSkipped);

                var open = await store.OpenReadAsync(HashedMessageId.FromDigest(digest), CancellationToken.None);
                await using (open.Stream)
                {
                    using var ms = new MemoryStream();
                    await open.Stream!.CopyToAsync(ms);
                    Assert.Equal(firstPayload, ms.ToArray());
                }
            }
            finally
            {
                try { Directory.Delete(root, true); } catch (Exception) { }
            }
        }

        private static MemoryDumpSegmentStore CreateStore(string root) =>
            new(new MemoryDumpSegmentOptions
            {
                RootDirectory = root,
                SegmentCapacityBytes = 4 * 1024 * 1024,
                LogicalMaxBytes = 64L * 1024 * 1024,
                PersistenceMode = MemoryDumpPersistenceMode.FlushBeforePublish,
            });

        private static async Task WaitForDumpAsync(MemoryDumpSegmentStore store)
        {
            var deadline = DateTime.UtcNow.AddSeconds(10);
            while (DateTime.UtcNow < deadline && store.Metrics.SegmentsDumped < 1)
            {
                await Task.Delay(20);
            }

            Assert.True(store.Metrics.SegmentsDumped >= 1);
            Assert.Equal(0, store.Metrics.DumpFailures);
        }

        private static void WriteCompleteRecord(Stream stream, byte[] digest, byte[] payload)
        {
            Span<byte> header = stackalloc byte[SegmentRecordFormat.RecordHeaderSize];
            var crc = SegmentRecordFormat.ComputePayloadCrc(payload);
            SegmentRecordFormat.WriteRecordHeader(header, digest, payload.Length, crc);
            stream.Write(header);
            stream.Write(payload);
            Span<byte> trailer = stackalloc byte[SegmentRecordFormat.RecordTrailerSize];
            SegmentRecordFormat.WriteTrailer(trailer);
            stream.Write(trailer);
        }
    }
}

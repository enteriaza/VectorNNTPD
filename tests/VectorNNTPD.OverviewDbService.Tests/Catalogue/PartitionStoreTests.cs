using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Log;
using VectorNNTPD.OverviewDbService.Tests.Log;

namespace VectorNNTPD.OverviewDbService.Tests.Catalogue
{
    public sealed class PartitionStoreTests
    {
        [Fact]
        public async Task Ingest_AcknowledgesAfterLocalDurableCommit()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            var receipt = await partition.IngestAsync(
                PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)),
                TestContext.Current.CancellationToken);
            Assert.Equal(1, receipt.AppendedRecords);
            Assert.Equal(1UL, receipt.FirstLogSeq);
            Assert.Equal(1, partition.RecordCount);
            Assert.NotNull(partition.TryGetByMessageId("alt.test"u8, "<a@example.com>"u8));
        }

        [Fact]
        public async Task DuplicateMessageId_IsIdempotentAndDoesNotAppendAgain()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<dup@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
            var duplicate = await partition.IngestAsync(
                new IngestionBatch
                {
                    ProducerId = 1,
                    FirstProducerSeq = 2,
                    Records = [PartitionTestSupport.Record(2, "<dup@example.com>", "alt.test", 11, 1)],
                },
                TestContext.Current.CancellationToken);
            Assert.Equal(0, duplicate.AppendedRecords);
            Assert.Equal(1, duplicate.DuplicateRecords);
            Assert.Equal(1, partition.RecordCount);
        }

        [Fact]
        public async Task FingerprintIsNotIdentity_DifferentMessageIdsAreKept()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<one@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
            await partition.IngestAsync(PartitionTestSupport.Batch(1, 2, ("<two@example.com>", "alt.test", 11)), TestContext.Current.CancellationToken);
            Assert.Equal(2, partition.RecordCount);
            Assert.NotNull(partition.TryGetByMessageId("alt.test"u8, "<one@example.com>"u8));
            Assert.NotNull(partition.TryGetByMessageId("alt.test"u8, "<two@example.com>"u8));
        }

        [Fact]
        public async Task LastProducerRangeRetry_IsIdempotentWhenCrcMatches()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            var batch = PartitionTestSupport.Batch(7, 1, ("<retry@example.com>", "alt.test", 10));
            await partition.IngestAsync(batch, TestContext.Current.CancellationToken);
            var retry = await partition.IngestAsync(batch, TestContext.Current.CancellationToken);
            Assert.True(retry.IdempotentRetry);
            Assert.Equal(1, partition.RecordCount);
        }

        [Fact]
        public async Task LastProducerRangeRetry_RejectsDifferentPayload()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            await partition.IngestAsync(PartitionTestSupport.Batch(7, 1, ("<retry@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
            var changed = PartitionTestSupport.Batch(7, 1, ("<other@example.com>", "alt.test", 10));
            var error = await Assert.ThrowsAsync<OverviewStoreException>(() => partition.IngestAsync(changed, TestContext.Current.CancellationToken));
            Assert.Contains("different payload", error.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task ProducerSequenceGapRegressionAndLateDuplicate_AreRejected()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            var gapStart = await Assert.ThrowsAsync<OverviewStoreException>(() =>
                partition.IngestAsync(PartitionTestSupport.Batch(1, 2, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken));
            Assert.Contains("start at sequence 1", gapStart.Message, StringComparison.Ordinal);

            await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10), ("<b@example.com>", "alt.test", 11)), TestContext.Current.CancellationToken);
            await partition.IngestAsync(PartitionTestSupport.Batch(1, 3, ("<c@example.com>", "alt.test", 12)), TestContext.Current.CancellationToken);

            var regression = await Assert.ThrowsAsync<OverviewStoreException>(() =>
                partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10), ("<b@example.com>", "alt.test", 11)), TestContext.Current.CancellationToken));
            Assert.Contains("duplicate or regression", regression.Message, StringComparison.Ordinal);

            var gap = await Assert.ThrowsAsync<OverviewStoreException>(() =>
                partition.IngestAsync(PartitionTestSupport.Batch(1, 5, ("<d@example.com>", "alt.test", 13)), TestContext.Current.CancellationToken));
            Assert.Contains("gap", gap.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task Finalise_AssignsChronologicalArticleNumbers()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            await partition.IngestAsync(
                new VectorNNTPD.OverviewDbService.Contracts.IngestionBatch
                {
                    ProducerId = 1,
                    FirstProducerSeq = 1,
                    Records =
                    [
                        PartitionTestSupport.Record(1, "<late@example.com>", "alt.test", 30, 3),
                        PartitionTestSupport.Record(2, "<early@example.com>", "alt.test", 10, 1),
                        PartitionTestSupport.Record(3, "<mid@example.com>", "alt.test", 20, 2),
                    ],
                },
                TestContext.Current.CancellationToken);
            Assert.Null(partition.TryGetByArticleNumber("alt.test"u8, 1));
            await partition.FinaliseAsync();
            Assert.Equal("<early@example.com>"u8.ToArray(), partition.TryGetByArticleNumber("alt.test"u8, 1)!.Record.MessageId);
            Assert.Equal("<mid@example.com>"u8.ToArray(), partition.TryGetByArticleNumber("alt.test"u8, 2)!.Record.MessageId);
            Assert.Equal("<late@example.com>"u8.ToArray(), partition.TryGetByArticleNumber("alt.test"u8, 3)!.Record.MessageId);
            var range = partition.QueryRange("alt.test"u8, 1, 3);
            Assert.Equal(3, range.Length);
            Assert.Contains((byte)'\t', range[0].Overview);
        }

        [Fact]
        public async Task AfterLaunch_AssignsNextArticleNumberInLogOrder()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<first@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
            await partition.FinaliseAsync();
            await partition.IngestAsync(PartitionTestSupport.Batch(1, 2, ("<second@example.com>", "alt.test", 5)), TestContext.Current.CancellationToken);
            Assert.Equal(2UL, partition.TryGetByMessageId("alt.test"u8, "<second@example.com>"u8)!.Record.ArticleNumber);
        }

        [Fact]
        public async Task Restart_PreservesAcknowledgedRecordsAndProducerState()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)))
            {
                await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<keep@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
                await partition.FinaliseAsync();
            }

            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            Assert.True(reopened.IsPublished);
            Assert.Equal(1, reopened.RecordCount);
            Assert.Equal(1UL, reopened.TryGetByArticleNumber("alt.test"u8, 1)!.Record.ArticleNumber);
            var retry = await reopened.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<keep@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
            Assert.True(retry.IdempotentRetry);
        }

        [Fact]
        public async Task CancellationBeforeAccept_DoesNotIngest()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            using var cts = new CancellationTokenSource();
            cts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() =>
                partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), cts.Token));
            Assert.Equal(0, partition.RecordCount);
        }

        [Fact]
        public async Task CancellationAfterAccept_StillObservesDurableCommit()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var storage = new RecordingStorage();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory, storage: storage));
            storage.BlockNextFlush();
            using var cts = new CancellationTokenSource();
            var ingest = Task.Run(() => partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), cts.Token));
            await storage.FlushEntered.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            cts.Cancel();
            Assert.False(ingest.IsCompleted);
            storage.ReleaseFlush();
            var receipt = await ingest.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            Assert.Equal(1, receipt.AppendedRecords);
        }

        [Fact]
        public async Task Backpressure_WaitsWhenPendingBatchLimitIsReached()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var storage = new RecordingStorage();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory, maxPendingBatches: 1, storage: storage));
            storage.BlockNextFlush();
            var first = Task.Run(() => partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken));
            await storage.FlushEntered.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            var second = Task.Run(() => partition.IngestAsync(PartitionTestSupport.Batch(2, 1, ("<b@example.com>", "alt.test", 11)), TestContext.Current.CancellationToken));
            await Task.Delay(50, TestContext.Current.CancellationToken);
            Assert.False(second.IsCompleted);
            storage.ReleaseFlush();
            await first.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            await second.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            Assert.Equal(2, partition.RecordCount);
        }

        [Fact]
        public async Task TornTail_RecoversEarlierAcknowledgedRecords()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)))
            {
                await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
            }

            var log = Directory.GetFiles(Path.Combine(directory, "log"), "*.ovlg").Single();
            await using (var stream = new FileStream(log, FileMode.Open, FileAccess.Write, FileShare.None))
            {
                stream.Seek(0, SeekOrigin.End);
                stream.Write([1, 2, 3]);
            }

            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            Assert.Equal(1, reopened.RecordCount);
            Assert.NotNull(reopened.TryGetByMessageId("alt.test"u8, "<a@example.com>"u8));
            await reopened.IngestAsync(PartitionTestSupport.Batch(1, 2, ("<b@example.com>", "alt.test", 11)), TestContext.Current.CancellationToken);
            Assert.Equal(2, reopened.RecordCount);
        }

        [Fact]
        public async Task TruncatedAcknowledgedTail_FailsClosed()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)))
            {
                await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
                await partition.IngestAsync(PartitionTestSupport.Batch(1, 2, ("<b@example.com>", "alt.test", 11)), TestContext.Current.CancellationToken);
            }

            var log = Directory.GetFiles(Path.Combine(directory, "log"), "*.ovlg").Single();
            await using (var stream = new FileStream(log, FileMode.Open, FileAccess.Write, FileShare.None))
            {
                stream.SetLength(stream.Length - 3);
            }

            var error = await Assert.ThrowsAsync<OverviewStoreException>(() => OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)));
            Assert.Contains("fails closed", error.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task CompleteCorruption_FailsClosed()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)))
            {
                await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
            }

            var log = Directory.GetFiles(Path.Combine(directory, "log"), "*.ovlg").Single();
            var bytes = await File.ReadAllBytesAsync(log, TestContext.Current.CancellationToken);
            bytes[^1] ^= 0xFF;
            await File.WriteAllBytesAsync(log, bytes, TestContext.Current.CancellationToken);
            var error = await Assert.ThrowsAsync<AppendLogException>(() => OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)));
            Assert.Contains("corrupt complete frame", error.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task SegmentRollover_RecoversAllRecords()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var maxBytes = OverviewDbLimits.LogHeaderBytes + 400;
            await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory, maxSegmentBytes: maxBytes)))
            {
                ulong seq = 1;
                for (var i = 0; i < 8; i++)
                {
                    await partition.IngestAsync(PartitionTestSupport.Batch(1, seq, ($"<roll{i}@example.com>", "alt.test", 10 + i)), TestContext.Current.CancellationToken);
                    seq++;
                }
            }

            Assert.True(Directory.GetFiles(Path.Combine(directory, "log"), "*.ovlg").Length > 1);
            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory, maxSegmentBytes: maxBytes));
            Assert.Equal(8, reopened.RecordCount);
        }

        [Fact]
        public async Task ProcessKill_RecoversAcknowledgedPartitionPrefix()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var host = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.dll");
            var start = new System.Diagnostics.ProcessStartInfo
            {
                FileName = "dotnet",
                ArgumentList = { host, "--kill-ingest", directory, "3" },
                UseShellExecute = false,
            };
            using var process = System.Diagnostics.Process.Start(start)!;
            try
            {
                var progressPath = Path.Combine(directory, "progress.txt");
                var deadline = DateTime.UtcNow.AddSeconds(20);
                var durable = 0;
                while (DateTime.UtcNow < deadline)
                {
                    if (File.Exists(progressPath) && int.TryParse(await ReadSharedTextAsync(progressPath), out durable) && durable >= 5)
                    {
                        break;
                    }

                    await Task.Delay(20, TestContext.Current.CancellationToken);
                }

                Assert.True(durable >= 5, "Child process did not report a durable ingest.");
                process.Kill(entireProcessTree: true);
                await process.WaitForExitAsync(TestContext.Current.CancellationToken);
            }
            finally
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                }
            }

            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            Assert.True(reopened.RecordCount >= 5);
        }

        [Fact]
        public async Task ProducerSequenceOverflow_IsRejected()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using (await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory)))
            {
            }

            var producers = SidecarCodec.EncodeProducers(
            [
                new ProducerSequenceEntry
                {
                    ProducerId = 1,
                    LastSeq = ulong.MaxValue,
                    LastBatchCrc = 1,
                },
            ]);
            await File.WriteAllBytesAsync(Path.Combine(directory, "producers.ovps"), producers, TestContext.Current.CancellationToken);
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            var error = await Assert.ThrowsAsync<OverviewStoreException>(() =>
                partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken));
            Assert.Contains("overflow", error.Message, StringComparison.Ordinal);
        }

        [Fact]
        public async Task Store_OpensIndependentPartitions()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var store = await OverviewStore.OpenAsync(directory);
            var first = await store.GetPartitionAsync(1);
            var second = await store.GetPartitionAsync(2);
            await first.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
            Assert.Equal(1, first.RecordCount);
            Assert.Equal(0, second.RecordCount);
        }

        [Fact]
        public void OptionsValidator_RejectsMissingDataDirectory()
        {
            var validator = new VectorNNTPD.OverviewDbService.Configuration.OverviewDbOptionsValidator();
            var result = validator.Validate(null, new VectorNNTPD.OverviewDbService.Configuration.OverviewDbOptions { DataDirectory = " " });
            Assert.True(result.Failed);
        }

        private static async Task<string> ReadSharedTextAsync(string path)
        {
            await using var stream = new FileStream(path, FileMode.Open, FileAccess.Read, FileShare.ReadWrite);
            using var reader = new StreamReader(stream);
            return await reader.ReadToEndAsync(TestContext.Current.CancellationToken);
        }
    }
}

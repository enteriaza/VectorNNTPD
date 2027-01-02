using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Log;
using VectorNNTPD.OverviewDbService.Tests.Log;

namespace VectorNNTPD.OverviewDbService.Tests.Catalogue
{
    public sealed class PartitionConcurrencyTests
    {
        [Fact]
        public async Task ConcurrentProducers_SamePartition_CommitEveryRecord()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(
                PartitionTestSupport.Options(directory, maxPending: 32, interval: TimeSpan.FromMilliseconds(5)));
            const int producers = 4;
            const int perProducer = 25;
            var tasks = new Task[producers];
            for (var p = 0; p < producers; p++)
            {
                var producerId = (ulong)(p + 1);
                tasks[p] = RunProducerAsync(partition, producerId, perProducer);
            }

            await Task.WhenAll(tasks);
            Assert.Equal(producers * perProducer, partition.RecordCount);
            for (var p = 0; p < producers; p++)
            {
                for (var i = 1; i <= perProducer; i++)
                {
                    var messageId = System.Text.Encoding.ASCII.GetBytes($"<p{p + 1}-{i}@example.com>");
                    Assert.NotNull(partition.TryGetByMessageId("alt.test"u8, messageId));
                }
            }
        }

        [Fact]
        public async Task ConcurrentDuplicateMessageIds_AppendOnce()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(
                PartitionTestSupport.Options(directory, maxPending: 32, interval: TimeSpan.FromMilliseconds(5)));
            var first = partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<dup@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
            var second = partition.IngestAsync(PartitionTestSupport.Batch(2, 1, ("<dup@example.com>", "alt.test", 11)), TestContext.Current.CancellationToken);
            var receipts = await Task.WhenAll(first, second);
            Assert.Equal(1, receipts.Sum(receipt => receipt.AppendedRecords));
            Assert.Equal(1, receipts.Sum(receipt => receipt.DuplicateRecords));
            Assert.Equal(1, partition.RecordCount);
        }

        [Fact]
        public async Task ConcurrentProducerSequences_RejectGapWithoutLosingAcceptedRecords()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            await using var partition = await OverviewPartition.OpenAsync(
                PartitionTestSupport.Options(directory, maxPending: 32, interval: TimeSpan.FromMilliseconds(5)));
            await partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
            var accepted = partition.IngestAsync(PartitionTestSupport.Batch(1, 2, ("<b@example.com>", "alt.test", 11)), TestContext.Current.CancellationToken);
            var gap = partition.IngestAsync(PartitionTestSupport.Batch(1, 4, ("<c@example.com>", "alt.test", 12)), TestContext.Current.CancellationToken);
            await accepted;
            var error = await Assert.ThrowsAsync<OverviewStoreException>(() => gap);
            Assert.Contains("gap", error.Message, StringComparison.Ordinal);
            Assert.Equal(2, partition.RecordCount);
            Assert.Null(partition.TryGetByMessageId("alt.test"u8, "<c@example.com>"u8));
        }

        [Fact]
        public async Task CancellationBeforeAccept_WhileQueued_DoesNotIngest()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var storage = new RecordingStorage();
            await using var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory, storage: storage));
            storage.BlockNextFlush();
            var first = Task.Run(() => partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken));
            await storage.FlushEntered.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            using var cts = new CancellationTokenSource();
            var second = Task.Run(() => partition.IngestAsync(PartitionTestSupport.Batch(2, 1, ("<b@example.com>", "alt.test", 11)), cts.Token));
            cts.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => second);
            storage.ReleaseFlush();
            await first.WaitAsync(TimeSpan.FromSeconds(5), TestContext.Current.CancellationToken);
            Assert.Equal(1, partition.RecordCount);
            Assert.Null(partition.TryGetByMessageId("alt.test"u8, "<b@example.com>"u8));
        }

        [Fact]
        public async Task DurableCommitFailure_DoesNotAcknowledgeAndFailsClosedUntilReopen()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var storage = new RecordingStorage();
            await using (var partition = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory, storage: storage)))
            {
                storage.FailFlush = true;
                await Assert.ThrowsAsync<OverviewStoreException>(() =>
                    partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken));
            }

            storage.FailFlush = false;
            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory, storage: storage));
            Assert.Equal(0, reopened.RecordCount);
            var receipt = await reopened.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
            Assert.Equal(1, receipt.AppendedRecords);
        }

        [Fact]
        public async Task ReopenAfterConcurrentCommits_PreservesRecordsAndIdempotentRetry()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            IngestionBatch last;
            await using (var partition = await OverviewPartition.OpenAsync(
                PartitionTestSupport.Options(directory, maxPending: 32, interval: TimeSpan.FromMilliseconds(5))))
            {
                var first = partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
                last = PartitionTestSupport.Batch(2, 1, ("<b@example.com>", "alt.test", 11));
                var second = partition.IngestAsync(last, TestContext.Current.CancellationToken);
                await Task.WhenAll(first, second);
                await partition.FinaliseAsync();
            }

            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            Assert.Equal(2, reopened.RecordCount);
            Assert.NotNull(reopened.TryGetByMessageId("alt.test"u8, "<a@example.com>"u8));
            Assert.NotNull(reopened.TryGetByMessageId("alt.test"u8, "<b@example.com>"u8));
            var retry = await reopened.IngestAsync(last, TestContext.Current.CancellationToken);
            Assert.True(retry.IdempotentRetry);
            Assert.True(File.Exists(Path.Combine(directory, "producers.ovps")));
            Assert.True(File.Exists(Path.Combine(directory, "catalogue.ovct")));
            Assert.False(File.Exists(Path.Combine(directory, "prepare.ovpr")));
        }

        [Fact]
        public async Task CrashAfterLogFlushBeforeProducerPersist_RecoversLeaderAndAllowsRetry()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var storage = new FailProducerPersistStorage();
            await using (var partition = await OverviewPartition.OpenAsync(
                PartitionTestSupport.Options(directory, maxPending: 32, interval: TimeSpan.Zero, storage: storage)))
            {
                var first = partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
                var second = partition.IngestAsync(PartitionTestSupport.Batch(2, 1, ("<b@example.com>", "alt.test", 11)), TestContext.Current.CancellationToken);
                await Assert.ThrowsAsync<OverviewStoreException>(() => Task.WhenAll(first, second));
            }

            await using var reopened = await OverviewPartition.OpenAsync(PartitionTestSupport.Options(directory));
            Assert.Equal(2, reopened.RecordCount);
            Assert.NotNull(reopened.TryGetByMessageId("alt.test"u8, "<a@example.com>"u8));
            Assert.NotNull(reopened.TryGetByMessageId("alt.test"u8, "<b@example.com>"u8));
            var retry = await reopened.IngestAsync(PartitionTestSupport.Batch(2, 1, ("<b@example.com>", "alt.test", 11)), TestContext.Current.CancellationToken);
            Assert.Equal(0, retry.AppendedRecords);
            Assert.Equal(1, retry.DuplicateRecords);
            Assert.Equal(2, reopened.RecordCount);
        }

        private static async Task RunProducerAsync(OverviewPartition partition, ulong producerId, int count)
        {
            for (var i = 1; i <= count; i++)
            {
                await partition.IngestAsync(
                    PartitionTestSupport.Batch(producerId, (ulong)i, ($"<p{producerId}-{i}@example.com>", "alt.test", 10 + i)),
                    TestContext.Current.CancellationToken);
            }
        }

        private sealed class FailProducerPersistStorage : IDurableStorage
        {
            public void FlushFile(FileStream stream)
            {
                if (stream.Name.EndsWith("producers.ovps.tmp", StringComparison.OrdinalIgnoreCase))
                {
                    throw new IOException("Injected flush failure.");
                }

                stream.Flush(flushToDisk: true);
            }

            public void FlushDirectory(string directory)
            {
            }
        }
    }
}

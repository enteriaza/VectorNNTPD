using VectorNNTPD.OverviewDbService.Catalogue;

namespace VectorNNTPD.OverviewDbService.Tests.Catalogue
{
    public sealed class PartitionCommitTraceTests
    {
        [Fact]
        public async Task CommitTrace_DoesNotChangeIngestResultsAndRecordsGroupSize()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var trace = new PartitionCommitTrace();
            await using var partition = await OverviewPartition.OpenAsync(
                PartitionTestSupport.Options(directory, maxPending: 32, interval: TimeSpan.FromMilliseconds(5), commitTrace: trace));
            var first = partition.IngestAsync(PartitionTestSupport.Batch(1, 1, ("<a@example.com>", "alt.test", 10)), TestContext.Current.CancellationToken);
            var second = partition.IngestAsync(PartitionTestSupport.Batch(2, 1, ("<b@example.com>", "alt.test", 11)), TestContext.Current.CancellationToken);
            var receipts = await Task.WhenAll(first, second);
            Assert.Equal(1, receipts[0].AppendedRecords);
            Assert.Equal(1, receipts[1].AppendedRecords);
            Assert.Equal(2, partition.RecordCount);
            Assert.NotEmpty(trace.Samples);
            Assert.Equal(2, trace.Samples.Sum(sample => sample.ExpandedRecords));
            Assert.All(trace.Samples, sample => Assert.True(sample.SubmissionRecords >= 1));
            Assert.NotEmpty(trace.LingerSamples);
            Assert.All(trace.LingerSamples, sample => Assert.True(sample.FillMs >= 0));
        }

        [Fact]
        public async Task CommitTrace_WhenUnset_LeavesIngestUnchanged()
        {
            var directory = PartitionTestSupport.CreateDirectory();
            var options = PartitionTestSupport.Options(directory, maxPending: 32, interval: TimeSpan.FromMilliseconds(5));
            Assert.Null(options.CommitTrace);
            await using var partition = await OverviewPartition.OpenAsync(options);
            var receipt = await partition.IngestAsync(
                PartitionTestSupport.Batch(1, 1, ("<unset@example.com>", "alt.test", 10)),
                TestContext.Current.CancellationToken);
            Assert.Equal(1, receipt.AppendedRecords);
            Assert.Equal(1, partition.RecordCount);
        }
    }
}

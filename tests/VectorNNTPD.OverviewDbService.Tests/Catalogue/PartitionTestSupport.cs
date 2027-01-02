using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Tests.Catalogue
{
    internal static class PartitionTestSupport
    {
        internal static string CreateDirectory()
        {
            var path = Path.Combine(Path.GetTempPath(), "overviewdb-partition-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(path);
            return path;
        }

        internal static PartitionOptions Options(
            string directory,
            int maxPending = 1,
            TimeSpan? interval = null,
            long maxSegmentBytes = 256L * 1024 * 1024,
            int maxPendingBatches = 64,
            int maxPendingBytes = 64 * 1024 * 1024,
            IDurableStorage? storage = null,
            PartitionCommitTrace? commitTrace = null) =>
            new()
            {
                Directory = directory,
                PartitionId = 3,
                MaxPendingRecords = maxPending,
                CommitInterval = interval ?? TimeSpan.Zero,
                MaxSegmentBytes = maxSegmentBytes,
                MaxPendingBatches = maxPendingBatches,
                MaxPendingBytes = maxPendingBytes,
                Storage = storage ?? PlatformDurableStorage.Instance,
                CommitTrace = commitTrace,
            };

        internal static IngestionBatch Batch(
            ulong producerId,
            ulong firstSeq,
            params (string MessageId, string Group, long Utc)[] records)
        {
            var items = new IngestionRecord[records.Length];
            for (var i = 0; i < records.Length; i++)
            {
                items[i] = Record(
                    firstSeq + (ulong)i,
                    records[i].MessageId,
                    records[i].Group,
                    records[i].Utc,
                    firstSeq + (ulong)i + ((producerId - 1UL) * 1_000_000UL));
            }

            return new IngestionBatch
            {
                ProducerId = producerId,
                FirstProducerSeq = firstSeq,
                Records = items,
            };
        }

        internal static IngestionRecord Record(ulong seq, string messageId, string group, long utc = 1798027200, ulong articleNumber = 0) =>
            new()
            {
                SourceKind = SourceKind.Live,
                DateMode = DateMode.Canonical,
                CanonicalUtc = utc,
                Bytes = 100,
                Lines = 1,
                ProducerSeq = seq,
                MessageId = System.Text.Encoding.ASCII.GetBytes(messageId),
                Subject = "subject"u8.ToArray(),
                From = "a@b.c"u8.ToArray(),
                References = [],
                DateRaw = [],
                Newsgroups = [System.Text.Encoding.ASCII.GetBytes(group)],
                ArticleNumber = articleNumber == 0 ? seq : articleNumber,
            };
    }
}

using System.Diagnostics;
using System.Globalization;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>Measures the production OverviewDB implementation.</summary>
    internal static class OverviewDbBenchmark
    {
        /// <summary>Runs the production benchmark and writes a report to standard output.</summary>
        /// <returns>Zero on success.</returns>
        internal static async Task<int> RunAsync()
        {
            var root = Path.Combine(Path.GetTempPath(), "overviewdb-bench-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            try
            {
                Console.WriteLine("OverviewDB production benchmark");
                Console.WriteLine($"utc={DateTime.UtcNow:O}");
                Console.WriteLine($"root={root}");
                await MeasureSingleAppendAsync(Path.Combine(root, "single")).ConfigureAwait(false);
                await MeasureGroupedAppendAsync(Path.Combine(root, "grouped")).ConfigureAwait(false);
                await MeasureConcurrentProducersAsync(Path.Combine(root, "concurrent")).ConfigureAwait(false);
                await MeasureSustainedIngestAsync(Path.Combine(root, "sustained")).ConfigureAwait(false);
                await MeasureRolloverAsync(Path.Combine(root, "rollover")).ConfigureAwait(false);
                await MeasureRecoveryAsync(Path.Combine(root, "recovery")).ConfigureAwait(false);
                await MeasureDedupLookupAsync(Path.Combine(root, "dedup")).ConfigureAwait(false);
                return 0;
            }
            finally
            {
                try
                {
                    Directory.Delete(root, recursive: true);
                }
                catch (IOException)
                {
                }
            }
        }

        private static async Task MeasureSingleAppendAsync(string directory)
        {
            var storage = new CountingStorage();
            await using var log = await DurableAppendLog.OpenAsync(Options(directory, maxPending: 1, interval: TimeSpan.Zero, storage: storage)).ConfigureAwait(false);
            var latencies = new List<double>(200);
            var started = Stopwatch.StartNew();
            for (var i = 1; i <= 200; i++)
            {
                var one = Stopwatch.StartNew();
                await log.AppendAsync(Payload(i)).ConfigureAwait(false);
                latencies.Add(one.Elapsed.TotalMilliseconds);
            }

            started.Stop();
            Report("single-record-append", 200, started.Elapsed, latencies, batchSizes: [1], storage.FileFlushCount);
        }

        private static async Task MeasureGroupedAppendAsync(string directory)
        {
            var storage = new CountingStorage();
            await using var log = await DurableAppendLog.OpenAsync(Options(directory, maxPending: 32, interval: TimeSpan.FromMilliseconds(5), storage: storage)).ConfigureAwait(false);
            const int total = 1024;
            var latencies = new List<double>(total);
            var started = Stopwatch.StartNew();
            var tasks = new Task[32];
            var index = 0;
            while (index < total)
            {
                var slice = Math.Min(32, total - index);
                for (var i = 0; i < slice; i++)
                {
                    var payload = Payload(index + i + 1);
                    tasks[i] = TimeAppendAsync(log, payload, latencies);
                }

                await Task.WhenAll(tasks.AsSpan(0, slice).ToArray()).ConfigureAwait(false);
                index += slice;
            }

            started.Stop();
            Report("grouped-append", total, started.Elapsed, latencies, EstimateBatchSizes(total, storage.FileFlushCount), storage.FileFlushCount);
        }

        private static async Task MeasureConcurrentProducersAsync(string directory)
        {
            await using var partition = await OverviewPartition.OpenAsync(Partition(directory, maxPending: 32, interval: TimeSpan.FromMilliseconds(5))).ConfigureAwait(false);
            const int producers = 4;
            const int perProducer = 100;
            var latencies = new List<double>(producers * perProducer);
            var started = Stopwatch.StartNew();
            var tasks = new Task[producers];
            for (var p = 0; p < producers; p++)
            {
                var producerId = (ulong)(p + 1);
                tasks[p] = RunProducerAsync(partition, producerId, perProducer, latencies);
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
            started.Stop();
            Report("concurrent-producers", producers * perProducer, started.Elapsed, latencies, batchSizes: [1], flushCount: -1);
        }

        private static async Task MeasureSustainedIngestAsync(string directory)
        {
            var storage = new CountingStorage();
            await using var partition = await OverviewPartition.OpenAsync(Partition(directory, maxPending: 32, interval: TimeSpan.FromMilliseconds(5), storage: storage)).ConfigureAwait(false);
            const int batches = 200;
            const int batchSize = 16;
            var latencies = new List<double>(batches);
            var started = Stopwatch.StartNew();
            ulong seq = 1;
            for (var b = 0; b < batches; b++)
            {
                var one = Stopwatch.StartNew();
                await partition.IngestAsync(CreateBatch(1, seq, batchSize, b)).ConfigureAwait(false);
                latencies.Add(one.Elapsed.TotalMilliseconds);
                seq += (ulong)batchSize;
            }

            started.Stop();
            Report("sustained-ingestion", batches * batchSize, started.Elapsed, latencies, batchSizes: [batchSize], storage.FileFlushCount);
        }

        private static async Task MeasureRolloverAsync(string directory)
        {
            var storage = new CountingStorage();
            await using var log = await DurableAppendLog.OpenAsync(Options(directory, maxPending: 1, interval: TimeSpan.Zero, maxSegmentBytes: 4096, storage: storage)).ConfigureAwait(false);
            var latencies = new List<double>(200);
            var started = Stopwatch.StartNew();
            for (var i = 1; i <= 200; i++)
            {
                var one = Stopwatch.StartNew();
                await log.AppendAsync(Payload(i)).ConfigureAwait(false);
                latencies.Add(one.Elapsed.TotalMilliseconds);
            }

            started.Stop();
            var segments = Directory.GetFiles(directory, "*.ovlg").Length;
            Report("segment-rollover", 200, started.Elapsed, latencies, batchSizes: [1], storage.FileFlushCount);
            Console.WriteLine($"segment-rollover segments={segments}");
        }

        private static async Task MeasureRecoveryAsync(string directory)
        {
            await using (var partition = await OverviewPartition.OpenAsync(Partition(directory)).ConfigureAwait(false))
            {
                ulong seq = 1;
                for (var i = 0; i < 100; i++)
                {
                    await partition.IngestAsync(CreateBatch(1, seq, 10, i)).ConfigureAwait(false);
                    seq += 10;
                }

                await partition.FinaliseAsync().ConfigureAwait(false);
            }

            var started = Stopwatch.StartNew();
            await using var reopened = await OverviewPartition.OpenAsync(Partition(directory)).ConfigureAwait(false);
            started.Stop();
            Console.WriteLine($"recovery records={reopened.RecordCount} elapsed_ms={started.Elapsed.TotalMilliseconds.ToString("F3", CultureInfo.InvariantCulture)}");
        }

        private static async Task MeasureDedupLookupAsync(string directory)
        {
            await using var partition = await OverviewPartition.OpenAsync(Partition(directory)).ConfigureAwait(false);
            ulong seq = 1;
            for (var i = 0; i < 200; i++)
            {
                await partition.IngestAsync(CreateBatch(1, seq, 1, i)).ConfigureAwait(false);
                seq++;
            }

            await partition.FinaliseAsync().ConfigureAwait(false);
            var latencies = new List<double>(200);
            var started = Stopwatch.StartNew();
            for (var i = 0; i < 200; i++)
            {
                var messageId = System.Text.Encoding.ASCII.GetBytes($"<bench{i}-0@example.com>");
                var one = Stopwatch.StartNew();
                var hit = partition.TryGetByMessageId("alt.test"u8, messageId);
                latencies.Add(one.Elapsed.TotalMilliseconds);
                if (hit is null)
                {
                    throw new InvalidOperationException("Dedup lookup missed a stored Message-ID.");
                }
            }

            started.Stop();
            Report("dedup-lookup", 200, started.Elapsed, latencies, batchSizes: [1], flushCount: 0);
        }

        private static async Task RunProducerAsync(OverviewPartition partition, ulong producerId, int count, List<double> latencies)
        {
            for (var i = 1; i <= count; i++)
            {
                var one = Stopwatch.StartNew();
                await partition.IngestAsync(CreateBatch(producerId, (ulong)i, 1, (int)((producerId * 1000) + (ulong)i))).ConfigureAwait(false);
                lock (latencies)
                {
                    latencies.Add(one.Elapsed.TotalMilliseconds);
                }
            }
        }

        private static async Task TimeAppendAsync(DurableAppendLog log, LogPayload payload, List<double> latencies)
        {
            var one = Stopwatch.StartNew();
            await log.AppendAsync(payload).ConfigureAwait(false);
            lock (latencies)
            {
                latencies.Add(one.Elapsed.TotalMilliseconds);
            }
        }

        private static void Report(string name, int records, TimeSpan elapsed, List<double> latencies, int[] batchSizes, int flushCount)
        {
            latencies.Sort();
            var throughput = records / Math.Max(elapsed.TotalSeconds, 0.000001);
            Console.WriteLine(
                $"{name} records={records} elapsed_ms={elapsed.TotalMilliseconds.ToString("F3", CultureInfo.InvariantCulture)} rec_per_s={throughput.ToString("F1", CultureInfo.InvariantCulture)} p50_ms={Percentile(latencies, 0.50).ToString("F3", CultureInfo.InvariantCulture)} p95_ms={Percentile(latencies, 0.95).ToString("F3", CultureInfo.InvariantCulture)} p99_ms={Percentile(latencies, 0.99).ToString("F3", CultureInfo.InvariantCulture)} flush_count={flushCount} batch_sizes={string.Join(',', batchSizes)}");
        }

        private static double Percentile(List<double> sorted, double percentile)
        {
            if (sorted.Count == 0)
            {
                return 0;
            }

            var index = (int)Math.Clamp(Math.Ceiling(percentile * sorted.Count) - 1, 0, sorted.Count - 1);
            return sorted[index];
        }

        private static int[] EstimateBatchSizes(int records, int flushes)
        {
            if (flushes <= 0)
            {
                return [records];
            }

            return [Math.Max(1, records / flushes)];
        }

        private static AppendLogOptions Options(string directory, int maxPending = 1, TimeSpan? interval = null, long maxSegmentBytes = 256L * 1024 * 1024, IDurableStorage? storage = null) =>
            new()
            {
                Directory = directory,
                PartitionId = 1,
                MaxPendingRecords = maxPending,
                CommitInterval = interval ?? TimeSpan.Zero,
                MaxSegmentBytes = maxSegmentBytes,
                Storage = storage ?? PlatformDurableStorage.Instance,
            };

        private static PartitionOptions Partition(string directory, int maxPending = 1, TimeSpan? interval = null, IDurableStorage? storage = null) =>
            new()
            {
                Directory = directory,
                PartitionId = 1,
                MaxPendingRecords = maxPending,
                CommitInterval = interval ?? TimeSpan.Zero,
                Storage = storage ?? PlatformDurableStorage.Instance,
            };

        private static LogPayload Payload(int i) =>
            new()
            {
                SourceKind = SourceKind.Live,
                DateMode = DateMode.Canonical,
                GroupId = 10,
                CanonicalUtc = 1798027200,
                Bytes = (uint)(1000 + i),
                Lines = 1,
                Subject = "bench"u8.ToArray(),
                From = "a@b.c"u8.ToArray(),
                MessageId = System.Text.Encoding.ASCII.GetBytes($"<log{i}@example.com>"),
                References = [],
                DateRaw = [],
            };

        private static IngestionBatch CreateBatch(ulong producerId, ulong firstSeq, int count, int salt)
        {
            var records = new IngestionRecord[count];
            for (var i = 0; i < count; i++)
            {
                var seq = firstSeq + (ulong)i;
                records[i] = new IngestionRecord
                {
                    SourceKind = SourceKind.Live,
                    DateMode = DateMode.Canonical,
                    CanonicalUtc = 1798027200 + salt,
                    Bytes = 100,
                    Lines = 1,
                    ProducerSeq = seq,
                    MessageId = System.Text.Encoding.ASCII.GetBytes($"<bench{salt}-{i}@example.com>"),
                    Subject = "bench"u8.ToArray(),
                    From = "a@b.c"u8.ToArray(),
                    References = [],
                    DateRaw = [],
                    Newsgroups = ["alt.test"u8.ToArray()],
                };
            }

            return new IngestionBatch
            {
                ProducerId = producerId,
                FirstProducerSeq = firstSeq,
                Records = records,
            };
        }

        private sealed class CountingStorage : IDurableStorage
        {
            internal int FileFlushCount { get; private set; }

            public void FlushFile(FileStream stream)
            {
                FileFlushCount++;
                stream.Flush(flushToDisk: true);
            }

            public void FlushDirectory(string directory) => PlatformDurableStorage.Instance.FlushDirectory(directory);
        }
    }
}

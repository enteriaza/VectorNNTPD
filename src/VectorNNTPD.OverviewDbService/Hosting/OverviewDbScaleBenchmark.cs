using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;
using VectorNNTPD.OverviewDbService.Log;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>Measures OverviewDB ingestion across producer counts and submission batch sizes.</summary>
    internal static class OverviewDbScaleBenchmark
    {
        private static readonly int[] ProducerCounts = [1, 2, 4, 8, 16, 32];
        private static readonly int[] BatchSizes = [1, 4, 16, 32];
        private const int BatchesPerProducer = 100;
        private const int MaxPendingRecords = 32;
        private static readonly TimeSpan CommitInterval = TimeSpan.FromMilliseconds(5);

        /// <summary>Runs the scaling matrix and writes CSV plus a console summary.</summary>
        /// <param name="outputDirectory">Directory that receives the CSV and text summary.</param>
        /// <returns>Zero on success.</returns>
        internal static async Task<int> RunAsync(string outputDirectory)
        {
            Directory.CreateDirectory(outputDirectory);
            var root = Path.Combine(Path.GetTempPath(), "overviewdb-scale-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            var rows = new List<ScaleRow>();
            try
            {
                Console.WriteLine("OverviewDB ingestion scaling matrix");
                Console.WriteLine($"utc={DateTime.UtcNow:O}");
                Console.WriteLine($"machine={Environment.MachineName}");
                Console.WriteLine($"os={RuntimeInformation.OSDescription}");
                Console.WriteLine($"runtime={RuntimeInformation.FrameworkDescription}");
                Console.WriteLine($"processors={Environment.ProcessorCount}");
                Console.WriteLine("configuration=Release x64");
                Console.WriteLine($"commit_interval_ms={CommitInterval.TotalMilliseconds.ToString(CultureInfo.InvariantCulture)}");
                Console.WriteLine($"max_pending_records={MaxPendingRecords}");
                Console.WriteLine($"batches_per_producer={BatchesPerProducer}");
                Console.WriteLine($"root={root}");
                Console.WriteLine($"output={outputDirectory}");

                foreach (var producers in ProducerCounts)
                {
                    foreach (var batchSize in BatchSizes)
                    {
                        var name = $"matrix-p{producers}-b{batchSize}";
                        var row = await RunFixedWorkloadAsync(
                            Path.Combine(root, name),
                            name,
                            producers,
                            batchSize,
                            BatchesPerProducer).ConfigureAwait(false);
                        rows.Add(row);
                        WriteConsole(row);
                    }
                }

                var mixed = await RunMixedWorkloadAsync(Path.Combine(root, "mixed")).ConfigureAwait(false);
                rows.Add(mixed);
                WriteConsole(mixed);

                var beforeLinger = await RunLingerBoundaryAsync(Path.Combine(root, "linger-before"), delayMs: 3, label: "linger-before-3ms").ConfigureAwait(false);
                rows.Add(beforeLinger);
                WriteConsole(beforeLinger);

                var afterConfigured = await RunLingerBoundaryAsync(Path.Combine(root, "linger-after-configured"), delayMs: 8, label: "linger-after-8ms").ConfigureAwait(false);
                rows.Add(afterConfigured);
                WriteConsole(afterConfigured);

                var afterMeasured = await RunLingerBoundaryAsync(Path.Combine(root, "linger-after-measured"), delayMs: 16, label: "linger-after-16ms").ConfigureAwait(false);
                rows.Add(afterMeasured);
                WriteConsole(afterMeasured);

                var csvPath = Path.Combine(outputDirectory, "overviewdb-scale.csv");
                await File.WriteAllTextAsync(csvPath, ToCsv(rows)).ConfigureAwait(false);
                var summaryPath = Path.Combine(outputDirectory, "overviewdb-scale-summary.txt");
                await File.WriteAllTextAsync(summaryPath, ToSummary(rows)).ConfigureAwait(false);
                Console.WriteLine($"csv={csvPath}");
                Console.WriteLine($"summary={summaryPath}");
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

        private static async Task<ScaleRow> RunFixedWorkloadAsync(
            string directory,
            string name,
            int producers,
            int batchSize,
            int batchesPerProducer)
        {
            var storage = new DiagnosticStorage();
            var trace = new PartitionCommitTrace();
            await using var partition = await OverviewPartition.OpenAsync(Options(directory, storage, trace)).ConfigureAwait(false);
            storage.ResetMeasurements();
            var totalRecords = producers * batchesPerProducer * batchSize;
            var latencies = new List<double>(producers * batchesPerProducer);
            var started = Stopwatch.StartNew();
            var tasks = new Task[producers];
            for (var p = 0; p < producers; p++)
            {
                var producerId = (ulong)(p + 1);
                tasks[p] = RunProducerAsync(partition, producerId, batchesPerProducer, batchSize, latencies, delayMs: 0);
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
            started.Stop();
            return ScaleRow.Create(name, producers, batchSize, batchesPerProducer, totalRecords, started.Elapsed, latencies, trace, storage);
        }

        private static async Task<ScaleRow> RunMixedWorkloadAsync(string directory)
        {
            var storage = new DiagnosticStorage();
            var trace = new PartitionCommitTrace();
            await using var partition = await OverviewPartition.OpenAsync(Options(directory, storage, trace)).ConfigureAwait(false);
            storage.ResetMeasurements();
            var latencies = new List<double>();
            var started = Stopwatch.StartNew();
            var tasks = new Task[8];
            var totalRecords = 0;
            for (var p = 0; p < 8; p++)
            {
                var producerId = (ulong)(p + 1);
                var batchSize = (p % 2) == 0 ? 1 : 16;
                var batches = (p % 3) == 0 ? 40 : 80;
                var startDelay = p * 7;
                var paceDelay = p % 4;
                totalRecords += batches * batchSize;
                tasks[p] = RunProducerAsync(partition, producerId, batches, batchSize, latencies, startDelay, paceDelay);
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
            started.Stop();
            return ScaleRow.Create("mixed-uneven", producers: 8, batchSize: 0, batchesPerProducer: 0, totalRecords, started.Elapsed, latencies, trace, storage);
        }

        private static async Task<ScaleRow> RunLingerBoundaryAsync(string directory, int delayMs, string label)
        {
            var storage = new DiagnosticStorage();
            var trace = new PartitionCommitTrace();
            await using var partition = await OverviewPartition.OpenAsync(Options(directory, storage, trace)).ConfigureAwait(false);
            storage.ResetMeasurements();
            var latencies = new List<double>(40);
            var started = Stopwatch.StartNew();
            for (var i = 0; i < 20; i++)
            {
                var first = TimeIngestAsync(partition, CreateBatch(1, (ulong)(i + 1), 1, 1000 + i), latencies);
                var wait = Stopwatch.StartNew();
                while (wait.Elapsed.TotalMilliseconds < delayMs)
                {
                    Thread.SpinWait(64);
                }

                var second = TimeIngestAsync(partition, CreateBatch(2, (ulong)(i + 1), 1, 2000 + i), latencies);
                await Task.WhenAll(first, second).ConfigureAwait(false);
            }

            started.Stop();
            return ScaleRow.Create(label, producers: 2, batchSize: 1, batchesPerProducer: 20, totalRecords: 40, started.Elapsed, latencies, trace, storage);
        }

        private static async Task RunProducerAsync(
            OverviewPartition partition,
            ulong producerId,
            int batches,
            int batchSize,
            List<double> latencies,
            int delayMs,
            int paceDelayMs = 0)
        {
            if (delayMs > 0)
            {
                await Task.Delay(delayMs).ConfigureAwait(false);
            }

            ulong seq = 1;
            for (var i = 0; i < batches; i++)
            {
                await TimeIngestAsync(
                    partition,
                    CreateBatch(producerId, seq, batchSize, (int)((producerId * 10_000) + (ulong)i)),
                    latencies).ConfigureAwait(false);
                seq += (ulong)batchSize;
                if (paceDelayMs > 0)
                {
                    await Task.Delay(paceDelayMs).ConfigureAwait(false);
                }
            }
        }

        private static async Task TimeIngestAsync(OverviewPartition partition, IngestionBatch batch, List<double> latencies)
        {
            var one = Stopwatch.StartNew();
            await partition.IngestAsync(batch).ConfigureAwait(false);
            lock (latencies)
            {
                latencies.Add(one.Elapsed.TotalMilliseconds);
            }
        }

        private static PartitionOptions Options(string directory, IDurableStorage storage, PartitionCommitTrace trace) =>
            new()
            {
                Directory = directory,
                PartitionId = 1,
                MaxPendingRecords = MaxPendingRecords,
                CommitInterval = CommitInterval,
                Storage = storage,
                CommitTrace = trace,
            };

        private static IngestionBatch CreateBatch(ulong producerId, ulong firstSeq, int count, int salt)
        {
            var records = new IngestionRecord[count];
            for (var i = 0; i < count; i++)
            {
                records[i] = new IngestionRecord
                {
                    SourceKind = SourceKind.Live,
                    DateMode = DateMode.Canonical,
                    CanonicalUtc = 1798027200 + salt,
                    Bytes = 100,
                    Lines = 1,
                    ProducerSeq = firstSeq + (ulong)i,
                    MessageId = System.Text.Encoding.ASCII.GetBytes($"<scale{salt}-{i}@example.com>"),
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

        private static void WriteConsole(ScaleRow row)
        {
            Console.WriteLine(
                $"{row.Name} producers={row.Producers} batch_size={row.BatchSize} records={row.TotalRecords} elapsed_ms={row.ElapsedMs.ToString("F3", CultureInfo.InvariantCulture)} rec_per_s={row.RecordsPerSecond.ToString("F1", CultureInfo.InvariantCulture)} p50_ms={row.P50Ms.ToString("F3", CultureInfo.InvariantCulture)} p95_ms={row.P95Ms.ToString("F3", CultureInfo.InvariantCulture)} p99_ms={row.P99Ms.ToString("F3", CultureInfo.InvariantCulture)} max_ms={row.MaxMs.ToString("F3", CultureInfo.InvariantCulture)} groups={row.Groups} avg_group={row.AverageGroup.ToString("F2", CultureInfo.InvariantCulture)} median_group={row.MedianGroup.ToString("F1", CultureInfo.InvariantCulture)} p95_group={row.P95Group.ToString("F1", CultureInfo.InvariantCulture)} max_group={row.MaxGroup} pct_max={row.PercentMax.ToString("F1", CultureInfo.InvariantCulture)} pct_linger={row.PercentLinger.ToString("F1", CultureInfo.InvariantCulture)}");
        }

        private static string ToCsv(List<ScaleRow> rows)
        {
            var builder = new StringBuilder();
            builder.AppendLine("name,producers,batch_size,batches_per_producer,total_records,elapsed_ms,rec_per_s,p50_ms,p95_ms,p99_ms,max_ms,groups,avg_group,median_group,p95_group,max_group,pct_max,pct_linger,pct_immediate,log_flush,prepare_flush,producers_flush,catalogue_flush,groups_flush,dir_flush,log_flush_avg_ms,log_flush_p95_ms,prepare_flush_avg_ms,prepare_flush_p95_ms,producers_flush_avg_ms,producers_flush_p95_ms,catalogue_flush_avg_ms,catalogue_flush_p95_ms,dir_flush_avg_ms,dir_flush_p95_ms,fill_avg_ms,fill_p95_ms,commit_avg_ms,commit_p95_ms");
            foreach (var row in rows)
            {
                builder.AppendLine(row.ToCsv());
            }

            return builder.ToString();
        }

        private static string ToSummary(List<ScaleRow> rows)
        {
            var builder = new StringBuilder();
            builder.AppendLine("OverviewDB ingestion scaling summary");
            builder.AppendLine($"utc={DateTime.UtcNow:O}");
            builder.AppendLine($"machine={Environment.MachineName}");
            builder.AppendLine($"os={RuntimeInformation.OSDescription}");
            builder.AppendLine($"runtime={RuntimeInformation.FrameworkDescription}");
            builder.AppendLine("configuration=Release x64");
            builder.AppendLine($"commit_interval_ms={CommitInterval.TotalMilliseconds.ToString(CultureInfo.InvariantCulture)} max_pending_records={MaxPendingRecords} batches_per_producer={BatchesPerProducer}");
            builder.AppendLine();
            builder.AppendLine("name,producers,batch_size,records,rec_per_s,p50_ms,p95_ms,p99_ms,max_ms,groups,avg_group,median_group,pct_max,pct_linger");
            foreach (var row in rows)
            {
                builder.AppendLine($"{row.Name},{row.Producers},{row.BatchSize},{row.TotalRecords},{row.RecordsPerSecond.ToString("F1", CultureInfo.InvariantCulture)},{row.P50Ms.ToString("F3", CultureInfo.InvariantCulture)},{row.P95Ms.ToString("F3", CultureInfo.InvariantCulture)},{row.P99Ms.ToString("F3", CultureInfo.InvariantCulture)},{row.MaxMs.ToString("F3", CultureInfo.InvariantCulture)},{row.Groups},{row.AverageGroup.ToString("F2", CultureInfo.InvariantCulture)},{row.MedianGroup.ToString("F1", CultureInfo.InvariantCulture)},{row.PercentMax.ToString("F1", CultureInfo.InvariantCulture)},{row.PercentLinger.ToString("F1", CultureInfo.InvariantCulture)}");
            }

            return builder.ToString();
        }

        private sealed class ScaleRow
        {
            public required string Name { get; init; }

            public required int Producers { get; init; }

            public required int BatchSize { get; init; }

            public required int BatchesPerProducer { get; init; }

            public required int TotalRecords { get; init; }

            public required double ElapsedMs { get; init; }

            public required double RecordsPerSecond { get; init; }

            public required double P50Ms { get; init; }

            public required double P95Ms { get; init; }

            public required double P99Ms { get; init; }

            public required double MaxMs { get; init; }

            public required int Groups { get; init; }

            public required double AverageGroup { get; init; }

            public required double MedianGroup { get; init; }

            public required double P95Group { get; init; }

            public required int MaxGroup { get; init; }

            public required double PercentMax { get; init; }

            public required double PercentLinger { get; init; }

            public required double PercentImmediate { get; init; }

            public required int LogFlush { get; init; }

            public required int PrepareFlush { get; init; }

            public required int ProducersFlush { get; init; }

            public required int CatalogueFlush { get; init; }

            public required int GroupsFlush { get; init; }

            public required int DirFlush { get; init; }

            public required double LogFlushAvgMs { get; init; }

            public required double LogFlushP95Ms { get; init; }

            public required double PrepareFlushAvgMs { get; init; }

            public required double PrepareFlushP95Ms { get; init; }

            public required double ProducersFlushAvgMs { get; init; }

            public required double ProducersFlushP95Ms { get; init; }

            public required double CatalogueFlushAvgMs { get; init; }

            public required double CatalogueFlushP95Ms { get; init; }

            public required double DirFlushAvgMs { get; init; }

            public required double DirFlushP95Ms { get; init; }

            public required double FillAvgMs { get; init; }

            public required double FillP95Ms { get; init; }

            public required double CommitAvgMs { get; init; }

            public required double CommitP95Ms { get; init; }

            public static ScaleRow Create(
                string name,
                int producers,
                int batchSize,
                int batchesPerProducer,
                int totalRecords,
                TimeSpan elapsed,
                List<double> latencies,
                PartitionCommitTrace trace,
                DiagnosticStorage storage)
            {
                latencies.Sort();
                var samples = trace.Samples;
                var groupSizes = samples.Select(sample => sample.SubmissionRecords).OrderBy(value => value).ToList();
                var fill = samples.Select(sample => sample.FillMs).OrderBy(value => value).ToList();
                var commit = samples.Select(sample => sample.CommitMs).OrderBy(value => value).ToList();
                var groups = samples.Count;
                return new ScaleRow
                {
                    Name = name,
                    Producers = producers,
                    BatchSize = batchSize,
                    BatchesPerProducer = batchesPerProducer,
                    TotalRecords = totalRecords,
                    ElapsedMs = elapsed.TotalMilliseconds,
                    RecordsPerSecond = totalRecords / Math.Max(elapsed.TotalSeconds, 0.000001),
                    P50Ms = Percentile(latencies, 0.50),
                    P95Ms = Percentile(latencies, 0.95),
                    P99Ms = Percentile(latencies, 0.99),
                    MaxMs = latencies.Count == 0 ? 0 : latencies[^1],
                    Groups = groups,
                    AverageGroup = groups == 0 ? 0 : groupSizes.Average(),
                    MedianGroup = Percentile(groupSizes.Select(value => (double)value).ToList(), 0.50),
                    P95Group = Percentile(groupSizes.Select(value => (double)value).ToList(), 0.95),
                    MaxGroup = groupSizes.Count == 0 ? 0 : groupSizes[^1],
                    PercentMax = Percent(samples, GroupCloseReason.MaxRecords),
                    PercentLinger = Percent(samples, GroupCloseReason.LingerExpired),
                    PercentImmediate = Percent(samples, GroupCloseReason.Immediate),
                    LogFlush = storage.Log.Count,
                    PrepareFlush = storage.Prepare.Count,
                    ProducersFlush = storage.Producers.Count,
                    CatalogueFlush = storage.Catalogue.Count,
                    GroupsFlush = storage.Groups.Count,
                    DirFlush = storage.Directory.Count,
                    LogFlushAvgMs = Average(storage.Log),
                    LogFlushP95Ms = Percentile(storage.Log, 0.95),
                    PrepareFlushAvgMs = Average(storage.Prepare),
                    PrepareFlushP95Ms = Percentile(storage.Prepare, 0.95),
                    ProducersFlushAvgMs = Average(storage.Producers),
                    ProducersFlushP95Ms = Percentile(storage.Producers, 0.95),
                    CatalogueFlushAvgMs = Average(storage.Catalogue),
                    CatalogueFlushP95Ms = Percentile(storage.Catalogue, 0.95),
                    DirFlushAvgMs = Average(storage.Directory),
                    DirFlushP95Ms = Percentile(storage.Directory, 0.95),
                    FillAvgMs = Average(fill),
                    FillP95Ms = Percentile(fill, 0.95),
                    CommitAvgMs = Average(commit),
                    CommitP95Ms = Percentile(commit, 0.95),
                };
            }

            public string ToCsv() =>
                string.Join(
                    ',',
                    Name,
                    Producers.ToString(CultureInfo.InvariantCulture),
                    BatchSize.ToString(CultureInfo.InvariantCulture),
                    BatchesPerProducer.ToString(CultureInfo.InvariantCulture),
                    TotalRecords.ToString(CultureInfo.InvariantCulture),
                    ElapsedMs.ToString("F3", CultureInfo.InvariantCulture),
                    RecordsPerSecond.ToString("F1", CultureInfo.InvariantCulture),
                    P50Ms.ToString("F3", CultureInfo.InvariantCulture),
                    P95Ms.ToString("F3", CultureInfo.InvariantCulture),
                    P99Ms.ToString("F3", CultureInfo.InvariantCulture),
                    MaxMs.ToString("F3", CultureInfo.InvariantCulture),
                    Groups.ToString(CultureInfo.InvariantCulture),
                    AverageGroup.ToString("F2", CultureInfo.InvariantCulture),
                    MedianGroup.ToString("F1", CultureInfo.InvariantCulture),
                    P95Group.ToString("F1", CultureInfo.InvariantCulture),
                    MaxGroup.ToString(CultureInfo.InvariantCulture),
                    PercentMax.ToString("F1", CultureInfo.InvariantCulture),
                    PercentLinger.ToString("F1", CultureInfo.InvariantCulture),
                    PercentImmediate.ToString("F1", CultureInfo.InvariantCulture),
                    LogFlush.ToString(CultureInfo.InvariantCulture),
                    PrepareFlush.ToString(CultureInfo.InvariantCulture),
                    ProducersFlush.ToString(CultureInfo.InvariantCulture),
                    CatalogueFlush.ToString(CultureInfo.InvariantCulture),
                    GroupsFlush.ToString(CultureInfo.InvariantCulture),
                    DirFlush.ToString(CultureInfo.InvariantCulture),
                    LogFlushAvgMs.ToString("F3", CultureInfo.InvariantCulture),
                    LogFlushP95Ms.ToString("F3", CultureInfo.InvariantCulture),
                    PrepareFlushAvgMs.ToString("F3", CultureInfo.InvariantCulture),
                    PrepareFlushP95Ms.ToString("F3", CultureInfo.InvariantCulture),
                    ProducersFlushAvgMs.ToString("F3", CultureInfo.InvariantCulture),
                    ProducersFlushP95Ms.ToString("F3", CultureInfo.InvariantCulture),
                    CatalogueFlushAvgMs.ToString("F3", CultureInfo.InvariantCulture),
                    CatalogueFlushP95Ms.ToString("F3", CultureInfo.InvariantCulture),
                    DirFlushAvgMs.ToString("F3", CultureInfo.InvariantCulture),
                    DirFlushP95Ms.ToString("F3", CultureInfo.InvariantCulture),
                    FillAvgMs.ToString("F3", CultureInfo.InvariantCulture),
                    FillP95Ms.ToString("F3", CultureInfo.InvariantCulture),
                    CommitAvgMs.ToString("F3", CultureInfo.InvariantCulture),
                    CommitP95Ms.ToString("F3", CultureInfo.InvariantCulture));

            private static double Percent(IReadOnlyList<PartitionCommitSample> samples, GroupCloseReason reason)
            {
                if (samples.Count == 0)
                {
                    return 0;
                }

                var count = 0;
                for (var i = 0; i < samples.Count; i++)
                {
                    if (samples[i].Reason == reason)
                    {
                        count++;
                    }
                }

                return 100.0 * count / samples.Count;
            }
        }

        private static double Average(List<double> values) => values.Count == 0 ? 0 : values.Average();

        private static double Percentile(List<double> sorted, double percentile)
        {
            if (sorted.Count == 0)
            {
                return 0;
            }

            var copy = sorted.OrderBy(value => value).ToList();
            var index = (int)Math.Clamp(Math.Ceiling(percentile * copy.Count) - 1, 0, copy.Count - 1);
            return copy[index];
        }

        private sealed class DiagnosticStorage : IDurableStorage
        {
            public List<double> Log { get; } = [];

            public List<double> Prepare { get; } = [];

            public List<double> Producers { get; } = [];

            public List<double> Catalogue { get; } = [];

            public List<double> Groups { get; } = [];

            public List<double> Directory { get; } = [];

            public void ResetMeasurements()
            {
                Log.Clear();
                Prepare.Clear();
                Producers.Clear();
                Catalogue.Clear();
                Groups.Clear();
                Directory.Clear();
            }

            public void FlushFile(FileStream stream)
            {
                var started = Stopwatch.StartNew();
                stream.Flush(flushToDisk: true);
                var elapsed = started.Elapsed.TotalMilliseconds;
                var name = Path.GetFileName(stream.Name);
                if (name.EndsWith(".ovlg", StringComparison.OrdinalIgnoreCase))
                {
                    Log.Add(elapsed);
                }
                else if (name.StartsWith("prepare.ovpr", StringComparison.OrdinalIgnoreCase))
                {
                    Prepare.Add(elapsed);
                }
                else if (name.StartsWith("producers.ovps", StringComparison.OrdinalIgnoreCase))
                {
                    Producers.Add(elapsed);
                }
                else if (name.StartsWith("catalogue.ovct", StringComparison.OrdinalIgnoreCase))
                {
                    Catalogue.Add(elapsed);
                }
                else if (name.StartsWith("groups.ovgd", StringComparison.OrdinalIgnoreCase))
                {
                    Groups.Add(elapsed);
                }
            }

            public void FlushDirectory(string directory)
            {
                var started = Stopwatch.StartNew();
                PlatformDurableStorage.Instance.FlushDirectory(directory);
                Directory.Add(started.Elapsed.TotalMilliseconds);
            }
        }
    }
}

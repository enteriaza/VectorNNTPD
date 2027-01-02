using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>Measures OverviewDB linger timing against the configured commit interval.</summary>
    internal static class OverviewDbLingerBenchmark
    {
        private const int BatchesPerProducer = 100;
        private const int MaxPendingRecords = 32;
        private static readonly TimeSpan CommitInterval = TimeSpan.FromMilliseconds(5);

        /// <summary>Runs timer comparisons and representative linger workloads.</summary>
        /// <param name="outputDirectory">Directory that receives CSV and text results.</param>
        /// <returns>Zero on success.</returns>
        internal static async Task<int> RunAsync(string outputDirectory)
        {
            Directory.CreateDirectory(outputDirectory);
            var root = Path.Combine(Path.GetTempPath(), "overviewdb-linger-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            var report = new StringBuilder();
            try
            {
                WriteHeader(report);
                await MeasureTimersAsync(report, "idle", LoadKind.None).ConfigureAwait(false);
                await MeasureTimersAsync(report, "background", LoadKind.Background).ConfigureAwait(false);
                await MeasureTimersAsync(report, "cpu", LoadKind.ModerateCpu).ConfigureAwait(false);

                var rows = new List<string>
                {
                    "name,producers,batch_size,records,rec_per_s,p50_ms,p95_ms,p99_ms,max_ms,groups,avg_group,median_group,p95_group,max_group,fill_p50_ms,fill_p95_ms,fill_p99_ms,fill_max_ms,timer_p50_ms,timer_p95_ms,timer_p99_ms,timer_max_ms,overshoot_p50_ms,overshoot_p95_ms,nontimer_p50_ms,commit_p50_ms,commit_p95_ms,commit_p99_ms,cpu_ms,wall_ms",
                };

                rows.Add(await RunWorkloadAsync(Path.Combine(root, "p1-b1"), "p1-b1", 1, 1, LoadKind.None, report).ConfigureAwait(false));
                rows.Add(await RunWorkloadAsync(Path.Combine(root, "p4-b1"), "p4-b1", 4, 1, LoadKind.None, report).ConfigureAwait(false));
                rows.Add(await RunWorkloadAsync(Path.Combine(root, "p16-b1"), "p16-b1", 16, 1, LoadKind.None, report).ConfigureAwait(false));
                rows.Add(await RunWorkloadAsync(Path.Combine(root, "p32-b1"), "p32-b1", 32, 1, LoadKind.None, report).ConfigureAwait(false));
                rows.Add(await RunWorkloadAsync(Path.Combine(root, "p1-b32"), "p1-b32", 1, 32, LoadKind.None, report).ConfigureAwait(false));
                rows.Add(await RunWorkloadAsync(Path.Combine(root, "p1-b1-cpu"), "p1-b1-cpu", 1, 1, LoadKind.ModerateCpu, report).ConfigureAwait(false));

                rows.Add(await RunLingerBoundaryAsync(Path.Combine(root, "linger-8ms"), "linger-join-8ms", 8, report).ConfigureAwait(false));
                rows.Add(await RunLingerBoundaryAsync(Path.Combine(root, "linger-16ms"), "linger-miss-16ms", 16, report).ConfigureAwait(false));

                foreach (var row in rows.Skip(1))
                {
                    Console.WriteLine(row);
                    report.AppendLine(row);
                }

                var csvPath = Path.Combine(outputDirectory, "overviewdb-linger.csv");
                await File.WriteAllLinesAsync(csvPath, rows).ConfigureAwait(false);
                var textPath = Path.Combine(outputDirectory, "overviewdb-linger.txt");
                await File.WriteAllTextAsync(textPath, report.ToString()).ConfigureAwait(false);
                Console.WriteLine($"csv={csvPath}");
                Console.WriteLine($"report={textPath}");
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

        private static void WriteHeader(StringBuilder report)
        {
            var temp = Path.GetTempPath();
            var lines = new List<string>
            {
                "OverviewDB linger timing investigation",
                $"utc={DateTime.UtcNow:O}",
                $"machine={Environment.MachineName}",
                $"os={RuntimeInformation.OSDescription}",
                $"os_version={Environment.OSVersion}",
                $"runtime={RuntimeInformation.FrameworkDescription}",
                $"processors={Environment.ProcessorCount}",
                "configuration=Release x64",
                $"commit_interval_ms={CommitInterval.TotalMilliseconds.ToString(CultureInfo.InvariantCulture)}",
                $"max_pending_records={MaxPendingRecords}",
                $"batches_per_producer={BatchesPerProducer}",
                $"stopwatch_frequency={Stopwatch.Frequency}",
                $"temp_path={temp}",
                $"temp_filesystem={DescribeFilesystem(temp)}",
            };
            lines.AddRange(ReadLinuxTimerDetails());
            foreach (var line in lines)
            {
                Console.WriteLine(line);
                report.AppendLine(line);
            }
        }

        private static async Task MeasureTimersAsync(StringBuilder report, string load, LoadKind loadKind)
        {
            using var cpu = StartLoad(loadKind);
            await RecordWaitAsync(report, $"{load}-task-delay-5", static () => Task.Delay(5)).ConfigureAwait(false);
            await RecordWaitAsync(report, $"{load}-periodic-timer-5", WaitPeriodicAsync).ConfigureAwait(false);
            await RecordWaitAsync(report, $"{load}-deadline-delay-5", WaitDeadlineAsync).ConfigureAwait(false);
            await RecordWaitAsync(report, $"{load}-whenany-delay-5", WaitWhenAnyDelayAsync).ConfigureAwait(false);
        }

        private static async Task RecordWaitAsync(StringBuilder report, string name, Func<Task> wait)
        {
            var values = new List<double>(200);
            using var process = Process.GetCurrentProcess();
            var cpuStart = process.TotalProcessorTime;
            var wall = Stopwatch.StartNew();
            for (var i = 0; i < 200; i++)
            {
                var started = Stopwatch.GetTimestamp();
                await wait().ConfigureAwait(false);
                values.Add(PartitionCommitTrace.ElapsedMs(started));
            }

            wall.Stop();
            process.Refresh();
            values.Sort();
            var cpuMs = (process.TotalProcessorTime - cpuStart).TotalMilliseconds;
            var line =
                $"{name} n={values.Count} p50_ms={Pct(values, 0.50):F3} p95_ms={Pct(values, 0.95):F3} p99_ms={Pct(values, 0.99):F3} max_ms={values[^1]:F3} min_ms={values[0]:F3} mean_ms={values.Average():F3} overshoot_p50_ms={(Pct(values, 0.50) - 5):F3} cpu_ms={cpuMs:F1} wall_ms={wall.Elapsed.TotalMilliseconds:F1}";
            Console.WriteLine(line);
            report.AppendLine(line);
        }

        private static async Task WaitPeriodicAsync()
        {
            using var timer = new PeriodicTimer(TimeSpan.FromMilliseconds(5));
            await timer.WaitForNextTickAsync().ConfigureAwait(false);
        }

        private static async Task WaitDeadlineAsync()
        {
            var deadline = Stopwatch.GetTimestamp() + PartitionCommitTrace.TicksFromMs(5);
            while (Stopwatch.GetTimestamp() < deadline)
            {
                var remainingMs = PartitionCommitTrace.ElapsedMs(Stopwatch.GetTimestamp(), deadline);
                await Task.Delay(TimeSpan.FromMilliseconds(Math.Max(remainingMs, 0.1))).ConfigureAwait(false);
            }
        }

        private static async Task WaitWhenAnyDelayAsync()
        {
            var delay = Task.Delay(5);
            var never = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously).Task;
            await Task.WhenAny(never, delay).ConfigureAwait(false);
        }

        private static async Task<string> RunWorkloadAsync(
            string directory,
            string name,
            int producers,
            int batchSize,
            LoadKind loadKind,
            StringBuilder report)
        {
            using var load = StartLoad(loadKind);
            var trace = new PartitionCommitTrace();
            await using var partition = await OverviewPartition.OpenAsync(new PartitionOptions
            {
                Directory = directory,
                PartitionId = 1,
                MaxPendingRecords = MaxPendingRecords,
                CommitInterval = CommitInterval,
                CommitTrace = trace,
            }).ConfigureAwait(false);

            var totalRecords = producers * BatchesPerProducer * batchSize;
            var latencies = new List<double>(producers * BatchesPerProducer);
            using var process = Process.GetCurrentProcess();
            var cpuStart = process.TotalProcessorTime;
            var started = Stopwatch.StartNew();
            var tasks = new Task[producers];
            for (var p = 0; p < producers; p++)
            {
                var producerId = (ulong)(p + 1);
                tasks[p] = RunProducerAsync(partition, producerId, batchSize, latencies);
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
            started.Stop();
            process.Refresh();
            var cpuMs = (process.TotalProcessorTime - cpuStart).TotalMilliseconds;
            DumpLinger(name, trace, report);
            return FormatWorkload(name, producers, batchSize, totalRecords, started.Elapsed, latencies, trace, cpuMs);
        }

        private static async Task<string> RunLingerBoundaryAsync(string directory, string name, int delayMs, StringBuilder report)
        {
            var trace = new PartitionCommitTrace();
            await using var partition = await OverviewPartition.OpenAsync(new PartitionOptions
            {
                Directory = directory,
                PartitionId = 1,
                MaxPendingRecords = MaxPendingRecords,
                CommitInterval = CommitInterval,
                CommitTrace = trace,
            }).ConfigureAwait(false);

            var latencies = new List<double>(40);
            using var process = Process.GetCurrentProcess();
            var cpuStart = process.TotalProcessorTime;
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
            process.Refresh();
            DumpLinger(name, trace, report);
            return FormatWorkload(name, producers: 2, batchSize: 1, totalRecords: 40, started.Elapsed, latencies, trace, (process.TotalProcessorTime - cpuStart).TotalMilliseconds);
        }

        private static void DumpLinger(string name, PartitionCommitTrace trace, StringBuilder report)
        {
            var linger = trace.LingerSamples;
            var samples = trace.Samples;
            var fill = linger.Select(sample => sample.FillMs).OrderBy(value => value).ToList();
            var timer = linger.Where(sample => sample.TimerWaitMs > 0).Select(sample => sample.TimerWaitMs).OrderBy(value => value).ToList();
            var overshoot = linger.Where(sample => sample.TimerWaitMs > 0).Select(sample => sample.OvershootMs).OrderBy(value => value).ToList();
            var nontimer = linger.Select(sample => sample.NonTimerFillMs).OrderBy(value => value).ToList();
            var acceptDelay = linger
                .Where(sample => sample.FirstAdmitTimestamp != 0)
                .Select(sample => PartitionCommitTrace.ElapsedMs(sample.FirstAdmitTimestamp, sample.FirstAcceptTimestamp))
                .OrderBy(value => value)
                .ToList();
            var lingerCount = samples.Count(sample => sample.Reason == GroupCloseReason.LingerExpired);
            var maxCount = samples.Count(sample => sample.Reason == GroupCloseReason.MaxRecords);
            var joined = linger.Count(sample => sample.ArrivalTimestamps.Count > 0);
            var sizes = samples.Select(sample => (double)sample.SubmissionRecords).OrderBy(value => value).ToList();
            var line =
                $"{name}-linger groups={samples.Count} linger={lingerCount} max_records={maxCount} joined={joined} median_group={Pct(sizes, 0.50):F1} p95_group={Pct(sizes, 0.95):F1} max_group={(sizes.Count == 0 ? 0 : sizes[^1]):F0} fill_p50_ms={Pct(fill, 0.50):F3} timer_p50_ms={Pct(timer, 0.50):F3} overshoot_p50_ms={Pct(overshoot, 0.50):F3} nontimer_p50_ms={Pct(nontimer, 0.50):F3} admit_to_accept_p50_ms={Pct(acceptDelay, 0.50):F3}";
            Console.WriteLine(line);
            report.AppendLine(line);
        }

        private static string FormatWorkload(
            string name,
            int producers,
            int batchSize,
            int totalRecords,
            TimeSpan elapsed,
            List<double> latencies,
            PartitionCommitTrace trace,
            double cpuMs)
        {
            latencies.Sort();
            var samples = trace.Samples;
            var linger = trace.LingerSamples;
            var fill = linger.Select(sample => sample.FillMs).OrderBy(value => value).ToList();
            var timer = linger.Where(sample => sample.TimerWaitMs > 0).Select(sample => sample.TimerWaitMs).OrderBy(value => value).ToList();
            var overshoot = linger.Where(sample => sample.TimerWaitMs > 0).Select(sample => sample.OvershootMs).OrderBy(value => value).ToList();
            var nontimer = linger.Select(sample => sample.NonTimerFillMs).OrderBy(value => value).ToList();
            var commit = samples.Select(sample => sample.CommitMs).OrderBy(value => value).ToList();
            var groups = samples.Count;
            var avgGroup = groups == 0 ? 0 : samples.Average(sample => sample.SubmissionRecords);
            var sizes = samples.Select(sample => (double)sample.SubmissionRecords).OrderBy(value => value).ToList();
            return string.Join(
                ',',
                name,
                producers.ToString(CultureInfo.InvariantCulture),
                batchSize.ToString(CultureInfo.InvariantCulture),
                totalRecords.ToString(CultureInfo.InvariantCulture),
                (totalRecords / Math.Max(elapsed.TotalSeconds, 0.000001)).ToString("F1", CultureInfo.InvariantCulture),
                Pct(latencies, 0.50).ToString("F3", CultureInfo.InvariantCulture),
                Pct(latencies, 0.95).ToString("F3", CultureInfo.InvariantCulture),
                Pct(latencies, 0.99).ToString("F3", CultureInfo.InvariantCulture),
                (latencies.Count == 0 ? 0 : latencies[^1]).ToString("F3", CultureInfo.InvariantCulture),
                groups.ToString(CultureInfo.InvariantCulture),
                avgGroup.ToString("F2", CultureInfo.InvariantCulture),
                Pct(sizes, 0.50).ToString("F1", CultureInfo.InvariantCulture),
                Pct(sizes, 0.95).ToString("F1", CultureInfo.InvariantCulture),
                (sizes.Count == 0 ? 0 : sizes[^1]).ToString("F0", CultureInfo.InvariantCulture),
                Pct(fill, 0.50).ToString("F3", CultureInfo.InvariantCulture),
                Pct(fill, 0.95).ToString("F3", CultureInfo.InvariantCulture),
                Pct(fill, 0.99).ToString("F3", CultureInfo.InvariantCulture),
                (fill.Count == 0 ? 0 : fill[^1]).ToString("F3", CultureInfo.InvariantCulture),
                Pct(timer, 0.50).ToString("F3", CultureInfo.InvariantCulture),
                Pct(timer, 0.95).ToString("F3", CultureInfo.InvariantCulture),
                Pct(timer, 0.99).ToString("F3", CultureInfo.InvariantCulture),
                (timer.Count == 0 ? 0 : timer[^1]).ToString("F3", CultureInfo.InvariantCulture),
                Pct(overshoot, 0.50).ToString("F3", CultureInfo.InvariantCulture),
                Pct(overshoot, 0.95).ToString("F3", CultureInfo.InvariantCulture),
                Pct(nontimer, 0.50).ToString("F3", CultureInfo.InvariantCulture),
                Pct(commit, 0.50).ToString("F3", CultureInfo.InvariantCulture),
                Pct(commit, 0.95).ToString("F3", CultureInfo.InvariantCulture),
                Pct(commit, 0.99).ToString("F3", CultureInfo.InvariantCulture),
                cpuMs.ToString("F1", CultureInfo.InvariantCulture),
                elapsed.TotalMilliseconds.ToString("F1", CultureInfo.InvariantCulture));
        }

        private static async Task RunProducerAsync(OverviewPartition partition, ulong producerId, int batchSize, List<double> latencies)
        {
            ulong seq = 1;
            for (var i = 0; i < BatchesPerProducer; i++)
            {
                await TimeIngestAsync(
                    partition,
                    CreateBatch(producerId, seq, batchSize, (int)((producerId * 10_000) + (ulong)i)),
                    latencies).ConfigureAwait(false);
                seq += (ulong)batchSize;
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
                    MessageId = System.Text.Encoding.ASCII.GetBytes($"<linger{salt}-{i}@example.com>"),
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

        private static string DescribeFilesystem(string path)
        {
            try
            {
                var root = Path.GetPathRoot(Path.GetFullPath(path));
                if (string.IsNullOrEmpty(root))
                {
                    return "unknown";
                }

                var drive = new DriveInfo(root);
                return drive.IsReady ? drive.DriveFormat : "not-ready";
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException or ArgumentException)
            {
                return "unavailable";
            }
        }

        private static List<string> ReadLinuxTimerDetails()
        {
            var details = new List<string>();
            if (!OperatingSystem.IsLinux())
            {
                return details;
            }

            AddProcValue(details, "linux_clocksource", "/sys/devices/system/clocksource/clocksource0/current_clocksource");
            AddProcValue(details, "linux_timerslack_ns", "/proc/self/timerslack_ns");
            AddProcValue(details, "linux_osrelease", "/proc/sys/kernel/osrelease");
            try
            {
                foreach (var line in File.ReadLines("/proc/cpuinfo"))
                {
                    if (line.StartsWith("model name", StringComparison.Ordinal))
                    {
                        var separator = line.IndexOf(':');
                        if (separator >= 0)
                        {
                            details.Add("cpu_model=" + line[(separator + 1)..].Trim());
                            break;
                        }
                    }
                }
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
            }

            return details;
        }

        private static void AddProcValue(List<string> details, string name, string path)
        {
            try
            {
                if (File.Exists(path))
                {
                    details.Add($"{name}={File.ReadAllText(path).Trim()}");
                }
            }
            catch (Exception ex) when (ex is IOException or UnauthorizedAccessException)
            {
            }
        }

        private static IDisposable StartLoad(LoadKind load)
        {
            if (load == LoadKind.None)
            {
                return new Noop();
            }

            return new MachineLoad(load);
        }

        private static double Pct(List<double> sorted, double percentile)
        {
            if (sorted.Count == 0)
            {
                return 0;
            }

            var index = (int)Math.Clamp(Math.Ceiling(percentile * sorted.Count) - 1, 0, sorted.Count - 1);
            return sorted[index];
        }

        private enum LoadKind
        {
            None,
            Background,
            ModerateCpu,
        }

        private sealed class Noop : IDisposable
        {
            public void Dispose()
            {
            }
        }

        private sealed class MachineLoad : IDisposable
        {
            private readonly CancellationTokenSource _cts = new();
            private readonly Task[] _workers;

            public MachineLoad(LoadKind load)
            {
                var count = load == LoadKind.Background ? 1 : Math.Max(2, Environment.ProcessorCount / 4);
                _workers = new Task[count];
                for (var i = 0; i < count; i++)
                {
                    _workers[i] = Task.Run(() =>
                    {
                        var n = 0;
                        while (!_cts.IsCancellationRequested)
                        {
                            n = unchecked((n * 1664525) + 1013904223);
                            if (load == LoadKind.Background)
                            {
                                Thread.Sleep(1);
                            }
                        }

                        GC.KeepAlive(n);
                    });
                }
            }

            public void Dispose()
            {
                _cts.Cancel();
                try
                {
                    Task.WaitAll(_workers, TimeSpan.FromSeconds(2));
                }
                catch (AggregateException)
                {
                }

                _cts.Dispose();
            }
        }
    }
}

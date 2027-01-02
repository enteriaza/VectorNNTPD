using System.Diagnostics;
using System.Globalization;
using System.Runtime.InteropServices;
using System.Text;
using Microsoft.Extensions.Configuration;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Contracts;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Characterises OverviewDB ingestion with the production writer defaults.
    /// </summary>
    /// <remarks>
    /// This harness does not change production defaults, linger, acknowledgement, or durability.
    /// Earlier linger and scale benches used <c>MaxPendingRecords = 32</c> and are not production-configuration measurements.
    /// </remarks>
    internal static class OverviewDbProductionBenchmark
    {
        private const int MaxRecordsPerWorkload = 250_000;
        private static readonly int[] ProducerCounts = [1, 2, 4, 8, 16, 32];
        private static readonly int[] BatchSizes = [1, 16, 128, 1024];

        /// <summary>Runs the production-configuration characterisation and writes machine-readable results.</summary>
        /// <param name="outputDirectory">Directory that receives CSV and text results.</param>
        /// <returns>Zero on success.</returns>
        internal static async Task<int> RunAsync(string outputDirectory)
        {
            Directory.CreateDirectory(outputDirectory);
            var root = Path.Combine(Path.GetTempPath(), "overviewdb-production-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            var options = LoadProductionOptions();
            var matrix = new List<WorkloadRow>();
            var groups = new List<string>
            {
                "workload,group_index,submission_records,submission_batches,expanded_records,reason,fill_ms,commit_ms,channel_depth_at_close,timer_wait_ms",
            };
            var queue = new List<string>
            {
                "workload,elapsed_ms,pending_batches,pending_records,pending_bytes,channel_depth,heap_bytes,working_set_bytes",
            };
            var memory = new List<string>
            {
                "workload,phase,heap_bytes,working_set_bytes,allocated_bytes,gen0,gen1,gen2,record_count",
            };

            try
            {
                WriteEnvironment(outputDirectory, options, root);
                await RunInertTraceCheckAsync(Path.Combine(root, "inert"), options).ConfigureAwait(false);

                foreach (var producers in ProducerCounts)
                {
                    foreach (var batchSize in BatchSizes)
                    {
                        var name = $"matrix-p{producers}-b{batchSize}";
                        var batches = BatchesPerProducer(producers, batchSize);
                        var row = await RunFixedWorkloadAsync(
                            Path.Combine(root, name),
                            name,
                            "representative-matrix",
                            producers,
                            batchSize,
                            batches,
                            options,
                            groups,
                            queue,
                            memory).ConfigureAwait(false);
                        matrix.Add(row);
                        WriteConsole(row);
                    }
                }

                var uneven = await RunUnevenWorkloadAsync(Path.Combine(root, "uneven"), options, groups, queue, memory).ConfigureAwait(false);
                matrix.Add(uneven);
                WriteConsole(uneven);

                var sustained = await RunSustainedWorkloadAsync(Path.Combine(root, "sustained"), options, groups, queue, memory).ConfigureAwait(false);
                matrix.Add(sustained);
                WriteConsole(sustained);

                var admission = await RunAdmissionProbeAsync(Path.Combine(root, "admission"), options, groups, queue, memory).ConfigureAwait(false);
                matrix.Add(admission);
                WriteConsole(admission);

                var burst = await RunBurstStressAsync(Path.Combine(root, "stress-burst"), options, groups, queue, memory).ConfigureAwait(false);
                matrix.Add(burst);
                WriteConsole(burst);

                await RunIsolatedMemoryAsync(Path.Combine(root, "memory-isolated"), options, memory).ConfigureAwait(false);

                await File.WriteAllTextAsync(Path.Combine(outputDirectory, "overviewdb-production-matrix.csv"), ToMatrixCsv(matrix)).ConfigureAwait(false);
                await File.WriteAllLinesAsync(Path.Combine(outputDirectory, "overviewdb-production-groups.csv"), groups).ConfigureAwait(false);
                await File.WriteAllLinesAsync(Path.Combine(outputDirectory, "overviewdb-production-queue.csv"), queue).ConfigureAwait(false);
                await File.WriteAllLinesAsync(Path.Combine(outputDirectory, "overviewdb-production-memory.csv"), memory).ConfigureAwait(false);
                await File.WriteAllTextAsync(Path.Combine(outputDirectory, "overviewdb-production-summary.txt"), ToSummary(options, matrix)).ConfigureAwait(false);
                Console.WriteLine($"output={outputDirectory}");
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

        private static OverviewDbOptions LoadProductionOptions()
        {
            var jsonPath = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.json");
            var configuration = new ConfigurationBuilder()
                .AddJsonFile(jsonPath, optional: false, reloadOnChange: false)
                .AddEnvironmentVariables()
                .Build();
            var options = new OverviewDbOptions();
            configuration.GetSection(OverviewDbOptions.SectionName).Bind(options);
            return options;
        }

        private static void WriteEnvironment(string outputDirectory, OverviewDbOptions options, string root)
        {
            var temp = Path.GetTempPath();
            var lines = new List<string>
            {
                "OverviewDB production-configuration characterisation",
                $"utc={DateTime.UtcNow:O}",
                $"machine={Environment.MachineName}",
                $"os={RuntimeInformation.OSDescription}",
                $"os_version={Environment.OSVersion}",
                $"runtime={RuntimeInformation.FrameworkDescription}",
                $"processors={Environment.ProcessorCount}",
                "configuration=Release x64",
                $"commit_interval_ms={options.CommitIntervalMs.ToString(CultureInfo.InvariantCulture)}",
                $"max_pending_records={options.MaxPendingRecords.ToString(CultureInfo.InvariantCulture)}",
                $"max_pending_batches={options.MaxPendingBatches.ToString(CultureInfo.InvariantCulture)}",
                $"max_pending_bytes={options.MaxPendingBytes.ToString(CultureInfo.InvariantCulture)}",
                $"max_segment_bytes={options.MaxSegmentBytes.ToString(CultureInfo.InvariantCulture)}",
                $"data_directory={options.DataDirectory}",
                $"json={Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.json")}",
                $"temp_path={temp}",
                $"temp_filesystem={DescribeFilesystem(temp)}",
                $"workspace_filesystem={DescribeFilesystem(Directory.GetCurrentDirectory())}",
                $"scratch_root={root}",
                "existing_bench_matrix_max_pending_records=32",
                "existing_bench_linger_max_pending_records=32",
                "note=This harness uses the bound production options. Earlier scale and linger benches used MaxPendingRecords=32.",
            };
            foreach (var line in lines)
            {
                Console.WriteLine(line);
            }

            File.WriteAllLines(Path.Combine(outputDirectory, "environment.txt"), lines);
        }

        private static async Task RunInertTraceCheckAsync(string directory, OverviewDbOptions options)
        {
            var withoutTrace = await RunCorrectnessWorkloadAsync(Path.Combine(directory, "no-trace"), options, trace: null).ConfigureAwait(false);
            var trace = new PartitionCommitTrace();
            var withTrace = await RunCorrectnessWorkloadAsync(Path.Combine(directory, "trace"), options, trace).ConfigureAwait(false);
            if (withoutTrace != withTrace)
            {
                throw new InvalidOperationException($"Commit tracing changed ingest results: untraced={withoutTrace} traced={withTrace}.");
            }

            if (trace.Samples.Count == 0)
            {
                throw new InvalidOperationException("Commit tracing recorded no groups.");
            }

            Console.WriteLine($"inert-trace records={withTrace} groups={trace.Samples.Count}");
        }

        private static async Task<int> RunCorrectnessWorkloadAsync(string directory, OverviewDbOptions options, PartitionCommitTrace? trace)
        {
            await using var partition = await OverviewPartition.OpenAsync(PartitionOptionsFrom(directory, options, trace)).ConfigureAwait(false);
            var tasks = new Task[4];
            for (var p = 0; p < 4; p++)
            {
                var producerId = (ulong)(p + 1);
                tasks[p] = RunProducerAsync(partition, producerId, batches: 50, batchSize: 1, latencies: null);
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
            return partition.RecordCount;
        }

        private static async Task<WorkloadRow> RunFixedWorkloadAsync(
            string directory,
            string name,
            string kind,
            int producers,
            int batchSize,
            int batchesPerProducer,
            OverviewDbOptions options,
            List<string> groups,
            List<string> queue,
            List<string> memory)
        {
            var trace = new PartitionCommitTrace();
            await using var partition = await OverviewPartition.OpenAsync(PartitionOptionsFrom(directory, options, trace)).ConfigureAwait(false);
            await WarmupAsync(partition).ConfigureAwait(false);
            trace.Clear();
            var batches = Prebuild(producers, batchesPerProducer, batchSize, saltBase: 1);
            RecordMemory(memory, name, "after-open", partition.RecordCount, allocatedBytes: 0);
            var latencies = new List<double>(producers * batchesPerProducer);
            using var sampler = QueueSampler.Start(name, partition, queue);
            using var process = Process.GetCurrentProcess();
            var allocatedStart = GC.GetTotalAllocatedBytes(precise: true);
            var gen0 = GC.CollectionCount(0);
            var gen1 = GC.CollectionCount(1);
            var gen2 = GC.CollectionCount(2);
            var cpuStart = process.TotalProcessorTime;
            var started = Stopwatch.StartNew();
            var tasks = new Task[producers];
            for (var p = 0; p < producers; p++)
            {
                tasks[p] = RunPrebuiltProducerAsync(partition, batches[p], latencies);
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
            started.Stop();
            process.Refresh();
            var allocated = GC.GetTotalAllocatedBytes(precise: true) - allocatedStart;
            RecordMemory(memory, name, "after-ingest", partition.RecordCount, allocated, gen0, gen1, gen2);
            AppendGroups(groups, name, trace);
            var totalRecords = producers * batchesPerProducer * batchSize;
            return WorkloadRow.Create(
                name,
                kind,
                producers,
                batchSize,
                batchesPerProducer,
                totalRecords,
                started.Elapsed,
                latencies,
                trace,
                allocated,
                process.WorkingSet64,
                GC.GetGCMemoryInfo().HeapSizeBytes,
                (process.TotalProcessorTime - cpuStart).TotalMilliseconds);
        }

        private static async Task<WorkloadRow> RunUnevenWorkloadAsync(
            string directory,
            OverviewDbOptions options,
            List<string> groups,
            List<string> queue,
            List<string> memory)
        {
            const string name = "uneven-arrivals";
            var trace = new PartitionCommitTrace();
            await using var partition = await OverviewPartition.OpenAsync(PartitionOptionsFrom(directory, options, trace)).ConfigureAwait(false);
            await WarmupAsync(partition).ConfigureAwait(false);
            trace.Clear();
            var latencies = new List<double>();
            using var sampler = QueueSampler.Start(name, partition, queue);
            var allocatedStart = GC.GetTotalAllocatedBytes(precise: true);
            var started = Stopwatch.StartNew();
            var tasks = new Task[8];
            var totalRecords = 0;
            for (var p = 0; p < 8; p++)
            {
                var producerId = (ulong)(p + 1);
                var batchSize = (p % 4) switch
                {
                    0 => 1,
                    1 => 16,
                    2 => 128,
                    _ => 1024,
                };
                var batches = batchSize == 1024 ? 12 : 40;
                var startDelay = p * 11;
                var paceDelay = p % 3;
                totalRecords += batches * batchSize;
                tasks[p] = RunPacedProducerAsync(partition, producerId, batches, batchSize, latencies, startDelay, paceDelay);
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
            started.Stop();
            var allocated = GC.GetTotalAllocatedBytes(precise: true) - allocatedStart;
            RecordMemory(memory, name, "after-ingest", partition.RecordCount, allocated);
            AppendGroups(groups, name, trace);
            return WorkloadRow.Create(name, "uneven", 8, 0, 0, totalRecords, started.Elapsed, latencies, trace, allocated, Environment.WorkingSet, GC.GetGCMemoryInfo().HeapSizeBytes, cpuMs: 0);
        }

        private static async Task<WorkloadRow> RunSustainedWorkloadAsync(
            string directory,
            OverviewDbOptions options,
            List<string> groups,
            List<string> queue,
            List<string> memory)
        {
            const string name = "sustained-continuous";
            const int producers = 8;
            const int batchSize = 16;
            const int durationMs = 12_000;
            var trace = new PartitionCommitTrace();
            await using var partition = await OverviewPartition.OpenAsync(PartitionOptionsFrom(directory, options, trace)).ConfigureAwait(false);
            await WarmupAsync(partition).ConfigureAwait(false);
            trace.Clear();
            RecordMemory(memory, name, "after-open", partition.RecordCount, allocatedBytes: 0);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            RecordMemory(memory, name, "after-open-gc", partition.RecordCount, allocatedBytes: 0);
            var latencies = new List<double>();
            using var sampler = QueueSampler.Start(name, partition, queue);
            var allocatedStart = GC.GetTotalAllocatedBytes(precise: true);
            var gen0 = GC.CollectionCount(0);
            var gen1 = GC.CollectionCount(1);
            var gen2 = GC.CollectionCount(2);
            using var cts = new CancellationTokenSource(durationMs);
            var started = Stopwatch.StartNew();
            var totals = new int[producers];
            var tasks = new Task[producers];
            for (var p = 0; p < producers; p++)
            {
                var index = p;
                var producerId = (ulong)(p + 1);
                tasks[p] = RunContinuousProducerAsync(partition, producerId, batchSize, latencies, totals, index, cts.Token);
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
            started.Stop();
            var allocated = GC.GetTotalAllocatedBytes(precise: true) - allocatedStart;
            RecordMemory(memory, name, "after-ingest", partition.RecordCount, allocated, gen0, gen1, gen2);
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
            RecordMemory(memory, name, "after-ingest-gc", partition.RecordCount, allocatedBytes: 0);
            AppendGroups(groups, name, trace);
            var totalRecords = totals.Sum();
            return WorkloadRow.Create(name, "sustained", producers, batchSize, 0, totalRecords, started.Elapsed, latencies, trace, allocated, Environment.WorkingSet, GC.GetGCMemoryInfo().HeapSizeBytes, cpuMs: 0);
        }

        private static async Task<WorkloadRow> RunAdmissionProbeAsync(
            string directory,
            OverviewDbOptions options,
            List<string> groups,
            List<string> queue,
            List<string> memory)
        {
            const string name = "admission-80x1";
            const int producers = 80;
            const int batchesPerProducer = 20;
            var trace = new PartitionCommitTrace();
            await using var partition = await OverviewPartition.OpenAsync(PartitionOptionsFrom(directory, options, trace)).ConfigureAwait(false);
            await WarmupAsync(partition).ConfigureAwait(false);
            trace.Clear();
            var batches = Prebuild(producers, batchesPerProducer, batchSize: 1, saltBase: 8000);
            var latencies = new List<double>(producers * batchesPerProducer);
            using var sampler = QueueSampler.Start(name, partition, queue);
            var allocatedStart = GC.GetTotalAllocatedBytes(precise: true);
            var started = Stopwatch.StartNew();
            var tasks = new Task[producers];
            for (var p = 0; p < producers; p++)
            {
                tasks[p] = RunPrebuiltProducerAsync(partition, batches[p], latencies);
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
            started.Stop();
            var allocated = GC.GetTotalAllocatedBytes(precise: true) - allocatedStart;
            RecordMemory(memory, name, "after-ingest", partition.RecordCount, allocated);
            AppendGroups(groups, name, trace);
            return WorkloadRow.Create(name, "admission-probe", producers, 1, batchesPerProducer, producers * batchesPerProducer, started.Elapsed, latencies, trace, allocated, Environment.WorkingSet, GC.GetGCMemoryInfo().HeapSizeBytes, cpuMs: 0);
        }

        private static async Task<WorkloadRow> RunBurstStressAsync(
            string directory,
            OverviewDbOptions options,
            List<string> groups,
            List<string> queue,
            List<string> memory)
        {
            const string name = "stress-32x1024-burst";
            const int producers = 32;
            const int batchSize = 1024;
            var trace = new PartitionCommitTrace();
            await using var partition = await OverviewPartition.OpenAsync(PartitionOptionsFrom(directory, options, trace)).ConfigureAwait(false);
            await WarmupAsync(partition).ConfigureAwait(false);
            trace.Clear();
            var batches = Prebuild(producers, batchesPerProducer: 1, batchSize, saltBase: 32000);
            var latencies = new List<double>(producers);
            using var sampler = QueueSampler.Start(name, partition, queue);
            var allocatedStart = GC.GetTotalAllocatedBytes(precise: true);
            var started = Stopwatch.StartNew();
            var tasks = new Task[producers];
            for (var p = 0; p < producers; p++)
            {
                tasks[p] = RunPrebuiltProducerAsync(partition, batches[p], latencies);
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
            started.Stop();
            var allocated = GC.GetTotalAllocatedBytes(precise: true) - allocatedStart;
            RecordMemory(memory, name, "after-ingest", partition.RecordCount, allocated);
            AppendGroups(groups, name, trace);
            return WorkloadRow.Create(name, "synthetic-stress", producers, batchSize, 1, producers * batchSize, started.Elapsed, latencies, trace, allocated, Environment.WorkingSet, GC.GetGCMemoryInfo().HeapSizeBytes, cpuMs: 0);
        }

        private static async Task RunIsolatedMemoryAsync(string directory, OverviewDbOptions options, List<string> memory)
        {
            const string name = "memory-isolated";
            CollectGarbage();
            RecordMemory(memory, name, "process-baseline-gc", recordCount: 0, allocatedBytes: 0);
            var trace = new PartitionCommitTrace();
            await using (var partition = await OverviewPartition.OpenAsync(PartitionOptionsFrom(directory, options, trace)).ConfigureAwait(false))
            {
                CollectGarbage();
                RecordMemory(memory, name, "after-open-gc", partition.RecordCount, allocatedBytes: 0);
                const int producers = 8;
                const int batchSize = 16;
                const int batchesPerProducer = 400;
                var batches = Prebuild(producers, batchesPerProducer, batchSize, saltBase: 9000);
                var allocatedStart = GC.GetTotalAllocatedBytes(precise: true);
                var gen0 = GC.CollectionCount(0);
                var gen1 = GC.CollectionCount(1);
                var gen2 = GC.CollectionCount(2);
                var latencies = new List<double>(producers * batchesPerProducer);
                var tasks = new Task[producers];
                for (var p = 0; p < producers; p++)
                {
                    tasks[p] = RunPrebuiltProducerAsync(partition, batches[p], latencies);
                }

                await Task.WhenAll(tasks).ConfigureAwait(false);
                var allocated = GC.GetTotalAllocatedBytes(precise: true) - allocatedStart;
                RecordMemory(memory, name, "after-ingest", partition.RecordCount, allocated, gen0, gen1, gen2);
                CollectGarbage();
                RecordMemory(memory, name, "after-ingest-gc", partition.RecordCount, allocatedBytes: 0);
            }

            CollectGarbage();
            RecordMemory(memory, name, "after-dispose-gc", recordCount: 0, allocatedBytes: 0);
            Console.WriteLine("memory-isolated completed");
        }

        private static void CollectGarbage()
        {
            GC.Collect();
            GC.WaitForPendingFinalizers();
            GC.Collect();
        }

        private static async Task WarmupAsync(OverviewPartition partition)
        {
            ulong seq = 1;
            for (var i = 0; i < 8; i++)
            {
                await partition.IngestAsync(CreateBatch(999, seq, 1, 50_000 + i)).ConfigureAwait(false);
                seq++;
            }
        }

        private static async Task RunProducerAsync(OverviewPartition partition, ulong producerId, int batches, int batchSize, List<double>? latencies)
        {
            ulong seq = 1;
            for (var i = 0; i < batches; i++)
            {
                var batch = CreateBatch(producerId, seq, batchSize, (int)((producerId * 10_000) + (ulong)i));
                if (latencies is null)
                {
                    await partition.IngestAsync(batch).ConfigureAwait(false);
                }
                else
                {
                    await TimeIngestAsync(partition, batch, latencies).ConfigureAwait(false);
                }

                seq += (ulong)batchSize;
            }
        }

        private static async Task RunPrebuiltProducerAsync(OverviewPartition partition, IngestionBatch[] batches, List<double> latencies)
        {
            for (var i = 0; i < batches.Length; i++)
            {
                await TimeIngestAsync(partition, batches[i], latencies).ConfigureAwait(false);
            }
        }

        private static async Task RunPacedProducerAsync(
            OverviewPartition partition,
            ulong producerId,
            int batches,
            int batchSize,
            List<double> latencies,
            int startDelayMs,
            int paceDelayMs)
        {
            if (startDelayMs > 0)
            {
                await Task.Delay(startDelayMs).ConfigureAwait(false);
            }

            ulong seq = 1;
            for (var i = 0; i < batches; i++)
            {
                await TimeIngestAsync(partition, CreateBatch(producerId, seq, batchSize, (int)((producerId * 10_000) + (ulong)i)), latencies).ConfigureAwait(false);
                seq += (ulong)batchSize;
                if (paceDelayMs > 0)
                {
                    await Task.Delay(paceDelayMs).ConfigureAwait(false);
                }
            }
        }

        private static async Task RunContinuousProducerAsync(
            OverviewPartition partition,
            ulong producerId,
            int batchSize,
            List<double> latencies,
            int[] totals,
            int index,
            CancellationToken cancellationToken)
        {
            ulong seq = 1;
            var batchIndex = 0;
            while (!cancellationToken.IsCancellationRequested)
            {
                try
                {
                    await TimeIngestAsync(partition, CreateBatch(producerId, seq, batchSize, (int)((producerId * 100_000) + (ulong)batchIndex)), latencies).ConfigureAwait(false);
                }
                catch (OverviewStoreException) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }

                seq += (ulong)batchSize;
                batchIndex++;
                totals[index] += batchSize;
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

        private static IngestionBatch[][] Prebuild(int producers, int batchesPerProducer, int batchSize, int saltBase)
        {
            var batches = new IngestionBatch[producers][];
            for (var p = 0; p < producers; p++)
            {
                var producerId = (ulong)(p + 1);
                batches[p] = new IngestionBatch[batchesPerProducer];
                ulong seq = 1;
                for (var i = 0; i < batchesPerProducer; i++)
                {
                    batches[p][i] = CreateBatch(producerId, seq, batchSize, saltBase + (int)((producerId * 10_000) + (ulong)i));
                    seq += (ulong)batchSize;
                }
            }

            return batches;
        }

        private static int BatchesPerProducer(int producers, int batchSize)
        {
            var preferred = batchSize switch
            {
                1 => 400,
                16 => 160,
                128 => 60,
                _ => 24,
            };
            var maxBatches = Math.Max(4, MaxRecordsPerWorkload / Math.Max(1, producers * batchSize));
            return Math.Min(preferred, maxBatches);
        }

        private static PartitionOptions PartitionOptionsFrom(string directory, OverviewDbOptions options, PartitionCommitTrace? trace) =>
            new()
            {
                Directory = directory,
                PartitionId = 1,
                MaxPendingRecords = options.MaxPendingRecords,
                CommitInterval = TimeSpan.FromMilliseconds(options.CommitIntervalMs),
                MaxSegmentBytes = options.MaxSegmentBytes,
                MaxPendingBatches = options.MaxPendingBatches,
                MaxPendingBytes = options.MaxPendingBytes,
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
                    MessageId = Encoding.ASCII.GetBytes($"<prod{salt}-{i}@example.com>"),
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

        private static void AppendGroups(List<string> rows, string workload, PartitionCommitTrace trace)
        {
            var samples = trace.Samples;
            var linger = trace.LingerSamples;
            for (var i = 0; i < samples.Count; i++)
            {
                var sample = samples[i];
                var depth = i < linger.Count ? linger[i].ChannelDepthAtClose : 0;
                var timer = i < linger.Count ? linger[i].TimerWaitMs : 0;
                rows.Add(string.Join(
                    ',',
                    workload,
                    i.ToString(CultureInfo.InvariantCulture),
                    sample.SubmissionRecords.ToString(CultureInfo.InvariantCulture),
                    sample.SubmissionBatches.ToString(CultureInfo.InvariantCulture),
                    sample.ExpandedRecords.ToString(CultureInfo.InvariantCulture),
                    sample.Reason.ToString(),
                    sample.FillMs.ToString("F3", CultureInfo.InvariantCulture),
                    sample.CommitMs.ToString("F3", CultureInfo.InvariantCulture),
                    depth.ToString(CultureInfo.InvariantCulture),
                    timer.ToString("F3", CultureInfo.InvariantCulture)));
            }
        }

        private static void RecordMemory(
            List<string> rows,
            string workload,
            string phase,
            int recordCount,
            long allocatedBytes,
            int gen0Start = -1,
            int gen1Start = -1,
            int gen2Start = -1)
        {
            using var process = Process.GetCurrentProcess();
            process.Refresh();
            var gen0 = gen0Start < 0 ? GC.CollectionCount(0) : GC.CollectionCount(0) - gen0Start;
            var gen1 = gen1Start < 0 ? GC.CollectionCount(1) : GC.CollectionCount(1) - gen1Start;
            var gen2 = gen2Start < 0 ? GC.CollectionCount(2) : GC.CollectionCount(2) - gen2Start;
            rows.Add(string.Join(
                ',',
                workload,
                phase,
                GC.GetGCMemoryInfo().HeapSizeBytes.ToString(CultureInfo.InvariantCulture),
                process.WorkingSet64.ToString(CultureInfo.InvariantCulture),
                allocatedBytes.ToString(CultureInfo.InvariantCulture),
                gen0.ToString(CultureInfo.InvariantCulture),
                gen1.ToString(CultureInfo.InvariantCulture),
                gen2.ToString(CultureInfo.InvariantCulture),
                recordCount.ToString(CultureInfo.InvariantCulture)));
        }

        private static void WriteConsole(WorkloadRow row)
        {
            Console.WriteLine(
                $"{row.Name} kind={row.Kind} producers={row.Producers} batch_size={row.BatchSize} records={row.TotalRecords} rec_per_s={row.RecordsPerSecond.ToString("F1", CultureInfo.InvariantCulture)} p50_ms={row.P50Ms.ToString("F3", CultureInfo.InvariantCulture)} p95_ms={row.P95Ms.ToString("F3", CultureInfo.InvariantCulture)} p99_ms={row.P99Ms.ToString("F3", CultureInfo.InvariantCulture)} max_ms={row.MaxMs.ToString("F3", CultureInfo.InvariantCulture)} groups={row.Groups} avg_group={row.AverageGroup.ToString("F2", CultureInfo.InvariantCulture)} max_group={row.MaxGroup} pct_linger={row.PercentLinger.ToString("F1", CultureInfo.InvariantCulture)} pct_max={row.PercentMax.ToString("F1", CultureInfo.InvariantCulture)} leftover_groups={row.LeftoverGroups} admit_wait_p95_ms={row.AdmissionWaitP95Ms.ToString("F3", CultureInfo.InvariantCulture)}");
        }

        private static string ToMatrixCsv(List<WorkloadRow> rows)
        {
            var builder = new StringBuilder();
            builder.AppendLine("name,kind,producers,batch_size,batches_per_producer,total_records,elapsed_ms,rec_per_s,p50_ms,p95_ms,p99_ms,max_ms,groups,commits_per_s,avg_group,median_group,p95_group,max_group,pct_linger,pct_max,leftover_groups,fill_p50_ms,fill_p95_ms,commit_p50_ms,commit_p95_ms,commit_p99_ms,admit_wait_p50_ms,admit_wait_p95_ms,admit_wait_max_ms,admit_waited,allocated_bytes,alloc_per_record,peak_heap_bytes,working_set_bytes,cpu_ms");
            foreach (var row in rows)
            {
                builder.AppendLine(row.ToCsv());
            }

            return builder.ToString();
        }

        private static string ToSummary(OverviewDbOptions options, List<WorkloadRow> rows)
        {
            var builder = new StringBuilder();
            builder.AppendLine("OverviewDB production-configuration characterisation");
            builder.AppendLine($"utc={DateTime.UtcNow:O}");
            builder.AppendLine($"commit_interval_ms={options.CommitIntervalMs} max_pending_records={options.MaxPendingRecords} max_pending_batches={options.MaxPendingBatches} max_pending_bytes={options.MaxPendingBytes}");
            builder.AppendLine();
            builder.AppendLine("name,kind,producers,batch_size,records,rec_per_s,p50_ms,p95_ms,p99_ms,max_ms,avg_group,max_group,pct_linger,pct_max,commit_p50_ms");
            foreach (var row in rows)
            {
                builder.AppendLine($"{row.Name},{row.Kind},{row.Producers},{row.BatchSize},{row.TotalRecords},{row.RecordsPerSecond.ToString("F1", CultureInfo.InvariantCulture)},{row.P50Ms.ToString("F3", CultureInfo.InvariantCulture)},{row.P95Ms.ToString("F3", CultureInfo.InvariantCulture)},{row.P99Ms.ToString("F3", CultureInfo.InvariantCulture)},{row.MaxMs.ToString("F3", CultureInfo.InvariantCulture)},{row.AverageGroup.ToString("F2", CultureInfo.InvariantCulture)},{row.MaxGroup},{row.PercentLinger.ToString("F1", CultureInfo.InvariantCulture)},{row.PercentMax.ToString("F1", CultureInfo.InvariantCulture)},{row.CommitP50Ms.ToString("F3", CultureInfo.InvariantCulture)}");
            }

            return builder.ToString();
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

        private static double Percentile(List<double> values, double percentile)
        {
            if (values.Count == 0)
            {
                return 0;
            }

            var copy = values.OrderBy(value => value).ToList();
            var index = (int)Math.Clamp(Math.Ceiling(percentile * copy.Count) - 1, 0, copy.Count - 1);
            return copy[index];
        }

        private sealed class QueueSampler : IDisposable
        {
            private readonly CancellationTokenSource _cts = new();
            private readonly Task _loop;
            private bool _disposed;

            private QueueSampler(string workload, OverviewPartition partition, List<string> rows)
            {
                _loop = Task.Run(async () =>
                {
                    var started = Stopwatch.StartNew();
                    while (!_cts.IsCancellationRequested)
                    {
                        var snapshot = partition.GetQueueSnapshot();
                        using var process = Process.GetCurrentProcess();
                        process.Refresh();
                        lock (rows)
                        {
                            rows.Add(string.Join(
                                ',',
                                workload,
                                started.Elapsed.TotalMilliseconds.ToString("F1", CultureInfo.InvariantCulture),
                                snapshot.PendingBatches.ToString(CultureInfo.InvariantCulture),
                                snapshot.PendingRecords.ToString(CultureInfo.InvariantCulture),
                                snapshot.PendingBytes.ToString(CultureInfo.InvariantCulture),
                                snapshot.ChannelDepth.ToString(CultureInfo.InvariantCulture),
                                GC.GetGCMemoryInfo().HeapSizeBytes.ToString(CultureInfo.InvariantCulture),
                                process.WorkingSet64.ToString(CultureInfo.InvariantCulture)));
                        }

                        try
                        {
                            await Task.Delay(10, _cts.Token).ConfigureAwait(false);
                        }
                        catch (OperationCanceledException)
                        {
                            break;
                        }
                    }
                });
            }

            public static QueueSampler Start(string workload, OverviewPartition partition, List<string> rows) =>
                new(workload, partition, rows);

            public void Dispose()
            {
                if (_disposed)
                {
                    return;
                }

                _disposed = true;
                _cts.Cancel();
                try
                {
                    _loop.GetAwaiter().GetResult();
                }
                catch (OperationCanceledException)
                {
                }

                _cts.Dispose();
            }
        }

        private sealed class WorkloadRow
        {
            public required string Name { get; init; }

            public required string Kind { get; init; }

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

            public required double CommitsPerSecond { get; init; }

            public required double AverageGroup { get; init; }

            public required double MedianGroup { get; init; }

            public required double P95Group { get; init; }

            public required int MaxGroup { get; init; }

            public required double PercentLinger { get; init; }

            public required double PercentMax { get; init; }

            public required int LeftoverGroups { get; init; }

            public required double FillP50Ms { get; init; }

            public required double FillP95Ms { get; init; }

            public required double CommitP50Ms { get; init; }

            public required double CommitP95Ms { get; init; }

            public required double CommitP99Ms { get; init; }

            public required double AdmissionWaitP50Ms { get; init; }

            public required double AdmissionWaitP95Ms { get; init; }

            public required double AdmissionWaitMaxMs { get; init; }

            public required int AdmissionWaited { get; init; }

            public required long AllocatedBytes { get; init; }

            public required double AllocPerRecord { get; init; }

            public required long PeakHeapBytes { get; init; }

            public required long WorkingSetBytes { get; init; }

            public required double CpuMs { get; init; }

            public static WorkloadRow Create(
                string name,
                string kind,
                int producers,
                int batchSize,
                int batchesPerProducer,
                int totalRecords,
                TimeSpan elapsed,
                List<double> latencies,
                PartitionCommitTrace trace,
                long allocatedBytes,
                long workingSetBytes,
                long peakHeapBytes,
                double cpuMs)
            {
                latencies.Sort();
                var samples = trace.Samples;
                var linger = trace.LingerSamples;
                var sizes = samples.Select(sample => (double)sample.SubmissionRecords).ToList();
                var fill = linger.Select(sample => sample.FillMs).ToList();
                var commit = samples.Select(sample => sample.CommitMs).ToList();
                var waits = trace.AdmissionWaitsMs.ToList();
                var leftover = linger.Count(sample => sample.ChannelDepthAtClose > 0);
                var groups = samples.Count;
                return new WorkloadRow
                {
                    Name = name,
                    Kind = kind,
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
                    CommitsPerSecond = groups / Math.Max(elapsed.TotalSeconds, 0.000001),
                    AverageGroup = groups == 0 ? 0 : samples.Average(sample => sample.SubmissionRecords),
                    MedianGroup = Percentile(sizes, 0.50),
                    P95Group = Percentile(sizes, 0.95),
                    MaxGroup = sizes.Count == 0 ? 0 : (int)sizes.Max(),
                    PercentLinger = Percent(samples, GroupCloseReason.LingerExpired),
                    PercentMax = Percent(samples, GroupCloseReason.MaxRecords),
                    LeftoverGroups = leftover,
                    FillP50Ms = Percentile(fill, 0.50),
                    FillP95Ms = Percentile(fill, 0.95),
                    CommitP50Ms = Percentile(commit, 0.50),
                    CommitP95Ms = Percentile(commit, 0.95),
                    CommitP99Ms = Percentile(commit, 0.99),
                    AdmissionWaitP50Ms = Percentile(waits, 0.50),
                    AdmissionWaitP95Ms = Percentile(waits, 0.95),
                    AdmissionWaitMaxMs = waits.Count == 0 ? 0 : waits.Max(),
                    AdmissionWaited = waits.Count(wait => wait > 0),
                    AllocatedBytes = allocatedBytes,
                    AllocPerRecord = totalRecords == 0 ? 0 : (double)allocatedBytes / totalRecords,
                    PeakHeapBytes = peakHeapBytes,
                    WorkingSetBytes = workingSetBytes,
                    CpuMs = cpuMs,
                };
            }

            public string ToCsv() =>
                string.Join(
                    ',',
                    Name,
                    Kind,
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
                    CommitsPerSecond.ToString("F2", CultureInfo.InvariantCulture),
                    AverageGroup.ToString("F2", CultureInfo.InvariantCulture),
                    MedianGroup.ToString("F1", CultureInfo.InvariantCulture),
                    P95Group.ToString("F1", CultureInfo.InvariantCulture),
                    MaxGroup.ToString(CultureInfo.InvariantCulture),
                    PercentLinger.ToString("F1", CultureInfo.InvariantCulture),
                    PercentMax.ToString("F1", CultureInfo.InvariantCulture),
                    LeftoverGroups.ToString(CultureInfo.InvariantCulture),
                    FillP50Ms.ToString("F3", CultureInfo.InvariantCulture),
                    FillP95Ms.ToString("F3", CultureInfo.InvariantCulture),
                    CommitP50Ms.ToString("F3", CultureInfo.InvariantCulture),
                    CommitP95Ms.ToString("F3", CultureInfo.InvariantCulture),
                    CommitP99Ms.ToString("F3", CultureInfo.InvariantCulture),
                    AdmissionWaitP50Ms.ToString("F3", CultureInfo.InvariantCulture),
                    AdmissionWaitP95Ms.ToString("F3", CultureInfo.InvariantCulture),
                    AdmissionWaitMaxMs.ToString("F3", CultureInfo.InvariantCulture),
                    AdmissionWaited.ToString(CultureInfo.InvariantCulture),
                    AllocatedBytes.ToString(CultureInfo.InvariantCulture),
                    AllocPerRecord.ToString("F1", CultureInfo.InvariantCulture),
                    PeakHeapBytes.ToString(CultureInfo.InvariantCulture),
                    WorkingSetBytes.ToString(CultureInfo.InvariantCulture),
                    CpuMs.ToString("F1", CultureInfo.InvariantCulture));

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
    }
}

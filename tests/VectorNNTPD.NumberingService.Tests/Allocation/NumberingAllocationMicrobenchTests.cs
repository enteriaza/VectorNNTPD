using System.Diagnostics;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Diagnostics;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Allocation
{
    /// <summary>
    /// Opt-in in-process allocation and membership measurement. Skips unless <c>VECTORNNTP_NUMBERING_BENCH=1</c>.
    /// This path does not include RabbitMQ or OverviewDB and is not the 8,000 completed-operation floor.
    /// </summary>
    public sealed class NumberingAllocationMicrobenchTests
    {
        /// <summary>Measures fresh allocation, duplicate lookup, and membership insert latency on a warm allocator.</summary>
        [Fact]
        public async Task Benchmark_MeasuresInProcessAllocationAndMembership()
        {
            if (!string.Equals(Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_BENCH"), "1", StringComparison.Ordinal))
            {
                Assert.Skip("Set VECTORNNTP_NUMBERING_BENCH=1 to run the in-process numbering microbench.");
            }

            var operations = int.TryParse(Environment.GetEnvironmentVariable("VECTORNNTP_NUMBERING_MICROBENCH_OPS"), out var parsed)
                ? Math.Max(1_000, parsed)
                : 20_000;
            var warmup = Math.Min(2_000, operations / 4);
            var metrics = new NumberingMetrics();
            var directory = NumberingTestSupport.CreateTempDirectory();
            var identities = NumberingTestSupport.OpenMembershipIndex(directory, metrics: metrics);
            var (catalogue, _, _, openedIdentities) = await NumberingTestSupport.OpenAllocatorAsync(100_000, "bench.micro");
            openedIdentities.Dispose();
            var allocator = new NumberingAllocator(
                catalogue,
                NumberingTestSupport.CreateAllocatorOptions(100_000),
                TimeProvider.System,
                identities,
                metrics);
            var lease = await catalogue.TakeOwnershipAsync(Guid.NewGuid(), TimeSpan.FromMinutes(5), CancellationToken.None);
            allocator.SetLease(lease);

            try
            {
                await AllocateRangeAsync(allocator, 0, warmup);

                var allocateLatencies = new double[operations];
                var process = Process.GetCurrentProcess();
                process.Refresh();
                var cpuBefore = process.TotalProcessorTime;
                var memoryBefore = process.WorkingSet64;
                var allocatedBefore = GC.GetAllocatedBytesForCurrentThread();
                var started = Stopwatch.StartNew();
                for (var i = 0; i < operations; i++)
                {
                    var stamp = Stopwatch.GetTimestamp();
                    await AllocateOneAsync(allocator, warmup + i);
                    allocateLatencies[i] = Stopwatch.GetElapsedTime(stamp).TotalMilliseconds;
                }

                var allocateElapsed = started.Elapsed;
                process.Refresh();
                var allocateCpu = process.TotalProcessorTime - cpuBefore;
                var allocateMemory = process.WorkingSet64;
                var allocateAllocated = GC.GetAllocatedBytesForCurrentThread() - allocatedBefore;

                Array.Sort(allocateLatencies);

                var lookupLatencies = new double[operations];
                started.Restart();
                for (var i = 0; i < operations; i++)
                {
                    var stamp = Stopwatch.GetTimestamp();
                    await NumberingTestSupport.AllocateAsync(allocator, MessageId(warmup + i), (ulong)(warmup + i + 1), "bench.micro");
                    lookupLatencies[i] = Stopwatch.GetElapsedTime(stamp).TotalMilliseconds;
                }

                var lookupElapsed = started.Elapsed;
                Array.Sort(lookupLatencies);

                var reportDirectory = Path.Combine(FindRepositoryRoot(), ".artifacts", "numbering-bench");
                Directory.CreateDirectory(reportDirectory);
                var reportPath = Path.Combine(reportDirectory, "in-process-allocation.txt");
                var allocateOps = operations / Math.Max(allocateElapsed.TotalSeconds, 0.001);
                var lookupOps = operations / Math.Max(lookupElapsed.TotalSeconds, 0.001);
                await File.WriteAllTextAsync(
                    reportPath,
                    $"operations={operations}{Environment.NewLine}" +
                    $"warmup={warmup}{Environment.NewLine}" +
                    $"allocate_ops_per_sec={allocateOps:F1}{Environment.NewLine}" +
                    $"allocate_elapsed_ms={allocateElapsed.TotalMilliseconds:F1}{Environment.NewLine}" +
                    $"allocate_p50_ms={Percentile(allocateLatencies, 0.50):F3}{Environment.NewLine}" +
                    $"allocate_p95_ms={Percentile(allocateLatencies, 0.95):F3}{Environment.NewLine}" +
                    $"allocate_p99_ms={Percentile(allocateLatencies, 0.99):F3}{Environment.NewLine}" +
                    $"duplicate_lookup_ops_per_sec={lookupOps:F1}{Environment.NewLine}" +
                    $"duplicate_lookup_elapsed_ms={lookupElapsed.TotalMilliseconds:F1}{Environment.NewLine}" +
                    $"duplicate_lookup_p50_ms={Percentile(lookupLatencies, 0.50):F3}{Environment.NewLine}" +
                    $"duplicate_lookup_p95_ms={Percentile(lookupLatencies, 0.95):F3}{Environment.NewLine}" +
                    $"duplicate_lookup_p99_ms={Percentile(lookupLatencies, 0.99):F3}{Environment.NewLine}" +
                    $"cpu_ms={allocateCpu.TotalMilliseconds:F1}{Environment.NewLine}" +
                    $"working_set_before={memoryBefore}{Environment.NewLine}" +
                    $"working_set_after={allocateMemory}{Environment.NewLine}" +
                    $"allocated_bytes={allocateAllocated}{Environment.NewLine}" +
                    $"fresh_allocations={metrics.FreshAllocations}{Environment.NewLine}" +
                    $"reused_allocations={metrics.ReusedAllocations}{Environment.NewLine}" +
                    $"membership_inserts={metrics.MembershipInserts}{Environment.NewLine}" +
                    $"sqlite_lookups={metrics.SqliteLookups}{Environment.NewLine}" +
                    $"identity_count={identities.Count}{Environment.NewLine}" +
                    $"membership_database_bytes={identities.DatabaseBytes}{Environment.NewLine}");
            }
            finally
            {
                identities.Dispose();
                try
                {
                    Directory.Delete(directory, recursive: true);
                }
                catch (IOException)
                {
                }
            }
        }

        /// <summary>Allocates a contiguous producer-sequence range of fresh identities.</summary>
        private static async Task AllocateRangeAsync(NumberingAllocator allocator, int start, int count)
        {
            for (var i = 0; i < count; i++)
            {
                await AllocateOneAsync(allocator, start + i).ConfigureAwait(false);
            }
        }

        /// <summary>Allocates one unique Message-ID in <c>bench.micro</c>.</summary>
        private static Task<AllocationBatch> AllocateOneAsync(NumberingAllocator allocator, int index) =>
            NumberingTestSupport.AllocateAsync(allocator, MessageId(index), (ulong)(index + 1), "bench.micro");

        /// <summary>Builds a unique ASCII Message-ID for one microbench index.</summary>
        private static string MessageId(int index) => "<micro" + index.ToString(System.Globalization.CultureInfo.InvariantCulture) + "@example.test>";

        /// <summary>Returns the requested percentile from a sorted latency sample.</summary>
        private static double Percentile(double[] sorted, double percentile)
        {
            if (sorted.Length == 0)
            {
                return 0;
            }

            var index = (int)Math.Clamp(Math.Ceiling(percentile * sorted.Length) - 1, 0, sorted.Length - 1);
            return sorted[index];
        }

        /// <summary>Walks parents until <c>VectorNNTPD.slnx</c> is found.</summary>
        private static string FindRepositoryRoot()
        {
            var directory = new DirectoryInfo(AppContext.BaseDirectory);
            while (directory is not null)
            {
                if (File.Exists(Path.Combine(directory.FullName, "VectorNNTPD.slnx")))
                {
                    return directory.FullName;
                }

                directory = directory.Parent;
            }

            return AppContext.BaseDirectory;
        }
    }
}

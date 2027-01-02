using System.Diagnostics;
using System.Globalization;
using System.Net.NetworkInformation;
using System.Runtime.InteropServices;
using System.Text;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Latency, throughput, and environment helpers for D6 Stage 8 measurements.
    /// </summary>
    /// <remarks>
    /// These helpers record observed values. They do not define throughput or latency targets.
    /// </remarks>
    internal static class OverviewDbD6Measurement
    {
        /// <summary>Computes percentile and throughput statistics from per-operation latencies.</summary>
        /// <param name="name">Workload name written to reports.</param>
        /// <param name="latenciesMs">Per-operation latencies in milliseconds.</param>
        /// <param name="elapsed">Wall-clock duration of the measured loop.</param>
        /// <param name="bytes">Bytes transferred or written when that figure is meaningful.</param>
        /// <param name="allocatedBytes">Managed allocations observed during the loop, or <see langword="null"/>.</param>
        /// <param name="failures">Failed operations counted separately from completed latencies.</param>
        /// <returns>A formatted result row.</returns>
        internal static OverviewDbD6Result Summarize(
            string name,
            IReadOnlyList<double> latenciesMs,
            TimeSpan elapsed,
            long bytes,
            long? allocatedBytes,
            int failures)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(name);
            ArgumentNullException.ThrowIfNull(latenciesMs);
            var count = latenciesMs.Count;
            var completed = Math.Max(0, count - failures);
            var ordered = count == 0 ? [] : latenciesMs.OrderBy(static value => value).ToArray();
            var seconds = Math.Max(elapsed.TotalSeconds, 0.0000001);
            return new OverviewDbD6Result(
                name,
                completed,
                failures,
                completed / seconds,
                completed == 0 || count == 0 ? 0 : (bytes * completed / (double)count) / seconds,
                Percentile(ordered, 0.50),
                Percentile(ordered, 0.95),
                Percentile(ordered, 0.99),
                ordered.Length == 0 ? 0 : ordered[^1],
                elapsed.TotalMilliseconds,
                allocatedBytes,
                completed == 0 || allocatedBytes is null ? null : allocatedBytes.Value / (double)completed);
        }

        /// <summary>Writes environment identity without secrets.</summary>
        /// <param name="outputDirectory">Report directory.</param>
        /// <param name="mysqlVersion">MySQL version when a live catalogue was queried; otherwise empty.</param>
        /// <param name="mysqlLocation">Catalogue location label that is not a connection string.</param>
        /// <param name="extra">Additional environment lines.</param>
        internal static void WriteEnvironment(
            string outputDirectory,
            string mysqlVersion,
            string mysqlLocation,
            IEnumerable<string> extra)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(outputDirectory);
            ArgumentNullException.ThrowIfNull(extra);
            Directory.CreateDirectory(outputDirectory);
            var process = Process.GetCurrentProcess();
            var lines = new List<string>
            {
                "OverviewDB D6 Stage 8 measurement environment",
                "utc=" + DateTime.UtcNow.ToString("O", CultureInfo.InvariantCulture),
                "machine=" + Environment.MachineName,
                "os=" + RuntimeInformation.OSDescription,
                "os_version=" + Environment.OSVersion,
                "runtime=" + RuntimeInformation.FrameworkDescription,
                "processors=" + Environment.ProcessorCount.ToString(CultureInfo.InvariantCulture),
                "configuration=Release x64",
                "working_set_bytes=" + process.WorkingSet64.ToString(CultureInfo.InvariantCulture),
                "managed_heap_bytes=" + GC.GetTotalMemory(false).ToString(CultureInfo.InvariantCulture),
                "temp_path=" + Path.GetTempPath(),
                "temp_filesystem=" + DescribeFilesystem(Path.GetTempPath()),
                "workspace_filesystem=" + DescribeFilesystem(Directory.GetCurrentDirectory()),
                "mysql_version=" + mysqlVersion,
                "mysql_location=" + mysqlLocation,
                "network=loopback unless a later line states otherwise",
            };
            lines.AddRange(extra);
            foreach (var line in lines)
            {
                Console.WriteLine(line);
            }

            File.WriteAllLines(Path.Combine(outputDirectory, "environment.txt"), lines);
        }

        /// <summary>Writes CSV and a human-readable summary for one result set.</summary>
        /// <param name="outputDirectory">Report directory.</param>
        /// <param name="fileStem">File name without extension.</param>
        /// <param name="results">Measured workloads.</param>
        internal static void WriteResults(string outputDirectory, string fileStem, IReadOnlyList<OverviewDbD6Result> results)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(outputDirectory);
            ArgumentException.ThrowIfNullOrWhiteSpace(fileStem);
            ArgumentNullException.ThrowIfNull(results);
            var csv = new StringBuilder();
            csv.AppendLine("name,completed,failures,ops_per_second,bytes_per_second,median_ms,p95_ms,p99_ms,max_ms,elapsed_ms,allocated_bytes,allocated_per_op");
            var summary = new StringBuilder();
            foreach (var result in results)
            {
                csv.Append(result.Name).Append(',')
                    .Append(result.Completed.ToString(CultureInfo.InvariantCulture)).Append(',')
                    .Append(result.Failures.ToString(CultureInfo.InvariantCulture)).Append(',')
                    .Append(Format(result.OpsPerSecond)).Append(',')
                    .Append(Format(result.BytesPerSecond)).Append(',')
                    .Append(Format(result.MedianMs)).Append(',')
                    .Append(Format(result.P95Ms)).Append(',')
                    .Append(Format(result.P99Ms)).Append(',')
                    .Append(Format(result.MaxMs)).Append(',')
                    .Append(Format(result.ElapsedMs)).Append(',')
                    .Append(result.AllocatedBytes?.ToString(CultureInfo.InvariantCulture) ?? string.Empty).Append(',')
                    .Append(result.AllocatedPerOperation is { } perOp ? Format(perOp) : string.Empty)
                    .AppendLine();
                summary.Append(result.Name)
                    .Append(" completed=").Append(result.Completed.ToString(CultureInfo.InvariantCulture))
                    .Append(" failures=").Append(result.Failures.ToString(CultureInfo.InvariantCulture))
                    .Append(" ops/s=").Append(Format(result.OpsPerSecond))
                    .Append(" median_ms=").Append(Format(result.MedianMs))
                    .Append(" p95_ms=").Append(Format(result.P95Ms))
                    .Append(" p99_ms=").Append(Format(result.P99Ms))
                    .Append(" max_ms=").Append(Format(result.MaxMs))
                    .AppendLine();
            }

            File.WriteAllText(Path.Combine(outputDirectory, fileStem + ".csv"), csv.ToString());
            File.WriteAllText(Path.Combine(outputDirectory, fileStem + ".txt"), summary.ToString());
            Console.Write(summary);
        }

        /// <summary>Captures a process resource snapshot.</summary>
        /// <param name="process">Observed process.</param>
        /// <returns>Working set, managed heap when the process is current, handles, and CPU time.</returns>
        internal static OverviewDbD6ResourceSnapshot Capture(Process process)
        {
            ArgumentNullException.ThrowIfNull(process);
            process.Refresh();
            var heap = process.Id == Environment.ProcessId ? GC.GetTotalMemory(false) : (long?)null;
            return new OverviewDbD6ResourceSnapshot(
                DateTime.UtcNow,
                process.WorkingSet64,
                heap,
                process.HandleCount,
                process.TotalProcessorTime,
                GC.CollectionCount(0),
                GC.CollectionCount(1),
                GC.CollectionCount(2));
        }

        /// <summary>Returns the machine-wide TCP connection count, or <c>-1</c> when the table cannot be read.</summary>
        /// <returns>Active TCP connection count, including TIME_WAIT where the platform reports it.</returns>
        internal static int CountTcpConnections()
        {
            try
            {
                return IPGlobalProperties.GetIPGlobalProperties().GetActiveTcpConnections().Length;
            }
            catch (NetworkInformationException)
            {
                return -1;
            }
        }

        /// <summary>Returns the drive format for <paramref name="path"/>, or a bounded failure label.</summary>
        /// <param name="path">Path whose root drive is described.</param>
        /// <returns>Filesystem name or a bounded unavailability label.</returns>
        internal static string DescribeFilesystem(string path)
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

        private static double Percentile(double[] ordered, double percentile)
        {
            if (ordered.Length == 0)
            {
                return 0;
            }

            var index = (int)Math.Clamp(Math.Ceiling(percentile * ordered.Length) - 1, 0, ordered.Length - 1);
            return ordered[index];
        }

        private static string Format(double value) => value.ToString("0.###", CultureInfo.InvariantCulture);
    }

    /// <summary>One measured D6 workload.</summary>
    /// <param name="Name">Workload name.</param>
    /// <param name="Completed">Successful operations.</param>
    /// <param name="Failures">Failed operations.</param>
    /// <param name="OpsPerSecond">Completed operations per second.</param>
    /// <param name="BytesPerSecond">Bytes per second when recorded.</param>
    /// <param name="MedianMs">Median latency.</param>
    /// <param name="P95Ms">95th percentile latency.</param>
    /// <param name="P99Ms">99th percentile latency.</param>
    /// <param name="MaxMs">Maximum observed latency.</param>
    /// <param name="ElapsedMs">Wall-clock duration.</param>
    /// <param name="AllocatedBytes">Managed allocations, when captured.</param>
    /// <param name="AllocatedPerOperation">Mean allocations per completed operation.</param>
    internal sealed record OverviewDbD6Result(
        string Name,
        int Completed,
        int Failures,
        double OpsPerSecond,
        double BytesPerSecond,
        double MedianMs,
        double P95Ms,
        double P99Ms,
        double MaxMs,
        double ElapsedMs,
        long? AllocatedBytes,
        double? AllocatedPerOperation);

    /// <summary>Process resource observation.</summary>
    /// <param name="Utc">Observation time.</param>
    /// <param name="WorkingSetBytes">Process working set.</param>
    /// <param name="ManagedHeapBytes">Managed heap for the current process, if available.</param>
    /// <param name="HandleCount">Open handle count.</param>
    /// <param name="TotalProcessorTime">Cumulative CPU time.</param>
    /// <param name="Gen0">Gen0 collection count.</param>
    /// <param name="Gen1">Gen1 collection count.</param>
    /// <param name="Gen2">Gen2 collection count.</param>
    internal sealed record OverviewDbD6ResourceSnapshot(
        DateTime Utc,
        long WorkingSetBytes,
        long? ManagedHeapBytes,
        int HandleCount,
        TimeSpan TotalProcessorTime,
        int Gen0,
        int Gen1,
        int Gen2);
}

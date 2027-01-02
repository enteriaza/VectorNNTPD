using Serilog;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Logging;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Logging;

namespace VectorNNTPD.OverviewDbService
{
    /// <summary>Process entry point for the local OverviewDB store.</summary>
    internal static class Program
    {
        /// <summary>
        /// Runs the host, a recovery kill helper, or a local benchmark.
        /// </summary>
        /// <param name="args">
        /// Empty starts the Generic Host.
        /// <c>--kill-host</c> appends log records for process-kill recovery tests.
        /// <c>--kill-ingest</c> ingests partition records for process-kill recovery tests.
        /// <c>--kill-locator</c> opens a locator shard for process-kill recovery tests.
        /// <c>--kill-fanout</c> publishes one cross-post and pauses after the first durable membership.
        /// <c>--membership-serve</c> serves membership RPC for one independent OverviewDB server.
        /// <c>--publish-replacement-tail</c> publishes one replacement Open tail after drain completion.
        /// <c>--bench</c> measures the production implementation.
        /// <c>--bench-matrix</c> measures ingestion scaling across producer counts and batch sizes.
        /// <c>--bench-linger</c> measures commit-interval timer wait and group-fill timing.
        /// <c>--bench-production</c> characterises ingestion with the production writer defaults.
        /// <c>--bench-d6</c> measures D6 locator, OVDL, publication, lookup, rebuild, and movement.
        /// <c>--bench-d6-profile</c> breaks durable membership publication into measured steps.
        /// <c>--scale-d6</c> persists and recovers a genuine membership corpus for scale validation.
        /// <c>--soak-d6</c> runs a process-level D6 soak against the production host.
        /// </param>
        /// <returns>The process exit code.</returns>
        private static async Task<int> Main(string[] args)
        {
            if (args.Length >= 1 && args[0] == "--kill-host")
            {
                if (args.Length < 3)
                {
                    Console.Error.WriteLine("Usage: VectorNNTPD.OverviewDbService --kill-host <directory> <partitionId>");
                    return 2;
                }

                return await KillHost.RunLogAsync(args[1], ulong.Parse(args[2], System.Globalization.CultureInfo.InvariantCulture)).ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--kill-locator")
            {
                if (args.Length < 3)
                {
                    Console.Error.WriteLine("Usage: VectorNNTPD.OverviewDbService --kill-locator <dataDirectory> <shardId>");
                    return 2;
                }

                return await KillHost.RunLocatorAsync(args[1], ulong.Parse(args[2], System.Globalization.CultureInfo.InvariantCulture)).ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--kill-ingest")
            {
                if (args.Length < 3)
                {
                    Console.Error.WriteLine("Usage: VectorNNTPD.OverviewDbService --kill-ingest <directory> <partitionId>");
                    return 2;
                }

                return await KillHost.RunIngestAsync(args[1], ulong.Parse(args[2], System.Globalization.CultureInfo.InvariantCulture)).ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--kill-fanout")
            {
                if (args.Length < 2)
                {
                    Console.Error.WriteLine("Usage: VectorNNTPD.OverviewDbService --kill-fanout <manifestPath>");
                    return 2;
                }

                return await KillHost.RunFanOutAsync(args[1]).ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--publish-replacement-tail")
            {
                if (args.Length < 2)
                {
                    Console.Error.WriteLine("Usage: VectorNNTPD.OverviewDbService --publish-replacement-tail <manifestPath>");
                    return 2;
                }

                return await ReplacementTailProcess.RunPublishAsync(args[1]).ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--membership-serve")
            {
                if (args.Length < 2)
                {
                    Console.Error.WriteLine("Usage: VectorNNTPD.OverviewDbService --membership-serve <manifestPath>");
                    return 2;
                }

                return await MembershipProcess.RunServeAsync(args[1]).ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--bench")
            {
                return await OverviewDbBenchmark.RunAsync().ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--bench-matrix")
            {
                var output = args.Length >= 2
                    ? args[1]
                    : Path.Combine(".artifacts", "overviewdb-scale-" + DateTime.UtcNow.ToString("yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture));
                return await OverviewDbScaleBenchmark.RunAsync(output).ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--bench-linger")
            {
                var output = args.Length >= 2
                    ? args[1]
                    : Path.Combine(".artifacts", "overviewdb-linger-" + DateTime.UtcNow.ToString("yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture));
                return await OverviewDbLingerBenchmark.RunAsync(output).ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--bench-production")
            {
                var output = args.Length >= 2
                    ? args[1]
                    : Path.Combine(".artifacts", "overviewdb-production-char-" + DateTime.UtcNow.ToString("yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture));
                return await OverviewDbProductionBenchmark.RunAsync(output).ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--bench-d6")
            {
                var output = args.Length >= 2
                    ? args[1]
                    : Path.Combine(".artifacts", "overviewdb-d6-stage8-" + DateTime.UtcNow.ToString("yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture));
                return await OverviewDbD6Benchmark.RunAsync(output).ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--bench-d6-profile")
            {
                var output = args.Length >= 2
                    ? args[1]
                    : Path.Combine(".artifacts", "overviewdb-d6-profile-" + DateTime.UtcNow.ToString("yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture));
                return await OverviewDbD6Profile.RunAsync(output).ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--scale-d6")
            {
                var output = args.Length >= 2
                    ? args[1]
                    : Path.Combine(".artifacts", "overviewdb-d6-scale-" + DateTime.UtcNow.ToString("yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture));
                var membershipCount = 1_000_000L;
                if (args.Length >= 3
                    && !long.TryParse(args[2], System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out membershipCount))
                {
                    Console.Error.WriteLine("Usage: VectorNNTPD.OverviewDbService --scale-d6 [outputDirectory] [membershipCount]");
                    return 2;
                }

                return await OverviewDbD6Scale.RunAsync(output, membershipCount).ConfigureAwait(false);
            }

            if (args.Length >= 1 && args[0] == "--soak-d6")
            {
                var output = args.Length >= 2
                    ? args[1]
                    : Path.Combine(".artifacts", "overviewdb-d6-soak-" + DateTime.UtcNow.ToString("yyyyMMdd", System.Globalization.CultureInfo.InvariantCulture));
                var durationSeconds = 180;
                if (args.Length >= 3
                    && !int.TryParse(args[2], System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out durationSeconds))
                {
                    Console.Error.WriteLine("Usage: VectorNNTPD.OverviewDbService --soak-d6 [outputDirectory] [durationSeconds]");
                    return 2;
                }

                return await OverviewDbD6Soak.RunAsync(output, durationSeconds).ConfigureAwait(false);
            }

            var loggingCommandLine = HostLoggingCommandLine.FromArguments(args);
            if (loggingCommandLine.Console)
            {
                OverviewDbLoggingExtensions.UseAutoFlushConsoleOutput();
            }

            Serilog.Log.Logger = OverviewDbLoggingExtensions.CreateBootstrapLogger(loggingCommandLine);

            var exitCode = 0;
            try
            {
                Serilog.Log.Information("{Application} host starting", ApplicationJsonConfiguration.EntryAssemblyName);

                var builder = OverviewDbHost.CreateApplicationBuilder(args, loggingCommandLine);
                var host = builder.Build();
                OverviewDbLoggingExtensions.WriteLoggingInitialized(
                    host.Services,
                    builder.Environment.EnvironmentName,
                    builder.Environment.ContentRootPath);
                OverviewDbConfigurationBootstrap.LogEffectiveConfiguration(
                    host.Services.GetRequiredService<ILoggerFactory>()
                        .CreateLogger("VectorNNTPD.OverviewDbService.Configuration"),
                    builder.Environment,
                    builder.Configuration);
                exitCode = await OverviewDbProcessBoundary.RunHostAsync(host).ConfigureAwait(false);
            }
            // codeql[cs/catch-of-all-exceptions] The process boundary must report every non-fatal host failure.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                exitCode = OverviewDbProcessBoundary.ObserveHostFailure(ex);
            }
            finally
            {
                exitCode = await OverviewDbProcessBoundary.FinishAsync(exitCode).ConfigureAwait(false);
                OverviewDbLoggingExtensions.RestoreConsoleOutput();
            }

            return exitCode;
        }
    }
}

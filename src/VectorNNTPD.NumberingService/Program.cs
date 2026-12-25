using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using Serilog;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Hosting;
using VectorNNTPD.Common.Logging;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Configuration;
using VectorNNTPD.NumberingService.Hosting;
using VectorNNTPD.NumberingService.Logging;

namespace VectorNNTPD.NumberingService
{
    /// <summary>Process entry point for NumberingService and the development OverviewDB simulator.</summary>
    internal static class Program
    {
        /// <summary>Retired MySQL-to-SQLite cutover flag. The command is no longer implemented.</summary>
        private const string RetiredCutoverFlag = "--initialize-allocator-sqlite";

        /// <summary>
        /// Empty starts NumberingService. <c>--overviewdb-simulator</c> starts the development simulator.
        /// <c>--backup-allocator</c> writes a coordinated backup. <c>--restore-allocator</c> restores a backup
        /// into a separate data directory. Logging is bootstrapped from remaining arguments after those flags
        /// are stripped. Non-fatal host failures set exit code 1. Fatal exceptions are not swallowed.
        /// </summary>
        /// <param name="args">Process arguments. The first argument may be <c>--overviewdb-simulator</c>.</param>
        /// <returns>0 on a clean host run; 1 when a non-fatal host failure is caught.</returns>
        private static async Task<int> Main(string[] args)
        {
            var simulatorOnly = args.Length >= 1 && args[0] == "--overviewdb-simulator";
            var remaining = simulatorOnly ? args[1..] : args;
            var backup = remaining.Contains(NumberingAllocatorBackup.BackupFlag, StringComparer.Ordinal);
            var restore = remaining.Contains(NumberingAllocatorBackup.RestoreFlag, StringComparer.Ordinal);
            var hostArgs = StripAllocatorCommands(remaining);
            var loggingCommandLine = HostLoggingCommandLine.FromArguments(hostArgs);
            if (loggingCommandLine.Console)
            {
                NumberingLoggingExtensions.UseAutoFlushConsoleOutput();
            }

            Log.Logger = NumberingLoggingExtensions.CreateBootstrapLogger(loggingCommandLine);
            var exitCode = 0;
            try
            {
                if (remaining.Contains(RetiredCutoverFlag, StringComparer.Ordinal))
                {
                    throw new InvalidOperationException(
                        "MySQL numbering coordination tables have been retired. --initialize-allocator-sqlite is no longer available.");
                }

                if (backup && restore)
                {
                    throw new InvalidOperationException("Allocator backup and restore commands cannot be combined.");
                }

                if (backup || restore)
                {
                    if (simulatorOnly)
                    {
                        throw new InvalidOperationException("Allocator maintenance commands cannot be combined with --overviewdb-simulator.");
                    }

                    if (backup)
                    {
                        RunAllocatorBackup(hostArgs, remaining);
                    }
                    else
                    {
                        RunAllocatorRestore(hostArgs, remaining);
                    }
                }
                else
                {
                    var builder = NumberingHost.CreateApplicationBuilder(hostArgs, loggingCommandLine, simulatorOnly);
                    var host = builder.Build();
                    NumberingLoggingExtensions.WriteLoggingInitialized(
                        host.Services,
                        builder.Environment.EnvironmentName,
                        builder.Environment.ContentRootPath);
                    await host.RunAsync().ConfigureAwait(false);
                }
            }
            // codeql[cs/catch-of-all-exceptions] The process boundary must report every non-fatal host failure.
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                Log.Fatal(ex, "{Application} host failed", ApplicationJsonConfiguration.EntryAssemblyName);
                exitCode = 1;
            }
            finally
            {
                await Log.CloseAndFlushAsync().ConfigureAwait(false);
                NumberingLoggingExtensions.RestoreConsoleOutput();
            }

            return exitCode;
        }

        /// <summary>Writes a coordinated backup of the configured data directory.</summary>
        /// <param name="hostArgs">Host arguments after allocator maintenance flags have been stripped.</param>
        /// <param name="originalArgs">Original remaining arguments, including backup destination.</param>
        private static void RunAllocatorBackup(string[] hostArgs, string[] originalArgs)
        {
            var destination = RequireArgument(originalArgs, NumberingAllocatorBackup.BackupDestinationFlag);
            var builder = CreateAllocatorMaintenanceBuilder(hostArgs);
            using var host = builder.Build();
            var directory = ResolveDataDirectory(host);
            NumberingAllocatorBackup.Backup(directory, destination);
            Log.Information("SQLite allocator backup completed from {DataDirectory} to {BackupDirectory}", directory, destination);
        }

        /// <summary>Restores a coordinated backup into a separate data directory.</summary>
        /// <param name="hostArgs">Host arguments after allocator maintenance flags have been stripped.</param>
        /// <param name="originalArgs">Original remaining arguments, including restore paths.</param>
        private static void RunAllocatorRestore(string[] hostArgs, string[] originalArgs)
        {
            var source = RequireArgument(originalArgs, NumberingAllocatorBackup.RestoreSourceFlag);
            var destination = originalArgs.Contains(NumberingAllocatorBackup.RestoreDestinationFlag, StringComparer.Ordinal)
                ? RequireArgument(originalArgs, NumberingAllocatorBackup.RestoreDestinationFlag)
                : null;
            var confirmLatest = originalArgs.Contains(NumberingAllocatorBackup.ConfirmLatestFlag, StringComparer.Ordinal);
            var builder = CreateAllocatorMaintenanceBuilder(hostArgs);
            using var host = builder.Build();
            var directory = destination ?? ResolveDataDirectory(host);
            NumberingAllocatorBackup.Restore(source, directory, confirmLatest);
            Log.Information("SQLite allocator restore completed from {BackupDirectory} to {DataDirectory}", source, directory);
        }

        /// <summary>Creates a minimal host builder that can resolve numbering configuration.</summary>
        /// <param name="hostArgs">Host arguments after allocator maintenance flags have been stripped.</param>
        /// <returns>A builder with numbering options bound.</returns>
        private static HostApplicationBuilder CreateAllocatorMaintenanceBuilder(string[] hostArgs)
        {
            var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
            {
                Args = hostArgs,
                ContentRootPath = AppContext.BaseDirectory,
            });
            builder.Environment.ContentRootPath = AppContext.BaseDirectory;
            ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles(builder.Configuration, builder.Environment.EnvironmentName);
            builder.Configuration.AddVectorEnvironmentVariables();
            builder.Services.AddOptions<NumberingOptions>().BindConfiguration(NumberingOptions.SectionName);
            return builder;
        }

        /// <summary>Resolves the configured numbering data directory against the application base.</summary>
        /// <param name="host">Built maintenance host.</param>
        /// <returns>The absolute data directory.</returns>
        private static string ResolveDataDirectory(IHost host)
        {
            var options = host.Services.GetRequiredService<IOptions<NumberingOptions>>().Value;
            return ApplicationLocalPath.ResolveApplicationLocalPath(options.DataDirectory, AppContext.BaseDirectory);
        }

        /// <summary>Removes allocator maintenance flags and their values from host arguments.</summary>
        /// <param name="args">Remaining process arguments.</param>
        /// <returns>Arguments suitable for Generic Host configuration.</returns>
        private static string[] StripAllocatorCommands(string[] args)
        {
            var kept = new List<string>(args.Length);
            for (var i = 0; i < args.Length; i++)
            {
                var argument = args[i];
                if (argument is RetiredCutoverFlag
                    or NumberingAllocatorBackup.BackupFlag
                    or NumberingAllocatorBackup.RestoreFlag
                    or NumberingAllocatorBackup.ConfirmLatestFlag)
                {
                    continue;
                }

                if (argument is NumberingAllocatorBackup.BackupDestinationFlag
                    or NumberingAllocatorBackup.RestoreSourceFlag
                    or NumberingAllocatorBackup.RestoreDestinationFlag)
                {
                    i++;
                    continue;
                }

                kept.Add(argument);
            }

            return [.. kept];
        }

        /// <summary>Reads the value that follows <paramref name="flag"/>.</summary>
        /// <param name="args">Process arguments.</param>
        /// <param name="flag">Flag whose following argument is required.</param>
        /// <returns>The argument value.</returns>
        private static string RequireArgument(string[] args, string flag)
        {
            for (var i = 0; i < args.Length - 1; i++)
            {
                if (string.Equals(args[i], flag, StringComparison.Ordinal))
                {
                    return args[i + 1];
                }
            }

            throw new InvalidOperationException("Missing required argument " + flag + ".");
        }
    }
}

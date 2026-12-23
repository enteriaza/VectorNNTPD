using System.Text.Json;
using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Console;
using Microsoft.Extensions.Logging.Debug;
using Serilog;
using Serilog.Events;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Logging;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Logging;
using VectorNNTPD.StorageService.Tests.Fixtures;

namespace VectorNNTPD.StorageService.Tests.Logging
{
    /// <summary>Storage host logging engine parity with BackFiller (Common <see cref="HostFileLogging"/>).</summary>
    [Collection(SerilogCollection.Name)]
    public sealed class StorageHostLoggingTests
    {
        [Fact]
        /// <summary>
        /// ConfigureStorageServerLogging registers a single Serilog factory and no console/debug providers.
        /// </summary>
        public void ConfigureStorageServerLogging_RegistersExclusiveSerilogFactory()
        {
            using var host = CreateLoggingHost();
            var factories = host.Services.GetServices<ILoggerFactory>().ToArray();
            Assert.Single(factories);
            Assert.Equal("SerilogLoggerFactory", factories[0].GetType().Name);
            Assert.Empty(host.Services.GetServices<ILoggerProvider>());
            Assert.DoesNotContain(host.Services.GetLoggerProviders(), static p => p is ConsoleLoggerProvider);
            Assert.DoesNotContain(host.Services.GetLoggerProviders(), static p => p is DebugLoggerProvider);
        }

        [Fact]
        /// <summary>
        /// Shipped production JSON uses StorageServer:Logging and omits a top-level Serilog section.
        /// </summary>
        public void ProductionJson_UsesStorageServerLogging_NotSerilogSection()
        {
            using var doc = JsonDocument.Parse(File.ReadAllText(FindProductionJson()));
            Assert.False(doc.RootElement.TryGetProperty("Serilog", out _));
            var logging = doc.RootElement.GetProperty("StorageServer").GetProperty("Logging");
            Assert.Equal("Information", logging.GetProperty("LogLevel").GetString());
            Assert.Equal(14, logging.GetProperty("LogRetentionDays").GetInt32());
            Assert.False(logging.GetProperty("Json").GetBoolean());
            Assert.True(logging.GetProperty("File").GetProperty("Enabled").GetBoolean());
            Assert.Equal("logs", logging.GetProperty("File").GetProperty("LogDir").GetString());
            Assert.False(logging.GetProperty("Syslog").GetProperty("Enabled").GetBoolean());
            Assert.False(logging.GetProperty("RabbitMQ").GetProperty("Enabled").GetBoolean());
            Assert.Equal("logs", logging.GetProperty("RabbitMQ").GetProperty("Exchange").GetString());
            Assert.Equal("storage", logging.GetProperty("RabbitMQ").GetProperty("RoutingKey").GetString());
        }

        [Fact]
        /// <summary>
        /// Omitted LogLevel defaults to Information; explicit Debug enables Debug.
        /// </summary>
        public void LogLevel_OmittedUsesInformation_ExplicitDebugEnablesDebug()
        {
            Assert.Equal(LogEventLevel.Debug, HostFileLogging.SinkMinimumLevel);
            var logDir = CreateTempLogDir();
            try
            {
                using (var host = CreateLoggingHost(logDir))
                {
                    var logger = host.Services.GetRequiredService<ILoggerFactory>()
                        .CreateLogger(StorageServerLogCategories.Hosting);
                    Assert.True(logger.IsEnabled(LogLevel.Information));
                    Assert.False(logger.IsEnabled(LogLevel.Debug));
                }

                Log.CloseAndFlush();

                using (var host = CreateLoggingHost(
                    logDir,
                    new Dictionary<string, string?>
                    {
                        [$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:{nameof(HostLoggingOptions.LogLevel)}"] =
                            "Debug",
                    }))
                {
                    var logger = host.Services.GetRequiredService<ILoggerFactory>()
                        .CreateLogger(StorageServerLogCategories.Hosting);
                    Assert.True(logger.IsEnabled(LogLevel.Debug));
                }
            }
            finally
            {
                Log.CloseAndFlush();
                TryDelete(logDir);
            }
        }

        [Fact]
        /// <summary>
        /// File sink writes under the configured LogDir and uses the shared async drop backpressure constants.
        /// </summary>
        public void FileSink_WritesUnderConfiguredLogDir_WithDroppingAsyncBackpressure()
        {
            var logDir = CreateTempLogDir();
            try
            {
                using (var host = CreateLoggingHost(logDir))
                {
                    var logger = host.Services.GetRequiredService<ILoggerFactory>()
                        .CreateLogger("VectorNNTPD.StorageService");
                    logger.LogInformation("storage-file-sink-marker");
                }

                Log.CloseAndFlush();

                var expectedDir = ApplicationLocalPath.ResolveApplicationLocalPath(logDir, AppContext.BaseDirectory);
                Assert.True(Directory.Exists(expectedDir));
                Assert.Contains(
                    Directory.GetFiles(expectedDir, ApplicationJsonConfiguration.EntryAssemblyName + "-*.log"),
                    path => File.ReadAllText(path).Contains("storage-file-sink-marker", StringComparison.Ordinal));

                // Engine constants match BackFiller (drop under backpressure).
                Assert.Equal(50000, HostFileLogging.AsyncBufferSize);
                Assert.Equal(TimeSpan.FromSeconds(1), HostFileLogging.FileFlushToDiskInterval);
            }
            finally
            {
                TryDelete(logDir);
            }
        }

        [Fact]
        /// <summary>
        /// Console sink is off by default and emits when the console command-line switch is set.
        /// </summary>
        public void Console_IsOffByDefault_AndEnabledWithConsoleSwitch()
        {
            var logDir = CreateTempLogDir();
            var previous = Console.Out;
            try
            {
                using var captured = new StringWriter();
                Console.SetOut(captured);

                var withoutConsole = new LoggerConfiguration();
                HostFileLogging.ConfigureLogger(
                    withoutConsole,
                    BuildConfiguration(logDir),
                    StorageServerLoggingExtensions.Registration);
                using (var logger = withoutConsole.CreateLogger())
                {
                    logger.Information("storage-console-off-marker");
                }

                Log.CloseAndFlush();
                Assert.DoesNotContain("storage-console-off-marker", captured.ToString(), StringComparison.Ordinal);

                captured.GetStringBuilder().Clear();
                var withConsole = new LoggerConfiguration();
                HostFileLogging.ConfigureLogger(
                    withConsole,
                    BuildConfiguration(logDir),
                    StorageServerLoggingExtensions.Registration,
                    commandLine: new HostLoggingCommandLine(Console: true, EnrichFromLogContext: false));
                using (var logger = withConsole.CreateLogger())
                {
                    logger.Information("storage-console-on-marker");
                }

                Log.CloseAndFlush();
                Assert.Contains("storage-console-on-marker", captured.ToString(), StringComparison.Ordinal);
            }
            finally
            {
                Console.SetOut(previous);
                TryDelete(logDir);
            }
        }

        [Fact]
        /// <summary>
        /// A Serilog JSON MinimumLevel section does not override StorageServer:Logging levels.
        /// </summary>
        public void SerilogJsonSection_IsIgnored()
        {
            var logDir = CreateTempLogDir();
            try
            {
                using var host = CreateLoggingHost(
                    logDir,
                    new Dictionary<string, string?>
                    {
                        ["Serilog:MinimumLevel:Default"] = "Verbose",
                        ["Serilog:MinimumLevel:Override:VectorNNTPD.StorageService"] = "Verbose",
                    });
                var logger = host.Services.GetRequiredService<ILoggerFactory>()
                    .CreateLogger(StorageServerLogCategories.Hosting);
                Assert.False(logger.IsEnabled(LogLevel.Debug));
                Assert.True(logger.IsEnabled(LogLevel.Information));
            }
            finally
            {
                Log.CloseAndFlush();
                TryDelete(logDir);
            }
        }

        [Fact]
        /// <summary>
        /// WriteLoggingInitialized emits the structured Application logging initialized event.
        /// </summary>
        public void WriteLoggingInitialized_EmitsStructuredEvent()
        {
            var sink = new CollectingSink();
            using var host = CreateLoggingHost(configure: cfg => cfg.WriteTo.Sink(sink));
            StorageServerLoggingExtensions.WriteLoggingInitialized(
                host.Services,
                "Production",
                AppContext.BaseDirectory);
            var evt = Assert.Single(
                sink.Events,
                static e => e.MessageTemplate.Text.Contains("Application logging initialized", StringComparison.Ordinal));
            Assert.Equal(LogEventLevel.Information, evt.Level);
        }

        [Fact]
        /// <summary>
        /// Bootstrap logger uses the entry-assembly application name (not the legacy NNTPD assembly).
        /// </summary>
        public void BootstrapLogger_UsesEntryAssemblyApplicationProperty()
        {
            var previous = Log.Logger;
            try
            {
                Log.Logger = StorageServerLoggingExtensions.CreateBootstrapLogger();
                Assert.NotNull(Log.Logger);
                Assert.DoesNotContain("VectorNNTP.NNTPD", ApplicationJsonConfiguration.EntryAssemblyName, StringComparison.Ordinal);
            }
            finally
            {
                Log.Logger = previous;
            }
        }

        /// <summary>
        /// Builds a host with Storage logging configured from in-memory settings.
        /// </summary>
        /// <param name="logDir">Optional file LogDir; defaults inside BuildSettings.</param>
        /// <param name="settings">Optional overlay configuration pairs.</param>
        /// <param name="configure">Optional extra Serilog configuration.</param>
        /// <param name="commandLine">Host logging command-line switches.</param>
        /// <returns>Built host with Storage logging registered.</returns>
        private static IHost CreateLoggingHost(
            string? logDir = null,
            IReadOnlyDictionary<string, string?>? settings = null,
            Action<LoggerConfiguration>? configure = null,
            HostLoggingCommandLine commandLine = default)
        {
            var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
            {
                ContentRootPath = AppContext.BaseDirectory,
            });
            builder.Configuration.Sources.Clear();
            builder.Configuration.AddInMemoryCollection(BuildSettings(logDir, settings));
            builder.ConfigureStorageServerLogging(configure, commandLine);
            return builder.Build();
        }

        /// <summary>
        /// Builds an IConfiguration for direct HostFileLogging.ConfigureLogger calls.
        /// </summary>
        /// <param name="logDir">File LogDir.</param>
        /// <param name="settings">Optional overlay pairs.</param>
        /// <returns>Configuration root.</returns>
        private static IConfiguration BuildConfiguration(string logDir, IReadOnlyDictionary<string, string?>? settings = null)
        {
            var configuration = new ConfigurationManager();
            configuration.AddInMemoryCollection(BuildSettings(logDir, settings));
            return configuration;
        }

        /// <summary>
        /// Builds the baseline StorageServer:Logging key map for tests.
        /// </summary>
        /// <param name="logDir">Optional file LogDir.</param>
        /// <param name="settings">Optional overlays merged into the map.</param>
        /// <returns>Mutable configuration dictionary.</returns>
        private static Dictionary<string, string?> BuildSettings(string? logDir, IReadOnlyDictionary<string, string?>? settings)
        {
            var map = new Dictionary<string, string?>(StringComparer.OrdinalIgnoreCase)
            {
                [$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:{nameof(HostLoggingOptions.LogLevel)}"] =
                    HostLoggingOptions.DefaultLogLevel,
                [$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:{nameof(HostLoggingOptions.LogRetentionDays)}"] =
                    HostLoggingOptions.DefaultLogRetentionDays.ToString(System.Globalization.CultureInfo.InvariantCulture),
                [$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:File:Enabled"] = "true",
                [$"{StorageServerOptions.SectionName}:{HostLoggingOptions.SectionName}:File:LogDir"] =
                    logDir ?? HostFileLoggingTargetOptions.DefaultLogDir,
            };
            if (settings is not null)
            {
                foreach (var pair in settings)
                {
                    map[pair.Key] = pair.Value;
                }
            }

            return map;
        }

        /// <summary>
        /// Creates a unique temporary directory for file-sink tests.
        /// </summary>
        /// <returns>Absolute directory path.</returns>
        private static string CreateTempLogDir()
        {
            var path = Path.Join(Path.GetTempPath(), "vectornntpd-storage-logging-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(path);
            return path;
        }

        /// <summary>
        /// Best-effort recursive delete of a temporary log directory.
        /// </summary>
        /// <param name="path">Directory to delete.</param>
        private static void TryDelete(string path)
        {
            try
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, recursive: true);
                }
            }
            catch (IOException)
            {
                // Best-effort I/O cleanup; the failure does not change the outcome.
            }
        }

        /// <summary>
        /// Locates shipped VectorNNTPD.StorageService.json by walking parents from the test base directory.
        /// </summary>
        /// <returns>Absolute path to the production JSON file.</returns>
        /// <exception cref="FileNotFoundException">Thrown when the file cannot be found.</exception>
        private static string FindProductionJson()
        {
            for (var dir = new DirectoryInfo(AppContext.BaseDirectory); dir is not null; dir = dir.Parent)
            {
                var candidate = Path.Join(dir.FullName, "src", "VectorNNTPD.StorageService", "VectorNNTPD.StorageService.json");
                if (File.Exists(candidate))
                {
                    return candidate;
                }
            }

            throw new FileNotFoundException("Could not locate VectorNNTPD.StorageService.json.");
        }
    }
}

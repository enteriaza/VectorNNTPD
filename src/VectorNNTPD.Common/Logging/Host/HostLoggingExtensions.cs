using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Hosting;
using Serilog;
using Serilog.Events;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.Common.Logging
{
    /// <summary>
    /// Configures Serilog as the exclusive logging implementation for a VectorNNTPD host.
    /// </summary>
    internal static partial class HostLoggingExtensions
    {
        /// <summary>
        /// Creates an early bootstrap logger used before the Generic Host is built.
        /// </summary>
        /// <param name="commandLine">
        /// When <see cref="HostLoggingCommandLine.Console"/> is true, the bootstrap logger writes to the console.
        /// The text template includes <c>{SourceContext}</c> only when
        /// <see cref="HostLoggingCommandLine.EnrichFromLogContext"/> is true. That same switch enables
        /// ambient context enrichment. The default value enables neither.
        /// </param>
        /// <returns>A bootstrap logger assigned to <see cref="Log.Logger"/>.</returns>
        internal static Serilog.ILogger CreateBootstrapLogger(HostLoggingCommandLine commandLine = default)
        {
            var configuration = new LoggerConfiguration()
                .MinimumLevel.Override("Microsoft", LogEventLevel.Information)
                .Enrich.WithProperty("Application", ApplicationJsonConfiguration.EntryAssemblyName);
            if (commandLine.EnrichFromLogContext)
            {
                configuration.Enrich.FromLogContext();
            }

            if (commandLine.Console)
            {
                configuration.WriteTo.Console(
                    outputTemplate: HostFileLogging.OutputTemplate(commandLine.EnrichFromLogContext));
            }

            return configuration.CreateBootstrapLogger();
        }

        /// <summary>Writer installed by <see cref="UseAutoFlushConsoleOutput"/>.</summary>
        private static StreamWriter? _autoFlushConsoleOut;

        /// <summary><see cref="Console.Out"/> replaced by <see cref="UseAutoFlushConsoleOutput"/>.</summary>
        private static TextWriter? _previousConsoleOut;

        /// <summary><c>1</c> after auto-flush stdout is installed and before <see cref="RestoreConsoleOutput"/>.</summary>
        private static int _consoleOutConfigured;

        /// <summary>
        /// Makes <see cref="Console.Out"/> flush every write.
        /// </summary>
        /// <remarks>
        /// When stdout is a console, the runtime already flushes often enough that Information
        /// lines appear immediately. When stdout is a pipe (IDE, redirected capture),
        /// <see cref="Console.Out"/> is block-buffered: a startup burst fills the buffer and
        /// becomes visible, then later Information events sit unseen until the buffer fills
        /// again or the process exits. Serilog's Console sink writes to <see cref="Console.Out"/>
        /// and does not Flush. This must run before the first Serilog Console sink is created.
        /// The writer leaves the standard output stream open. A second call does nothing.
        /// <see cref="RestoreConsoleOutput"/> puts the previous writer back and disposes this one.
        /// </remarks>
        internal static void UseAutoFlushConsoleOutput()
        {
            if (Interlocked.Exchange(ref _consoleOutConfigured, 1) != 0)
            {
                return;
            }

            var previous = Console.Out;
            var writer = new StreamWriter(
                Console.OpenStandardOutput(),
                Console.OutputEncoding,
                bufferSize: 1024,
                leaveOpen: true)
            {
                AutoFlush = true,
            };
            _previousConsoleOut = previous;
            _autoFlushConsoleOut = writer;
            Console.SetOut(writer);
        }

        /// <summary>
        /// Restores the <see cref="Console.Out"/> replaced by <see cref="UseAutoFlushConsoleOutput"/> and disposes that writer.
        /// </summary>
        /// <remarks>
        /// The standard output stream stays open because the writer was created with <c>leaveOpen: true</c>.
        /// A call with no installed writer does nothing.
        /// </remarks>
        internal static void RestoreConsoleOutput()
        {
            if (Interlocked.Exchange(ref _consoleOutConfigured, 0) == 0)
            {
                return;
            }

            var previous = Interlocked.Exchange(ref _previousConsoleOut, null);
            var writer = Interlocked.Exchange(ref _autoFlushConsoleOut, null);
            if (writer is null)
            {
                if (previous is not null)
                {
                    Console.SetOut(previous);
                }

                return;
            }

            // leaveOpen was true, so disposing the writer does not close standard output.
            using (writer)
            {
                if (previous is not null)
                {
                    Console.SetOut(previous);
                }
            }
        }

        /// <summary>
        /// Removes Microsoft default logging providers and registers Serilog as the sole provider.
        /// </summary>
        /// <param name="builder">The host application builder.</param>
        /// <param name="registration">Host logging section path and application namespace.</param>
        /// <param name="configure">
        /// Optional additional Serilog configuration applied after the explicit host logger graph.
        /// Used by tests to attach in-memory sinks without reintroducing MEL providers.
        /// </param>
        /// <param name="commandLine">
        /// Process switches that enable the console sink and ambient context enrichment.
        /// </param>
        /// <returns>The same <paramref name="builder"/> instance.</returns>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="builder"/> is null.</exception>
        /// <remarks>
        /// <para>
        /// Call order: clear MEL providers, remove default <see cref="ILoggerFactory"/> registrations,
        /// then <c>AddSerilog</c> with <c>writeToProviders: false</c> so framework and application
        /// <see cref="ILogger{T}"/> traffic flows only through Serilog sinks.
        /// </para>
        /// <para>
        /// Host sinks are registered explicitly in <see cref="HostFileLogging.ConfigureLogger"/>
        /// from the host <c>Logging</c> section, including <c>Logging:File:LogDir</c>.
        /// <c>ReadFrom.Configuration</c> is not used, and a <c>Serilog</c> configuration section
        /// cannot change the pipeline. The console sink is added only when
        /// <see cref="HostLoggingCommandLine.Console"/> is true.
        /// </para>
        /// <para>
        /// Console formatting is owned by Serilog. journald collects Serilog console stdout under
        /// systemd. Microsoft console formatter options that <c>AddSystemd()</c> may register are
        /// stripped by <c>the host platform hosting configuration</c> and are not part of this logging pipeline.
        /// </para>
        /// </remarks>
        internal static HostApplicationBuilder ConfigureHostLogging(
            this HostApplicationBuilder builder,
            HostLoggingRegistration registration,
            Action<LoggerConfiguration>? configure = null,
            HostLoggingCommandLine commandLine = default)
        {
            ArgumentNullException.ThrowIfNull(builder);
            ArgumentException.ThrowIfNullOrWhiteSpace(registration.ConfigurationSectionPath);
            ArgumentException.ThrowIfNullOrWhiteSpace(registration.ApplicationNamespace);

            builder.Logging.ClearProviders();

            // Host.CreateApplicationBuilder registers a default LoggerFactory; remove it so
            // SerilogLoggerFactory is the only ILoggerFactory in the container.
            builder.Services.RemoveAll<ILoggerFactory>();
            builder.Services.RemoveAll<ILoggerProvider>();

            builder.Services.AddSerilog(
                (services, loggerConfiguration) =>
                {
                    HostFileLogging.ConfigureLogger(
                        loggerConfiguration,
                        builder.Configuration,
                        registration,
                        commandLine: commandLine,
                        services: services);
                    loggerConfiguration.ReadFrom.Services(services);
                    configure?.Invoke(loggerConfiguration);
                },
                preserveStaticLogger: false,
                writeToProviders: false);

            return builder;
        }

        /// <summary>
        /// Emits one Information event through the host <see cref="ILoggerFactory"/> after
        /// Serilog has replaced the bootstrap logger.
        /// </summary>
        /// <param name="services">The built host service provider.</param>
        /// <param name="hostingCategory">Logger category for the initialized event.</param>
        /// <param name="environmentName">Host environment name (no secrets).</param>
        /// <param name="contentRootPath">Resolved content root used for the host entry-assembly JSON.</param>
        /// <exception cref="ArgumentNullException">Thrown when <paramref name="services"/> is null.</exception>
        /// <exception cref="ArgumentException">
        /// Thrown when <paramref name="environmentName"/> or <paramref name="contentRootPath"/> is null or whitespace.
        /// </exception>
        internal static void WriteLoggingInitialized(
            IServiceProvider services,
            string hostingCategory,
            string environmentName,
            string contentRootPath)
        {
            ArgumentNullException.ThrowIfNull(services);
            ArgumentException.ThrowIfNullOrWhiteSpace(hostingCategory);
            ArgumentException.ThrowIfNullOrWhiteSpace(environmentName);
            ArgumentException.ThrowIfNullOrWhiteSpace(contentRootPath);

            var factory = services.GetRequiredService<ILoggerFactory>();
            var logger = factory.CreateLogger(hostingCategory);
            LoggingInitialized(
                logger,
                ApplicationJsonConfiguration.EntryAssemblyName,
                factory.GetType().Name,
                hostingCategory,
                environmentName,
                contentRootPath);
        }

        /// <summary>
        /// Written by <see cref="WriteLoggingInitialized"/> after the host <see cref="ILoggerFactory"/> is available.
        /// </summary>
        /// <param name="logger">Host logger created for the hosting category.</param>
        /// <param name="application">Entry assembly name from <see cref="ApplicationJsonConfiguration.EntryAssemblyName"/>.</param>
        /// <param name="provider">Runtime type name of the host <see cref="ILoggerFactory"/>.</param>
        /// <param name="category">Hosting logger category name.</param>
        /// <param name="environment">Host environment name. No secrets.</param>
        /// <param name="contentRoot">Content root path passed to <see cref="WriteLoggingInitialized"/>.</param>
        [LoggerMessage(
            EventId = 1,
            Level = LogLevel.Information,
            Message = "Application logging initialized Application={Application} Provider={Provider} Category={Category} Environment={Environment} ContentRoot={ContentRoot}")]
        private static partial void LoggingInitialized(
            Microsoft.Extensions.Logging.ILogger logger,
            string application,
            string provider,
            string category,
            string environment,
            string contentRoot);
    }
}

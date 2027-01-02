using Serilog;
using VectorNNTPD.Common.Logging;

namespace VectorNNTPD.OverviewDbService.Logging
{
    /// <summary>
    /// Configures Serilog as the exclusive logging implementation for VectorNNTPD.OverviewDbService
    /// using the shared host logging engine.
    /// </summary>
    public static class OverviewDbLoggingExtensions
    {
        /// <summary>
        /// Shared registration for OverviewDB host logging
        /// (configuration section <c>OverviewDb:Logging</c>, application name <c>VectorNNTPD.OverviewDbService</c>).
        /// </summary>
        internal static readonly HostLoggingRegistration Registration =
            new("OverviewDb:Logging", "VectorNNTPD.OverviewDbService");

        /// <summary>
        /// Creates an early bootstrap logger used before the Generic Host is built.
        /// </summary>
        /// <param name="commandLine">Process switches for console and ambient context enrichment.</param>
        /// <returns>A bootstrap logger assigned to <see cref="Serilog.Log.Logger"/>.</returns>
        public static Serilog.ILogger CreateBootstrapLogger(HostLoggingCommandLine commandLine = default) =>
            HostLoggingExtensions.CreateBootstrapLogger(commandLine);

        /// <inheritdoc cref="HostLoggingExtensions.UseAutoFlushConsoleOutput"/>
        public static void UseAutoFlushConsoleOutput() => HostLoggingExtensions.UseAutoFlushConsoleOutput();

        /// <inheritdoc cref="HostLoggingExtensions.RestoreConsoleOutput"/>
        public static void RestoreConsoleOutput() => HostLoggingExtensions.RestoreConsoleOutput();

        /// <summary>
        /// Removes Microsoft default logging providers and registers Serilog as the sole provider.
        /// </summary>
        /// <param name="builder">Host application builder.</param>
        /// <param name="configure">Optional additional Serilog configuration.</param>
        /// <param name="commandLine">Process switches for console and ambient context enrichment.</param>
        /// <returns>The same <paramref name="builder"/> for chaining.</returns>
        public static HostApplicationBuilder ConfigureOverviewDbLogging(
            this HostApplicationBuilder builder,
            Action<LoggerConfiguration>? configure = null,
            HostLoggingCommandLine commandLine = default) =>
            builder.ConfigureHostLogging(Registration, configure, commandLine);

        /// <summary>
        /// Emits one Information event through the host <see cref="ILoggerFactory"/> after
        /// Serilog has replaced the bootstrap logger.
        /// </summary>
        /// <param name="services">Built service provider.</param>
        /// <param name="environmentName">Hosting environment name.</param>
        /// <param name="contentRootPath">Content root path.</param>
        public static void WriteLoggingInitialized(
            IServiceProvider services,
            string environmentName,
            string contentRootPath) =>
            HostLoggingExtensions.WriteLoggingInitialized(
                services,
                OverviewDbLogCategories.Hosting,
                environmentName,
                contentRootPath);

        /// <summary>
        /// Returns registered <see cref="ILoggerProvider"/> implementations for diagnostics and tests.
        /// </summary>
        /// <param name="services">Built service provider.</param>
        /// <returns>Registered logger providers.</returns>
        public static IReadOnlyList<ILoggerProvider> GetLoggerProviders(this IServiceProvider services)
        {
            ArgumentNullException.ThrowIfNull(services);
            return services.GetServices<ILoggerProvider>().ToArray();
        }
    }
}

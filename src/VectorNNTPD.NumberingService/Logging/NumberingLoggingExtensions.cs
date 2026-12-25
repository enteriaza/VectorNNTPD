using Serilog;
using VectorNNTPD.Common.Logging;

namespace VectorNNTPD.NumberingService.Logging
{
    /// <summary>
    /// Configures Serilog for NumberingService through Common host logging.
    /// File logs use <see cref="HostFileLogging"/> under <c>Numbering:Logging</c>.
    /// </summary>
    public static class NumberingLoggingExtensions
    {
        /// <summary>
        /// Host logging registration for the <c>Numbering:Logging</c> section and the
        /// <c>VectorNNTPD.NumberingService</c> application identity.
        /// </summary>
        internal static readonly HostLoggingRegistration Registration =
            new("Numbering:Logging", "VectorNNTPD.NumberingService");

        /// <summary>Creates the bootstrap logger used before the Generic Host is built.</summary>
        /// <param name="commandLine">
        /// When <see cref="HostLoggingCommandLine.Console"/> is true, the bootstrap logger writes to the console.
        /// </param>
        /// <returns>A bootstrap logger assigned to <see cref="Log.Logger"/>.</returns>
        public static Serilog.ILogger CreateBootstrapLogger(HostLoggingCommandLine commandLine = default) =>
            HostLoggingExtensions.CreateBootstrapLogger(commandLine);

        /// <inheritdoc cref="HostLoggingExtensions.UseAutoFlushConsoleOutput"/>
        public static void UseAutoFlushConsoleOutput() => HostLoggingExtensions.UseAutoFlushConsoleOutput();

        /// <inheritdoc cref="HostLoggingExtensions.RestoreConsoleOutput"/>
        public static void RestoreConsoleOutput() => HostLoggingExtensions.RestoreConsoleOutput();

        /// <summary>
        /// Registers Common host logging as the sole provider, reading <c>Numbering:Logging</c>.
        /// File output uses <see cref="HostFileLogging"/>.
        /// </summary>
        /// <param name="builder">Host builder to configure.</param>
        /// <param name="configure">Optional extra Serilog configuration.</param>
        /// <param name="commandLine">Logging command-line switches.</param>
        /// <returns><paramref name="builder"/>.</returns>
        public static HostApplicationBuilder ConfigureNumberingLogging(
            this HostApplicationBuilder builder,
            Action<LoggerConfiguration>? configure = null,
            HostLoggingCommandLine commandLine = default) =>
            builder.ConfigureHostLogging(Registration, configure, commandLine);

        /// <summary>Writes the logging-initialized event after the host is built.</summary>
        /// <param name="services">Built host services.</param>
        /// <param name="environmentName">Host environment name.</param>
        /// <param name="contentRootPath">Host content root.</param>
        public static void WriteLoggingInitialized(IServiceProvider services, string environmentName, string contentRootPath) =>
            HostLoggingExtensions.WriteLoggingInitialized(
                services,
                "VectorNNTPD.NumberingService.Hosting",
                environmentName,
                contentRootPath);
    }
}

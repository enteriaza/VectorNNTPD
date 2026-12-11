using Serilog;
using VectorNNTPD.Common.Logging;

namespace VectorNNTPD.BackFillerService.Logging
{
    /// <summary>BackFiller facade over Common <see cref="HostLoggingExtensions"/>.</summary>
    internal static class BackFillerLoggingExtensions
    {
        /// <inheritdoc cref="HostLoggingExtensions.CreateBootstrapLogger"/>
        internal static Serilog.ILogger CreateBootstrapLogger(BackFillerLoggingCommandLine commandLine = default) =>
            HostLoggingExtensions.CreateBootstrapLogger(commandLine.ToHost());

        /// <inheritdoc cref="HostLoggingExtensions.UseAutoFlushConsoleOutput"/>
        internal static void UseAutoFlushConsoleOutput() => HostLoggingExtensions.UseAutoFlushConsoleOutput();

        /// <inheritdoc cref="HostLoggingExtensions.RestoreConsoleOutput"/>
        internal static void RestoreConsoleOutput() => HostLoggingExtensions.RestoreConsoleOutput();

        /// <summary>Registers Serilog as the exclusive provider using <c>BackFiller:Logging</c>.</summary>
        internal static HostApplicationBuilder ConfigureBackFillerLogging(
            this HostApplicationBuilder builder,
            Action<LoggerConfiguration>? configure = null,
            BackFillerLoggingCommandLine commandLine = default) =>
            builder.ConfigureHostLogging(
                BackFillerFileLogging.Registration,
                configure,
                commandLine.ToHost());

        /// <summary>Emits the logging-initialized Information event for the BackFiller hosting category.</summary>
        internal static void WriteLoggingInitialized(
            IServiceProvider services,
            string environmentName,
            string contentRootPath) =>
            HostLoggingExtensions.WriteLoggingInitialized(
                services,
                BackFillerLogCategories.Hosting,
                environmentName,
                contentRootPath);
    }
}

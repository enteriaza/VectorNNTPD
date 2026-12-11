using Serilog;
using VectorNNTPD.Common.Logging;

namespace VectorNNTPD.BackFillerService.Logging
{
    /// <summary>
    /// BackFiller facade over Common <see cref="HostFileLogging"/> for the <c>BackFiller:Logging</c> section.
    /// </summary>
    internal static class BackFillerFileLogging
    {
        /// <summary>Shared registration for BackFiller host logging.</summary>
        internal static readonly HostLoggingRegistration Registration =
            new("BackFiller:Logging", "VectorNNTPD.BackFillerService");

        /// <inheritdoc cref="HostFileLogging.SinkOutputTemplate"/>
        internal const string SinkOutputTemplate = HostFileLogging.SinkOutputTemplate;

        /// <inheritdoc cref="HostFileLogging.SinkMinimumLevel"/>
        internal static readonly Serilog.Events.LogEventLevel SinkMinimumLevel = HostFileLogging.SinkMinimumLevel;

        /// <inheritdoc cref="HostFileLogging.AsyncBufferSize"/>
        internal const int AsyncBufferSize = HostFileLogging.AsyncBufferSize;

        /// <inheritdoc cref="HostFileLogging.FileFlushToDiskInterval"/>
        internal static readonly TimeSpan FileFlushToDiskInterval = HostFileLogging.FileFlushToDiskInterval;

        /// <inheritdoc cref="HostFileLogging.OutputTemplate"/>
        internal static string OutputTemplate(bool includeSourceContext) =>
            HostFileLogging.OutputTemplate(includeSourceContext);

        /// <summary>Applies the shared host sink graph for BackFiller.</summary>
        internal static void ConfigureLogger(
            LoggerConfiguration loggerConfiguration,
            Microsoft.Extensions.Configuration.IConfiguration configuration,
            string? applicationBaseDirectory = null,
            BackFillerLoggingCommandLine commandLine = default,
            IServiceProvider? services = null) =>
            HostFileLogging.ConfigureLogger(
                loggerConfiguration,
                configuration,
                Registration,
                applicationBaseDirectory,
                commandLine.ToHost(),
                services);
    }
}

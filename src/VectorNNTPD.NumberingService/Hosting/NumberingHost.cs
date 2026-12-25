using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Logging;
using VectorNNTPD.NumberingService.Logging;

namespace VectorNNTPD.NumberingService.Hosting
{
    /// <summary>Builds the NumberingService Generic Host.</summary>
    internal static class NumberingHost
    {
        /// <summary>Creates a host builder with entry-assembly JSON and NumberingService registrations.</summary>
        /// <param name="args">Host arguments after any simulator switch has been stripped.</param>
        /// <param name="commandLine">Logging command-line switches already parsed from those arguments.</param>
        /// <param name="simulatorOnly">
        /// When <see langword="true"/>, registers the development OverviewDB simulator instead of
        /// <see cref="NumberingRuntime"/>.
        /// </param>
        /// <returns>A builder whose content root is <see cref="AppContext.BaseDirectory"/>.</returns>
        /// <remarks>
        /// Configuration is loaded from <c>{entry assembly}.json</c> and the environment overlay.
        /// Logging is configured before numbering services are registered.
        /// </remarks>
        internal static HostApplicationBuilder CreateApplicationBuilder(string[] args, HostLoggingCommandLine commandLine, bool simulatorOnly)
        {
            var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
            {
                Args = args,
                ContentRootPath = AppContext.BaseDirectory,
            });
            builder.Environment.ContentRootPath = AppContext.BaseDirectory;
            ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles(builder.Configuration, builder.Environment.EnvironmentName);
            builder.ConfigureNumberingPlatformHosting();
            builder.ConfigureNumberingLogging(commandLine: commandLine);
            builder.AddNumberingHosting(simulatorOnly);
            return builder;
        }
    }
}

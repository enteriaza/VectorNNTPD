using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.Logging;
using VectorNNTPD.OverviewDbService.Logging;

namespace VectorNNTPD.OverviewDbService.Hosting
{
    /// <summary>
    /// Builds the OverviewDB Generic Host using the established VectorNNTP configuration and logging bootstrap.
    /// </summary>
    internal static class OverviewDbHost
    {
        /// <summary>
        /// Creates a host builder with entry-assembly JSON, OverviewDB logging, placement catalogue,
        /// store lifecycle, and membership listener registration. RabbitMQ is registered for optional logging.
        /// </summary>
        /// <param name="args">Command-line arguments passed to the Generic Host.</param>
        /// <param name="commandLine">Process switches for console and ambient context enrichment.</param>
        /// <returns>A configured host application builder. The caller builds and runs the host.</returns>
        internal static HostApplicationBuilder CreateApplicationBuilder(
            string[] args,
            HostLoggingCommandLine commandLine)
        {
            ArgumentNullException.ThrowIfNull(args);

            var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
            {
                Args = args,
                ContentRootPath = AppContext.BaseDirectory,
            });
            builder.Environment.ContentRootPath = AppContext.BaseDirectory;
            ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles(
                builder.Configuration,
                builder.Environment.EnvironmentName);
            builder.ConfigureOverviewDbLogging(commandLine: commandLine);
            builder.AddOverviewDbHosting();
            return builder;
        }
    }
}

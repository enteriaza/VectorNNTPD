using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Configuration.Json;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.OverviewDbService.Logging;

namespace VectorNNTPD.OverviewDbService.Configuration
{
    /// <summary>
    /// Observes the OverviewDB JSON/env configuration bootstrap used by <c>Program</c>.
    /// </summary>
    /// <remarks>
    /// Provider order after <see cref="ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles"/>:
    /// primary <c>{assembly}.json</c>, optional <c>{assembly}.{environment}.json</c>, then host
    /// environment variables, <c>VECTOR__*</c>, and command-line. Later providers override earlier ones.
    /// </remarks>
    internal static class OverviewDbConfigurationBootstrap
    {
        /// <summary>
        /// Logs environment, JSON sources, and effective store settings once. Does not log secrets.
        /// </summary>
        /// <param name="logger">Configuration bootstrap logger.</param>
        /// <param name="environment">Host environment (name and content root).</param>
        /// <param name="configuration">Live configuration root after provider registration.</param>
        internal static void LogEffectiveConfiguration(
            ILogger logger,
            IHostEnvironment environment,
            IConfiguration configuration)
        {
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentNullException.ThrowIfNull(environment);
            ArgumentNullException.ThrowIfNull(configuration);

            var environmentFile = ApplicationJsonConfiguration.EnvironmentJsonFileName(environment.EnvironmentName);
            var environmentFilePresent = File.Exists(Path.Combine(environment.ContentRootPath, environmentFile));
            ConfigurationLogMessages.BootstrapEnvironment(
                logger,
                environment.EnvironmentName,
                environment.ContentRootPath,
                environmentFile,
                environmentFilePresent,
                string.Join(", ", ListJsonConfigurationFileNames(configuration)));

            var options = new OverviewDbOptions();
            configuration.GetSection(OverviewDbOptions.SectionName).Bind(options);
            ConfigurationLogMessages.BootstrapStore(
                logger,
                options.DataDirectory,
                options.CommitIntervalMs,
                options.MaxPendingRecords,
                options.MaxPendingBatches,
                options.MaxPendingBytes,
                options.MaxSegmentBytes);

            var nntpDbConfigured = !string.IsNullOrWhiteSpace(
                configuration.GetConnectionString(NntpDbOptions.ConnectionStringName));
            ConfigurationLogMessages.BootstrapSharedDependencies(logger, nntpDbConfigured);
        }

        /// <summary>Lists registered JSON configuration file names (paths as registered).</summary>
        /// <param name="configuration">Live configuration root (or any <see cref="IConfiguration"/>).</param>
        /// <returns>Registered file paths; empty when <paramref name="configuration"/> is not a root.</returns>
        internal static IReadOnlyList<string> ListJsonConfigurationFileNames(IConfiguration configuration)
        {
            ArgumentNullException.ThrowIfNull(configuration);
            if (configuration is not IConfigurationRoot root)
            {
                return [];
            }

            var names = new List<string>();
            foreach (var provider in root.Providers)
            {
                if (provider is FileConfigurationProvider { Source.Path: { Length: > 0 } path })
                {
                    names.Add(path);
                }
            }

            return names;
        }
    }
}

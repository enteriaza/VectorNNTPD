using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Configuration.CommandLine;
using Microsoft.Extensions.Configuration.EnvironmentVariables;
using Microsoft.Extensions.Configuration.Json;
using Microsoft.Extensions.Hosting;
using VectorNNTPD.Common.Configuration;

namespace VectorNNTPD.StorageService.Configuration
{
    /// <summary>
    /// Observes the StorageService JSON/env configuration bootstrap used by <c>Program</c>.
    /// </summary>
    /// <remarks>
    /// Provider order after <see cref="ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles"/>:
    /// primary <c>{assembly}.json</c>, optional <c>{assembly}.{environment}.json</c>, then host
    /// environment variables and command-line. Later providers override earlier ones for the same key.
    /// JSON array indices are merged across providers, so array-valued sections such as
    /// <c>StorageSpool:Jbod</c> must be owned by a single environment overlay (not shortened in a
    /// later file while longer indices remain in the base file).
    /// </remarks>
    internal static class StorageServerConfigurationBootstrap
    {
        /// <summary>
        /// Applies the same entry-assembly JSON replacement used by StorageService <c>Program</c>.
        /// </summary>
        internal static void ApplyEntryAssemblyJsonFiles(
            IConfigurationBuilder configuration,
            string environmentName) =>
            ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles(configuration, environmentName);

        /// <summary>
        /// Returns whether the environment-specific JSON file exists under the content root.
        /// </summary>
        internal static bool EnvironmentJsonFileExists(string contentRootPath, string environmentName)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(contentRootPath);
            ArgumentException.ThrowIfNullOrWhiteSpace(environmentName);
            var path = Path.Combine(
                contentRootPath,
                ApplicationJsonConfiguration.EnvironmentJsonFileName(environmentName));
            return File.Exists(path);
        }

        /// <summary>Lists registered JSON configuration file names (paths as registered).</summary>
        internal static IReadOnlyList<string> ListJsonConfigurationFileNames(IConfiguration configuration)
        {
            ArgumentNullException.ThrowIfNull(configuration);
            if (configuration is not IConfigurationRoot root)
            {
                return Array.Empty<string>();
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

        /// <summary>Reads effective <see cref="StorageSpoolOptions"/> from the live configuration root.</summary>
        internal static StorageSpoolOptions BindStorageSpool(IConfiguration configuration)
        {
            ArgumentNullException.ThrowIfNull(configuration);
            var options = new StorageSpoolOptions();
            configuration.GetSection(StorageSpoolOptions.SectionName).Bind(options);
            return options;
        }

        /// <summary>
        /// Logs environment, JSON sources, environment-file presence, and effective StorageSpool values once.
        /// </summary>
        internal static void LogEffectiveConfiguration(
            ILogger logger,
            IHostEnvironment environment,
            IConfiguration configuration)
        {
            ArgumentNullException.ThrowIfNull(logger);
            ArgumentNullException.ThrowIfNull(environment);
            ArgumentNullException.ThrowIfNull(configuration);

            var environmentFile = ApplicationJsonConfiguration.EnvironmentJsonFileName(environment.EnvironmentName);
            var environmentFilePresent = EnvironmentJsonFileExists(
                environment.ContentRootPath,
                environment.EnvironmentName);
            var jsonFiles = ListJsonConfigurationFileNames(configuration);
            StorageServerConfigurationLogMessages.BootstrapEnvironment(
                logger,
                environment.EnvironmentName,
                environment.ContentRootPath,
                environmentFile,
                environmentFilePresent,
                string.Join(", ", jsonFiles));

            var spool = BindStorageSpool(configuration);
            var hot = spool.Hot?.Directory ?? string.Empty;
            var hotMax = spool.Hot?.MaxBytes ?? 0L;
            var jbod = spool.Jbod ?? [];
            StorageServerConfigurationLogMessages.BootstrapStorageSpool(
                logger,
                environment.EnvironmentName,
                hot,
                hotMax,
                jbod.Length,
                environmentFilePresent);

            for (var i = 0; i < jbod.Length; i++)
            {
                StorageServerConfigurationLogMessages.BootstrapJbodPath(
                    logger,
                    i,
                    jbod[i]?.Path?.Trim() ?? string.Empty);
            }
        }

        /// <summary>
        /// Creates a host application builder that mirrors StorageService Program configuration loading.
        /// </summary>
        /// <remarks>
        /// Used by regression tests. Sets content root, applies entry-assembly JSON naming, and keeps
        /// Generic Host environment-variable and command-line providers.
        /// </remarks>
        internal static HostApplicationBuilder CreateConfiguredHostBuilder(
            string contentRootPath,
            string environmentName,
            string[]? args = null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(contentRootPath);
            ArgumentException.ThrowIfNullOrWhiteSpace(environmentName);

            var builder = Host.CreateApplicationBuilder(new HostApplicationBuilderSettings
            {
                Args = args ?? [],
                ContentRootPath = contentRootPath,
                EnvironmentName = environmentName,
            });
            builder.Environment.ContentRootPath = contentRootPath;
            ApplyEntryAssemblyJsonFiles(builder.Configuration, builder.Environment.EnvironmentName);
            return builder;
        }

        /// <summary>Returns whether command-line configuration is present after the JSON sources.</summary>
        internal static bool HasCommandLineSource(IConfiguration configuration) =>
            configuration is IConfigurationRoot root
            && root.Providers.Any(static provider => provider is CommandLineConfigurationProvider);

        /// <summary>Returns whether environment-variable configuration is present.</summary>
        internal static bool HasEnvironmentVariablesSource(IConfiguration configuration) =>
            configuration is IConfigurationRoot root
            && root.Providers.Any(static provider => provider is EnvironmentVariablesConfigurationProvider);
    }
}

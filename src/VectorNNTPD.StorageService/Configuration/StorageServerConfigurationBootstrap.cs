using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.Configuration.CommandLine;
using Microsoft.Extensions.Configuration.EnvironmentVariables;
using Microsoft.Extensions.Configuration.Json;
using Microsoft.Extensions.Hosting;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.StorageService.Storage;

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
    /// <c>StorageServer:StorageSpool:ROCache</c> must be owned by a single environment overlay (not shortened in a
    /// later file while longer indices remain in the base file).
    /// </remarks>
    internal static class StorageServerConfigurationBootstrap
    {
        /// <summary>
        /// Applies the same entry-assembly JSON replacement used by StorageService <c>Program</c>.
        /// </summary>
        /// <param name="configuration">Host configuration builder.</param>
        /// <param name="environmentName">Hosting environment name used to select the overlay JSON file.</param>
        internal static void ApplyEntryAssemblyJsonFiles(
            IConfigurationBuilder configuration,
            string environmentName) =>
            ApplicationJsonConfiguration.UseEntryAssemblyJsonFiles(configuration, environmentName);

        /// <summary>
        /// Returns whether the environment-specific JSON file exists under the content root.
        /// </summary>
        /// <param name="contentRootPath">Host content-root directory.</param>
        /// <param name="environmentName">Hosting environment name.</param>
        /// <returns><see langword="true"/> when <c>{assembly}.{environment}.json</c> exists.</returns>
        internal static bool EnvironmentJsonFileExists(string contentRootPath, string environmentName)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(contentRootPath);
            ArgumentException.ThrowIfNullOrWhiteSpace(environmentName);
            var path = StorageRelativePath.CombineUnder(
                contentRootPath,
                ApplicationJsonConfiguration.EnvironmentJsonFileName(environmentName));
            return File.Exists(path);
        }

        /// <summary>Lists registered JSON configuration file names (paths as registered).</summary>
        /// <param name="configuration">Live configuration root (or any <see cref="IConfiguration"/>).</param>
        /// <returns>Registered file paths; empty when <paramref name="configuration"/> is not a root.</returns>
        internal static IReadOnlyList<string> ListJsonConfigurationFileNames(IConfiguration configuration)
        {
            ArgumentNullException.ThrowIfNull(configuration);
            if (configuration is not IConfigurationRoot root)
            {
                return Array.Empty<string>();
            }

            var names = new List<string>();
            using var loopEnumerator39 = (root.Providers).GetEnumerator();
            while (loopEnumerator39.MoveNext())
            {
                var provider = loopEnumerator39.Current;
                if (provider is FileConfigurationProvider { Source.Path: { Length: > 0 } path })
                {
                    names.Add(path);
                }
            }

            return names;
        }

        /// <summary>Reads effective <see cref="StorageSpoolOptions"/> from the live configuration root.</summary>
        /// <param name="configuration">Configuration containing the <c>StorageSpool</c> section.</param>
        /// <returns>Newly bound options instance (not the DI singleton).</returns>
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
            var rwPath = spool.RWCache?.Path ?? string.Empty;
            var rwMax = spool.RWCache?.MaxBytes ?? 0L;
            var roCache = spool.ROCache ?? [];
            StorageServerConfigurationLogMessages.BootstrapStorageSpool(
                logger,
                environment.EnvironmentName,
                rwPath,
                rwMax,
                roCache.Length,
                environmentFilePresent);

            for (var i = 0; i < roCache.Length; i++)
            {
                StorageServerConfigurationLogMessages.BootstrapJbodPath(
                    logger,
                    i,
                    roCache[i]?.Path?.Trim() ?? string.Empty);
            }
        }

        /// <summary>
        /// Creates a host application builder that mirrors StorageService Program configuration loading.
        /// </summary>
        /// <param name="contentRootPath">Content root for JSON resolution.</param>
        /// <param name="environmentName">Hosting environment name.</param>
        /// <param name="args">Optional command-line arguments for the Generic Host.</param>
        /// <returns>Builder with entry-assembly JSON sources applied.</returns>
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
        /// <param name="configuration">Live configuration.</param>
        /// <returns><see langword="true"/> when a <see cref="CommandLineConfigurationProvider"/> is registered.</returns>
        internal static bool HasCommandLineSource(IConfiguration configuration) =>
            configuration is IConfigurationRoot root
            && root.Providers.Any(static provider => provider is CommandLineConfigurationProvider);

        /// <summary>Returns whether environment-variable configuration is present.</summary>
        /// <param name="configuration">Live configuration.</param>
        /// <returns><see langword="true"/> when an <see cref="EnvironmentVariablesConfigurationProvider"/> is registered.</returns>
        internal static bool HasEnvironmentVariablesSource(IConfiguration configuration) =>
            configuration is IConfigurationRoot root
            && root.Providers.Any(static provider => provider is EnvironmentVariablesConfigurationProvider);
    }
}

using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.StorageService.Configuration;

namespace VectorNNTPD.StorageService.Tests.Configuration
{
    /// <summary>
    /// Regresses the StorageService Program configuration bootstrap, including the observed
    /// Development JBOD array-merge failure against a production-shaped base overlay.
    /// </summary>
    /// <remarks>
    /// <see cref="ApplicationJsonConfiguration"/> names files from
    /// <see cref="ApplicationJsonConfiguration.EntryAssemblyName"/> (the test host assembly under
    /// xunit). Fixtures write those names while still calling the same
    /// <see cref="StorageServerConfigurationBootstrap.CreateConfiguredHostBuilder"/> path Program uses.
    /// </remarks>
    public sealed class StorageServerConfigurationBootstrapTests
    {
        /// <summary>Reproduces JSON array-index merge leaving base JBOD entries after a one-element Development overlay.</summary>
        [Fact]
        public void DocumentedFailure_BaseEightJbodPlusDevelopmentOne_MergesIndices()
        {
            // Reproduces the observed runtime bug: JSON configuration merges array indices, so a
            // one-element Development Jbod overlay leaves base indices 1..7 in place.
            using var directory = new TempConfigDirectory();
            directory.WriteJson(
                ApplicationJsonConfiguration.PrimaryJsonFileName(),
                """
                {
                  "StorageServer": {
                    "StorageSpool": {
                      "RWCache": { "Path": "/var/lib/vectornntp/storage/hot", "MaxBytes": 1099511627776 },
                      "ROCache": [
                        { "Path": "/mnt/storage0" },
                        { "Path": "/mnt/storage1" },
                        { "Path": "/mnt/storage2" },
                        { "Path": "/mnt/storage3" },
                        { "Path": "/mnt/storage4" },
                        { "Path": "/mnt/storage5" },
                        { "Path": "/mnt/storage6" },
                        { "Path": "/mnt/storage7" }
                      ]
                    }
                  }
                }
                """);
            directory.WriteJson(
                ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Development),
                """
                {
                  "StorageServer": {
                    "StorageSpool": {
                      "RWCache": { "Path": "C:\\VectorNNTP\\hot", "MaxBytes": 1099511627776 },
                      "ROCache": [ { "Path": "E:\\" } ]
                    }
                  }
                }
                """);

            using var host = CreateHost(directory.Path, Environments.Development);
            var spool = StorageServerConfigurationBootstrap.BindStorageSpool(
                host.Services.GetRequiredService<IConfiguration>());

            Assert.Equal(@"C:\VectorNNTP\hot", spool.RWCache.Path);
            Assert.Equal(8, spool.ROCache.Length);
            Assert.Equal(@"E:\", spool.ROCache[0].Path);
            Assert.Equal("/mnt/storage7", spool.ROCache[7].Path);
        }
        /// <summary>Development host loads the environment overlay spool paths, not production mount paths.</summary>

        [Fact]
        public void Development_UsesEnvironmentOverlay_NotBaseProductionSpool()
        {
            using var directory = new TempConfigDirectory();
            WriteBaseWithoutSpool(directory);
            directory.WriteJson(
                ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Development),
                """
                {
                  "StorageServer": {
                    "StorageSpool": {
                      "RWCache": { "Path": "C:\\VectorNNTP\\hot", "MaxBytes": 1099511627776 },
                      "ROCache": [ { "Path": "E:\\" } ],
                      "MonitorInterval": "00:00:05"
                    }
                  }
                }
                """);

            var builder = StorageServerConfigurationBootstrap.CreateConfiguredHostBuilder(
                directory.Path,
                Environments.Development);
            using var host = builder.Build();
            var configuration = host.Services.GetRequiredService<IConfiguration>();
            var spool = StorageServerConfigurationBootstrap.BindStorageSpool(configuration);
            var developmentFile = ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Development);

            Assert.Equal(Environments.Development, builder.Environment.EnvironmentName);
            Assert.True(
                StorageServerConfigurationBootstrap.EnvironmentJsonFileExists(
                    directory.Path,
                    Environments.Development));
            Assert.Contains(
                developmentFile,
                StorageServerConfigurationBootstrap.ListJsonConfigurationFileNames(configuration));
            Assert.Equal(@"C:\VectorNNTP\hot", spool.RWCache.Path);
            Assert.Equal(1L << 40, spool.RWCache.MaxBytes);
            var jbod = Assert.Single(spool.ROCache);
            Assert.Equal(@"E:\", jbod.Path);
            Assert.DoesNotContain("/mnt/storage", jbod.Path, StringComparison.Ordinal);
            Assert.True(StorageServerConfigurationBootstrap.HasEnvironmentVariablesSource(configuration));
        }
        /// <summary>Production environment loads Production.json spool and excludes Development sources.</summary>

        [Fact]
        public void Production_LoadsProductionJson_NotDevelopment()
        {
            using var directory = new TempConfigDirectory();
            WriteBaseWithoutSpool(directory);
            directory.WriteJson(
                ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Development),
                """
                {
                  "StorageServer": {
                    "StorageSpool": {
                      "RWCache": { "Path": "C:\\VectorNNTP\\hot", "MaxBytes": 1099511627776 },
                      "ROCache": [ { "Path": "E:\\" } ]
                    }
                  }
                }
                """);
            directory.WriteJson(
                ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Production),
                """
                {
                  "StorageServer": {
                    "StorageSpool": {
                      "RWCache": { "Path": "/var/lib/vectornntp/storage/hot", "MaxBytes": 1099511627776 },
                      "ROCache": [
                        { "Path": "/mnt/storage0" },
                        { "Path": "/mnt/storage1" },
                        { "Path": "/mnt/storage2" },
                        { "Path": "/mnt/storage3" },
                        { "Path": "/mnt/storage4" },
                        { "Path": "/mnt/storage5" },
                        { "Path": "/mnt/storage6" },
                        { "Path": "/mnt/storage7" }
                      ]
                    }
                  }
                }
                """);

            var builder = StorageServerConfigurationBootstrap.CreateConfiguredHostBuilder(
                directory.Path,
                Environments.Production);
            using var host = builder.Build();
            var configuration = host.Services.GetRequiredService<IConfiguration>();
            var spool = StorageServerConfigurationBootstrap.BindStorageSpool(configuration);
            var productionFile = ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Production);

            Assert.Equal(Environments.Production, builder.Environment.EnvironmentName);
            Assert.Contains(
                productionFile,
                StorageServerConfigurationBootstrap.ListJsonConfigurationFileNames(configuration));
            Assert.DoesNotContain(
                StorageServerConfigurationBootstrap.ListJsonConfigurationFileNames(configuration),
                static name => name.Contains("Development", StringComparison.OrdinalIgnoreCase));
            Assert.Equal("/var/lib/vectornntp/storage/hot", spool.RWCache.Path);
            Assert.Equal(8, spool.ROCache.Length);
            Assert.Equal("/mnt/storage0", spool.ROCache[0].Path);
            Assert.Equal("/mnt/storage7", spool.ROCache[7].Path);
        }
        /// <summary>Missing Development overlay leaves hot directory blank and JBOD empty (no invented paths).</summary>

        [Fact]
        public void MissingDevelopmentJson_DoesNotInventSpoolPaths()
        {
            using var directory = new TempConfigDirectory();
            WriteBaseWithoutSpool(directory);

            var builder = StorageServerConfigurationBootstrap.CreateConfiguredHostBuilder(
                directory.Path,
                Environments.Development);
            using var host = builder.Build();
            var configuration = host.Services.GetRequiredService<IConfiguration>();

            Assert.False(
                StorageServerConfigurationBootstrap.EnvironmentJsonFileExists(
                    directory.Path,
                    Environments.Development));
            var spool = StorageServerConfigurationBootstrap.BindStorageSpool(configuration);
            Assert.True(string.IsNullOrWhiteSpace(spool.RWCache.Path));
            Assert.Empty(spool.ROCache);
        }
        /// <summary>Environment variables override Development.json hot directory while retaining JBOD from JSON.</summary>

        [Fact]
        public void EnvironmentVariable_OverridesDevelopmentJson()
        {
            using var directory = new TempConfigDirectory();
            WriteBaseWithoutSpool(directory);
            directory.WriteJson(
                ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Development),
                """
                {
                  "StorageServer": {
                    "StorageSpool": {
                      "RWCache": { "Path": "C:\\VectorNNTP\\hot", "MaxBytes": 1099511627776 },
                      "ROCache": [ { "Path": "E:\\" } ]
                    }
                  }
                }
                """);

            const string overridePath = @"D:\override-hot";
            using var scope = new EnvironmentVariableScope("StorageServer__StorageSpool__RWCache__Path", overridePath);
            var builder = StorageServerConfigurationBootstrap.CreateConfiguredHostBuilder(
                directory.Path,
                Environments.Development);
            using var host = builder.Build();
            var spool = StorageServerConfigurationBootstrap.BindStorageSpool(
                host.Services.GetRequiredService<IConfiguration>());

            Assert.Equal(overridePath, spool.RWCache.Path);
            Assert.Equal(@"E:\", Assert.Single(spool.ROCache).Path);
        }
        /// <summary>Command-line configuration overrides JSON hot directory per Generic Host conventions.</summary>

        [Fact]
        public void CommandLine_OverridesJson_FollowingHostConventions()
        {
            using var directory = new TempConfigDirectory();
            WriteBaseWithoutSpool(directory);
            directory.WriteJson(
                ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Development),
                """
                {
                  "StorageServer": {
                    "StorageSpool": {
                      "RWCache": { "Path": "C:\\VectorNNTP\\hot", "MaxBytes": 1099511627776 },
                      "ROCache": [ { "Path": "E:\\" } ]
                    }
                  }
                }
                """);

            var builder = StorageServerConfigurationBootstrap.CreateConfiguredHostBuilder(
                directory.Path,
                Environments.Development,
                args: ["--StorageServer:StorageSpool:RWCache:Path=C:\\cli-hot"]);
            using var host = builder.Build();
            var configuration = host.Services.GetRequiredService<IConfiguration>();
            var spool = StorageServerConfigurationBootstrap.BindStorageSpool(configuration);

            Assert.True(StorageServerConfigurationBootstrap.HasCommandLineSource(configuration));
            Assert.Equal(@"C:\cli-hot", spool.RWCache.Path);
        }
        /// <summary>Shipped project JSON keeps StorageSpool out of base and enforces Development CopyToPublishDirectory=Never.</summary>

        [Fact]
        public void ShippedProjectFiles_KeepSpoolOutOfBase_AndCopyRules()
        {
            var projectDir = LocateStorageServiceProjectDirectory();
            Assert.True(Directory.Exists(projectDir), projectDir);

            var baseJson = File.ReadAllText(Path.Join(projectDir, "VectorNNTPD.StorageService.json"));
            Assert.DoesNotContain("StorageSpool", baseJson, StringComparison.Ordinal);
            Assert.Contains("\"ArticleDB\"", baseJson, StringComparison.Ordinal);
            Assert.Contains("\"MetadataDb\"", baseJson, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageIndex\"", baseJson, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageSmart\"", baseJson, StringComparison.Ordinal);

            var development = File.ReadAllText(Path.Join(projectDir, "VectorNNTPD.StorageService.Development.json"));
            Assert.Contains("\"StorageSpool\"", development, StringComparison.Ordinal);
            Assert.Contains("\"RWCache\"", development, StringComparison.Ordinal);
            Assert.Contains("\"ROCache\"", development, StringComparison.Ordinal);
            Assert.Contains("C:\\\\VectorNNTP\\\\hot", development, StringComparison.Ordinal);
            Assert.Contains("E:\\\\", development, StringComparison.Ordinal);
            Assert.DoesNotContain("/mnt/storage1", development, StringComparison.Ordinal);
            Assert.DoesNotContain("\"Hot\"", development, StringComparison.Ordinal);
            Assert.DoesNotContain("\"Jbod\"", development, StringComparison.Ordinal);
            Assert.DoesNotContain("ArticleStore", development, StringComparison.Ordinal);
            Assert.DoesNotContain("FlushDestinationBeforePublish", development, StringComparison.Ordinal);
            Assert.DoesNotContain("\"ArticleDB\"", development, StringComparison.Ordinal);
            Assert.DoesNotContain("\"MetadataDb\"", development, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageIndex\"", development, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageSmart\"", development, StringComparison.Ordinal);

            var production = File.ReadAllText(Path.Join(projectDir, "VectorNNTPD.StorageService.Production.json"));
            Assert.Contains("\"StorageSpool\"", production, StringComparison.Ordinal);
            Assert.Contains("\"RWCache\"", production, StringComparison.Ordinal);
            Assert.Contains("\"ROCache\"", production, StringComparison.Ordinal);
            Assert.Contains("/mnt/storage0", production, StringComparison.Ordinal);
            Assert.Contains("/mnt/storage7", production, StringComparison.Ordinal);
            Assert.DoesNotContain("\"Hot\"", production, StringComparison.Ordinal);
            Assert.DoesNotContain("\"Jbod\"", production, StringComparison.Ordinal);
            Assert.DoesNotContain("ArticleStore", production, StringComparison.Ordinal);
            Assert.DoesNotContain("FlushDestinationBeforePublish", production, StringComparison.Ordinal);
            Assert.DoesNotContain("\"ArticleDB\"", production, StringComparison.Ordinal);
            Assert.DoesNotContain("\"MetadataDb\"", production, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageIndex\"", production, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageSmart\"", production, StringComparison.Ordinal);

            var csproj = File.ReadAllText(Path.Join(projectDir, "VectorNNTPD.StorageService.csproj"));
            Assert.Contains("VectorNNTPD.StorageService.Development.json", csproj, StringComparison.Ordinal);
            Assert.Contains("CopyToPublishDirectory>Never", csproj, StringComparison.Ordinal);
            Assert.Contains("VectorNNTPD.StorageService.Production.json", csproj, StringComparison.Ordinal);
        }
        /// <summary>Locates the StorageService project directory by walking parents from the test base directory.</summary>
        /// <returns>Absolute path to <c>src/VectorNNTPD.StorageService</c>.</returns>
        /// <exception cref="InvalidOperationException">Thrown when the project directory is not found.</exception>

        private static string LocateStorageServiceProjectDirectory()
        {
            var dir = new DirectoryInfo(AppContext.BaseDirectory);
            while (dir is not null)
            {
                var candidate = Path.Join(dir.FullName, "src", "VectorNNTPD.StorageService");
                if (File.Exists(Path.Join(candidate, "VectorNNTPD.StorageService.csproj")))
                {
                    return candidate;
                }

                dir = dir.Parent;
            }

            throw new InvalidOperationException("Could not locate VectorNNTPD.StorageService project directory.");
        }
        /// <summary>Writes a primary JSON file with StorageServer identity and no StorageSpool section.</summary>
        /// <param name="directory">Temporary content-root fixture.</param>

        private static void WriteBaseWithoutSpool(TempConfigDirectory directory) =>
            directory.WriteJson(
                ApplicationJsonConfiguration.PrimaryJsonFileName(),
                """
                {
                  "StorageServer": {
                    "ServerId": 1,
                    "BindPortTls": 1191
                  }
                }
                """);
        /// <summary>Builds a configured Storage host for the given content root and environment name.</summary>
        /// <param name="contentRoot">Directory containing application JSON files.</param>
        /// <param name="environmentName">Hosting environment name.</param>
        /// <returns>Built host instance.</returns>

        private static IHost CreateHost(string contentRoot, string environmentName)
        {
            var builder = StorageServerConfigurationBootstrap.CreateConfiguredHostBuilder(
                contentRoot,
                environmentName);
            return builder.Build();
        }
        /// <summary>Disposable temporary content root for bootstrap JSON fixtures.</summary>

        private sealed class TempConfigDirectory : IDisposable
        {
            /// <summary>Creates a unique temporary content-root directory.</summary>
            public TempConfigDirectory()
            {
                Path = System.IO.Path.Join(
                    System.IO.Path.GetTempPath(),
                    "vectornntp-storage-config-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(Path);
            }

            /// <summary>Absolute path of the temporary content root.</summary>
            public string Path { get; }

            /// <summary>Writes a JSON file into the temporary content root.</summary>
            /// <param name="fileName">Relative file name.</param>
            /// <param name="contents">JSON text.</param>
            public void WriteJson(string fileName, string contents) =>
                File.WriteAllText(System.IO.Path.Join(Path, fileName), contents);

            /// <summary>Deletes the temporary directory, ignoring in-use IO failures.</summary>
            public void Dispose()
            {
                try
                {
                    Directory.Delete(Path, recursive: true);
                }
                catch (IOException)
                {
                    // Best-effort I/O cleanup; the failure does not change the outcome.
                }
            }
        }

        /// <summary>Sets an environment variable for the lifetime of the scope and restores the prior value.</summary>
        private sealed class EnvironmentVariableScope : IDisposable
        {
            /// <summary>Environment variable name under scope.</summary>
            private readonly string _name;

            /// <summary>Previous value restored on dispose.</summary>
            private readonly string? _previous;

            /// <summary>Sets <paramref name="name"/> to <paramref name="value"/> and remembers the prior value.</summary>
            /// <param name="name">Environment variable name.</param>
            /// <param name="value">Value to apply for the scope lifetime.</param>
            public EnvironmentVariableScope(string name, string value)
            {
                _name = name;
                _previous = Environment.GetEnvironmentVariable(name);
                Environment.SetEnvironmentVariable(name, value);
            }

            /// <summary>Restores the previous environment variable value.</summary>
            public void Dispose() => Environment.SetEnvironmentVariable(_name, _previous);
        }
    }
}

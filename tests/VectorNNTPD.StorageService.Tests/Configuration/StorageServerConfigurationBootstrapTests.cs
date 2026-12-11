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
                  "StorageSpool": {
                    "Hot": { "Directory": "/var/lib/vectornntp/storage/hot", "MaxBytes": 1099511627776 },
                    "Jbod": [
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
                """);
            directory.WriteJson(
                ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Development),
                """
                {
                  "StorageSpool": {
                    "Hot": { "Directory": "C:\\VectorNNTP\\hot", "MaxBytes": 1099511627776 },
                    "Jbod": [ { "Path": "E:\\" } ]
                  }
                }
                """);

            using var host = CreateHost(directory.Path, Environments.Development);
            var spool = StorageServerConfigurationBootstrap.BindStorageSpool(
                host.Services.GetRequiredService<IConfiguration>());

            Assert.Equal(@"C:\VectorNNTP\hot", spool.Hot.Directory);
            Assert.Equal(8, spool.Jbod.Length);
            Assert.Equal(@"E:\", spool.Jbod[0].Path);
            Assert.Equal("/mnt/storage7", spool.Jbod[7].Path);
        }

        [Fact]
        public void Development_UsesEnvironmentOverlay_NotBaseProductionSpool()
        {
            using var directory = new TempConfigDirectory();
            WriteBaseWithoutSpool(directory);
            directory.WriteJson(
                ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Development),
                """
                {
                  "StorageSpool": {
                    "Hot": { "Directory": "C:\\VectorNNTP\\hot", "MaxBytes": 1099511627776 },
                    "Jbod": [ { "Path": "E:\\" } ],
                    "MonitorInterval": "00:00:05"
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
            Assert.Equal(@"C:\VectorNNTP\hot", spool.Hot.Directory);
            Assert.Equal(1L << 40, spool.Hot.MaxBytes);
            var jbod = Assert.Single(spool.Jbod);
            Assert.Equal(@"E:\", jbod.Path);
            Assert.DoesNotContain("/mnt/storage", jbod.Path, StringComparison.Ordinal);
            Assert.True(StorageServerConfigurationBootstrap.HasEnvironmentVariablesSource(configuration));
        }

        [Fact]
        public void Production_LoadsProductionJson_NotDevelopment()
        {
            using var directory = new TempConfigDirectory();
            WriteBaseWithoutSpool(directory);
            directory.WriteJson(
                ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Development),
                """
                {
                  "StorageSpool": {
                    "Hot": { "Directory": "C:\\VectorNNTP\\hot", "MaxBytes": 1099511627776 },
                    "Jbod": [ { "Path": "E:\\" } ]
                  }
                }
                """);
            directory.WriteJson(
                ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Production),
                """
                {
                  "StorageSpool": {
                    "Hot": { "Directory": "/var/lib/vectornntp/storage/hot", "MaxBytes": 1099511627776 },
                    "Jbod": [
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
            Assert.Equal("/var/lib/vectornntp/storage/hot", spool.Hot.Directory);
            Assert.Equal(8, spool.Jbod.Length);
            Assert.Equal("/mnt/storage0", spool.Jbod[0].Path);
            Assert.Equal("/mnt/storage7", spool.Jbod[7].Path);
        }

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
            Assert.True(string.IsNullOrWhiteSpace(spool.Hot.Directory));
            Assert.Empty(spool.Jbod);
        }

        [Fact]
        public void EnvironmentVariable_OverridesDevelopmentJson()
        {
            using var directory = new TempConfigDirectory();
            WriteBaseWithoutSpool(directory);
            directory.WriteJson(
                ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Development),
                """
                {
                  "StorageSpool": {
                    "Hot": { "Directory": "C:\\VectorNNTP\\hot", "MaxBytes": 1099511627776 },
                    "Jbod": [ { "Path": "E:\\" } ]
                  }
                }
                """);

            const string overridePath = @"D:\override-hot";
            using var scope = new EnvironmentVariableScope("StorageSpool__Hot__Directory", overridePath);
            var builder = StorageServerConfigurationBootstrap.CreateConfiguredHostBuilder(
                directory.Path,
                Environments.Development);
            using var host = builder.Build();
            var spool = StorageServerConfigurationBootstrap.BindStorageSpool(
                host.Services.GetRequiredService<IConfiguration>());

            Assert.Equal(overridePath, spool.Hot.Directory);
            Assert.Equal(@"E:\", Assert.Single(spool.Jbod).Path);
        }

        [Fact]
        public void CommandLine_OverridesJson_FollowingHostConventions()
        {
            using var directory = new TempConfigDirectory();
            WriteBaseWithoutSpool(directory);
            directory.WriteJson(
                ApplicationJsonConfiguration.EnvironmentJsonFileName(Environments.Development),
                """
                {
                  "StorageSpool": {
                    "Hot": { "Directory": "C:\\VectorNNTP\\hot", "MaxBytes": 1099511627776 },
                    "Jbod": [ { "Path": "E:\\" } ]
                  }
                }
                """);

            var builder = StorageServerConfigurationBootstrap.CreateConfiguredHostBuilder(
                directory.Path,
                Environments.Development,
                args: ["--StorageSpool:Hot:Directory=C:\\cli-hot"]);
            using var host = builder.Build();
            var configuration = host.Services.GetRequiredService<IConfiguration>();
            var spool = StorageServerConfigurationBootstrap.BindStorageSpool(configuration);

            Assert.True(StorageServerConfigurationBootstrap.HasCommandLineSource(configuration));
            Assert.Equal(@"C:\cli-hot", spool.Hot.Directory);
        }

        [Fact]
        public void ShippedProjectFiles_KeepSpoolOutOfBase_AndCopyRules()
        {
            var projectDir = LocateStorageServiceProjectDirectory();
            Assert.True(Directory.Exists(projectDir), projectDir);

            var baseJson = File.ReadAllText(Path.Combine(projectDir, "VectorNNTPD.StorageService.json"));
            Assert.DoesNotContain("StorageSpool", baseJson, StringComparison.Ordinal);

            var development = File.ReadAllText(Path.Combine(projectDir, "VectorNNTPD.StorageService.Development.json"));
            Assert.Contains("C:\\\\VectorNNTP\\\\hot", development, StringComparison.Ordinal);
            Assert.Contains("E:\\\\", development, StringComparison.Ordinal);
            Assert.DoesNotContain("/mnt/storage1", development, StringComparison.Ordinal);

            var production = File.ReadAllText(Path.Combine(projectDir, "VectorNNTPD.StorageService.Production.json"));
            Assert.Contains("/mnt/storage0", production, StringComparison.Ordinal);
            Assert.Contains("/mnt/storage7", production, StringComparison.Ordinal);

            var csproj = File.ReadAllText(Path.Combine(projectDir, "VectorNNTPD.StorageService.csproj"));
            Assert.Contains("VectorNNTPD.StorageService.Development.json", csproj, StringComparison.Ordinal);
            Assert.Contains("CopyToPublishDirectory>Never", csproj, StringComparison.Ordinal);
            Assert.Contains("VectorNNTPD.StorageService.Production.json", csproj, StringComparison.Ordinal);
        }

        private static string LocateStorageServiceProjectDirectory()
        {
            var dir = new DirectoryInfo(AppContext.BaseDirectory);
            while (dir is not null)
            {
                var candidate = Path.Combine(dir.FullName, "src", "VectorNNTPD.StorageService");
                if (File.Exists(Path.Combine(candidate, "VectorNNTPD.StorageService.csproj")))
                {
                    return candidate;
                }

                dir = dir.Parent;
            }

            throw new InvalidOperationException("Could not locate VectorNNTPD.StorageService project directory.");
        }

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

        private static IHost CreateHost(string contentRoot, string environmentName)
        {
            var builder = StorageServerConfigurationBootstrap.CreateConfiguredHostBuilder(
                contentRoot,
                environmentName);
            return builder.Build();
        }

        private sealed class TempConfigDirectory : IDisposable
        {
            public TempConfigDirectory()
            {
                Path = System.IO.Path.Combine(
                    System.IO.Path.GetTempPath(),
                    "vectornntp-storage-config-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(Path);
            }

            public string Path { get; }

            public void WriteJson(string fileName, string contents) =>
                File.WriteAllText(System.IO.Path.Combine(Path, fileName), contents);

            public void Dispose()
            {
                try
                {
                    Directory.Delete(Path, recursive: true);
                }
                catch (IOException)
                {
                }
            }
        }

        private sealed class EnvironmentVariableScope : IDisposable
        {
            private readonly string _name;
            private readonly string? _previous;

            public EnvironmentVariableScope(string name, string value)
            {
                _name = name;
                _previous = Environment.GetEnvironmentVariable(name);
                Environment.SetEnvironmentVariable(name, value);
            }

            public void Dispose() => Environment.SetEnvironmentVariable(_name, _previous);
        }
    }
}

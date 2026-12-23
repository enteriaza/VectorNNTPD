using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Hosting;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;
using VectorNNTPD.StorageService.Tests.Fixtures;

namespace VectorNNTPD.StorageService.Tests.Configuration
{
    /// <summary>
    /// Regresses host composition uses StorageServer:DbDir with ArticlesDB + StorageMetadataDB only.
    /// </summary>
    public sealed class StorageDbDirHostCompositionTests
    {
        /// <summary>
        /// Base JSON owns <c>DbDir</c>, <c>ArticleDB</c>, and <c>MetadataDb</c>; Dev/Prod do not
        /// duplicate them or resurrect root-level <c>StorageIndex</c>/<c>StorageSmart</c>.
        /// </summary>
        [Fact]
        public void Base_json_owns_DbDir_ArticleDB_MetadataDb_and_environment_files_do_not_duplicate()
        {
            var root = FindRepoRoot();
            var baseJson = File.ReadAllText(Path.Join(root, "src", "VectorNNTPD.StorageService", "VectorNNTPD.StorageService.json"));
            Assert.Contains("\"DbDir\"", baseJson, StringComparison.Ordinal);
            Assert.Contains("\"ArticleDB\"", baseJson, StringComparison.Ordinal);
            Assert.Contains("\"MetadataDb\"", baseJson, StringComparison.Ordinal);
            Assert.Contains("\"StorageServer\"", baseJson, StringComparison.Ordinal);
            Assert.DoesNotContain("\"Storage\"", baseJson, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageIndex\"", baseJson, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageSmart\"", baseJson, StringComparison.Ordinal);

            var development = File.ReadAllText(Path.Join(root, "src", "VectorNNTPD.StorageService", "VectorNNTPD.StorageService.Development.json"));
            var production = File.ReadAllText(Path.Join(root, "src", "VectorNNTPD.StorageService", "VectorNNTPD.StorageService.Production.json"));
            Assert.DoesNotContain("\"DbDir\"", development, StringComparison.Ordinal);
            Assert.DoesNotContain("\"DbDir\"", production, StringComparison.Ordinal);
            Assert.DoesNotContain("\"ArticleDB\"", development, StringComparison.Ordinal);
            Assert.DoesNotContain("\"ArticleDB\"", production, StringComparison.Ordinal);
            Assert.DoesNotContain("\"MetadataDb\"", development, StringComparison.Ordinal);
            Assert.DoesNotContain("\"MetadataDb\"", production, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageIndex\"", development, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageIndex\"", production, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageSmart\"", development, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageSmart\"", production, StringComparison.Ordinal);
            Assert.DoesNotContain("\"Storage\"", development, StringComparison.Ordinal);
            Assert.DoesNotContain("\"Storage\"", production, StringComparison.Ordinal);
        }

        /// <summary>Host composition binds DbDir and both stores share StorageMetadataDB.</summary>
        [Fact]
        public void Host_composition_shares_StorageMetadataDB_for_smart_and_inventory()
        {
            var dbDir = Path.Join(Path.GetTempPath(), "host-dbdir-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dbDir);
            var smartHistoryJunk = Path.Join(Path.GetTempPath(), "smart-history-" + Guid.NewGuid().ToString("N"));
            var volumeIndexJunk = Path.Join(Path.GetTempPath(), "volume-index-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(smartHistoryJunk);
            Directory.CreateDirectory(volumeIndexJunk);
            File.WriteAllText(Path.Join(smartHistoryJunk, "ignored.json"), "[]");
            File.WriteAllText(Path.Join(volumeIndexJunk, "volumes.json"), "{}");

            try
            {
                var configuration = StorageServerTestOptions.CreateValidConfiguration(new Dictionary<string, string?>
                {
                    ["StorageServer:DbDir"] = dbDir,
                    ["StorageServer:MetadataDb:HistoryDirectory"] = smartHistoryJunk,
                    ["StorageServer:StorageSpool:InventoryDirectory"] = volumeIndexJunk,
                });

                var builder = Host.CreateApplicationBuilder();
                builder.Configuration.AddConfiguration(configuration);
                builder.AddStorageServerHosting();
                using var host = builder.Build();

                var server = host.Services.GetRequiredService<IOptions<StorageServerOptions>>().Value;
                Assert.Equal(dbDir, StorageDatabasePaths.ResolveDbDir(server.DbDir));

                var expectedMetadata = StorageDatabasePaths.StorageMetadataDbPath(dbDir);
                var smart = Assert.IsType<SqliteSmartObservationStore>(
                    host.Services.GetRequiredService<ISmartObservationStore>());
                var volumes = Assert.IsType<SqliteStorageVolumeInventoryStore>(
                    host.Services.GetRequiredService<IStorageVolumeInventoryStore>());
                Assert.Equal(expectedMetadata, smart.DatabasePath, ignoreCase: OperatingSystem.IsWindows());
                Assert.Equal(expectedMetadata, volumes.DatabasePath, ignoreCase: OperatingSystem.IsWindows());

                smart.EnsureReady();
                volumes.Open();
                Assert.True(File.Exists(expectedMetadata));
                Assert.False(File.Exists(Path.Join(dbDir, "SmartDB.sqlite")));
                Assert.False(File.Exists(Path.Join(dbDir, "VolumesDB.sqlite")));
                Assert.True(File.Exists(Path.Join(smartHistoryJunk, "ignored.json")));
                Assert.True(File.Exists(Path.Join(volumeIndexJunk, "volumes.json")));
            }
            finally
            {
                TryDelete(dbDir);
                TryDelete(smartHistoryJunk);
                TryDelete(volumeIndexJunk);
            }
        }

        private static string FindRepoRoot()
        {
            var directory = new DirectoryInfo(AppContext.BaseDirectory);
            while (directory is not null && !File.Exists(Path.Join(directory.FullName, "VectorNNTPD.slnx")))
            {
                directory = directory.Parent;
            }

            Assert.NotNull(directory);
            return directory!.FullName;
        }

        private static void TryDelete(string path)
        {
            try
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, recursive: true);
                }
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }
        }
    }
}

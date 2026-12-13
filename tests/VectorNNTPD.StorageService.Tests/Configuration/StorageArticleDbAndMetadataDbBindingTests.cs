using Microsoft.Extensions.Configuration;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Hosting;
using VectorNNTPD.StorageService.Tests.Fixtures;

namespace VectorNNTPD.StorageService.Tests.Configuration
{
    /// <summary>
    /// Regresses <c>StorageServer:ArticleDB</c> and <c>StorageServer:MetadataDb</c> binding from
    /// base JSON paths (no root-level <c>StorageIndex</c>/<c>StorageSmart</c> fallback).
    /// </summary>
    public sealed class StorageArticleDbAndMetadataDbBindingTests
    {
        /// <summary>Section-name constants match the nested StorageServer paths.</summary>
        [Fact]
        public void Section_names_are_nested_under_StorageServer()
        {
            Assert.Equal("StorageServer:ArticleDB", StorageIndexOptions.SectionName);
            Assert.Equal("StorageServer:MetadataDb", StorageSmartOptions.SectionName);
        }

        /// <summary>Shipped base JSON binds all three ArticleDB settings and four MetadataDb settings.</summary>
        [Fact]
        public void Base_json_binds_ArticleDB_and_MetadataDb_settings()
        {
            var root = FindRepoRoot();
            var basePath = Path.Combine(root, "src", "VectorNNTPD.StorageService", "VectorNNTPD.StorageService.json");
            var configuration = new ConfigurationBuilder()
                .AddJsonFile(basePath, optional: false, reloadOnChange: false)
                .Build();

            var articleDb = configuration.GetSection(StorageIndexOptions.SectionName).Get<StorageIndexOptions>();
            Assert.NotNull(articleDb);
            Assert.True(articleDb!.Enabled);
            Assert.Equal("NORMAL", articleDb.Synchronous);
            Assert.Equal(5_000, articleDb.BusyTimeoutMs);

            var metadataDb = configuration.GetSection(StorageSmartOptions.SectionName).Get<StorageSmartOptions>();
            Assert.NotNull(metadataDb);
            Assert.True(metadataDb!.Enabled);
            Assert.Equal(2, metadataDb.MaxConcurrentCollections);
            Assert.Equal(TimeSpan.FromMinutes(5), metadataDb.MonitoringInterval);
            Assert.Equal(183, metadataDb.ObservationRetentionDays);

            Assert.False(configuration.GetSection("StorageIndex").Exists());
            Assert.False(configuration.GetSection("StorageSmart").Exists());
        }

        /// <summary>Host composition binds nested ArticleDB and MetadataDb options (not old root sections).</summary>
        [Fact]
        public void Host_composition_binds_nested_sections_not_root_legacy_keys()
        {
            var configuration = StorageServerTestOptions.CreateValidConfiguration(new Dictionary<string, string?>
            {
                ["StorageServer:ArticleDB:Enabled"] = "true",
                ["StorageServer:ArticleDB:Synchronous"] = "FULL",
                ["StorageServer:ArticleDB:BusyTimeoutMs"] = "1234",
                ["StorageServer:MetadataDb:Enabled"] = "false",
                ["StorageServer:MetadataDb:MaxConcurrentCollections"] = "3",
                ["StorageServer:MetadataDb:MonitoringInterval"] = "00:10:00",
                ["StorageServer:MetadataDb:ObservationRetentionDays"] = "90",
                // Stale root keys must not win over nested paths (no fallback binding).
                ["StorageIndex:Enabled"] = "false",
                ["StorageIndex:Synchronous"] = "OFF",
                ["StorageIndex:BusyTimeoutMs"] = "1",
                ["StorageSmart:Enabled"] = "true",
                ["StorageSmart:MaxConcurrentCollections"] = "99",
                ["StorageSmart:MonitoringInterval"] = "00:01:00",
                ["StorageSmart:ObservationRetentionDays"] = "1",
            });

            var builder = Host.CreateApplicationBuilder();
            builder.Configuration.AddConfiguration(configuration);
            builder.AddStorageServerHosting();
            using var host = builder.Build();

            var index = host.Services.GetRequiredService<IOptions<StorageIndexOptions>>().Value;
            Assert.True(index.Enabled);
            Assert.Equal("FULL", index.Synchronous);
            Assert.Equal(1_234, index.BusyTimeoutMs);

            var smart = host.Services.GetRequiredService<IOptions<StorageSmartOptions>>().Value;
            Assert.False(smart.Enabled);
            Assert.Equal(3, smart.MaxConcurrentCollections);
            Assert.Equal(TimeSpan.FromMinutes(10), smart.MonitoringInterval);
            Assert.Equal(90, smart.ObservationRetentionDays);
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
    }
}

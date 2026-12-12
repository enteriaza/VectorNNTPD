namespace VectorNNTPD.StorageService.Tests.Configuration
{
    /// <summary>
    /// Guards shipped <c>VectorNNTPD.StorageService.json</c> against resurrected spool keys and missing listener/ACME shell fields.
    /// </summary>
    public sealed class StorageServerJsonStorageRemovalTests
    {
        /// <summary>
        /// Confirms the production JSON omits removed storage/spool keys while retaining Listener, BindPortTls, and AcmeStateDir.
        /// </summary>
        [Fact]
        public void Shipped_configuration_omits_removed_storage_and_keeps_listener_shell()
        {
            var directory = new DirectoryInfo(AppContext.BaseDirectory);
            while (directory is not null && !File.Exists(Path.Join(directory.FullName, "VectorNNTPD.slnx")))
            {
                directory = directory.Parent;
            }

            Assert.NotNull(directory);
            var path = Path.Join(directory!.FullName, "src", "VectorNNTPD.StorageService", "VectorNNTPD.StorageService.json");
            var json = File.ReadAllText(path);
            Assert.DoesNotContain("Journal", json, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("SegmentPools", json, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("SpoolPersistence", json, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("\"DbDir\"", json, StringComparison.Ordinal);
            Assert.Contains("\"ArticleDB\"", json, StringComparison.Ordinal);
            Assert.Contains("\"MetadataDb\"", json, StringComparison.Ordinal);
            Assert.DoesNotContain("SegmentDir", json, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("SegmentPath", json, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("\"Storage\"", json, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageIndex\"", json, StringComparison.Ordinal);
            Assert.DoesNotContain("\"StorageSmart\"", json, StringComparison.Ordinal);
            Assert.Contains("\"StorageServer\"", json, StringComparison.Ordinal);
            Assert.Contains("\"Listener\"", json, StringComparison.Ordinal);
            Assert.Contains("\"BindPortTls\"", json, StringComparison.Ordinal);
            Assert.Contains("\"AcmeStateDir\"", json, StringComparison.Ordinal);
            Assert.DoesNotContain("AcmeDirectoryUrl", json, StringComparison.Ordinal);
            Assert.DoesNotContain("AcmeRenewalThresholdDays", json, StringComparison.Ordinal);
            Assert.DoesNotContain("CloudFlareZoneId", json, StringComparison.Ordinal);
            Assert.DoesNotContain("DnsSuffix", json, StringComparison.Ordinal);
        }
    }
}

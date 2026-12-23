using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Volumes
{
    /// <summary>
    /// Regresses crash-safe inventory persistence: atomic save, no leftover .tmp, and reload fidelity.
    /// </summary>
    public sealed class StorageVolumeInventoryStoreTests
    {
        /// <summary>
        /// Verifies save is atomic and survives reload.
        /// </summary>
        [Fact]
        public void Save_IsAtomic_AndSurvivesReload()
        {
            var dir = Path.Join(Path.GetTempPath(), "vectornntp-inventory-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            try
            {
                var store = new SqliteStorageVolumeInventoryStore(Path.Join(dir, "StorageMetadataDB.sqlite"));
                var document = new StorageVolumeInventoryDocument
                {
                    Version = 1,
                    Volumes =
                    [
                        new StorageVolumeInventoryRecord
                        {
                            VolumeId = "jbod-0003",
                            Generation = 2,
                            ConfiguredPath = "/mnt/storage3",
                            ExpectedWwn = "0x5000c500abc12345",
                            ExpectedSerial = "ZRS12345",
                            ExpectedFilesystemUuid = "f45c-a891",
                            LastOperationalState = nameof(StorageVolumeState.Healthy),
                            History =
                            [
                                new StorageVolumeHistoryEntry
                                {
                                    AtUtc = DateTimeOffset.UtcNow,
                                    Kind = "Provisioned",
                                    Generation = 2,
                                    Detail = "replacement",
                                },
                            ],
                        },
                    ],
                };

                store.Save(document);
                Assert.True(File.Exists(store.InventoryFilePath));
                Assert.Empty(Directory.GetFiles(dir, "*.tmp"));

                var loaded = store.Load();
                Assert.Single(loaded.Volumes);
                Assert.Equal("jbod-0003", loaded.Volumes[0].VolumeId);
                Assert.Equal(2, loaded.Volumes[0].Generation);
                Assert.Equal("0x5000c500abc12345", loaded.Volumes[0].ExpectedWwn);
            }
            finally
            {
                try
                {
                    Directory.Delete(dir, recursive: true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }
    }
}

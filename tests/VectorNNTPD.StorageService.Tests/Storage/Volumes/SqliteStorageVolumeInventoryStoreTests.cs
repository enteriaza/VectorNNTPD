using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Volumes
{
    /// <summary>Regresses StorageMetadataDB inventory identity, restart, and concurrent safety.</summary>
    public sealed class SqliteStorageVolumeInventoryStoreTests
    {
        /// <summary>Multiple volumes persist in one database and survive restart.</summary>
        [Fact]
        public async Task Multiple_volumes_persist_and_survive_restart()
        {
            var path = TempDbPath();
            try
            {
                await using (var store = new SqliteStorageVolumeInventoryStore(path))
                {
                    store.Save(new StorageVolumeInventoryDocument
                    {
                        Volumes =
                        [
                            Record("jbod-0000", "/mnt/a", 1),
                            Record("jbod-0001", "/mnt/b", 3),
                        ],
                    });
                }

                await using var reopened = new SqliteStorageVolumeInventoryStore(path);
                var loaded = reopened.Load();
                Assert.Equal(2, loaded.Volumes.Count);
                Assert.Contains(loaded.Volumes, v => v.VolumeId == "jbod-0000" && v.Generation == 1);
                Assert.Contains(loaded.Volumes, v => v.VolumeId == "jbod-0001" && v.Generation == 3);
            }
            finally
            {
                TryDeleteParent(path);
            }
        }

        /// <summary>Updates preserve stable VolumeId when configured path changes.</summary>
        [Fact]
        public async Task Updates_preserve_stable_volume_identity()
        {
            var path = TempDbPath();
            try
            {
                await using var store = new SqliteStorageVolumeInventoryStore(path);
                store.Save(new StorageVolumeInventoryDocument
                {
                    Volumes = [Record("jbod-0000", "E:\\", 1)],
                });
                store.Save(new StorageVolumeInventoryDocument
                {
                    Volumes = [Record("jbod-0000", "F:\\", 1)],
                });
                var loaded = store.Load();
                Assert.Single(loaded.Volumes);
                Assert.Equal("jbod-0000", loaded.Volumes[0].VolumeId);
                Assert.Equal("F:\\", loaded.Volumes[0].ConfiguredPath);
            }
            finally
            {
                TryDeleteParent(path);
            }
        }

        /// <summary>
        /// Saving an inventory that still contains a temporarily unavailable volume does not delete it.
        /// </summary>
        [Fact]
        public async Task Temporary_unavailability_does_not_delete_inventory_row()
        {
            var path = TempDbPath();
            try
            {
                await using var store = new SqliteStorageVolumeInventoryStore(path);
                store.Save(new StorageVolumeInventoryDocument
                {
                    Volumes =
                    [
                        Record("jbod-0000", "/mnt/a", 1, nameof(StorageVolumeState.Healthy)),
                        Record("jbod-0001", "/mnt/b", 1, nameof(StorageVolumeState.Missing)),
                    ],
                });
                var loaded = store.Load();
                Assert.Equal(2, loaded.Volumes.Count);
                Assert.Equal(nameof(StorageVolumeState.Missing), loaded.Volumes.Single(v => v.VolumeId == "jbod-0001").LastOperationalState);
            }
            finally
            {
                TryDeleteParent(path);
            }
        }

        /// <summary>Concurrent saves do not corrupt inventory.</summary>
        [Fact]
        public async Task Concurrent_saves_do_not_corrupt_inventory()
        {
            var path = TempDbPath();
            try
            {
                await using var store = new SqliteStorageVolumeInventoryStore(path);
                store.Save(new StorageVolumeInventoryDocument { Volumes = [Record("jbod-0000", "/mnt/a", 1)] });

                var tasks = Enumerable.Range(0, 20).Select(i => Task.Run(() =>
                {
                    store.Save(new StorageVolumeInventoryDocument
                    {
                        Volumes = [Record("jbod-0000", "/mnt/a", generation: 1 + (i % 3))],
                    });
                })).ToArray();
                await Task.WhenAll(tasks);

                var loaded = store.Load();
                Assert.Single(loaded.Volumes);
                Assert.Equal("jbod-0000", loaded.Volumes[0].VolumeId);
                Assert.InRange(loaded.Volumes[0].Generation, 1, 3);
            }
            finally
            {
                TryDeleteParent(path);
            }
        }

        private static StorageVolumeInventoryRecord Record(
            string volumeId,
            string path,
            int generation,
            string state = nameof(StorageVolumeState.Healthy)) =>
            new()
            {
                VolumeId = volumeId,
                ConfiguredPath = path,
                Generation = generation,
                LastOperationalState = state,
                ProvisioningState = "Configured",
            };

        private static string TempDbPath()
        {
            var dir = Path.Join(Path.GetTempPath(), "volumesdb-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            return Path.Join(dir, "StorageMetadataDB.sqlite");
        }

        private static void TryDeleteParent(string dbPath)
        {
            try
            {
                var dir = Path.GetDirectoryName(dbPath);
                if (!string.IsNullOrWhiteSpace(dir) && Directory.Exists(dir))
                {
                    Directory.Delete(dir, recursive: true);
                }
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }
        }
    }
}

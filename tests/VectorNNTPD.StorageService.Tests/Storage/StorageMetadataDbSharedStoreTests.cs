using Microsoft.Extensions.Time.Testing;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage
{
    /// <summary>Regresses SMART and volume inventory sharing one StorageMetadataDB file.</summary>
    public sealed class StorageMetadataDbSharedStoreTests
    {
        /// <summary>Both stores use the same physical database and preserve data across restart.</summary>
        [Fact]
        public async Task Smart_and_inventory_share_database_and_survive_restart()
        {
            var path = TempMetadataPath();
            try
            {
                await using (var smart = new SqliteSmartObservationStore(path, TimeSpan.FromDays(183)))
                await using (var inventory = new SqliteStorageVolumeInventoryStore(path))
                {
                    Assert.Equal(smart.DatabasePath, inventory.DatabasePath);
                    inventory.Save(new StorageVolumeInventoryDocument
                    {
                        Volumes =
                        [
                            new StorageVolumeInventoryRecord
                            {
                                VolumeId = "jbod-0000",
                                ConfiguredPath = "/mnt/a",
                                Generation = 2,
                                LastOperationalState = nameof(StorageVolumeState.Healthy),
                            },
                        ],
                    });
                    smart.Append(new SmartObservation
                    {
                        DeviceKey = "serial:shared",
                        VolumeId = "jbod-0000",
                        AtUtc = DateTimeOffset.UtcNow,
                        CollectionStatus = SmartCollectionStatus.Succeeded,
                        Health = SmartHealthState.Healthy,
                    });
                }

                await using var smart2 = new SqliteSmartObservationStore(path, TimeSpan.FromDays(183));
                await using var inventory2 = new SqliteStorageVolumeInventoryStore(path);
                Assert.Equal(SmartHealthState.Healthy, smart2.GetLatestSuccessful("serial:shared")!.Health);
                Assert.Equal("jbod-0000", Assert.Single(inventory2.Load().Volumes).VolumeId);
            }
            finally
            {
                TryDeleteParent(path);
            }
        }

        /// <summary>Concurrent SMART appends and inventory saves do not corrupt either domain.</summary>
        [Fact]
        public async Task Concurrent_smart_and_inventory_operations_do_not_corrupt()
        {
            var path = TempMetadataPath();
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-06-01T00:00:00Z"));
            try
            {
                await using var smart = new SqliteSmartObservationStore(path, TimeSpan.FromDays(183), clock);
                await using var inventory = new SqliteStorageVolumeInventoryStore(path);
                inventory.Open();
                smart.EnsureReady();

                var tasks = new List<Task>();
                for (var i = 0; i < 20; i++)
                {
                    var n = i;
                    tasks.Add(Task.Run(() =>
                    {
                        smart.Append(new SmartObservation
                        {
                            DeviceKey = "serial:c",
                            VolumeId = "jbod-0000",
                            AtUtc = clock.GetUtcNow().AddSeconds(n),
                            CollectionStatus = SmartCollectionStatus.Succeeded,
                            Health = SmartHealthState.Healthy,
                        });
                    }));
                    tasks.Add(Task.Run(() =>
                    {
                        inventory.Save(new StorageVolumeInventoryDocument
                        {
                            Volumes =
                            [
                                new StorageVolumeInventoryRecord
                                {
                                    VolumeId = "jbod-0000",
                                    ConfiguredPath = "/mnt/a",
                                    Generation = 1 + (n % 3),
                                    LastOperationalState = nameof(StorageVolumeState.Healthy),
                                },
                            ],
                        });
                    }));
                }

                await Task.WhenAll(tasks);
                Assert.True(smart.GetHistory("serial:c").Count >= 1);
                Assert.Single(inventory.Load().Volumes);
            }
            finally
            {
                TryDeleteParent(path);
            }
        }

        /// <summary>Concurrent Open/EnsureReady initializes the shared schema safely.</summary>
        [Fact]
        public async Task Concurrent_schema_initialization_is_safe()
        {
            var path = TempMetadataPath();
            try
            {
                var smart = new SqliteSmartObservationStore(path, TimeSpan.FromDays(183));
                var inventory = new SqliteStorageVolumeInventoryStore(path);
                await Task.WhenAll(
                    Task.Run(smart.EnsureReady),
                    Task.Run(inventory.Open),
                    Task.Run(smart.EnsureReady),
                    Task.Run(inventory.Open));
                Assert.True(File.Exists(path));
                await smart.DisposeAsync();
                await inventory.DisposeAsync();
            }
            finally
            {
                TryDeleteParent(path);
            }
        }

        private static string TempMetadataPath()
        {
            var dir = Path.Join(Path.GetTempPath(), "metadata-db-" + Guid.NewGuid().ToString("N"));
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

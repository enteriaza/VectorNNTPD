using Microsoft.Extensions.Time.Testing;
using VectorNNTPD.StorageService.Storage.Smart;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    /// <summary>Regresses StorageMetadataDB SMART multi-volume history, retention, and restart durability.</summary>
    public sealed class SqliteSmartObservationStoreTests
    {
        /// <summary>Multiple volumes record and query independently by time range.</summary>
        [Fact]
        public async Task Multiple_volumes_query_independently_by_time_range()
        {
            var path = TempDbPath();
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-06-01T12:00:00Z"));
            try
            {
                await using var store = new SqliteSmartObservationStore(path, TimeSpan.FromDays(183), clock);
                var t0 = clock.GetUtcNow().AddHours(-3);
                store.Append(Obs("dev-a", "jbod-0000", t0, SmartHealthState.Healthy));
                store.Append(Obs("dev-b", "jbod-0001", t0.AddHours(1), SmartHealthState.Warning));
                store.Append(Obs("dev-a", "jbod-0000", t0.AddHours(2), SmartHealthState.Healthy));

                Assert.Equal(2, store.GetHistory("dev-a").Count);
                Assert.All(store.GetHistory("dev-a"), o => Assert.Equal("jbod-0000", o.VolumeId));

                var volume0 = store.GetHistoryByVolume("jbod-0000", t0, t0.AddDays(1));
                Assert.Equal(2, volume0.Count);
                Assert.All(volume0, o => Assert.Equal("jbod-0000", o.VolumeId));

                var volume1 = store.GetHistoryByVolume("jbod-0001", t0, t0.AddDays(1));
                Assert.Single(volume1);
                Assert.Equal(SmartHealthState.Warning, volume1[0].Health);
            }
            finally
            {
                TryDeleteParent(path);
            }
        }

        /// <summary>One volume's retention cleanup cannot remove another volume's history.</summary>
        [Fact]
        public async Task Retention_cleanup_is_independent_per_volume()
        {
            var path = TempDbPath();
            var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-07-01T00:00:00Z"));
            try
            {
                await using var store = new SqliteSmartObservationStore(path, TimeSpan.FromDays(183), clock);
                // Old volume-0 row self-expires on append; volume-1 stays within the window so
                // volume-0 cleanup cannot remove it.
                store.Append(Obs("dev-a", "jbod-0000", clock.GetUtcNow().AddDays(-200), SmartHealthState.Healthy));
                store.Append(Obs("dev-b", "jbod-0001", clock.GetUtcNow().AddDays(-10), SmartHealthState.Warning));
                store.Append(Obs("dev-a", "jbod-0000", clock.GetUtcNow(), SmartHealthState.Healthy));

                Assert.Single(store.GetHistory("dev-a"));
                Assert.Single(store.GetHistory("dev-b"));
                Assert.Equal(SmartHealthState.Warning, store.GetLatestSuccessful("dev-b")!.Health);
                Assert.Empty(store.GetHistoryByVolume("jbod-0000", clock.GetUtcNow().AddDays(-250), clock.GetUtcNow().AddDays(-190)));
            }
            finally
            {
                TryDeleteParent(path);
            }
        }

        /// <summary>Failed SMART collection is retained and is not treated as healthy success.</summary>
        [Fact]
        public async Task Failed_collection_is_not_healthy_observation()
        {
            var path = TempDbPath();
            try
            {
                await using var store = new SqliteSmartObservationStore(path, TimeSpan.FromDays(183));
                store.Append(new SmartObservation
                {
                    DeviceKey = "dev-x",
                    VolumeId = "jbod-0000",
                    AtUtc = DateTimeOffset.UtcNow,
                    CollectionStatus = SmartCollectionStatus.Timeout,
                    Health = null,
                    Reasons = ["timeout"],
                });
                Assert.Null(store.GetLatestSuccessful("dev-x"));
                Assert.Equal(SmartCollectionStatus.Timeout, store.GetHistory("dev-x")[0].CollectionStatus);
            }
            finally
            {
                TryDeleteParent(path);
            }
        }

        /// <summary>Restart restores prior observations from StorageMetadataDB.</summary>
        [Fact]
        public async Task Restart_preserves_observations()
        {
            var path = TempDbPath();
            try
            {
                await using (var store = new SqliteSmartObservationStore(path, TimeSpan.FromDays(183)))
                {
                    store.Append(Obs("dev-r", "jbod-0002", DateTimeOffset.UtcNow, SmartHealthState.Critical));
                }

                await using var reopened = new SqliteSmartObservationStore(path, TimeSpan.FromDays(183));
                Assert.Equal(SmartHealthState.Critical, reopened.GetLatestSuccessful("dev-r")!.Health);
            }
            finally
            {
                TryDeleteParent(path);
            }
        }

        private static SmartObservation Obs(
            string deviceKey,
            string volumeId,
            DateTimeOffset atUtc,
            SmartHealthState health) =>
            new()
            {
                DeviceKey = deviceKey,
                VolumeId = volumeId,
                AtUtc = atUtc,
                CollectionStatus = SmartCollectionStatus.Succeeded,
                Health = health,
            };

        private static string TempDbPath()
        {
            var dir = Path.Join(Path.GetTempPath(), "smartdb-" + Guid.NewGuid().ToString("N"));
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

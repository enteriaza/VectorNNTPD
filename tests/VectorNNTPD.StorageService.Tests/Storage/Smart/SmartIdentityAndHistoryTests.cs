using Microsoft.Extensions.Time.Testing;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    /// <summary>
    /// Regresses durable SMART device identity correlation and observation history.
    /// </summary>
    public sealed class SmartIdentityAndHistoryTests
    {
        /// <summary>
        /// Verifies history key stable across device path change when serial present.
        /// </summary>
        [Fact]
        public void HistoryKey_StableAcrossDevicePathChange_WhenSerialPresent()
        {
            var a = new SmartDeviceIdentity(
                "serial:abc123",
                null,
                "abc123",
                "model",
                null,
                "/dev/sda",
                SmartDeviceProtocol.Ata);
            var b = a with { DevicePath = "/dev/sdb" };
            Assert.Equal(
                SmartPhysicalIdentity.ResolveHistoryKey(a, "jbod-0000", 1),
                SmartPhysicalIdentity.ResolveHistoryKey(b, "jbod-0000", 1));
        }
        /// <summary>
        /// Verifies path only does not claim durable identity.
        /// </summary>
        [Fact]
        public void PathOnly_DoesNotClaimDurableIdentity()
        {
            var identity = new SmartDeviceIdentity(
                null,
                null,
                null,
                "SomeModel",
                null,
                "/dev/sda",
                SmartDeviceProtocol.Ata);
            Assert.Equal(SmartIdentityConfidence.Unavailable, SmartPhysicalIdentity.Classify(identity));
            var key = SmartPhysicalIdentity.ResolveHistoryKey(identity, "jbod-0000", 2);
            Assert.StartsWith("ephemeral:vol:jbod-0000:g2:", key, StringComparison.Ordinal);
            Assert.DoesNotContain("SomeModel", key, StringComparison.Ordinal);
        }
        /// <summary>
        /// Verifies duplicate serial isolated as ambiguous.
        /// </summary>
        [Fact]
        public void DuplicateSerial_IsolatedAsAmbiguous()
        {
            var first = new SmartDevice(
                new SmartDeviceIdentity("serial:dup", null, "dup", "m", null, "/dev/sda", SmartDeviceProtocol.Ata),
                true,
                "jbod-0000",
                1);
            var second = new SmartDevice(
                new SmartDeviceIdentity("serial:dup", null, "dup", "m", null, "/dev/sdb", SmartDeviceProtocol.Ata),
                true,
                "jbod-0001",
                1);
            var isolated = SmartPhysicalIdentity.IsolateDuplicateIdentities([first, second]);
            Assert.All(isolated, d => Assert.Equal(SmartIdentityConfidence.Ambiguous, d.Identity.Confidence));
            var keyA = SmartPhysicalIdentity.ResolveHistoryKey(isolated[0].Identity, isolated[0].CorrelatedVolumeId, 1);
            var keyB = SmartPhysicalIdentity.ResolveHistoryKey(isolated[1].Identity, isolated[1].CorrelatedVolumeId, 1);
            Assert.NotEqual(keyA, keyB);
            Assert.StartsWith("ambiguous:", keyA, StringComparison.Ordinal);
        }
        /// <summary>
        /// Verifies epoch invalid when generation increments.
        /// </summary>
        [Fact]
        public void EpochInvalid_WhenGenerationIncrements()
        {
            var runtime = CreateRuntime("jbod-0000");
            runtime.BumpGeneration(2, runtime.ConfiguredPath);
            Assert.False(SmartPhysicalIdentity.IsEpochStillValid(runtime, 1, "serial:a", "jbod-0000"));
        }
        /// <summary>
        /// Verifies epoch invalid when durable key replaced.
        /// </summary>
        [Fact]
        public void EpochInvalid_WhenDurableKeyReplaced()
        {
            var runtime = CreateRuntime("jbod-0000");
            runtime.UpdateDiscovery(
                new PhysicalDeviceIdentity(
                    PhysicalIdentityAvailability.Available,
                    null,
                    "disk-b",
                    "model",
                    "/dev/sdb",
                    null),
                null,
                null,
                DateTimeOffset.UtcNow);
            Assert.False(SmartPhysicalIdentity.IsEpochStillValid(runtime, 1, "serial:disk-a", "jbod-0000"));
            Assert.True(SmartPhysicalIdentity.IsEpochStillValid(runtime, 1, "serial:disk-b", "jbod-0000"));
        }
        /// <summary>
        /// Verifies observation store generation filter ignores predecessor.
        /// </summary>
        [Fact]
        public void ObservationStore_GenerationFilter_IgnoresPredecessor()
        {
            var dir = Path.Join(Path.GetTempPath(), "smart-id-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            try
            {
                var store = new SqliteSmartObservationStore(Path.Join(dir, "StorageMetadataDB.sqlite"), TimeSpan.FromDays(183));
                store.Append(new SmartObservation
                {
                    DeviceKey = "serial:x",
                    AtUtc = DateTimeOffset.UtcNow,
                    CollectionStatus = SmartCollectionStatus.Succeeded,
                    Health = SmartHealthState.Critical,
                    VolumeId = "jbod-0000",
                    Generation = 1,
                    ConditionCategory = SmartConditionCategory.MediaReliability,
                });
                store.Append(new SmartObservation
                {
                    DeviceKey = "serial:x",
                    AtUtc = DateTimeOffset.UtcNow,
                    CollectionStatus = SmartCollectionStatus.Succeeded,
                    Health = SmartHealthState.Healthy,
                    VolumeId = "jbod-0000",
                    Generation = 2,
                });

                var forGen2 = store.GetLatestSuccessful("serial:x", "jbod-0000", 2);
                Assert.Equal(SmartHealthState.Healthy, forGen2!.Health);
                Assert.Equal(2, forGen2.Generation);

                // Predecessor generation history remains readable on the same durable key file.
                var history = store.GetHistory("serial:x");
                Assert.Contains(history, o => o.Generation == 1 && o.Health == SmartHealthState.Critical);
            }
            finally
            {
                try
                {
                    Directory.Delete(dir, true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }
        /// <summary>
        /// Verifies failed collections are retained and never surface as the latest successful health.
        /// </summary>
        [Fact]
        public async Task ObservationStore_FailedCollection_IsNotLatestSuccessful()
        {
            var dir = Path.Join(Path.GetTempPath(), "smart-fail-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            try
            {
                var path = Path.Join(dir, "StorageMetadataDB.sqlite");
                await using (var store = new SqliteSmartObservationStore(path, TimeSpan.FromDays(183)))
                {
                    store.Append(new SmartObservation
                    {
                        DeviceKey = "serial:c",
                        AtUtc = DateTimeOffset.UtcNow.AddMinutes(-1),
                        CollectionStatus = SmartCollectionStatus.Succeeded,
                        Health = SmartHealthState.Healthy,
                    });
                    store.Append(new SmartObservation
                    {
                        DeviceKey = "serial:c",
                        AtUtc = DateTimeOffset.UtcNow,
                        CollectionStatus = SmartCollectionStatus.TransportError,
                        Health = null,
                        Reasons = ["transport failed"],
                    });

                    Assert.Equal(SmartHealthState.Healthy, store.GetLatestSuccessful("serial:c")!.Health);
                    Assert.Equal(2, store.GetHistory("serial:c").Count);
                    Assert.Equal(SmartCollectionStatus.TransportError, store.GetHistory("serial:c")[^1].CollectionStatus);
                }

                await using var reopened = new SqliteSmartObservationStore(path, TimeSpan.FromDays(183));
                Assert.Equal(SmartHealthState.Healthy, reopened.GetLatestSuccessful("serial:c")!.Health);
                Assert.Equal(2, reopened.GetHistory("serial:c").Count);
            }
            finally
            {
                try
                {
                    Directory.Delete(dir, true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }

        /// <summary>
        /// Verifies six-month retention is enforced independently per volume bucket.
        /// </summary>
        [Fact]
        public void ObservationStore_Retention_IsIndependentPerVolume()
        {
            var dir = Path.Join(Path.GetTempPath(), "smart-ret-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            try
            {
                var clock = new FakeTimeProvider(DateTimeOffset.Parse("2026-06-01T00:00:00Z"));
                var store = new SqliteSmartObservationStore(
                    Path.Join(dir, "StorageMetadataDB.sqlite"),
                    TimeSpan.FromDays(183),
                    clock);

                store.Append(new SmartObservation
                {
                    DeviceKey = "serial:a",
                    VolumeId = "jbod-0000",
                    AtUtc = clock.GetUtcNow().AddDays(-200),
                    CollectionStatus = SmartCollectionStatus.Succeeded,
                    Health = SmartHealthState.Healthy,
                });
                store.Append(new SmartObservation
                {
                    DeviceKey = "serial:b",
                    VolumeId = "jbod-0001",
                    AtUtc = clock.GetUtcNow().AddDays(-10),
                    CollectionStatus = SmartCollectionStatus.Succeeded,
                    Health = SmartHealthState.Warning,
                });
                store.Append(new SmartObservation
                {
                    DeviceKey = "serial:a",
                    VolumeId = "jbod-0000",
                    AtUtc = clock.GetUtcNow(),
                    CollectionStatus = SmartCollectionStatus.Succeeded,
                    Health = SmartHealthState.Healthy,
                });

                Assert.Single(store.GetHistory("serial:a"));
                Assert.Single(store.GetHistory("serial:b"));
                Assert.Equal(SmartHealthState.Warning, store.GetLatestSuccessful("serial:b")!.Health);
            }
            finally
            {
                try
                {
                    Directory.Delete(dir, true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }

        /// <summary>
        /// Supports CreateRuntime for the surrounding StorageService test.
        /// </summary>
        /// <param name="volumeId">Configured JBOD volume id.</param>
        private static StorageVolumeRuntime CreateRuntime(string volumeId)
        {
            var record = new StorageVolumeInventoryRecord
            {
                VolumeId = volumeId,
                Generation = 1,
                ConfiguredPath = @"Z:\",
                LastOperationalState = "Discovering",
            };
            var runtime = new StorageVolumeRuntime(record, DateTimeOffset.UtcNow);
            runtime.UpdateDiscovery(
                new PhysicalDeviceIdentity(
                    PhysicalIdentityAvailability.Available,
                    null,
                    "disk-a",
                    "model",
                    "/dev/sda",
                    null),
                null,
                null,
                DateTimeOffset.UtcNow);
            return runtime;
        }
    }
}

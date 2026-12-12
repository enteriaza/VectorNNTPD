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
            var dir = Path.Combine(Path.GetTempPath(), "smart-id-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            try
            {
                var store = new FileSmartObservationStore(dir, retention: 16);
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
                catch (Exception)
                {
                }
            }
        }
        /// <summary>
        /// Verifies observation store corrupt history does not become healthy baseline.
        /// </summary>
        [Fact]
        public void ObservationStore_CorruptHistory_DoesNotBecomeHealthyBaseline()
        {
            var dir = Path.Combine(Path.GetTempPath(), "smart-corrupt-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            try
            {
                var store = new FileSmartObservationStore(dir, retention: 8);
                // Force a file path by appending once, then overwrite with garbage.
                store.Append(new SmartObservation
                {
                    DeviceKey = "serial:c",
                    AtUtc = DateTimeOffset.UtcNow,
                    CollectionStatus = SmartCollectionStatus.Succeeded,
                    Health = SmartHealthState.Healthy,
                });
                var files = Directory.GetFiles(dir, "*.json");
                Assert.NotEmpty(files);
                File.WriteAllText(files[0], "{not-json");

                var reopened = new FileSmartObservationStore(dir, retention: 8);
                Assert.Null(reopened.GetLatestSuccessful("serial:c"));
            }
            finally
            {
                try
                {
                    Directory.Delete(dir, true);
                }
                catch (Exception)
                {
                }
            }
        }
        /// <summary>
        /// Verifies observation store retention bound.
        /// </summary>
        [Fact]
        public void ObservationStore_RetentionBound()
        {
            var dir = Path.Combine(Path.GetTempPath(), "smart-ret-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            try
            {
                var store = new FileSmartObservationStore(dir, retention: 3);
                for (var i = 0; i < 10; i++)
                {
                    store.Append(new SmartObservation
                    {
                        DeviceKey = "serial:r",
                        AtUtc = DateTimeOffset.UtcNow.AddMinutes(i),
                        CollectionStatus = SmartCollectionStatus.Succeeded,
                        Health = SmartHealthState.Healthy,
                    });
                }

                Assert.Equal(3, store.GetHistory("serial:r").Count);
            }
            finally
            {
                try
                {
                    Directory.Delete(dir, true);
                }
                catch (Exception)
                {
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

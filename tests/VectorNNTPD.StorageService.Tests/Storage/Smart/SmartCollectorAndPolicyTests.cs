using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    public sealed class SmartCollectorAndPolicyTests
    {
        [Fact]
        public async Task Collector_UsesTransport_AndEvaluates()
        {
            var data = new byte[512];
            WriteAttr(data, 0, 5, 0);
            AtaSmartParser.SealChecksum(data);
            var transport = new ScriptedTransport
            {
                Data = new SmartTransportResponse(SmartCollectionStatus.Succeeded, data, null),
                Thresholds = new SmartTransportResponse(SmartCollectionStatus.Succeeded, SealEmpty(), null),
                ReturnStatus = new SmartAtaReturnStatusResponse(SmartCollectionStatus.Succeeded, 0x4F, 0xC2, null),
            };
            var collector = new SmartDeviceCollector(transport, new SmartHealthEvaluator(Options.Create(new StorageSmartOptions())));
            var device = new SmartDevice(
                new SmartDeviceIdentity("serial:abc", null, "abc", "model", null, @"\\.\PhysicalDrive0", SmartDeviceProtocol.Ata),
                true,
                "jbod-0000",
                1);

            var result = await collector.CollectAsync(device, null, TimeSpan.FromSeconds(5), CancellationToken.None);
            Assert.Equal(SmartCollectionStatus.Succeeded, result.Status);
            Assert.NotNull(result.Snapshot);
            Assert.Equal(SmartHealthState.Healthy, result.Snapshot!.Health);
        }

        [Fact]
        public async Task Collector_PermissionDenied_DoesNotInventHealthy()
        {
            var transport = new ScriptedTransport
            {
                Data = new SmartTransportResponse(SmartCollectionStatus.PermissionDenied, [], "EACCES"),
            };
            var collector = new SmartDeviceCollector(transport, new SmartHealthEvaluator(Options.Create(new StorageSmartOptions())));
            var device = new SmartDevice(
                new SmartDeviceIdentity(null, null, null, null, null, "/dev/sda", SmartDeviceProtocol.Ata),
                true,
                null,
                null);
            var result = await collector.CollectAsync(device, null, TimeSpan.FromSeconds(1), CancellationToken.None);
            Assert.Equal(SmartCollectionStatus.PermissionDenied, result.Status);
            Assert.Null(result.Snapshot);
        }

        [Fact]
        public void Policy_MediaCritical_FailsVolume_AndExcludesCapacity()
        {
            var inventory = Path.Combine(Path.GetTempPath(), "smart-pol-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(inventory);
            try
            {
                var spool = Options.Create(new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = Path.Combine(inventory, "hot"), MaxBytes = 100 },
                    Jbod = [new StorageJbodSpoolOptions { Path = @"Z:\", VolumeId = "jbod-0000" }],
                    InventoryDirectory = inventory,
                });
                var registry = new StorageVolumeRegistry(spool, new FileStorageVolumeInventoryStore(inventory));
                registry.InitializeFromConfiguration(spool.Value, DateTimeOffset.UtcNow);
                var volumeId = new StorageVolumeId("jbod-0000");
                Assert.True(registry.Transition(volumeId, StorageVolumeState.Discovering, DateTimeOffset.UtcNow));
                Assert.True(registry.Transition(volumeId, StorageVolumeState.Present, DateTimeOffset.UtcNow));
                Assert.True(registry.Transition(volumeId, StorageVolumeState.Validating, DateTimeOffset.UtcNow));
                Assert.True(registry.Transition(volumeId, StorageVolumeState.Healthy, DateTimeOffset.UtcNow));

                var policy = new SmartVolumeHealthPolicy(registry, Options.Create(new StorageSmartOptions()));
                var snap = new SmartHealthSnapshot
                {
                    Health = SmartHealthState.Critical,
                    Protocol = SmartDeviceProtocol.Ata,
                    CollectedAtUtc = DateTimeOffset.UtcNow,
                    ConditionCategory = SmartConditionCategory.MediaReliability,
                    MediaFailureConfirmed = true,
                    Reasons = ["test-critical"],
                };
                Assert.True(policy.TryApply("jbod-0000", 1, snap, DateTimeOffset.UtcNow));
                Assert.Equal(StorageVolumeState.Failed, registry.GetRequired(volumeId).State);
                Assert.False(registry.GetCapacityStatuses()[0].IncludedInAggregate);
            }
            finally
            {
                try
                {
                    Directory.Delete(inventory, true);
                }
                catch (Exception)
                {
                }
            }
        }

        [Fact]
        public void ObservationStore_RetainsLastSuccessful_OnFailure()
        {
            var dir = Path.Combine(Path.GetTempPath(), "smart-hist-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            try
            {
                var store = new FileSmartObservationStore(dir, retention: 8);
                store.Append(new SmartObservation
                {
                    DeviceKey = "serial:x",
                    AtUtc = DateTimeOffset.UtcNow,
                    CollectionStatus = SmartCollectionStatus.Succeeded,
                    Health = SmartHealthState.Healthy,
                });
                store.Append(new SmartObservation
                {
                    DeviceKey = "serial:x",
                    AtUtc = DateTimeOffset.UtcNow,
                    CollectionStatus = SmartCollectionStatus.Timeout,
                    Health = null,
                    Stale = true,
                });
                var latest = store.GetLatestSuccessful("serial:x");
                Assert.NotNull(latest);
                Assert.Equal(SmartHealthState.Healthy, latest!.Health);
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

        [Fact]
        public void Replacement_GenerationMismatch_DoesNotApplySmart()
        {
            var inventory = Path.Combine(Path.GetTempPath(), "smart-gen-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(inventory);
            try
            {
                var spool = Options.Create(new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = Path.Combine(inventory, "hot"), MaxBytes = 100 },
                    Jbod = [new StorageJbodSpoolOptions { Path = @"Y:\", VolumeId = "jbod-0001" }],
                    InventoryDirectory = inventory,
                });
                var registry = new StorageVolumeRegistry(spool, new FileStorageVolumeInventoryStore(inventory));
                registry.InitializeFromConfiguration(spool.Value, DateTimeOffset.UtcNow);
                var id = new StorageVolumeId("jbod-0001");
                registry.Transition(id, StorageVolumeState.Discovering, DateTimeOffset.UtcNow);
                registry.Transition(id, StorageVolumeState.Present, DateTimeOffset.UtcNow);
                registry.Transition(id, StorageVolumeState.Validating, DateTimeOffset.UtcNow);
                registry.Transition(id, StorageVolumeState.Healthy, DateTimeOffset.UtcNow);

                var policy = new SmartVolumeHealthPolicy(registry, Options.Create(new StorageSmartOptions()));
                var snap = new SmartHealthSnapshot
                {
                    Health = SmartHealthState.Critical,
                    Protocol = SmartDeviceProtocol.Ata,
                    CollectedAtUtc = DateTimeOffset.UtcNow,
                };
                Assert.False(policy.TryApply("jbod-0001", generation: 99, snap, DateTimeOffset.UtcNow));
                Assert.Equal(StorageVolumeState.Healthy, registry.GetRequired(id).State);
            }
            finally
            {
                try
                {
                    Directory.Delete(inventory, true);
                }
                catch (Exception)
                {
                }
            }
        }

        private static byte[] SealEmpty()
        {
            var page = new byte[512];
            return AtaSmartParser.SealChecksum(page);
        }

        private static void WriteAttr(byte[] page, int index, byte id, ulong raw)
        {
            var offset = 2 + (index * 12);
            page[offset] = id;
            page[offset + 3] = 100;
            page[offset + 4] = 100;
            for (var i = 0; i < 6; i++)
            {
                page[offset + 5 + i] = (byte)((raw >> (8 * i)) & 0xFF);
            }
        }

        private sealed class ScriptedTransport : ISmartCommandTransport
        {
            public SmartTransportResponse Data { get; set; }
            public SmartTransportResponse Thresholds { get; set; }
            public SmartAtaReturnStatusResponse ReturnStatus { get; set; }
            public SmartTransportResponse Nvme { get; set; }

            public Task<SmartTransportResponse> AtaSmartReadDataAsync(string devicePath, TimeSpan timeout, CancellationToken cancellationToken) =>
                Task.FromResult(Data);

            public Task<SmartTransportResponse> AtaSmartReadThresholdsAsync(string devicePath, TimeSpan timeout, CancellationToken cancellationToken) =>
                Task.FromResult(Thresholds);

            public Task<SmartAtaReturnStatusResponse> AtaSmartReturnStatusAsync(string devicePath, TimeSpan timeout, CancellationToken cancellationToken) =>
                Task.FromResult(ReturnStatus);

            public Task<SmartTransportResponse> NvmeSmartHealthLogAsync(string devicePath, TimeSpan timeout, CancellationToken cancellationToken) =>
                Task.FromResult(Nvme);
        }
    }
}

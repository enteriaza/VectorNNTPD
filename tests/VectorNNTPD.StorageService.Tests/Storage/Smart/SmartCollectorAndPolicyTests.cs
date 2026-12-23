using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    /// <summary>
    /// Regresses SMART collection orchestration and volume-health policy application.
    /// </summary>
    public sealed class SmartCollectorAndPolicyTests
    {
        /// <summary>
        /// Verifies collector uses transport and evaluates.
        /// </summary>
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
        /// <summary>
        /// Verifies collector permission denied does not invent healthy.
        /// </summary>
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
        /// <summary>
        /// Verifies policy media critical fails volume and excludes capacity.
        /// </summary>
        [Fact]
        public void Policy_MediaCritical_FailsVolume_AndExcludesCapacity()
        {
            var inventory = Path.Join(Path.GetTempPath(), "smart-pol-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(inventory);
            try
            {
                var spool = Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = Path.Join(inventory, "hot"), MaxBytes = 100 },
                    ROCache = [new StorageROCacheOptions { Path = @"Z:\", VolumeId = "jbod-0000" }],
                });
                var registry = new StorageVolumeRegistry(spool, new SqliteStorageVolumeInventoryStore(Path.Join(inventory, "StorageMetadataDB.sqlite")));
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
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }
        /// <summary>
        /// Verifies observation store retains last successful on failure.
        /// </summary>
        [Fact]
        public void ObservationStore_RetainsLastSuccessful_OnFailure()
        {
            var dir = Path.Join(Path.GetTempPath(), "smart-hist-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(dir);
            try
            {
                var store = new SqliteSmartObservationStore(Path.Join(dir, "StorageMetadataDB.sqlite"), TimeSpan.FromDays(183));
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
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }
        /// <summary>
        /// Verifies replacement generation mismatch does not apply smart.
        /// </summary>
        [Fact]
        public void Replacement_GenerationMismatch_DoesNotApplySmart()
        {
            var inventory = Path.Join(Path.GetTempPath(), "smart-gen-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(inventory);
            try
            {
                var spool = Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = Path.Join(inventory, "hot"), MaxBytes = 100 },
                    ROCache = [new StorageROCacheOptions { Path = @"Y:\", VolumeId = "jbod-0001" }],
                });
                var registry = new StorageVolumeRegistry(spool, new SqliteStorageVolumeInventoryStore(Path.Join(inventory, "StorageMetadataDB.sqlite")));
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
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }

        /// <summary>
        /// Supports SealEmpty for the surrounding StorageService test.
        /// </summary>
        private static byte[] SealEmpty()
        {
            var page = new byte[512];
            return AtaSmartParser.SealChecksum(page);
        }

        /// <summary>
        /// Verifies write attr.
        /// </summary>
        /// <param name="page">The page argument.</param>
        /// <param name="index">Opened SQLite article index for the scenario.</param>
        /// <param name="id">Hashed message-id digest under test.</param>
        /// <param name="raw">The raw argument.</param>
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

        /// <summary>
        /// ScriptedTransport test support type.
        /// </summary>
        private sealed class ScriptedTransport : ISmartCommandTransport
        {
            /// <summary>
            /// Exposes Data for test assertions and scripting.
            /// </summary>
            public SmartTransportResponse Data { get; set; }
            /// <summary>
            /// Exposes Thresholds for test assertions and scripting.
            /// </summary>
            public SmartTransportResponse Thresholds { get; set; }
            /// <summary>
            /// Exposes ReturnStatus for test assertions and scripting.
            /// </summary>
            public SmartAtaReturnStatusResponse ReturnStatus { get; set; }
            /// <summary>
            /// Exposes Nvme for test assertions and scripting.
            /// </summary>
            public SmartTransportResponse Nvme { get; set; }

            /// <summary>
            /// Verifies ata smart read data.
            /// </summary>
            /// <param name="devicePath">The devicePath argument.</param>
            /// <param name="timeout">Maximum time to wait before failing the wait helper.</param>
            /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
            public Task<SmartTransportResponse> AtaSmartReadDataAsync(string devicePath, TimeSpan timeout, CancellationToken cancellationToken) =>
                Task.FromResult(Data);

            /// <summary>
            /// Verifies ata smart read thresholds.
            /// </summary>
            /// <param name="devicePath">The devicePath argument.</param>
            /// <param name="timeout">Maximum time to wait before failing the wait helper.</param>
            /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
            public Task<SmartTransportResponse> AtaSmartReadThresholdsAsync(string devicePath, TimeSpan timeout, CancellationToken cancellationToken) =>
                Task.FromResult(Thresholds);

            /// <summary>
            /// Verifies ata smart return status.
            /// </summary>
            /// <param name="devicePath">The devicePath argument.</param>
            /// <param name="timeout">Maximum time to wait before failing the wait helper.</param>
            /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
            public Task<SmartAtaReturnStatusResponse> AtaSmartReturnStatusAsync(string devicePath, TimeSpan timeout, CancellationToken cancellationToken) =>
                Task.FromResult(ReturnStatus);

            /// <summary>
            /// Verifies nvme smart health log.
            /// </summary>
            /// <param name="devicePath">The devicePath argument.</param>
            /// <param name="timeout">Maximum time to wait before failing the wait helper.</param>
            /// <param name="cancellationToken">Propagates cancellation into the awaited operation.</param>
            public Task<SmartTransportResponse> NvmeSmartHealthLogAsync(string devicePath, TimeSpan timeout, CancellationToken cancellationToken) =>
                Task.FromResult(Nvme);
        }
    }
}

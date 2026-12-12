using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Volumes
{
    public sealed class StorageVolumeRegistryAndDiscoveryTests
    {
        [Fact]
        public async Task Missing_volume_does_not_become_Healthy_from_directory_alone()
        {
            var inventoryDir = CreateTempDir("inv");
            var path = Path.Combine(CreateTempDir("jbod"), "nested");
            Directory.CreateDirectory(path);
            try
            {
                var options = Options.Create(CreateSpool(path, inventoryDir));
                var store = new FileStorageVolumeInventoryStore(inventoryDir);
                var registry = new StorageVolumeRegistry(options, store);
                var discovery = new ScriptedDiscovery();
                discovery.Set(
                    path,
                    new StorageDeviceObservation(
                        path,
                        Present: true,
                        PhysicalDeviceIdentity.PlatformUnavailable(path),
                        Filesystem: new FilesystemIdentity(
                            FilesystemUuid: null,
                            FilesystemType: "dir",
                            path,
                            IsMountPoint: false,
                            0,
                            0,
                            0,
                            Available: false,
                            Error: "not a mount"),
                        UnexpectedDevice: false,
                        Detail: "not a mount"));
                var recovery = new StorageVolumeRecoveryCoordinator(registry, discovery);
                var monitor = new StorageVolumeHealthMonitorService(
                    options,
                    registry,
                    discovery,
                    recovery,
                    NullLogger<StorageVolumeHealthMonitorService>.Instance);

                await monitor.StartAsync(CancellationToken.None);
                try
                {
                    monitor.EvaluateOnce();
                    var volume = Assert.Single(registry.Snapshot());
                    Assert.NotEqual(StorageVolumeState.Healthy, volume.State);
                    Assert.False(StorageVolumeStateMachine.ContributesToAdvertisedCapacity(volume.State));
                }
                finally
                {
                    await monitor.StopAsync(CancellationToken.None);
                }
            }
            finally
            {
                DeleteQuiet(inventoryDir);
                DeleteQuiet(Path.GetDirectoryName(path)!);
            }
        }

        [Fact]
        public async Task Valid_mount_with_fs_identity_becomes_Healthy_and_binds_inventory()
        {
            var inventoryDir = CreateTempDir("inv");
            var path = @"V:\";
            try
            {
                var options = Options.Create(CreateSpool(path, inventoryDir));
                var store = new FileStorageVolumeInventoryStore(inventoryDir);
                var registry = new StorageVolumeRegistry(options, store);
                var discovery = new ScriptedDiscovery();
                discovery.Set(
                    path,
                    HealthyObservation(path, "aabbccdd", total: 1000, available: 600));
                var recovery = new StorageVolumeRecoveryCoordinator(registry, discovery);
                var monitor = new StorageVolumeHealthMonitorService(
                    options,
                    registry,
                    discovery,
                    recovery,
                    NullLogger<StorageVolumeHealthMonitorService>.Instance);

                await monitor.StartAsync(CancellationToken.None);
                try
                {
                    monitor.EvaluateOnce();
                    var volume = Assert.Single(registry.Snapshot());
                    Assert.Equal(StorageVolumeState.Healthy, volume.State);
                    Assert.Equal("aabbccdd", volume.ExpectedFilesystemUuid);
                    Assert.Equal(1, volume.Generation);

                    var capacity = Assert.Single(registry.GetCapacityStatuses());
                    Assert.True(capacity.IncludedInAggregate);
                    Assert.Equal(1000, capacity.TotalBytes);
                    Assert.Equal(600, capacity.AvailableBytes);
                }
                finally
                {
                    await monitor.StopAsync(CancellationToken.None);
                }

                var reloaded = store.Load();
                Assert.Equal("aabbccdd", Assert.Single(reloaded.Volumes).ExpectedFilesystemUuid);
            }
            finally
            {
                DeleteQuiet(inventoryDir);
            }
        }

        [Fact]
        public async Task Filesystem_uuid_change_enters_ReplacementPending()
        {
            var inventoryDir = CreateTempDir("inv");
            var path = @"W:\";
            try
            {
                var options = Options.Create(CreateSpool(path, inventoryDir));
                var store = new FileStorageVolumeInventoryStore(inventoryDir);
                store.Save(new StorageVolumeInventoryDocument
                {
                    Volumes =
                    [
                        new StorageVolumeInventoryRecord
                        {
                            VolumeId = "jbod-0000",
                            Generation = 1,
                            ConfiguredPath = path,
                            ExpectedFilesystemUuid = "old-uuid",
                            LastOperationalState = nameof(StorageVolumeState.Discovering),
                        },
                    ],
                });
                var registry = new StorageVolumeRegistry(options, store);
                var discovery = new ScriptedDiscovery();
                discovery.Set(path, HealthyObservation(path, "new-uuid", 100, 50));
                var monitor = new StorageVolumeHealthMonitorService(
                    options,
                    registry,
                    discovery,
                    new StorageVolumeRecoveryCoordinator(registry, discovery),
                    NullLogger<StorageVolumeHealthMonitorService>.Instance);

                await monitor.StartAsync(CancellationToken.None);
                try
                {
                    monitor.EvaluateOnce();
                    var volume = Assert.Single(registry.Snapshot());
                    Assert.Equal(StorageVolumeState.ReplacementPending, volume.State);
                    Assert.Equal(StorageVolumeFailureKind.UnexpectedReplacement, volume.FailureKind);
                }
                finally
                {
                    await monitor.StopAsync(CancellationToken.None);
                }
            }
            finally
            {
                DeleteQuiet(inventoryDir);
            }
        }

        [Fact]
        public void Provisioning_bumps_generation_and_requires_confirmation()
        {
            var inventoryDir = CreateTempDir("inv");
            var path = @"X:\";
            try
            {
                var options = Options.Create(CreateSpool(path, inventoryDir));
                var store = new FileStorageVolumeInventoryStore(inventoryDir);
                store.Save(new StorageVolumeInventoryDocument
                {
                    Volumes =
                    [
                        new StorageVolumeInventoryRecord
                        {
                            VolumeId = "jbod-0000",
                            Generation = 1,
                            ConfiguredPath = path,
                            ExpectedFilesystemUuid = "old",
                            LastOperationalState = nameof(StorageVolumeState.ReplacementPending),
                        },
                    ],
                });
                var registry = new StorageVolumeRegistry(options, store);
                registry.InitializeFromConfiguration(options.Value, DateTimeOffset.UtcNow);
                var discovery = new ScriptedDiscovery { SupportsPhysical = false };
                discovery.Set(path, HealthyObservation(path, "new-fs", 200, 100));
                var provisioning = new StorageVolumeProvisioning(registry, discovery);

                Assert.Equal(
                    StorageVolumeProvisionResult.ConfirmationRequired,
                    provisioning.ProvisionReplacement(
                        new StorageVolumeId("jbod-0000"),
                        confirmedWwnOrSerial: "new-fs",
                        confirmedFilesystemUuid: "new-fs",
                        writeManifest: false,
                        confirmDestructiveIntent: false));

                var result = provisioning.ProvisionReplacement(
                    new StorageVolumeId("jbod-0000"),
                    confirmedWwnOrSerial: "new-fs",
                    confirmedFilesystemUuid: "new-fs",
                    writeManifest: false,
                    confirmDestructiveIntent: true);
                Assert.Equal(StorageVolumeProvisionResult.Succeeded, result);
                var volume = registry.GetRequired(new StorageVolumeId("jbod-0000"));
                Assert.Equal(2, volume.Generation);
                Assert.Equal("new-fs", volume.ExpectedFilesystemUuid);
                Assert.Equal(StorageVolumeState.Healthy, volume.State);
            }
            finally
            {
                DeleteQuiet(inventoryDir);
            }
        }

        [Fact]
        public void Controller_correlated_loss_detects_reset()
        {
            var monitor = new StorageControllerMonitor(correlatedLossThreshold: 2);
            monitor.Associate("host1", new StorageVolumeId("jbod-0000"));
            monitor.Associate("host1", new StorageVolumeId("jbod-0001"));
            monitor.Associate("host2", new StorageVolumeId("jbod-0002"));

            var states = new Dictionary<string, StorageVolumeState>(StringComparer.Ordinal)
            {
                ["jbod-0000"] = StorageVolumeState.Missing,
                ["jbod-0001"] = StorageVolumeState.Suspect,
                ["jbod-0002"] = StorageVolumeState.Healthy,
            };

            Assert.Equal(
                StorageControllerState.ResetDetected,
                monitor.Evaluate("host1", states, DateTimeOffset.UtcNow));
            Assert.Equal(
                StorageControllerState.Healthy,
                monitor.Evaluate("host2", states, DateTimeOffset.UtcNow));
        }

        [Fact]
        public void Physical_identity_matches_wwn_despite_device_path_change()
        {
            var a = new PhysicalDeviceIdentity(
                PhysicalIdentityAvailability.Available,
                Wwn: "0x5000c500abc12345",
                SerialNumber: "ZRS12345",
                Model: "disk",
                DevicePath: "/dev/sda",
                ControllerId: "host1");
            var b = a with { DevicePath = "/dev/sdf" };
            Assert.Equal(a.DurableKey, b.DurableKey);
            Assert.True(b.MatchesExpected("0x5000c500ABC12345", null));
            Assert.False(b.MatchesExpected("0xdeadbeef", null));
        }

        private static StorageSpoolOptions CreateSpool(string path, string inventoryDir) =>
            new()
            {
                Hot = new StorageHotSpoolOptions
                {
                    Directory = Path.Combine(Path.GetTempPath(), "hot-" + Guid.NewGuid().ToString("N")),
                    MaxBytes = 1024,
                },
                Jbod = [new StorageJbodSpoolOptions { Path = path, VolumeId = "jbod-0000" }],
                InventoryDirectory = inventoryDir,
                MonitorInterval = TimeSpan.FromHours(1),
            };

        private static StorageDeviceObservation HealthyObservation(
            string path,
            string fsUuid,
            long total,
            long available) =>
            new(
                path,
                Present: true,
                PhysicalDeviceIdentity.PlatformUnavailable(path),
                new FilesystemIdentity(
                    fsUuid,
                    "ntfs",
                    path,
                    IsMountPoint: true,
                    total,
                    total - available,
                    available,
                    Available: true,
                    Error: null),
                UnexpectedDevice: false,
                Detail: null);

        private static string CreateTempDir(string prefix)
        {
            var path = Path.Combine(Path.GetTempPath(), "vectornntp-" + prefix + "-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(path);
            return path;
        }

        private static void DeleteQuiet(string path)
        {
            try
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, recursive: true);
                }
            }
            catch (Exception)
            {
            }
        }

        private sealed class ScriptedDiscovery : IStorageDeviceDiscovery
        {
            private readonly Dictionary<string, StorageDeviceObservation> _map =
                new(StringComparer.OrdinalIgnoreCase);

            public bool SupportsPhysical { get; set; }

            public string PlatformName => "test";

            public bool SupportsPhysicalIdentity => SupportsPhysical;

            public void Set(string path, StorageDeviceObservation observation) => _map[path] = observation;

            public StorageDeviceObservation Observe(
                string configuredPath,
                string? expectedWwn,
                string? expectedSerial,
                string? expectedFilesystemUuid)
            {
                if (_map.TryGetValue(configuredPath, out var observation))
                {
                    if (!string.IsNullOrWhiteSpace(expectedFilesystemUuid)
                        && observation.Filesystem?.NormalizedUuid is { } uuid
                        && !string.Equals(uuid, expectedFilesystemUuid.Trim(), StringComparison.OrdinalIgnoreCase))
                    {
                        return observation with
                        {
                            UnexpectedDevice = true,
                            Detail = "Filesystem UUID does not match inventory.",
                        };
                    }

                    return observation;
                }

                return new StorageDeviceObservation(
                    configuredPath,
                    Present: false,
                    PhysicalDeviceIdentity.Unknown,
                    null,
                    false,
                    "not scripted");
            }
        }
    }
}

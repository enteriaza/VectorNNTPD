using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Volumes
{
    /// <summary>
    /// Regresses volume registry health evaluation, inventory binding, replacement provisioning, and durable identity.
    /// </summary>
    public sealed class StorageVolumeRegistryAndDiscoveryTests
    {
        /// <summary>
        /// Verifies missing volume does not become healthy from directory alone.
        /// </summary>
        [Fact]
        public async Task Missing_volume_does_not_become_Healthy_from_directory_alone()
        {
            var inventoryDir = CreateTempDir("inv");
            var path = Path.Join(CreateTempDir("jbod"), "nested");
            Directory.CreateDirectory(path);
            try
            {
                var options = Options.Create(CreateSpool(path, inventoryDir));
                var store = new SqliteStorageVolumeInventoryStore(Path.Join(inventoryDir, "StorageMetadataDB.sqlite"));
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
                    store,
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
        /// <summary>
        /// Verifies valid mount with fs identity becomes healthy and binds inventory.
        /// </summary>
        [Fact]
        public async Task Valid_mount_with_fs_identity_becomes_Healthy_and_binds_inventory()
        {
            var inventoryDir = CreateTempDir("inv");
            var path = @"V:\";
            try
            {
                var options = Options.Create(CreateSpool(path, inventoryDir));
                var store = new SqliteStorageVolumeInventoryStore(Path.Join(inventoryDir, "StorageMetadataDB.sqlite"));
                var registry = new StorageVolumeRegistry(options, store);
                var discovery = new ScriptedDiscovery();
                discovery.Set(
                    path,
                    HealthyObservation(path, "aabbccdd", total: 1000, available: 600));
                var recovery = new StorageVolumeRecoveryCoordinator(registry, discovery);
                var monitor = new StorageVolumeHealthMonitorService(
                    options,
                    store,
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
        /// <summary>
        /// Verifies filesystem uuid change enters replacement pending.
        /// </summary>
        [Fact]
        public async Task Filesystem_uuid_change_enters_ReplacementPending()
        {
            var inventoryDir = CreateTempDir("inv");
            var path = @"W:\";
            try
            {
                var options = Options.Create(CreateSpool(path, inventoryDir));
                var store = new SqliteStorageVolumeInventoryStore(Path.Join(inventoryDir, "StorageMetadataDB.sqlite"));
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
                    store,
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
        /// <summary>
        /// Verifies provisioning bumps generation and requires confirmation.
        /// </summary>
        [Fact]
        public void Provisioning_bumps_generation_and_requires_confirmation()
        {
            var inventoryDir = CreateTempDir("inv");
            var path = @"X:\";
            try
            {
                var options = Options.Create(CreateSpool(path, inventoryDir));
                var store = new SqliteStorageVolumeInventoryStore(Path.Join(inventoryDir, "StorageMetadataDB.sqlite"));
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
        /// <summary>
        /// Verifies controller correlated loss detects reset.
        /// </summary>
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
        /// <summary>
        /// Verifies physical identity matches wwn despite device path change.
        /// </summary>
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

        /// <summary>
        /// Builds minimal StorageSpoolOptions for the volume registry scenario.
        /// </summary>
        /// <param name="path">Filesystem path under test.</param>
        /// <param name="inventoryDir">Authoritative inventory directory.</param>
        /// <returns>Result used by the surrounding StorageService test.</returns>
        private static StorageSpoolOptions CreateSpool(string path, string inventoryDir) =>
            new()
            {
                RWCache = new StorageRWCacheOptions
                {
                    Path = Path.Join(Path.GetTempPath(), "hot-" + Guid.NewGuid().ToString("N")),
                    MaxBytes = 1024,
                },
                ROCache = [new StorageROCacheOptions { Path = path, VolumeId = "jbod-0000" }],
                MonitorInterval = TimeSpan.FromHours(1),
            };

        /// <summary>
        /// Creates a Present mount observation with filesystem UUID and capacity.
        /// </summary>
        /// <param name="path">Filesystem path under test.</param>
        /// <param name="fsUuid">Filesystem UUID treated as Healthy identity.</param>
        /// <param name="total">Advertised total bytes.</param>
        /// <param name="available">Advertised available bytes.</param>
        /// <returns>Result used by the surrounding StorageService test.</returns>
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

        /// <summary>
        /// Creates a unique temporary directory under the process temp root.
        /// </summary>
        /// <param name="prefix">Short label embedded in a temporary path name.</param>
        /// <returns>Path or text produced for the scenario.</returns>
        private static string CreateTempDir(string prefix)
        {
            var path = Path.Join(Path.GetTempPath(), "vectornntp-" + prefix + "-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(path);
            return path;
        }

        /// <summary>
        /// Best-effort recursive delete that swallows cleanup failures.
        /// </summary>
        /// <param name="path">Filesystem path under test.</param>
        private static void DeleteQuiet(string path)
        {
            try
            {
                if (Directory.Exists(path))
                {
                    Directory.Delete(path, recursive: true);
                }
            }
            catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
            {
                // Best-effort cleanup; this failure is intentionally contained here.
            }
        }

        /// <summary>
        /// Path-keyed IStorageDeviceDiscovery that returns scripted observations.
        /// </summary>
        private sealed class ScriptedDiscovery : IStorageDeviceDiscovery
        {
            /// <summary>
            /// Path-keyed scripted capacity or discovery rows.
            /// </summary>
            private readonly Dictionary<string, StorageDeviceObservation> _map =
                new(StringComparer.OrdinalIgnoreCase);

            /// <summary>
            /// Exposes SupportsPhysical for test assertions and scripting.
            /// </summary>
            public bool SupportsPhysical { get; set; }

            /// <inheritdoc />
            public string PlatformName => "test";

            /// <inheritdoc />
            public bool SupportsPhysicalIdentity => SupportsPhysical;

            /// <summary>
            /// Registers scripted state returned by subsequent probe or discovery calls.
            /// </summary>
            /// <param name="path">Filesystem path under test.</param>
            /// <param name="observation">SMART or device observation to store or return.</param>
            public void Set(string path, StorageDeviceObservation observation) => _map[path] = observation;

            /// <inheritdoc />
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

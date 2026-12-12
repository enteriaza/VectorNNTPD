using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    public sealed class JbodMigrationDestinationHealthTests
    {
        [Fact]
        public void MatchingIdentities_AreEligible()
        {
            using var h = HealthHarness.Create();
            var verdict = h.Evaluate();
            Assert.True(verdict.Eligible);
            Assert.Equal("eligible", verdict.Reason);
        }

        [Fact]
        public void SmartObservationForOtherDisk_IsIneligible()
        {
            using var h = HealthHarness.Create(appendSmart: false);
            h.SmartStore.Append(h.MakeObservation(
                deviceKey: "serial:other-disk",
                durableKey: "serial:other-disk",
                health: SmartHealthState.Healthy));
            var verdict = h.Evaluate();
            Assert.False(verdict.Eligible);
            Assert.Equal("smart-observation-missing", verdict.Reason);
        }

        [Fact]
        public void VolumeAssociatedWithOtherDisk_IsIneligible()
        {
            using var h = HealthHarness.Create();
            h.Runtime.UpdateDiscovery(
                new PhysicalDeviceIdentity(
                    PhysicalIdentityAvailability.Available,
                    null,
                    "other-disk",
                    "model",
                    @"\\.\PhysicalDrive8",
                    null),
                h.Runtime.Filesystem,
                null,
                DateTimeOffset.UtcNow);
            h.Runtime.ClearTransientFailures(DateTimeOffset.UtcNow);
            var verdict = h.Evaluate();
            Assert.False(verdict.Eligible);
            Assert.Equal("volume-physical-mismatch", verdict.Reason);
        }

        [Fact]
        public void MissingSmartDeviceIdentity_IsIneligible()
        {
            using var h = HealthHarness.Create(appendSmart: false);
            var verdict = h.Evaluate();
            Assert.False(verdict.Eligible);
            Assert.Equal("smart-observation-missing", verdict.Reason);
        }

        [Fact]
        public void MissingVolumeToDiskAssociation_IsIneligible()
        {
            using var h = HealthHarness.Create();
            h.Runtime.UpdateDiscovery(
                PhysicalDeviceIdentity.PlatformUnavailable(@"\\.\PhysicalDrive9"),
                h.Runtime.Filesystem,
                null,
                DateTimeOffset.UtcNow);
            var verdict = h.Evaluate();
            Assert.False(verdict.Eligible);
            Assert.Equal("volume-physical-identity-missing", verdict.Reason);
        }

        [Fact]
        public void AmbiguousMigrationKey_IsIneligible()
        {
            using var h = HealthHarness.Create(
                migrationKey: "linux-disk:sda",
                comparableDurableKey: null);
            var verdict = h.Evaluate();
            Assert.False(verdict.Eligible);
            Assert.Equal("physical-identity-not-associable", verdict.Reason);
        }

        [Fact]
        public void AmbiguousSmartHistoryKey_IsNotAddressableByDurableKey_FailsClosed()
        {
            using var h = HealthHarness.Create(appendSmart: false);
            // Production stores ambiguous devices under HistoryKey "ambiguous:…", not the durable key.
            h.SmartStore.Append(new SmartObservation
            {
                DeviceKey = "ambiguous:serial:mig-disk-a:ABCDEF01",
                AtUtc = DateTimeOffset.UtcNow.AddSeconds(-30),
                CollectionStatus = SmartCollectionStatus.Succeeded,
                Health = SmartHealthState.Healthy,
                DurableKey = "serial:mig-disk-a",
                VolumeId = h.VolumeIdText,
                Generation = h.Runtime.Generation,
                Stale = false,
            });
            var verdict = h.Evaluate();
            Assert.False(verdict.Eligible);
            Assert.Equal("smart-observation-missing", verdict.Reason);
        }

        [Fact]
        public void MatchesSmartObservation_RejectsAmbiguousDeviceKey()
        {
            var observation = new SmartObservation
            {
                DeviceKey = "ambiguous:serial:mig-disk-a:ABCDEF01",
                AtUtc = DateTimeOffset.UtcNow,
                CollectionStatus = SmartCollectionStatus.Succeeded,
                Health = SmartHealthState.Healthy,
                DurableKey = "serial:mig-disk-a",
                VolumeId = "jbod-2000",
                Generation = 1,
            };
            Assert.False(
                JbodMigrationPhysicalIdentityAssociation.MatchesSmartObservation(
                    "serial:mig-disk-a",
                    "jbod-2000",
                    1,
                    observation,
                    out var reason));
            Assert.Equal("smart-identity-ambiguous", reason);
        }

        [Fact]
        public void IdentityChangeAfterStartup_IsIneligible()
        {
            using var h = HealthHarness.Create();
            h.DiskResolver.FlipTo("win-disk:7:99", "serial:replaced");
            var verdict = h.Evaluate();
            Assert.False(verdict.Eligible);
            Assert.Equal("physical-identity-changed", verdict.Reason);
        }

        [Fact]
        public void DeviceReplacementSamePath_IsIneligible()
        {
            using var h = HealthHarness.Create();
            // Live path now reports a different bound key (disk replaced under same mount).
            h.DiskResolver.FlipTo("win-disk:7:42", "serial:replacement-disk");
            var verdict = h.Evaluate(boundKeyOverride: h.BoundPhysicalKey);
            Assert.False(verdict.Eligible);
            Assert.Equal("physical-identity-changed", verdict.Reason);
        }

        [Fact]
        public void StaleSmartObservation_RemainsFailClosed()
        {
            using var h = HealthHarness.Create(smartAge: TimeSpan.FromHours(2));
            var verdict = h.Evaluate();
            Assert.False(verdict.Eligible);
            Assert.Equal("smart-observation-stale", verdict.Reason);
        }

        [Fact]
        public void SmartObservationBoundToOtherVolume_IsIneligible()
        {
            using var h = HealthHarness.Create(appendSmart: false);
            h.SmartStore.Append(h.MakeObservation(
                deviceKey: h.ComparableDurableKey,
                durableKey: h.ComparableDurableKey,
                health: SmartHealthState.Healthy,
                volumeId: "jbod-9999",
                generation: 1));
            var verdict = h.Evaluate();
            Assert.False(verdict.Eligible);
            Assert.Equal("smart-observation-volume-mismatch", verdict.Reason);
        }

        [Fact]
        public void SmartWarning_IsIneligible()
        {
            using var h = HealthHarness.Create(smart: SmartHealthState.Warning);
            var verdict = h.Evaluate();
            Assert.False(verdict.Eligible);
            Assert.Equal("smart-health-warning", verdict.Reason);
        }

        [Fact]
        public void SmartCritical_IsIneligible()
        {
            using var h = HealthHarness.Create(smart: SmartHealthState.Critical);
            var verdict = h.Evaluate();
            Assert.False(verdict.Eligible);
            Assert.Equal("smart-health-critical", verdict.Reason);
        }

        [Fact]
        public void DeriveComparable_LinuxWwnAndSerial()
        {
            Assert.Equal(
                "5000c5001234",
                JbodMigrationPhysicalIdentityAssociation.TryDeriveComparableDurableKey("linux-wwid:5000c5001234"));
            Assert.Equal(
                "serial:abc123",
                JbodMigrationPhysicalIdentityAssociation.TryDeriveComparableDurableKey("linux-serial:abc123"));
            Assert.Null(JbodMigrationPhysicalIdentityAssociation.TryDeriveComparableDurableKey("linux-disk:sda"));
            Assert.Null(JbodMigrationPhysicalIdentityAssociation.TryDeriveComparableDurableKey("win-disk:7:1"));
        }

        [Fact]
        public void NeverConsumesForeignDiskObservation_WhenOwnKeyHealthyMissing()
        {
            using var h = HealthHarness.Create(appendSmart: false);
            h.SmartStore.Append(h.MakeObservation(
                deviceKey: "serial:foreign",
                durableKey: "serial:foreign",
                health: SmartHealthState.Healthy));
            // Own key has a Critical observation only — must not fall through to foreign Healthy.
            h.SmartStore.Append(h.MakeObservation(
                deviceKey: h.ComparableDurableKey,
                durableKey: h.ComparableDurableKey,
                health: SmartHealthState.Critical));
            var verdict = h.Evaluate();
            Assert.False(verdict.Eligible);
            Assert.Equal("smart-health-critical", verdict.Reason);
            Assert.Equal(SmartHealthState.Critical, verdict.SmartHealth);
        }

        private sealed class HealthHarness : IDisposable
        {
            private readonly string _inventory;

            private HealthHarness(
                string inventory,
                StorageVolumeRegistry registry,
                StorageVolumeId volumeId,
                string volumeIdText,
                string jbodPath,
                string boundPhysicalKey,
                string comparableDurableKey,
                ScriptedDiskResolver diskResolver,
                InMemorySmartObservationStore smartStore,
                JbodMigrationDestinationHealth evaluator)
            {
                _inventory = inventory;
                Registry = registry;
                VolumeId = volumeId;
                VolumeIdText = volumeIdText;
                JbodPath = jbodPath;
                BoundPhysicalKey = boundPhysicalKey;
                ComparableDurableKey = comparableDurableKey;
                DiskResolver = diskResolver;
                SmartStore = smartStore;
                Evaluator = evaluator;
            }

            public StorageVolumeRegistry Registry { get; }

            public StorageVolumeId VolumeId { get; }

            public string VolumeIdText { get; }

            public string JbodPath { get; }

            public string BoundPhysicalKey { get; }

            public string ComparableDurableKey { get; }

            public ScriptedDiskResolver DiskResolver { get; }

            public InMemorySmartObservationStore SmartStore { get; }

            public StorageVolumeRuntime Runtime => Registry.GetRequired(VolumeId);

            public JbodMigrationDestinationHealth Evaluator { get; }

            public JbodMigrationDestinationHealthVerdict Evaluate(string? boundKeyOverride = null) =>
                Evaluator.Evaluate(VolumeIdText, JbodPath, boundKeyOverride ?? BoundPhysicalKey);

            public SmartObservation MakeObservation(
                string deviceKey,
                string durableKey,
                SmartHealthState health,
                string? volumeId = null,
                int? generation = null) =>
                new()
                {
                    DeviceKey = deviceKey,
                    AtUtc = DateTimeOffset.UtcNow.AddSeconds(-30),
                    CollectionStatus = SmartCollectionStatus.Succeeded,
                    Health = health,
                    DurableKey = durableKey,
                    VolumeId = volumeId ?? VolumeIdText,
                    Generation = generation ?? Runtime.Generation,
                    Stale = false,
                };

            public static HealthHarness Create(
                SmartHealthState smart = SmartHealthState.Healthy,
                bool appendSmart = true,
                TimeSpan? smartAge = null,
                TimeSpan? volumeValidatedAge = null,
                bool smartEnabled = true,
                string migrationKey = "win-disk:7:1",
                string? comparableDurableKey = "serial:mig-disk-a")
            {
                var inventory = Path.Combine(Path.GetTempPath(), "mig-id-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(inventory);
                var jbodPath = Path.Combine(inventory, "jbod");
                Directory.CreateDirectory(jbodPath);
                const string volumeIdText = "jbod-2000";
                var spool = Options.Create(new StorageSpoolOptions
                {
                    Hot = new StorageHotSpoolOptions { Directory = Path.Combine(inventory, "hot"), MaxBytes = 100 },
                    Jbod = [new StorageJbodSpoolOptions { Path = jbodPath, VolumeId = volumeIdText }],
                    InventoryDirectory = inventory,
                    MonitorInterval = TimeSpan.FromSeconds(5),
                });
                var registry = new StorageVolumeRegistry(spool, new FileStorageVolumeInventoryStore(inventory));
                registry.InitializeFromConfiguration(spool.Value, DateTimeOffset.UtcNow);
                var volumeId = new StorageVolumeId(volumeIdText);
                BringToHealthy(registry, volumeId);
                var runtime = registry.GetRequired(volumeId);
                var serial = comparableDurableKey is { } c && c.StartsWith("serial:", StringComparison.Ordinal)
                    ? c["serial:".Length..]
                    : "mig-disk-a";
                runtime.UpdateDiscovery(
                    new PhysicalDeviceIdentity(
                        comparableDurableKey is null
                            ? PhysicalIdentityAvailability.Unavailable
                            : PhysicalIdentityAvailability.Available,
                        null,
                        comparableDurableKey is null ? null : serial,
                        "model",
                        @"\\.\PhysicalDrive1",
                        null),
                    new FilesystemIdentity(
                        "uuid-" + volumeIdText,
                        "ntfs",
                        runtime.ConfiguredPath,
                        IsMountPoint: true,
                        TotalBytes: 1_000_000,
                        UsedBytes: 100_000,
                        AvailableBytes: 900_000,
                        Available: true,
                        Error: null),
                    null,
                    DateTimeOffset.UtcNow);

                var validatedAt = DateTimeOffset.UtcNow - (volumeValidatedAge ?? TimeSpan.FromSeconds(1));
                runtime.ClearTransientFailures(validatedAt);

                var smartStore = new InMemorySmartObservationStore();
                if (appendSmart && comparableDurableKey is not null)
                {
                    smartStore.Append(new SmartObservation
                    {
                        DeviceKey = comparableDurableKey,
                        AtUtc = DateTimeOffset.UtcNow - (smartAge ?? TimeSpan.FromSeconds(30)),
                        CollectionStatus = SmartCollectionStatus.Succeeded,
                        Health = smart,
                        DurableKey = comparableDurableKey,
                        VolumeId = volumeIdText,
                        Generation = runtime.Generation,
                        Stale = false,
                    });
                }

                var diskResolver = new ScriptedDiskResolver(
                    jbodPath,
                    migrationKey,
                    comparableDurableKey);
                var smartOptions = Options.Create(new StorageSmartOptions
                {
                    Enabled = smartEnabled,
                    MonitoringInterval = TimeSpan.FromMinutes(5),
                });
                var evaluator = new JbodMigrationDestinationHealth(
                    registry,
                    smartStore,
                    diskResolver,
                    spool,
                    smartOptions,
                    TimeProvider.System);
                return new HealthHarness(
                    inventory,
                    registry,
                    volumeId,
                    volumeIdText,
                    jbodPath,
                    migrationKey,
                    comparableDurableKey ?? string.Empty,
                    diskResolver,
                    smartStore,
                    evaluator);
            }

            private static void BringToHealthy(StorageVolumeRegistry registry, StorageVolumeId id)
            {
                Assert.True(registry.Transition(id, StorageVolumeState.Discovering, DateTimeOffset.UtcNow));
                Assert.True(registry.Transition(id, StorageVolumeState.Present, DateTimeOffset.UtcNow));
                Assert.True(registry.Transition(id, StorageVolumeState.Validating, DateTimeOffset.UtcNow));
                Assert.True(registry.Transition(id, StorageVolumeState.Healthy, DateTimeOffset.UtcNow));
            }

            public void Dispose()
            {
                try
                {
                    Directory.Delete(_inventory, true);
                }
                catch
                {
                }
            }
        }

        internal sealed class ScriptedDiskResolver : IJbodPhysicalDiskIdentityResolver
        {
            private readonly string _path;
            private string _key;
            private string? _comparable;

            public ScriptedDiskResolver(string path, string key, string? comparable)
            {
                _path = Path.GetFullPath(path);
                _key = key;
                _comparable = comparable;
            }

            public void FlipTo(string key, string? comparable)
            {
                _key = key;
                _comparable = comparable;
            }

            public JbodPhysicalDiskIdentity ResolveRequired(string configuredPath)
            {
                var full = Path.GetFullPath(configuredPath);
                if (!string.Equals(full, _path, StringComparison.OrdinalIgnoreCase))
                {
                    throw new InvalidOperationException("unmapped " + full);
                }

                return new JbodPhysicalDiskIdentity(_key, full, "scripted", _comparable);
            }
        }
    }
}

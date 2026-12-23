using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;

namespace VectorNNTPD.StorageService.Tests.Storage.Smart
{
    /// <summary>
    /// Regresses SMART-driven volume degrade/fail policy without bypassing I/O gates.
    /// </summary>
    public sealed class SmartVolumeHealthPolicyTests
    {
        /// <summary>
        /// Verifies warning degrades healthy volume and excludes capacity.
        /// </summary>
        [Fact]
        public void Warning_Degrades_HealthyVolume_AndExcludesCapacity()
        {
            using var harness = VolumeHarness.Create("jbod-1000");
            var policy = harness.CreatePolicy();
            var snap = EnvSnapshot(SmartHealthState.Warning);

            Assert.True(policy.TryApply("jbod-1000", 1, snap, DateTimeOffset.UtcNow, "serial:disk-a"));
            Assert.Equal(StorageVolumeState.Degraded, harness.Runtime.State);
            Assert.True(harness.Runtime.SmartDerivedDegradation);
            Assert.False(harness.Registry.GetCapacityStatuses()[0].IncludedInAggregate);
        }
        /// <summary>
        /// Verifies environmental critical degrades not failed.
        /// </summary>
        [Fact]
        public void EnvironmentalCritical_Degrades_NotFailed()
        {
            using var harness = VolumeHarness.Create("jbod-1001");
            var policy = harness.CreatePolicy();
            var snap = new SmartHealthSnapshot
            {
                Health = SmartHealthState.Critical,
                Protocol = SmartDeviceProtocol.Ata,
                CollectedAtUtc = DateTimeOffset.UtcNow,
                ConditionCategory = SmartConditionCategory.Environmental,
                EnvironmentalCondition = true,
                MediaFailureConfirmed = false,
                Reasons = ["Temperature 70°C >= critical 60°C."],
            };

            Assert.True(policy.TryApply("jbod-1001", 1, snap, DateTimeOffset.UtcNow, "serial:disk-a"));
            Assert.Equal(StorageVolumeState.Degraded, harness.Runtime.State);
            Assert.NotEqual(StorageVolumeState.Failed, harness.Runtime.State);
            Assert.True(harness.Runtime.SmartDerivedDegradation);
            Assert.False(harness.Runtime.SmartMediaFailureLatched);
        }
        /// <summary>
        /// Verifies media critical fails and latches against healthy snapshot.
        /// </summary>
        [Fact]
        public void MediaCritical_Fails_AndLatchesAgainstHealthySnapshot()
        {
            using var harness = VolumeHarness.Create("jbod-1002");
            var policy = harness.CreatePolicy();
            var critical = new SmartHealthSnapshot
            {
                Health = SmartHealthState.Critical,
                Protocol = SmartDeviceProtocol.Ata,
                CollectedAtUtc = DateTimeOffset.UtcNow,
                ConditionCategory = SmartConditionCategory.MediaReliability,
                MediaFailureConfirmed = true,
                Reasons = ["ATA SMART RETURN STATUS reported failure."],
            };

            Assert.True(policy.TryApply("jbod-1002", 1, critical, DateTimeOffset.UtcNow, "serial:disk-a"));
            Assert.Equal(StorageVolumeState.Failed, harness.Runtime.State);
            Assert.True(harness.Runtime.SmartMediaFailureLatched);
            Assert.False(harness.Registry.GetCapacityStatuses()[0].IncludedInAggregate);

            var healthy = new SmartHealthSnapshot
            {
                Health = SmartHealthState.Healthy,
                Protocol = SmartDeviceProtocol.Ata,
                CollectedAtUtc = DateTimeOffset.UtcNow,
            };
            Assert.False(policy.TryApply("jbod-1002", 1, healthy, DateTimeOffset.UtcNow, "serial:disk-a"));
            Assert.Equal(StorageVolumeState.Failed, harness.Runtime.State);
            Assert.False(harness.Runtime.TryTransition(StorageVolumeState.Healthy, DateTimeOffset.UtcNow));
        }
        /// <summary>
        /// Verifies environmental warning clears restores healthy.
        /// </summary>
        [Fact]
        public void EnvironmentalWarning_Clears_RestoresHealthy()
        {
            using var harness = VolumeHarness.Create("jbod-1003");
            var policy = harness.CreatePolicy();
            Assert.True(policy.TryApply("jbod-1003", 1, EnvSnapshot(SmartHealthState.Warning), DateTimeOffset.UtcNow, "serial:disk-a"));
            Assert.Equal(StorageVolumeState.Degraded, harness.Runtime.State);

            var healthy = new SmartHealthSnapshot
            {
                Health = SmartHealthState.Healthy,
                Protocol = SmartDeviceProtocol.Ata,
                CollectedAtUtc = DateTimeOffset.UtcNow,
            };
            Assert.True(policy.TryApply("jbod-1003", 1, healthy, DateTimeOffset.UtcNow, "serial:disk-a"));
            Assert.Equal(StorageVolumeState.Healthy, harness.Runtime.State);
            Assert.False(harness.Runtime.SmartDerivedDegradation);
            Assert.True(harness.Registry.GetCapacityStatuses()[0].IncludedInAggregate);
        }
        /// <summary>
        /// Verifies mount validation cannot promote healthy while smart environmental degradation.
        /// </summary>
        [Fact]
        public void MountValidation_CannotPromoteHealthy_WhileSmartEnvironmentalDegradation()
        {
            // Soak evidence: volume monitor "validated" Degraded→Healthy while SMART Warning
            // (ReallocatedSector) remained. Migration still refused; capacity ads must not.
            using var harness = VolumeHarness.Create("jbod-1015");
            var policy = harness.CreatePolicy();
            Assert.True(policy.TryApply(
                "jbod-1015",
                1,
                EnvSnapshot(SmartHealthState.Warning),
                DateTimeOffset.UtcNow,
                "serial:disk-a"));
            Assert.Equal(StorageVolumeState.Degraded, harness.Runtime.State);
            Assert.True(harness.Runtime.SmartDerivedDegradation);

            harness.Runtime.ClearTransientFailures(DateTimeOffset.UtcNow);
            Assert.False(harness.Runtime.TryTransition(StorageVolumeState.Healthy, DateTimeOffset.UtcNow, "validated"));
            Assert.Equal(StorageVolumeState.Degraded, harness.Runtime.State);
            Assert.True(harness.Runtime.SmartDerivedDegradation);
            Assert.Equal(StorageVolumeFailureKind.SmartEnvironmental, harness.Runtime.FailureKind);
            Assert.False(harness.Registry.GetCapacityStatuses()[0].IncludedInAggregate);
        }
        /// <summary>
        /// Verifies smart recovery does not clear unrelated failure.
        /// </summary>
        [Fact]
        public void SmartRecovery_DoesNotClear_UnrelatedFailure()
        {
            using var harness = VolumeHarness.Create("jbod-1004");
            var policy = harness.CreatePolicy();
            Assert.True(policy.TryApply("jbod-1004", 1, EnvSnapshot(SmartHealthState.Warning), DateTimeOffset.UtcNow, "serial:disk-a"));

            harness.Runtime.ReportFailure(
                StorageVolumeFailureKind.IoError,
                "unrelated-io",
                targetState: null,
                DateTimeOffset.UtcNow,
                transient: false);
            Assert.Equal(StorageVolumeFailureKind.IoError, harness.Runtime.FailureKind);

            var healthy = new SmartHealthSnapshot
            {
                Health = SmartHealthState.Healthy,
                Protocol = SmartDeviceProtocol.Ata,
                CollectedAtUtc = DateTimeOffset.UtcNow,
            };
            Assert.False(policy.TryApply("jbod-1004", 1, healthy, DateTimeOffset.UtcNow, "serial:disk-a"));
            Assert.Equal(StorageVolumeState.Degraded, harness.Runtime.State);
            Assert.Equal(StorageVolumeFailureKind.IoError, harness.Runtime.FailureKind);
        }
        /// <summary>
        /// Verifies temperature recovery does not clear unrelated failure.
        /// </summary>
        [Fact]
        public void TemperatureRecovery_DoesNotClear_UnrelatedFailure()
        {
            using var harness = VolumeHarness.Create("jbod-1014");
            var policy = harness.CreatePolicy();
            var evaluator = new SmartHealthEvaluator(Options.Create(new StorageSmartOptions()));
            var warning = evaluator.EvaluateAta(
                [new SmartAttribute(194, 100, 100, 0, 55, 0, "Temperature")],
                true,
                DateTimeOffset.UtcNow,
                null);
            Assert.True(policy.TryApply("jbod-1014", 1, warning, DateTimeOffset.UtcNow, "serial:disk-a"));

            harness.Runtime.ReportFailure(
                StorageVolumeFailureKind.IoError,
                "unrelated-io",
                targetState: null,
                DateTimeOffset.UtcNow,
                transient: false);

            var recoveredTemp = evaluator.EvaluateAta(
                [new SmartAttribute(194, 100, 100, 0, 40, 0, "Temperature")],
                true,
                DateTimeOffset.UtcNow,
                warning);
            Assert.Equal(SmartHealthState.Healthy, recoveredTemp.Health);
            Assert.False(policy.TryApply("jbod-1014", 1, recoveredTemp, DateTimeOffset.UtcNow, "serial:disk-a"));
            Assert.Equal(StorageVolumeState.Degraded, harness.Runtime.State);
            Assert.Equal(StorageVolumeFailureKind.IoError, harness.Runtime.FailureKind);
        }
        /// <summary>
        /// Verifies collection failure semantics unavailable does not change volume.
        /// </summary>
        [Fact]
        public void CollectionFailureSemantics_UnavailableDoesNotChangeVolume()
        {
            using var harness = VolumeHarness.Create("jbod-1005");
            var policy = harness.CreatePolicy();
            var unavailable = new SmartHealthSnapshot
            {
                Health = SmartHealthState.Unavailable,
                Protocol = SmartDeviceProtocol.Ata,
                CollectedAtUtc = DateTimeOffset.UtcNow,
            };
            Assert.False(policy.TryApply("jbod-1005", 1, unavailable, DateTimeOffset.UtcNow, "serial:disk-a"));
            Assert.Equal(StorageVolumeState.Healthy, harness.Runtime.State);
        }
        /// <summary>
        /// Verifies late result after generation bump does not apply.
        /// </summary>
        [Fact]
        public void LateResult_AfterGenerationBump_DoesNotApply()
        {
            using var harness = VolumeHarness.Create("jbod-1006");
            harness.Runtime.UpdateDiscovery(
                new PhysicalDeviceIdentity(
                    PhysicalIdentityAvailability.Available,
                    null,
                    "disk-a",
                    "model",
                    @"\\.\PhysicalDrive0",
                    null),
                filesystem: null,
                controllerId: null,
                DateTimeOffset.UtcNow);

            var policy = harness.CreatePolicy();
            harness.Runtime.BumpGeneration(2, harness.Runtime.ConfiguredPath);
            harness.Runtime.UpdateDiscovery(
                new PhysicalDeviceIdentity(
                    PhysicalIdentityAvailability.Available,
                    null,
                    "disk-b",
                    "model",
                    @"\\.\PhysicalDrive0",
                    null),
                filesystem: null,
                controllerId: null,
                DateTimeOffset.UtcNow);

            // Force Healthy for policy target states after bump left Discovering-like state from ctor rules.
            // Generation bump does not change state; ensure Healthy for apply attempt against old epoch.
            _ = harness.Registry.Transition(harness.VolumeId, StorageVolumeState.Discovering, DateTimeOffset.UtcNow);
            // After bump, state may still be Healthy from before — BumpGeneration doesn't change state.
            var snap = new SmartHealthSnapshot
            {
                Health = SmartHealthState.Critical,
                Protocol = SmartDeviceProtocol.Ata,
                CollectedAtUtc = DateTimeOffset.UtcNow,
                ConditionCategory = SmartConditionCategory.MediaReliability,
                MediaFailureConfirmed = true,
            };

            Assert.False(policy.TryApply("jbod-1006", generation: 1, snap, DateTimeOffset.UtcNow, "serial:disk-a"));
            Assert.False(harness.Runtime.SmartMediaFailureLatched);
        }
        /// <summary>
        /// Verifies late result durable key mismatch does not apply.
        /// </summary>
        [Fact]
        public void LateResult_DurableKeyMismatch_DoesNotApply()
        {
            using var harness = VolumeHarness.Create("jbod-1007");
            harness.Runtime.UpdateDiscovery(
                new PhysicalDeviceIdentity(
                    PhysicalIdentityAvailability.Available,
                    null,
                    "disk-b",
                    "model",
                    @"\\.\PhysicalDrive1",
                    null),
                null,
                null,
                DateTimeOffset.UtcNow);

            var policy = harness.CreatePolicy();
            var snap = EnvSnapshot(SmartHealthState.Warning);
            Assert.False(policy.TryApply("jbod-1007", 1, snap, DateTimeOffset.UtcNow, "serial:disk-a"));
            Assert.Equal(StorageVolumeState.Healthy, harness.Runtime.State);
        }
        /// <summary>
        /// Verifies sibling healthy volume remains advertised when peer fails.
        /// </summary>
        [Fact]
        public void SiblingHealthyVolume_RemainsAdvertised_WhenPeerFails()
        {
            var inventory = Path.Join(Path.GetTempPath(), "smart-sib-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(inventory);
            try
            {
                var spool = Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = Path.Join(inventory, "hot"), MaxBytes = 100 },
                    ROCache =
                    [
                        new StorageROCacheOptions { Path = @"Z:\a", VolumeId = "jbod-1008" },
                        new StorageROCacheOptions { Path = @"Z:\b", VolumeId = "jbod-1009" },
                    ],
                });
                var registry = new StorageVolumeRegistry(spool, new SqliteStorageVolumeInventoryStore(Path.Join(inventory, "StorageMetadataDB.sqlite")));
                registry.InitializeFromConfiguration(spool.Value, DateTimeOffset.UtcNow);
                BringToHealthy(registry, new StorageVolumeId("jbod-1008"));
                BringToHealthy(registry, new StorageVolumeId("jbod-1009"));
                MarkFilesystemAvailable(registry.GetRequired(new StorageVolumeId("jbod-1008")));
                MarkFilesystemAvailable(registry.GetRequired(new StorageVolumeId("jbod-1009")));

                var policy = new SmartVolumeHealthPolicy(registry, Options.Create(new StorageSmartOptions()));
                Assert.True(policy.TryApply(
                    "jbod-1008",
                    1,
                    new SmartHealthSnapshot
                    {
                        Health = SmartHealthState.Critical,
                        Protocol = SmartDeviceProtocol.Ata,
                        CollectedAtUtc = DateTimeOffset.UtcNow,
                        ConditionCategory = SmartConditionCategory.MediaReliability,
                        MediaFailureConfirmed = true,
                    },
                    DateTimeOffset.UtcNow,
                    "serial:bad"));

                var statuses = registry.GetCapacityStatuses();
                Assert.Contains(statuses, s => s.Path.EndsWith("a", StringComparison.Ordinal) && !s.IncludedInAggregate);
                Assert.Contains(statuses, s => s.Path.EndsWith("b", StringComparison.Ordinal) && s.IncludedInAggregate);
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
        /// Supports EnvSnapshot for the surrounding StorageService test.
        /// </summary>
        /// <param name="health">The health argument.</param>
        private static SmartHealthSnapshot EnvSnapshot(SmartHealthState health) =>
            new()
            {
                Health = health,
                Protocol = SmartDeviceProtocol.Ata,
                CollectedAtUtc = DateTimeOffset.UtcNow,
                ConditionCategory = SmartConditionCategory.Environmental,
                EnvironmentalCondition = true,
                MediaFailureConfirmed = false,
                Reasons = ["Temperature warning"],
            };

        /// <summary>
        /// Verifies bring to healthy.
        /// </summary>
        /// <param name="registry">The registry argument.</param>
        /// <param name="id">Hashed message-id digest under test.</param>
        private static void BringToHealthy(StorageVolumeRegistry registry, StorageVolumeId id)
        {
            Assert.True(registry.Transition(id, StorageVolumeState.Discovering, DateTimeOffset.UtcNow));
            Assert.True(registry.Transition(id, StorageVolumeState.Present, DateTimeOffset.UtcNow));
            Assert.True(registry.Transition(id, StorageVolumeState.Validating, DateTimeOffset.UtcNow));
            Assert.True(registry.Transition(id, StorageVolumeState.Healthy, DateTimeOffset.UtcNow));
        }

        /// <summary>
        /// Verifies mark filesystem available.
        /// </summary>
        /// <param name="runtime">Canonical StorageServer runtime options.</param>
        private static void MarkFilesystemAvailable(StorageVolumeRuntime runtime)
        {
            runtime.UpdateDiscovery(
                PhysicalDeviceIdentity.Unknown,
                new FilesystemIdentity(
                    "uuid-" + runtime.VolumeId.Value,
                    "ntfs",
                    runtime.ConfiguredPath,
                    IsMountPoint: true,
                    TotalBytes: 1_000_000,
                    UsedBytes: 400_000,
                    AvailableBytes: 600_000,
                    Available: true,
                    Error: null),
                null,
                DateTimeOffset.UtcNow);
        }

        /// <summary>
        /// VolumeHarness test support type.
        /// </summary>
        private sealed class VolumeHarness : IDisposable
        {
            /// <summary>
            /// Verifies inventory.
            /// </summary>
            private readonly string _inventory;

            /// <summary>
            /// Creates a VolumeHarness instance for the surrounding test scenario.
            /// </summary>
            /// <param name="inventory">The inventory argument.</param>
            /// <param name="registry">The registry argument.</param>
            /// <param name="volumeId">Configured JBOD volume id.</param>
            private VolumeHarness(string inventory, StorageVolumeRegistry registry, StorageVolumeId volumeId)
            {
                _inventory = inventory;
                Registry = registry;
                VolumeId = volumeId;
            }

            /// <summary>
            /// Exposes Registry for test assertions and scripting.
            /// </summary>
            public StorageVolumeRegistry Registry { get; }

            /// <summary>
            /// Exposes VolumeId for test assertions and scripting.
            /// </summary>
            public StorageVolumeId VolumeId { get; }

            /// <summary>
            /// Supports Runtime for the surrounding StorageService test.
            /// </summary>
            /// <param name="VolumeId">The VolumeId argument.</param>
            public StorageVolumeRuntime Runtime => Registry.GetRequired(VolumeId);

            /// <summary>
            /// Supports Create for the surrounding StorageService test.
            /// </summary>
            /// <param name="volumeIdText">The volumeIdText argument.</param>
            public static VolumeHarness Create(string volumeIdText)
            {
                var inventory = Path.Join(Path.GetTempPath(), "smart-pol-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(inventory);
                var spool = Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions { Path = Path.Join(inventory, "hot"), MaxBytes = 100 },
                    ROCache = [new StorageROCacheOptions { Path = @"Z:\", VolumeId = volumeIdText }],
                });
                var registry = new StorageVolumeRegistry(spool, new SqliteStorageVolumeInventoryStore(Path.Join(inventory, "StorageMetadataDB.sqlite")));
                registry.InitializeFromConfiguration(spool.Value, DateTimeOffset.UtcNow);
                var volumeId = new StorageVolumeId(volumeIdText);
                BringToHealthy(registry, volumeId);
                MarkFilesystemAvailable(registry.GetRequired(volumeId));
                var runtime = registry.GetRequired(volumeId);
                runtime.UpdateDiscovery(
                    new PhysicalDeviceIdentity(
                        PhysicalIdentityAvailability.Available,
                        null,
                        "disk-a",
                        "model",
                        @"\\.\PhysicalDrive0",
                        null),
                    new FilesystemIdentity(
                        "uuid-" + volumeIdText,
                        "ntfs",
                        runtime.ConfiguredPath,
                        IsMountPoint: true,
                        TotalBytes: 1_000_000,
                        UsedBytes: 400_000,
                        AvailableBytes: 600_000,
                        Available: true,
                        Error: null),
                    null,
                    DateTimeOffset.UtcNow);
                return new VolumeHarness(inventory, registry, volumeId);
            }

            /// <summary>
            /// Supports CreatePolicy for the surrounding StorageService test.
            /// </summary>
            public SmartVolumeHealthPolicy CreatePolicy() =>
                new(Registry, Options.Create(new StorageSmartOptions()));

            /// <summary>
            /// Releases owned resources and deletes temporary directories when configured.
            /// </summary>
            public void Dispose()
            {
                try
                {
                    Directory.Delete(_inventory, true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }
    }
}

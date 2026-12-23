using System.Text;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Migration destination health gate: predictive/critical/stale SMART, missing or read-only volume, mid-copy degradation abort with temp cleanup, and preservation of hot source.
    /// </summary>
    public sealed class HotSegmentMigrationHealthTests
    {
        /// <summary>
        /// Verifies healthy destination allows migration.
        /// </summary>
        [Fact]
        public async Task HealthyDestination_AllowsMigration()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-ok");
            Directory.CreateDirectory(jbod);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetEligible("jbod-0000");
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = CreateService(h, jbod, "jbod-0000", "disk:ok", health, metrics);

            await svc.StartAsync(CancellationToken.None);
            // SealActive leaves the remainder segment on hot after the first full rotation; wait until
            // every claimable hot file has migrated — Succeeded >= 1 alone can observe a partial drain.
            await WaitForAsync(
                () => metrics.Succeeded >= 1
                      && SegmentPathLayout.EnumerateHotSegmentFiles(h.Root).Count() == 0,
                TimeSpan.FromSeconds(30));
            Assert.True(metrics.Succeeded >= 1);
            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentFiles(h.Root).ToArray());
            Assert.NotEmpty(SegmentPathLayout.EnumerateColdSegmentFiles(jbod).ToArray());
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies smart predictive failure prevents migration and preserves hot.
        /// </summary>
        [Fact]
        public async Task SmartPredictiveFailure_PreventsMigration_AndPreservesHot()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-warn");
            Directory.CreateDirectory(jbod);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetIneligible(
                "jbod-0000",
                "smart-health-warning",
                volumeState: StorageVolumeState.Degraded,
                smart: SmartHealthState.Warning);
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = CreateService(h, jbod, "jbod-0000", "disk:warn", health, metrics);

            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.HealthPauses >= 1, TimeSpan.FromSeconds(10));
            await Task.Delay(200);
            Assert.Equal(0, metrics.Succeeded);
            Assert.True(h.Store.HotRetainedBytes > 0);
            Assert.NotEmpty(SegmentPathLayout.EnumerateHotSegmentFiles(h.Root).ToArray());
            Assert.Empty(SegmentPathLayout.EnumerateColdSegmentFiles(jbod).ToArray());
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies smart critical prevents migration.
        /// </summary>
        [Fact]
        public async Task SmartCritical_PreventsMigration()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-crit");
            Directory.CreateDirectory(jbod);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetIneligible(
                "jbod-0000",
                "smart-health-critical",
                smart: SmartHealthState.Critical);
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = CreateService(h, jbod, "jbod-0000", "disk:crit", health, metrics);

            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.HealthPauses >= 1, TimeSpan.FromSeconds(10));
            Assert.Equal(0, metrics.Succeeded);
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies stale or unavailable smart prevents migration.
        /// </summary>
        [Fact]
        public async Task StaleOrUnavailableSmart_PreventsMigration()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-stale");
            Directory.CreateDirectory(jbod);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetIneligible(
                "jbod-0000",
                "smart-observation-stale",
                volumeState: StorageVolumeState.Healthy,
                smart: SmartHealthState.Healthy,
                smartFresh: false);
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = CreateService(h, jbod, "jbod-0000", "disk:stale", health, metrics);

            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.HealthPauses >= 1, TimeSpan.FromSeconds(10));
            Assert.Equal(0, metrics.Succeeded);
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies missing volume prevents migration.
        /// </summary>
        [Fact]
        public async Task MissingVolume_PreventsMigration()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-miss");
            Directory.CreateDirectory(jbod);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetIneligible(
                "jbod-0000",
                "volume-not-healthy",
                volumeState: StorageVolumeState.Missing,
                smart: null);
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = CreateService(h, jbod, "jbod-0000", "disk:miss", health, metrics);

            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.HealthPauses >= 1, TimeSpan.FromSeconds(10));
            Assert.Equal(0, metrics.Succeeded);
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies read only volume prevents migration.
        /// </summary>
        [Fact]
        public async Task ReadOnlyVolume_PreventsMigration()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-ro");
            Directory.CreateDirectory(jbod);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetIneligible(
                "jbod-0000",
                "volume-not-healthy",
                volumeState: StorageVolumeState.Failed,
                smart: SmartHealthState.Healthy,
                detail: "failureKind=ReadOnlyFilesystem");
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = CreateService(h, jbod, "jbod-0000", "disk:ro", health, metrics);

            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.HealthPauses >= 1, TimeSpan.FromSeconds(10));
            Assert.Equal(0, metrics.Succeeded);
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies health degradation during copy aborts cleans temp releases claim preserves hot.
        /// </summary>
        [Fact]
        public async Task HealthDegradationDuringCopy_Aborts_CleansTemp_ReleasesClaim_PreservesHot()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-abort");
            Directory.CreateDirectory(jbod);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetEligible("jbod-0000");
            // Startup Evaluate (#1) + pre-claim gate (#2) succeed; pre-write RequireEligible (#3) aborts.
            health.FailAfterGlobalEvaluates(2);
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = CreateService(h, jbod, "jbod-0000", "disk:abort", health, metrics);

            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.HealthAborts >= 1, TimeSpan.FromSeconds(30));
            Assert.Equal(0, metrics.Succeeded);
            Assert.True(metrics.HealthAborts >= 1);
            Assert.True(h.Store.HotRetainedBytes > 0);
            Assert.Empty(SegmentPathLayout.EnumerateColdSegmentFiles(jbod).ToArray());
            Assert.DoesNotContain(
                Directory.EnumerateFiles(jbod, "*", SearchOption.AllDirectories),
                static f => f.EndsWith(".mig.tmp", StringComparison.OrdinalIgnoreCase));

            // Claim must be releasable again.
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var again));
            h.Store.ReleaseHotMigrationClaim(again.SegmentId);
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies volume io failure interrupts migration preserves hot.
        /// </summary>
        [Fact]
        public async Task VolumeIoFailure_InterruptsMigration_PreservesHot()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-io");
            Directory.CreateDirectory(jbod);
            var health = new ScriptableJbodMigrationDestinationHealth();
            // Pause until the destination path is sabotaged, then admit writes so I/O fails.
            health.SetIneligible(
                "jbod-0000",
                "volume-not-healthy",
                volumeState: StorageVolumeState.Missing);
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = CreateService(h, jbod, "jbod-0000", "disk:io", health, metrics);
            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.HealthPauses >= 1, TimeSpan.FromSeconds(10));

            Directory.Delete(jbod, recursive: true);
            await File.WriteAllTextAsync(jbod, "not-a-directory");
            health.SetEligible("jbod-0000");

            await WaitForAsync(() => metrics.Failed >= 1, TimeSpan.FromSeconds(30));
            Assert.Equal(0, metrics.Succeeded);
            Assert.True(h.Store.HotRetainedBytes > 0);
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            Assert.True(File.Exists(victim.Path));
            h.Store.ReleaseHotMigrationClaim(victim.SegmentId);
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies health recovery allows migration to resume.
        /// </summary>
        [Fact]
        public async Task HealthRecovery_AllowsMigrationToResume()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-recover");
            Directory.CreateDirectory(jbod);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetIneligible(
                "jbod-0000",
                "smart-health-warning",
                smart: SmartHealthState.Warning);
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = CreateService(
                h,
                jbod,
                "jbod-0000",
                "disk:recover",
                health,
                metrics,
                poll: TimeSpan.FromMilliseconds(20));

            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.HealthPauses >= 1, TimeSpan.FromSeconds(10));
            Assert.Equal(0, metrics.Succeeded);

            health.SetEligible("jbod-0000");
            await WaitForAsync(() => metrics.Succeeded >= 1, TimeSpan.FromSeconds(30));
            Assert.True(metrics.Succeeded >= 1);
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies identity mismatch on one jbod does not stop healthy sibling.
        /// </summary>
        [Fact]
        public async Task IdentityMismatchOnOneJbod_DoesNotStopHealthySibling()
        {
            await using var h = await CreateStoreHarnessAsync(fullSegments: 2, capacityBytes: 2 * 1024 * 1024);
            var jbod0 = Path.Join(h.TempRoot, "jbod-id0");
            var jbod1 = Path.Join(h.TempRoot, "jbod-id1");
            Directory.CreateDirectory(jbod0);
            Directory.CreateDirectory(jbod1);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetIneligible(
                "jbod-0000",
                "physical-identity-changed",
                volumeState: StorageVolumeState.Healthy,
                smart: SmartHealthState.Healthy);
            health.SetEligible("jbod-0001");
            var metrics = new HotSegmentMigrationMetrics();
            var resolver = new MappedDiskResolver(new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [Path.GetFullPath(jbod0)] = "disk:mismatch",
                [Path.GetFullPath(jbod1)] = "disk:ok",
            });
            await using var svc = new HotSegmentMigrationService(
                Microsoft.Extensions.Options.Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions
                    {
                        Path = h.Root,
                        MaxBytes = 1L << 40,
                        Migration = new HotSegmentMigrationOptions
                        {
                            CopyBufferBytes = 256 * 1024,
                            PollInterval = TimeSpan.FromMilliseconds(20),
                            RetryBackoff = TimeSpan.FromMilliseconds(50),
                        },
                    },
                    ROCache =
                    [
                        new StorageROCacheOptions { Path = jbod0, VolumeId = "jbod-0000" },
                        new StorageROCacheOptions { Path = jbod1, VolumeId = "jbod-0001" },
                    ],
                }),
                h.Store,
                resolver,
                health,
                new PermissiveColdJbodCapacityCoordinator(),
                metrics,
                Microsoft.Extensions.Logging.Abstractions.NullLogger<HotSegmentMigrationService>.Instance);

            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.Succeeded >= 1, TimeSpan.FromSeconds(30));
            Assert.True(metrics.Succeeded >= 1);
            Assert.Empty(SegmentPathLayout.EnumerateColdSegmentFiles(jbod0).ToArray());
            Assert.NotEmpty(SegmentPathLayout.EnumerateColdSegmentFiles(jbod1).ToArray());
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies unhealthy jbod does not stop healthy sibling worker.
        /// </summary>
        [Fact]
        public async Task UnhealthyJbod_DoesNotStopHealthySiblingWorker()
        {
            await using var h = await CreateStoreHarnessAsync(fullSegments: 2, capacityBytes: 2 * 1024 * 1024);
            var jbod0 = Path.Join(h.TempRoot, "jbod0");
            var jbod1 = Path.Join(h.TempRoot, "jbod1");
            Directory.CreateDirectory(jbod0);
            Directory.CreateDirectory(jbod1);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetIneligible(
                "jbod-0000",
                "smart-health-critical",
                smart: SmartHealthState.Critical);
            health.SetEligible("jbod-0001");
            var metrics = new HotSegmentMigrationMetrics();
            var resolver = new MappedDiskResolver(new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [Path.GetFullPath(jbod0)] = "disk:bad",
                [Path.GetFullPath(jbod1)] = "disk:good",
            });
            await using var svc = new HotSegmentMigrationService(
                Microsoft.Extensions.Options.Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions
                    {
                        Path = h.Root,
                        MaxBytes = 1L << 40,
                        Migration = new HotSegmentMigrationOptions
                        {
                            CopyBufferBytes = 256 * 1024,
                            PollInterval = TimeSpan.FromMilliseconds(20),
                            RetryBackoff = TimeSpan.FromMilliseconds(50),
                        },
                    },
                    ROCache =
                    [
                        new StorageROCacheOptions { Path = jbod0, VolumeId = "jbod-0000" },
                        new StorageROCacheOptions { Path = jbod1, VolumeId = "jbod-0001" },
                    ],
                }),
                h.Store,
                resolver,
                health,
                new PermissiveColdJbodCapacityCoordinator(),
                metrics,
                Microsoft.Extensions.Logging.Abstractions.NullLogger<HotSegmentMigrationService>.Instance);

            await svc.StartAsync(CancellationToken.None);
            Assert.Equal(2, svc.WorkerCount);
            await WaitForAsync(() => metrics.Succeeded >= 1, TimeSpan.FromSeconds(30));
            Assert.True(metrics.Succeeded >= 1);
            Assert.Empty(SegmentPathLayout.EnumerateColdSegmentFiles(jbod0).ToArray());
            Assert.NotEmpty(SegmentPathLayout.EnumerateColdSegmentFiles(jbod1).ToArray());
            Assert.True(metrics.HealthPauses >= 1);
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies physical identity mismatch aborts writes preserves hot.
        /// </summary>
        [Fact]
        public async Task PhysicalIdentityMismatch_AbortsWrites_PreservesHot()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-id");
            Directory.CreateDirectory(jbod);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetIneligible(
                "jbod-0000",
                "volume-not-healthy",
                volumeState: StorageVolumeState.Suspect);
            var resolver = new MutableMappedDiskResolver(
                Path.GetFullPath(jbod),
                initialKey: "disk:bound",
                flippedKey: "disk:replaced");
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = new HotSegmentMigrationService(
                Microsoft.Extensions.Options.Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions
                    {
                        Path = h.Root,
                        MaxBytes = 1L << 40,
                        Migration = new HotSegmentMigrationOptions
                        {
                            CopyBufferBytes = 256 * 1024,
                            PollInterval = TimeSpan.FromMilliseconds(20),
                            RetryBackoff = TimeSpan.FromMilliseconds(50),
                        },
                    },
                    ROCache = [new StorageROCacheOptions { Path = jbod, VolumeId = "jbod-0000" }],
                }),
                h.Store,
                resolver,
                health,
                new PermissiveColdJbodCapacityCoordinator(),
                metrics,
                Microsoft.Extensions.Logging.Abstractions.NullLogger<HotSegmentMigrationService>.Instance);

            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.HealthPauses >= 1, TimeSpan.FromSeconds(10));
            resolver.Flip();
            health.SetEligible("jbod-0000");
            await WaitForAsync(
                () => metrics.HealthPauses >= 2 || metrics.HealthAborts >= 1,
                TimeSpan.FromSeconds(30));
            Assert.Equal(0, metrics.Succeeded);
            Assert.True(h.Store.HotRetainedBytes > 0);
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies health warning does not delete existing cold segments.
        /// </summary>
        [Fact]
        public async Task HealthWarning_DoesNotDeleteExistingColdSegments()
        {
            await using var h = await CreateStoreHarnessAsync();
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Join(h.TempRoot, "jbod-keep-cold");
            var coldFinal = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
            File.Copy(victim.Path, coldFinal);
            h.Store.PublishColdSegmentLocation(victim, coldFinal, "jbod-0000");
            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(victim, CancellationToken.None);
            Assert.True(File.Exists(coldFinal));

            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetIneligible(
                "jbod-0000",
                "smart-health-warning",
                smart: SmartHealthState.Warning);
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = CreateService(h, jbod, "jbod-0000", "disk:keep", health, metrics);
            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.HealthPauses >= 1, TimeSpan.FromSeconds(10));
            Assert.True(File.Exists(coldFinal));
            Assert.True(h.Store.IsColdSegment(victim.SegmentId));
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies cold read reports unavailable when volume file missing.
        /// </summary>
        [Fact]
        public async Task ColdRead_ReportsUnavailable_WhenVolumeFileMissing()
        {
            await using var h = await CreateStoreHarnessAsync();
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Join(h.TempRoot, "jbod-read");
            var coldFinal = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
            File.Copy(victim.Path, coldFinal);
            h.Store.PublishColdSegmentLocation(victim, coldFinal, "jbod-0000");
            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(victim, CancellationToken.None);

            File.Delete(coldFinal);
            var open = await h.Store.OpenReadAsync(h.FirstId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Unavailable, open.Status);
            Assert.Null(open.Stream);
        }

        /// <summary>
        /// Supports CreateService.
        /// </summary>
        /// <param name="h">The h argument.</param>
        /// <param name="jbod">The jbod argument.</param>
        /// <param name="volumeId">The volumeId argument.</param>
        /// <param name="diskKey">The diskKey argument.</param>
        /// <param name="health">The health argument.</param>
        /// <param name="metrics">The metrics argument.</param>
        private static HotSegmentMigrationService CreateService(
            StoreHarness h,
            string jbod,
            string volumeId,
            string diskKey,
            IJbodMigrationDestinationHealth health,
            HotSegmentMigrationMetrics metrics,
            TimeSpan? poll = null)
        {
            var resolver = new MappedDiskResolver(new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [Path.GetFullPath(jbod)] = diskKey,
            });
            return new HotSegmentMigrationService(
                Microsoft.Extensions.Options.Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions
                    {
                        Path = h.Root,
                        MaxBytes = 1L << 40,
                        Migration = new HotSegmentMigrationOptions
                        {
                            CopyBufferBytes = 256 * 1024,
                            PollInterval = poll ?? TimeSpan.FromMilliseconds(20),
                            RetryBackoff = TimeSpan.FromMilliseconds(50),
                        },
                    },
                    ROCache = [new StorageROCacheOptions { Path = jbod, VolumeId = volumeId }],
                }),
                h.Store,
                resolver,
                health,
                new PermissiveColdJbodCapacityCoordinator(),
                metrics,
                Microsoft.Extensions.Logging.Abstractions.NullLogger<HotSegmentMigrationService>.Instance);
        }

        /// <summary>
        /// Verifies wait for.
        /// </summary>
        /// <param name="condition">The condition argument.</param>
        /// <param name="timeout">The timeout argument.</param>
        private static async Task WaitForAsync(Func<bool> condition, TimeSpan timeout)
        {
            var deadline = DateTime.UtcNow + timeout;
            while (DateTime.UtcNow < deadline)
            {
                if (condition())
                {
                    return;
                }

                await Task.Delay(25);
            }

            Assert.True(condition(), "Timed out waiting for condition.");
        }

        /// <summary>
        /// Verifies create store harness.
        /// </summary>
        /// <param name="fullSegments">The fullSegments argument.</param>
        /// <param name="capacityBytes">The capacityBytes argument.</param>
        private static async Task<StoreHarness> CreateStoreHarnessAsync(
            int fullSegments = 1,
            int capacityBytes = 4 * 1024 * 1024)
        {
            var temp = Path.Join(Path.GetTempPath(), "hot-mig-health-" + Guid.NewGuid().ToString("N"));
            var root = Path.Join(temp, "hot");
            Directory.CreateDirectory(root);
            var payload = new byte[96 * 1024];
            Random.Shared.NextBytes(payload);
            HashedMessageId firstId = default;

            await using (var store = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
            {
                RootDirectory = root,
                SegmentCapacityBytes = capacityBytes,
                LogicalMaxBytes = 1L << 30,
                PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
                DumpWriteChunkBytes = 256 * 1024,
            }))
            {
                await store.OpenAsync();
                var i = 0;
                while (CountFull(root, capacityBytes) < fullSegments)
                {
                    var mid = HashedMessageId.FromMessageId(Encoding.ASCII.GetBytes("<mig-h-" + i + "@test>"));
                    if (i == 0)
                    {
                        firstId = mid;
                    }

                    i++;
                    var r = await store.PublishAsync(mid, payload, CancellationToken.None);
                    Assert.Equal(HotArticlePublishStatus.Published, r.Status);
                }

                await store.SealActiveAsync();
                await store.WaitForIdleDumpAsync();
            }

            var live = new MemoryDumpSegmentStore(new MemoryDumpSegmentOptions
            {
                RootDirectory = root,
                SegmentCapacityBytes = capacityBytes,
                LogicalMaxBytes = 1L << 30,
                PersistenceMode = MemoryDumpPersistenceMode.NoForcedFlush,
            });
            await live.OpenAsync();
            return new StoreHarness(temp, root, live, firstId);
        }

        /// <summary>
        /// Supports CountFull.
        /// </summary>
        /// <param name="root">Filesystem root directory.</param>
        /// <param name="capacity">SegmentCapacityBytes.</param>
        private static int CountFull(string root, int capacity)
        {
            if (!Directory.Exists(root))
            {
                return 0;
            }

            var threshold = (long)(capacity * 0.85);
            return SegmentPathLayout.EnumerateHotSegmentFiles(root)
                .Count(f => new FileInfo(f).Length >= threshold);
        }

        /// <summary>
        /// MappedDiskResolver test support type.
        /// </summary>
        private sealed class MappedDiskResolver : IJbodPhysicalDiskIdentityResolver
        {
            /// <summary>
            /// _map for the harness.
            /// </summary>
            private readonly Dictionary<string, string> _map;

            /// <summary>
            /// Test disk resolver that returns a fixed path-to-durable-key mapping.
            /// </summary>
            /// <param name="string">The string argument.</param>
            /// <param name="map">The map argument.</param>
            public MappedDiskResolver(Dictionary<string, string> map) => _map = map;

            /// <summary>
            /// Supports ResolveRequired.
            /// </summary>
            /// <param name="configuredPath">The configuredPath argument.</param>
            public JbodPhysicalDiskIdentity ResolveRequired(string configuredPath)
            {
                var full = Path.GetFullPath(configuredPath);
                foreach (var pair in _map)
                {
                    if (string.Equals(Path.GetFullPath(pair.Key), full, StringComparison.OrdinalIgnoreCase))
                    {
                        return new JbodPhysicalDiskIdentity(pair.Value, full, "mapped");
                    }
                }

                throw new InvalidOperationException("unmapped " + full);
            }
        }

        /// <summary>
        /// MutableMappedDiskResolver test support type.
        /// </summary>
        private sealed class MutableMappedDiskResolver : IJbodPhysicalDiskIdentityResolver
        {
            /// <summary>
            /// _fullPath for the harness.
            /// </summary>
            private readonly string _fullPath;
            /// <summary>
            /// _initialKey for the harness.
            /// </summary>
            private readonly string _initialKey;
            /// <summary>
            /// _flippedKey for the harness.
            /// </summary>
            private readonly string _flippedKey;
            /// <summary>
            /// _flipped for the harness.
            /// </summary>
            private int _flipped;

            /// <summary>
            /// Test disk resolver that can flip the durable key mid-scenario.
            /// </summary>
            /// <param name="fullPath">The fullPath argument.</param>
            /// <param name="initialKey">The initialKey argument.</param>
            /// <param name="flippedKey">The flippedKey argument.</param>
            public MutableMappedDiskResolver(string fullPath, string initialKey, string flippedKey)
            {
                _fullPath = Path.GetFullPath(fullPath);
                _initialKey = initialKey;
                _flippedKey = flippedKey;
            }

            /// <summary>
            /// Verifies flip.
            /// </summary>
            /// <param name="_flipped">The _flipped argument.</param>
            public void Flip() => Interlocked.Exchange(ref _flipped, 1);

            /// <summary>
            /// Supports ResolveRequired.
            /// </summary>
            /// <param name="configuredPath">The configuredPath argument.</param>
            public JbodPhysicalDiskIdentity ResolveRequired(string configuredPath)
            {
                var full = Path.GetFullPath(configuredPath);
                if (!string.Equals(full, _fullPath, StringComparison.OrdinalIgnoreCase))
                {
                    throw new InvalidOperationException("unmapped " + full);
                }

                var key = Volatile.Read(ref _flipped) == 0 ? _initialKey : _flippedKey;
                return new JbodPhysicalDiskIdentity(key, full, "mutable");
            }
        }

        /// <summary>
        /// Temp multi-tier store harness (hot, cold JBOD paths, optional IoGate set) for OpenRead policy tests.
        /// </summary>
        private sealed class StoreHarness : IAsyncDisposable
        {
            /// <summary>
            /// Creates a harness owning temporary directories and the opened store under test.
            /// </summary>
            /// <param name="tempRoot">The tempRoot argument.</param>
            /// <param name="root">The root argument.</param>
            /// <param name="store">The store argument.</param>
            /// <param name="firstId">The firstId argument.</param>
            public StoreHarness(string tempRoot, string root, MemoryDumpSegmentStore store, HashedMessageId firstId)
            {
                TempRoot = tempRoot;
                Root = root;
                Store = store;
                FirstId = firstId;
            }

            /// <summary>
            /// TempRoot for the harness.
            /// </summary>
            public string TempRoot { get; }

            /// <summary>
            /// Temporary filesystem root owned by the harness.
            /// </summary>
            /// <value>Temporary filesystem root owned by the harness.</value>
            public string Root { get; }

            /// <summary>
            /// Opened MemoryDumpSegmentStore under test.
            /// </summary>
            /// <value>Opened MemoryDumpSegmentStore under test.</value>
            public MemoryDumpSegmentStore Store { get; }

            /// <summary>
            /// FirstId for the harness.
            /// </summary>
            public HashedMessageId FirstId { get; }

            /// <summary>
            /// Releases owned store/index resources and deletes temporary directories when configured.
            /// </summary>
            public async ValueTask DisposeAsync()
            {
                await Store.DisposeAsync().ConfigureAwait(false);
                try
                {
                    Directory.Delete(TempRoot, true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }
    }
}
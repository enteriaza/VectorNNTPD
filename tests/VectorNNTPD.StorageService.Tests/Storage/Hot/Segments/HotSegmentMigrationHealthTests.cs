using System.Text;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    public sealed class HotSegmentMigrationHealthTests
    {
        [Fact]
        public async Task HealthyDestination_AllowsMigration()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Combine(h.TempRoot, "jbod-ok");
            Directory.CreateDirectory(jbod);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetEligible("jbod-0000");
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = CreateService(h, jbod, "jbod-0000", "disk:ok", health, metrics);

            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.Succeeded >= 1, TimeSpan.FromSeconds(30));
            Assert.True(metrics.Succeeded >= 1);
            Assert.Empty(SegmentPathLayout.EnumerateHotSegmentFiles(h.Root).ToArray());
            Assert.NotEmpty(SegmentPathLayout.EnumerateColdSegmentFiles(jbod).ToArray());
            await svc.StopAsync(CancellationToken.None);
        }

        [Fact]
        public async Task SmartPredictiveFailure_PreventsMigration_AndPreservesHot()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Combine(h.TempRoot, "jbod-warn");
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

        [Fact]
        public async Task SmartCritical_PreventsMigration()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Combine(h.TempRoot, "jbod-crit");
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

        [Fact]
        public async Task StaleOrUnavailableSmart_PreventsMigration()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Combine(h.TempRoot, "jbod-stale");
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

        [Fact]
        public async Task MissingVolume_PreventsMigration()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Combine(h.TempRoot, "jbod-miss");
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

        [Fact]
        public async Task ReadOnlyVolume_PreventsMigration()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Combine(h.TempRoot, "jbod-ro");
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

        [Fact]
        public async Task HealthDegradationDuringCopy_Aborts_CleansTemp_ReleasesClaim_PreservesHot()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Combine(h.TempRoot, "jbod-abort");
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

        [Fact]
        public async Task VolumeIoFailure_InterruptsMigration_PreservesHot()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Combine(h.TempRoot, "jbod-io");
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

        [Fact]
        public async Task HealthRecovery_AllowsMigrationToResume()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Combine(h.TempRoot, "jbod-recover");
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

        [Fact]
        public async Task IdentityMismatchOnOneJbod_DoesNotStopHealthySibling()
        {
            await using var h = await CreateStoreHarnessAsync(fullSegments: 2, capacityBytes: 2 * 1024 * 1024);
            var jbod0 = Path.Combine(h.TempRoot, "jbod-id0");
            var jbod1 = Path.Combine(h.TempRoot, "jbod-id1");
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
                    Hot = new StorageHotSpoolOptions
                    {
                        Directory = h.Root,
                        MaxBytes = 1L << 40,
                        Migration = new HotSegmentMigrationOptions
                        {
                            CopyBufferBytes = 256 * 1024,
                            PollInterval = TimeSpan.FromMilliseconds(20),
                            RetryBackoff = TimeSpan.FromMilliseconds(50),
                        },
                    },
                    Jbod =
                    [
                        new StorageJbodSpoolOptions { Path = jbod0, VolumeId = "jbod-0000" },
                        new StorageJbodSpoolOptions { Path = jbod1, VolumeId = "jbod-0001" },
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

        [Fact]
        public async Task UnhealthyJbod_DoesNotStopHealthySiblingWorker()
        {
            await using var h = await CreateStoreHarnessAsync(fullSegments: 2, capacityBytes: 2 * 1024 * 1024);
            var jbod0 = Path.Combine(h.TempRoot, "jbod0");
            var jbod1 = Path.Combine(h.TempRoot, "jbod1");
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
                    Hot = new StorageHotSpoolOptions
                    {
                        Directory = h.Root,
                        MaxBytes = 1L << 40,
                        Migration = new HotSegmentMigrationOptions
                        {
                            CopyBufferBytes = 256 * 1024,
                            PollInterval = TimeSpan.FromMilliseconds(20),
                            RetryBackoff = TimeSpan.FromMilliseconds(50),
                        },
                    },
                    Jbod =
                    [
                        new StorageJbodSpoolOptions { Path = jbod0, VolumeId = "jbod-0000" },
                        new StorageJbodSpoolOptions { Path = jbod1, VolumeId = "jbod-0001" },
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

        [Fact]
        public async Task PhysicalIdentityMismatch_AbortsWrites_PreservesHot()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Combine(h.TempRoot, "jbod-id");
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
                    Hot = new StorageHotSpoolOptions
                    {
                        Directory = h.Root,
                        MaxBytes = 1L << 40,
                        Migration = new HotSegmentMigrationOptions
                        {
                            CopyBufferBytes = 256 * 1024,
                            PollInterval = TimeSpan.FromMilliseconds(20),
                            RetryBackoff = TimeSpan.FromMilliseconds(50),
                        },
                    },
                    Jbod = [new StorageJbodSpoolOptions { Path = jbod, VolumeId = "jbod-0000" }],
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

        [Fact]
        public async Task HealthWarning_DoesNotDeleteExistingColdSegments()
        {
            await using var h = await CreateStoreHarnessAsync();
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Combine(h.TempRoot, "jbod-keep-cold");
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

        [Fact]
        public async Task ColdRead_ReportsUnavailable_WhenVolumeFileMissing()
        {
            await using var h = await CreateStoreHarnessAsync();
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Combine(h.TempRoot, "jbod-read");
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
                    Hot = new StorageHotSpoolOptions
                    {
                        Directory = h.Root,
                        MaxBytes = 1L << 40,
                        Migration = new HotSegmentMigrationOptions
                        {
                            CopyBufferBytes = 256 * 1024,
                            PollInterval = poll ?? TimeSpan.FromMilliseconds(20),
                            RetryBackoff = TimeSpan.FromMilliseconds(50),
                        },
                    },
                    Jbod = [new StorageJbodSpoolOptions { Path = jbod, VolumeId = volumeId }],
                }),
                h.Store,
                resolver,
                health,
                new PermissiveColdJbodCapacityCoordinator(),
                metrics,
                Microsoft.Extensions.Logging.Abstractions.NullLogger<HotSegmentMigrationService>.Instance);
        }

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

        private static async Task<StoreHarness> CreateStoreHarnessAsync(
            int fullSegments = 1,
            int capacityBytes = 4 * 1024 * 1024)
        {
            var temp = Path.Combine(Path.GetTempPath(), "hot-mig-health-" + Guid.NewGuid().ToString("N"));
            var root = Path.Combine(temp, "hot");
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

        private sealed class MappedDiskResolver : IJbodPhysicalDiskIdentityResolver
        {
            private readonly Dictionary<string, string> _map;

            public MappedDiskResolver(Dictionary<string, string> map) => _map = map;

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

        private sealed class MutableMappedDiskResolver : IJbodPhysicalDiskIdentityResolver
        {
            private readonly string _fullPath;
            private readonly string _initialKey;
            private readonly string _flippedKey;
            private int _flipped;

            public MutableMappedDiskResolver(string fullPath, string initialKey, string flippedKey)
            {
                _fullPath = Path.GetFullPath(fullPath);
                _initialKey = initialKey;
                _flippedKey = flippedKey;
            }

            public void Flip() => Interlocked.Exchange(ref _flipped, 1);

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

        private sealed class StoreHarness : IAsyncDisposable
        {
            public StoreHarness(string tempRoot, string root, MemoryDumpSegmentStore store, HashedMessageId firstId)
            {
                TempRoot = tempRoot;
                Root = root;
                Store = store;
                FirstId = firstId;
            }

            public string TempRoot { get; }

            public string Root { get; }

            public MemoryDumpSegmentStore Store { get; }

            public HashedMessageId FirstId { get; }

            public async ValueTask DisposeAsync()
            {
                await Store.DisposeAsync().ConfigureAwait(false);
                try
                {
                    Directory.Delete(TempRoot, true);
                }
                catch
                {
                }
            }
        }
    }
}

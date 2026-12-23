using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Storage.Smart;
using VectorNNTPD.StorageService.Storage.Volumes;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Cold JBOD fill policy: 80% of probed filesystem total, oldest-first eviction before reservation, per-volume reservation isolation, and reader-lease deferred deletes.
    /// </summary>
    public sealed class ColdJbodCapacityTests
    {
        /// <summary>
        /// Verifies policy maximum cold bytes uses integer eighty percent.
        /// </summary>
        [Fact]
        public void Policy_MaximumColdBytes_UsesIntegerEightyPercent()
        {
            Assert.Equal(80, ColdJbodCapacityPolicy.MaximumColdBytes(100));
            Assert.Equal(0, ColdJbodCapacityPolicy.MaximumColdBytes(0));
            Assert.Equal(17_600_000_000_000L, ColdJbodCapacityPolicy.MaximumColdBytes(22_000_000_000_000L));
            Assert.False(ColdJbodCapacityPolicy.WouldExceed(1000, 700, 100));
            Assert.True(ColdJbodCapacityPolicy.WouldExceed(1000, 700, 101));
        }

        /// <summary>
        /// Verifies below eighty percent permits reservation.
        /// </summary>
        [Fact]
        public async Task BelowEightyPercent_PermitsReservation()
        {
            await using var h = await CreateHarnessAsync();
            var probe = new ScriptableFileSystemCapacityProbe
            {
                TotalBytes = 10_000_000,
                AvailableBytes = 10_000_000,
            };
            var coordinator = new ColdJbodCapacityCoordinator(
                h.Store,
                probe,
                NullLogger<ColdJbodCapacityCoordinator>.Instance);

            var result = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: 1_000_000);
            Assert.True(result.Succeeded);
            Assert.Equal(8_000_000, result.Snapshot.MaximumColdBytes);
            Assert.NotNull(result.Reservation);
            coordinator.Complete(result.Reservation!.Value);
        }

        /// <summary>
        /// Verifies crossing eighty percent evicts oldest before reservation.
        /// </summary>
        [Fact]
        public async Task CrossingEightyPercent_EvictsOldestBeforeReservation()
        {
            await using var h = await CreateHarnessAsync(fullSegments: 2, capacityBytes: 2 * 1024 * 1024);
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var first));
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var second));
            Assert.True(first.SegmentId < second.SegmentId);

            PublishCold(h, first, "jbod-0000");
            PublishCold(h, second, "jbod-0000");
            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(first, CancellationToken.None);
            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(second, CancellationToken.None);

            // Ceiling equals both cold segments: new write requires evicting the oldest.
            var targetMax = checked(first.Length + second.Length);
            var total = targetMax;
            while (ColdJbodCapacityPolicy.MaximumColdBytes(total) < targetMax)
            {
                total++;
            }

            var probe = new ScriptableFileSystemCapacityProbe
            {
                TotalBytes = total,
                AvailableBytes = total,
            };
            var max = ColdJbodCapacityPolicy.MaximumColdBytes(total);
            Assert.True(ColdJbodCapacityPolicy.WouldExceed(total, targetMax, first.Length));
            Assert.False(ColdJbodCapacityPolicy.WouldExceed(total, second.Length, first.Length));
            Assert.Equal(max, ColdJbodCapacityPolicy.MaximumColdBytes(total));

            var coordinator = new ColdJbodCapacityCoordinator(
                h.Store,
                probe,
                NullLogger<ColdJbodCapacityCoordinator>.Instance);

            var beforeOldest = h.Store.MeasureColdUsage("jbod-0000", h.Jbod).OldestSegmentId;
            Assert.Equal(first.SegmentId, beforeOldest);

            var result = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: first.Length);
            Assert.True(result.Succeeded, result.Reason + ": " + result.Detail);
            Assert.False(h.Store.IsColdSegment(first.SegmentId));
            Assert.True(h.Store.IsColdSegment(second.SegmentId));
            Assert.False(File.Exists(SegmentPathLayout.GetColdSegmentPath(h.Jbod, first.SegmentId)));
            coordinator.Complete(result.Reservation!.Value);
        }

        /// <summary>
        /// Verifies eviction only affects destination volume.
        /// </summary>
        [Fact]
        public async Task Eviction_OnlyAffectsDestinationVolume()
        {
            await using var h = await CreateHarnessAsync(fullSegments: 3, capacityBytes: 2 * 1024 * 1024);
            var jbodB = Path.Join(h.TempRoot, "jbod-b");
            Directory.CreateDirectory(jbodB);
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var a));
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var b));
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var c));
            PublishCold(h, a, "jbod-0000");
            PublishCold(h, b, "jbod-0000");
            var coldC = SegmentPathLayout.GetColdSegmentPath(jbodB, c.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(coldC)!);
            File.Copy(c.Path, coldC);
            h.Store.PublishColdSegmentLocation(c, coldC, "jbod-0001");
            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(a, CancellationToken.None);
            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(b, CancellationToken.None);
            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(c, CancellationToken.None);

            var targetMax = checked(a.Length + b.Length);
            var total = targetMax;
            while (ColdJbodCapacityPolicy.MaximumColdBytes(total) < targetMax)
            {
                total++;
            }

            var probe = new ScriptableFileSystemCapacityProbe { TotalBytes = total, AvailableBytes = total };
            var coordinator = new ColdJbodCapacityCoordinator(
                h.Store,
                probe,
                NullLogger<ColdJbodCapacityCoordinator>.Instance);

            var result = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: a.Length);
            Assert.True(result.Succeeded, result.Detail);
            Assert.False(h.Store.IsColdSegment(a.SegmentId));
            Assert.True(h.Store.IsColdSegment(b.SegmentId));
            Assert.True(h.Store.IsColdSegment(c.SegmentId));
            Assert.True(File.Exists(coldC));
            coordinator.Complete(result.Reservation!.Value);
        }

        /// <summary>
        /// Verifies insufficient reclaimable capacity prevents reservation.
        /// </summary>
        [Fact]
        public async Task InsufficientReclaimableCapacity_PreventsReservation()
        {
            await using var h = await CreateHarnessAsync();
            var probe = new ScriptableFileSystemCapacityProbe
            {
                TotalBytes = 1_000,
                AvailableBytes = 1_000_000,
            };
            var max = ColdJbodCapacityPolicy.MaximumColdBytes(probe.TotalBytes);
            var coordinator = new ColdJbodCapacityCoordinator(
                h.Store,
                probe,
                NullLogger<ColdJbodCapacityCoordinator>.Instance);
            var result = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: max + 1);
            Assert.False(result.Succeeded);
            Assert.Equal("cold-capacity-exhausted", result.Reason);
        }

        /// <summary>
        /// Verifies reader lease defers cold delete and still counts capacity.
        /// </summary>
        [Fact]
        public async Task ReaderLease_DefersColdDelete_AndStillCountsCapacity()
        {
            await using var h = await CreateHarnessAsync(fullSegments: 2, capacityBytes: 2 * 1024 * 1024);
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var first));
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var second));
            PublishCold(h, first, "jbod-0000");
            PublishCold(h, second, "jbod-0000");
            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(first, CancellationToken.None);
            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(second, CancellationToken.None);

            // Open a cold read lease on the oldest segment.
            var open = await h.Store.OpenReadAsync(h.FirstId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);

            var total = checked((first.Length + second.Length + first.Length) * 100 / 80);
            var probe = new ScriptableFileSystemCapacityProbe { TotalBytes = total, AvailableBytes = total };
            var coordinator = new ColdJbodCapacityCoordinator(
                h.Store,
                probe,
                NullLogger<ColdJbodCapacityCoordinator>.Instance);

            // Eviction begins but file remains while lease held → pending still counted → may block.
            var result = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: first.Length);
            var usage = h.Store.MeasureColdUsage("jbod-0000", h.Jbod);
            Assert.True(usage.PendingDeleteBytes > 0 || !result.Succeeded || File.Exists(SegmentPathLayout.GetColdSegmentPath(h.Jbod, first.SegmentId)));
            await open.Stream!.DisposeAsync();

            // After lease release, drain may delete; re-acquire should succeed.
            var deadline = DateTime.UtcNow.AddSeconds(5);
            while (DateTime.UtcNow < deadline && File.Exists(SegmentPathLayout.GetColdSegmentPath(h.Jbod, first.SegmentId)))
            {
                await Task.Delay(20);
            }

            if (result.Succeeded)
            {
                coordinator.Release(result.Reservation!.Value);
            }

            result = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: first.Length);
            Assert.True(result.Succeeded, result.Reason + ": " + result.Detail);
            coordinator.Complete(result.Reservation!.Value);
        }

        /// <summary>
        /// Verifies concurrent reservations same jbod cannot overcommit.
        /// </summary>
        [Fact]
        public async Task ConcurrentReservations_SameJbod_CannotOvercommit()
        {
            await using var h = await CreateHarnessAsync();
            var probe = new ScriptableFileSystemCapacityProbe
            {
                TotalBytes = 1_000_000,
                AvailableBytes = 1_000_000,
            };
            var max = ColdJbodCapacityPolicy.MaximumColdBytes(probe.TotalBytes);
            var coordinator = new ColdJbodCapacityCoordinator(
                h.Store,
                probe,
                NullLogger<ColdJbodCapacityCoordinator>.Instance);

            var first = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: max);
            Assert.True(first.Succeeded);
            var second = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: 1);
            Assert.False(second.Succeeded);
            Assert.Equal("cold-capacity-exhausted", second.Reason);
            coordinator.Release(first.Reservation!.Value);
            var third = coordinator.TryAcquire("jbod-0000", h.Jbod, requiredBytes: max);
            Assert.True(third.Succeeded);
            coordinator.Complete(third.Reservation!.Value);
        }

        /// <summary>
        /// Verifies independent jbods can reserve concurrently.
        /// </summary>
        [Fact]
        public async Task IndependentJbods_CanReserveConcurrently()
        {
            await using var h = await CreateHarnessAsync();
            var jbodB = Path.Join(h.TempRoot, "jbod-b");
            Directory.CreateDirectory(jbodB);
            var probe = new ScriptableFileSystemCapacityProbe
            {
                TotalBytes = 1_000_000,
                AvailableBytes = 1_000_000,
            };
            var max = ColdJbodCapacityPolicy.MaximumColdBytes(probe.TotalBytes);
            var coordinator = new ColdJbodCapacityCoordinator(
                h.Store,
                probe,
                NullLogger<ColdJbodCapacityCoordinator>.Instance);

            var a = coordinator.TryAcquire("jbod-0000", h.Jbod, max);
            var b = coordinator.TryAcquire("jbod-0001", jbodB, max);
            Assert.True(a.Succeeded);
            Assert.True(b.Succeeded);
            coordinator.Complete(a.Reservation!.Value);
            coordinator.Complete(b.Reservation!.Value);
        }

        /// <summary>
        /// Verifies temp files count toward usage.
        /// </summary>
        [Fact]
        public async Task TempFiles_CountTowardUsage()
        {
            await using var h = await CreateHarnessAsync();
            var temp = SegmentPathLayout.GetColdSegmentMigrationTempPath(h.Jbod, 42);
            Directory.CreateDirectory(Path.GetDirectoryName(temp)!);
            var payload = new byte[250_000];
            await File.WriteAllBytesAsync(temp, payload);

            var usage = h.Store.MeasureColdUsage("jbod-0000", h.Jbod);
            Assert.Equal(payload.Length, usage.TemporaryMigrationBytes);
        }

        /// <summary>
        /// Verifies recovery reconstructs cold usage.
        /// </summary>
        [Fact]
        public async Task Recovery_ReconstructsColdUsage()
        {
            await using var h = await CreateHarnessAsync();
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            PublishCold(h, victim, "jbod-0000");
            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(victim, CancellationToken.None);

            h.Store.ReconcileColdInventory("jbod-0000", h.Jbod);
            var usage = h.Store.MeasureColdUsage("jbod-0000", h.Jbod);
            Assert.Equal(1, usage.SegmentCount);
            Assert.Equal(victim.Length, usage.ColdSegmentBytes);
        }

        /// <summary>
        /// Verifies volume capacity change recalculates ceiling.
        /// </summary>
        [Fact]
        public async Task VolumeCapacityChange_RecalculatesCeiling()
        {
            await using var h = await CreateHarnessAsync();
            var probe = new ScriptableFileSystemCapacityProbe
            {
                TotalBytes = 10_000_000,
                AvailableBytes = 10_000_000,
            };
            var coordinator = new ColdJbodCapacityCoordinator(
                h.Store,
                probe,
                NullLogger<ColdJbodCapacityCoordinator>.Instance);
            Assert.Equal(8_000_000, coordinator.GetSnapshot("jbod-0000", h.Jbod).MaximumColdBytes);
            probe.TotalBytes = 5_000_000;
            Assert.Equal(4_000_000, coordinator.GetSnapshot("jbod-0000", h.Jbod).MaximumColdBytes);
        }

        /// <summary>
        /// Verifies migration service capacity exhausted preserves hot and releases claim.
        /// </summary>
        [Fact]
        public async Task MigrationService_CapacityExhausted_PreservesHot_AndReleasesClaim()
        {
            await using var live = await CreateHarnessAsync();
            var jbod = Path.Join(live.TempRoot, "jbod-cap");
            Directory.CreateDirectory(jbod);
            // Ceiling far below any sealed segment length so reservation fails without reclaim help.
            var probe = new ScriptableFileSystemCapacityProbe
            {
                TotalBytes = 1_000,
                AvailableBytes = long.MaxValue / 4,
            };
            var capacity = new ColdJbodCapacityCoordinator(
                live.Store,
                probe,
                NullLogger<ColdJbodCapacityCoordinator>.Instance);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetEligible("jbod-0000");
            var metrics = new HotSegmentMigrationMetrics();
            var resolver = new MappedDiskResolver(jbod, "disk:cap");
            await using var svc = new HotSegmentMigrationService(
                Microsoft.Extensions.Options.Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions
                    {
                        Path = live.Root,
                        MaxBytes = 1L << 40,
                        Migration = new HotSegmentMigrationOptions
                        {
                            PollInterval = TimeSpan.FromMilliseconds(20),
                            RetryBackoff = TimeSpan.FromMilliseconds(50),
                            CopyBufferBytes = 256 * 1024,
                        },
                    },
                    ROCache = [new StorageROCacheOptions { Path = jbod, VolumeId = "jbod-0000" }],
                }),
                live.Store,
                resolver,
                health,
                capacity,
                metrics,
                NullLogger<HotSegmentMigrationService>.Instance);

            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.CapacityPauses >= 1, TimeSpan.FromSeconds(15));
            Assert.Equal(0, metrics.Succeeded);
            Assert.True(live.Store.HotRetainedBytes > 0);
            Assert.True(live.Store.TryClaimOldestHotSegmentForMigration(out var stillHot));
            Assert.True(File.Exists(stillHot.Path));
            live.Store.ReleaseHotMigrationClaim(stillHot.SegmentId);
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies health ineligible blocks even when capacity available.
        /// </summary>
        [Fact]
        public async Task HealthIneligible_BlocksEvenWhenCapacityAvailable()
        {
            await using var h = await CreateHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-health-cap");
            Directory.CreateDirectory(jbod);
            var health = new ScriptableJbodMigrationDestinationHealth();
            health.SetIneligible("jbod-0000", "smart-health-critical", smart: SmartHealthState.Critical);
            var probe = new ScriptableFileSystemCapacityProbe
            {
                TotalBytes = 100_000_000_000,
                AvailableBytes = 100_000_000_000,
            };
            var capacity = new ColdJbodCapacityCoordinator(
                h.Store,
                probe,
                NullLogger<ColdJbodCapacityCoordinator>.Instance);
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
                            PollInterval = TimeSpan.FromMilliseconds(20),
                            RetryBackoff = TimeSpan.FromMilliseconds(50),
                        },
                    },
                    ROCache = [new StorageROCacheOptions { Path = jbod, VolumeId = "jbod-0000" }],
                }),
                h.Store,
                new MappedDiskResolver(jbod, "disk:health-cap"),
                health,
                capacity,
                metrics,
                NullLogger<HotSegmentMigrationService>.Instance);

            await svc.StartAsync(CancellationToken.None);
            await WaitForAsync(() => metrics.HealthPauses >= 1, TimeSpan.FromSeconds(10));
            Assert.Equal(0, metrics.Succeeded);
            Assert.Equal(0, metrics.CapacityPauses);
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies publish cold.
        /// </summary>
        /// <param name="h">The h argument.</param>
        /// <param name="victim">The victim argument.</param>
        /// <param name="volumeId">The volumeId argument.</param>
        private static void PublishCold(StoreHarness h, RetainedSegmentVictim victim, string volumeId)
        {
            var cold = SegmentPathLayout.GetColdSegmentPath(h.Jbod, victim.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(cold)!);
            File.Copy(victim.Path, cold);
            h.Store.PublishColdSegmentLocation(victim, cold, volumeId);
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
        /// Verifies create harness.
        /// </summary>
        /// <param name="fullSegments">The fullSegments argument.</param>
        /// <param name="capacityBytes">The capacityBytes argument.</param>
        private static async Task<StoreHarness> CreateHarnessAsync(
            int fullSegments = 1,
            int capacityBytes = 4 * 1024 * 1024)
        {
            var temp = Path.Join(Path.GetTempPath(), "cold-cap-" + Guid.NewGuid().ToString("N"));
            var root = Path.Join(temp, "hot");
            var jbod = Path.Join(temp, "jbod");
            Directory.CreateDirectory(root);
            Directory.CreateDirectory(jbod);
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
                    var mid = HashedMessageId.FromMessageId(Encoding.ASCII.GetBytes("<cap-" + i + "@test>"));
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
            return new StoreHarness(temp, root, jbod, live, firstId);
        }

        /// <summary>
        /// Supports CountFull.
        /// </summary>
        /// <param name="root">Filesystem root directory.</param>
        /// <param name="capacity">SegmentCapacityBytes.</param>
        private static int CountFull(string root, int capacity)
        {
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
            /// _path for the harness.
            /// </summary>
            private readonly string _path;
            /// <summary>
            /// _key for the harness.
            /// </summary>
            private readonly string _key;

            /// <summary>
            /// Test disk resolver that returns a fixed path-to-durable-key mapping.
            /// </summary>
            /// <param name="path">The path argument.</param>
            /// <param name="key">The key argument.</param>
            public MappedDiskResolver(string path, string key)
            {
                _path = Path.GetFullPath(path);
                _key = key;
            }

            /// <summary>
            /// Supports ResolveRequired.
            /// </summary>
            /// <param name="configuredPath">The configuredPath argument.</param>
            public JbodPhysicalDiskIdentity ResolveRequired(string configuredPath)
            {
                var full = Path.GetFullPath(configuredPath);
                if (!string.Equals(full, _path, StringComparison.OrdinalIgnoreCase))
                {
                    throw new InvalidOperationException("unmapped " + full);
                }

                return new JbodPhysicalDiskIdentity(_key, full, "mapped", "serial:mapped");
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
            /// <param name="jbod">The jbod argument.</param>
            /// <param name="store">The store argument.</param>
            /// <param name="firstId">The firstId argument.</param>
            public StoreHarness(
                string tempRoot,
                string root,
                string jbod,
                MemoryDumpSegmentStore store,
                HashedMessageId firstId)
            {
                TempRoot = tempRoot;
                Root = root;
                Jbod = jbod;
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
            /// Jbod for the harness.
            /// </summary>
            public string Jbod { get; }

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
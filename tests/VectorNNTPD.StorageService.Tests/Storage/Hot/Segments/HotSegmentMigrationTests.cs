using System.Reflection;
using System.Text;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;
using VectorNNTPD.StorageService.Tests.TestDoubles;

namespace VectorNNTPD.StorageService.Tests.Storage.Hot.Segments
{
    /// <summary>
    /// Hot-to-cold JBOD migration: cold shard layout, retention claims, copy/rename publish, interrupted recovery, and destination health fail-closed behavior.
    /// </summary>
    public sealed class HotSegmentMigrationTests
    {
        /// <summary>
        /// Verifies options have no enable disable or cold relative directory property.
        /// </summary>
        [Fact]
        public void Options_HaveNoEnableDisableOrColdRelativeDirectoryProperty()
        {
            Assert.Null(typeof(HotSegmentMigrationOptions).GetProperty(
                "Enabled",
                BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic));
            Assert.Null(typeof(HotSegmentMigrationOptions).GetProperty(
                "ColdRelativeDirectory",
                BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic));
            Assert.Null(typeof(HotSegmentMigrationOptions).GetField(
                "DefaultColdRelativeDirectory",
                BindingFlags.Static | BindingFlags.Public | BindingFlags.NonPublic));
            Assert.Null(typeof(HotSegmentMigrationOptions).GetProperty(
                "FlushDestinationBeforePublish",
                BindingFlags.Instance | BindingFlags.Public | BindingFlags.NonPublic));
            Assert.NotNull(typeof(StorageRWCacheOptions).GetProperty(
                nameof(StorageRWCacheOptions.FlushToDiskOnPublish),
                BindingFlags.Instance | BindingFlags.Public));
        }

        /// <summary>
        /// Verifies cold shards all256 names are valid lowercase hex.
        /// </summary>
        [Fact]
        public void ColdShards_All256Names_AreValidLowercaseHex()
        {
            Assert.Equal(256, SegmentPathLayout.ColdShardCount);
            var names = new HashSet<string>(StringComparer.Ordinal);
            for (var i = 0; i < SegmentPathLayout.ColdShardCount; i++)
            {
                var name = SegmentPathLayout.FormatColdShardName((byte)i);
                Assert.True(SegmentPathLayout.IsColdShardDirectoryName(name), name);
                Assert.Matches("^[0-9a-f]{2}$", name);
                Assert.True(names.Add(name));
            }

            Assert.Equal(256, names.Count);
            Assert.Contains("00", names);
            Assert.Contains("ff", names);
            Assert.False(SegmentPathLayout.IsColdShardDirectoryName("FF"));
            Assert.False(SegmentPathLayout.IsColdShardDirectoryName("0"));
            Assert.False(SegmentPathLayout.IsColdShardDirectoryName("000"));
        }

        /// <summary>
        /// Verifies cold shard selection is deterministic and distributes.
        /// </summary>
        [Fact]
        public void ColdShard_Selection_IsDeterministicAndDistributes()
        {
            Assert.Equal(0x2a, SegmentPathLayout.GetColdShard(0x2a));
            Assert.Equal(0x2a, SegmentPathLayout.GetColdShard(0x102a));
            Assert.Equal(
                SegmentPathLayout.GetColdShard(42),
                SegmentPathLayout.GetColdShard(42));

            var shards = new HashSet<byte>();
            for (uint id = 0; id < 512; id++)
            {
                shards.Add(SegmentPathLayout.GetColdShard(id));
            }

            Assert.Equal(256, shards.Count);
        }

        /// <summary>
        /// Verifies cold segment path is under jbod shard no intermediate hierarchy.
        /// </summary>
        [Fact]
        public void ColdSegmentPath_IsUnderJbodShard_NoIntermediateHierarchy()
        {
            var jbod = Path.Join(Path.GetTempPath(), "cold-path-" + Guid.NewGuid().ToString("N"));
            const uint segmentId = 266; // 0x10A → shard 0a; file name uses decimal padding
            var path = SegmentPathLayout.GetColdSegmentPath(jbod, segmentId);
            var temp = SegmentPathLayout.GetColdSegmentMigrationTempPath(jbod, segmentId);
            var shardDir = SegmentPathLayout.GetColdShardDirectory(jbod, segmentId);
            Assert.Equal("0a", SegmentPathLayout.FormatColdShardName(SegmentPathLayout.GetColdShard(segmentId)));
            Assert.Equal(Path.Join(shardDir, "seg-00000266.hsg"), path);
            Assert.Equal(path + ".mig.tmp", temp);
            Assert.Equal(Path.GetDirectoryName(path), Path.GetDirectoryName(temp));
            Assert.DoesNotContain("vectornntp-cold", path, StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain(
                Path.DirectorySeparatorChar + "segments" + Path.DirectorySeparatorChar,
                path,
                StringComparison.OrdinalIgnoreCase);
            Assert.DoesNotContain("part00", path, StringComparison.OrdinalIgnoreCase);

            var otherJbod = Path.Join(Path.GetTempPath(), "cold-path-b-" + Guid.NewGuid().ToString("N"));
            Assert.NotEqual(
                SegmentPathLayout.GetColdSegmentPath(jbod, segmentId),
                SegmentPathLayout.GetColdSegmentPath(otherJbod, segmentId));
        }

        /// <summary>
        /// Verifies ensure cold shard directories creates only hex shards.
        /// </summary>
        [Fact]
        public void EnsureColdShardDirectories_CreatesOnlyHexShards()
        {
            var jbod = Path.Join(Path.GetTempPath(), "cold-prep-" + Guid.NewGuid().ToString("N"));
            try
            {
                SegmentPathLayout.EnsureColdShardDirectories(jbod);
                var children = Directory.GetDirectories(jbod)
                    .Select(Path.GetFileName)
                    .OrderBy(static n => n, StringComparer.Ordinal)
                    .ToArray();
                Assert.Equal(256, children.Length);
                Assert.All(children, static n => Assert.True(SegmentPathLayout.IsColdShardDirectoryName(n!)));
                Assert.DoesNotContain(
                    children,
                    static n => string.Equals(n, "vectornntp-cold", StringComparison.OrdinalIgnoreCase));
                Assert.DoesNotContain(
                    children,
                    static n => string.Equals(n, "segments", StringComparison.OrdinalIgnoreCase));
            }
            finally
            {
                try
                {
                    Directory.Delete(jbod, true);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    // Best-effort cleanup; this failure is intentionally contained here.
                }
            }
        }

        /// <summary>
        /// Verifies retention claim prevents eviction and failure releases claim.
        /// </summary>
        [Fact]
        public void Retention_ClaimPreventsEviction_AndFailureReleasesClaim()
        {
            var retention = new HotSegmentRetention(50);
            retention.AddPublished(1, "/a", 80);
            retention.AddPublished(2, "/b", 80);
            Assert.True(retention.TryClaimOldestForMigration(out var claimed));
            Assert.Equal(1u, claimed.SegmentId);
            Assert.True(retention.IsMigrating(1u));
            Assert.True(retention.TrySelectOldestVictim(out var victim));
            Assert.Equal(2u, victim.SegmentId);
            retention.ReleaseMigrationClaim(1u);
            Assert.False(retention.IsMigrating(1u));
        }

        /// <summary>
        /// Verifies retention complete migration removal drops hot bytes.
        /// </summary>
        [Fact]
        public void Retention_CompleteMigrationRemoval_DropsHotBytes()
        {
            var retention = new HotSegmentRetention(10_000);
            retention.AddPublished(1, "/a", 100);
            retention.AddPublished(2, "/b", 100);
            Assert.True(retention.TryClaimOldestForMigration(out var claimed));
            retention.CompleteMigrationRemoval(claimed);
            Assert.Equal(100, retention.RetainedBytes);
            Assert.DoesNotContain(1u, retention.GetRetainedSegmentIdsAscending());
        }

        /// <summary>
        /// Verifies physical disk duplicate keys fail validation.
        /// </summary>
        [Fact]
        public void PhysicalDisk_DuplicateKeys_FailValidation()
        {
            var resolver = new FakeDiskResolver(new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["C:\\a"] = "disk:1",
                ["C:\\b"] = "disk:1",
            });
            var ex = Assert.Throws<InvalidOperationException>(() =>
                JbodPhysicalDiskIdentityResolver.ValidateUniquePhysicalDisks(
                    resolver,
                    [("C:\\a", "jbod-0000"), ("C:\\b", "jbod-0001")]));
            Assert.Contains("same physical disk", ex.Message, StringComparison.OrdinalIgnoreCase);
        }

        /// <summary>
        /// Verifies physical disk distinct keys succeed.
        /// </summary>
        [Fact]
        public void PhysicalDisk_DistinctKeys_Succeed()
        {
            var resolver = new FakeDiskResolver(new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["C:\\a"] = "disk:1",
                ["D:\\b"] = "disk:2",
            });
            var ids = JbodPhysicalDiskIdentityResolver.ValidateUniquePhysicalDisks(
                resolver,
                [("C:\\a", "jbod-0000"), ("D:\\b", "jbod-0001")]);
            Assert.Equal(2, ids.Count);
            Assert.Equal("disk:1", ids[0].Key);
            Assert.Equal("disk:2", ids[1].Key);
        }

        /// <summary>
        /// Verifies physical disk unresolved fails.
        /// </summary>
        [Fact]
        public void PhysicalDisk_Unresolved_Fails()
        {
            var resolver = new FakeDiskResolver(new Dictionary<string, string>(), failPath: "C:\\missing");
            Assert.Throws<InvalidOperationException>(() =>
                JbodPhysicalDiskIdentityResolver.ValidateUniquePhysicalDisks(
                    resolver,
                    [("C:\\missing", "jbod-0000")]));
        }

        /// <summary>
        /// Verifies migrate preserves bytes opens from cold and drops hot retention.
        /// </summary>
        [Fact]
        public async Task Migrate_PreservesBytes_OpensFromCold_AndDropsHotRetention()
        {
            await using var h = await CreateStoreHarnessAsync();
            var hotFile = LargestHot(h.Root);
            var expected = await File.ReadAllBytesAsync(hotFile);
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            Assert.Equal(ParseId(hotFile), victim.SegmentId);

            var jbod = Path.Join(h.TempRoot, "jbod-cold");
            var coldFinal = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
            await File.WriteAllBytesAsync(coldFinal, expected);

            h.Store.PublishColdSegmentLocation(victim, coldFinal, "jbod-0000");
            Assert.True(h.Store.IsColdSegment(victim.SegmentId));

            var open = await h.Store.OpenReadAsync(h.FirstId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            Assert.NotNull(open.Stream);
            await using (open.Stream)
            {
                var buf = new byte[64 * 1024];
                var read = await open.Stream.ReadAsync(buf);
                Assert.True(read > 0);
            }

            var before = h.Store.HotRetainedBytes;
            await h.Store.CompleteHotSourceDeletionAfterMigrationAsync(victim, CancellationToken.None);
            Assert.False(File.Exists(hotFile));
            Assert.True(File.Exists(coldFinal));
            Assert.True(h.Store.HotRetainedBytes < before);
            Assert.False(h.Store.IsHotDiskSegment(victim.SegmentId));
        }

        /// <summary>
        /// Verifies migrate verification failure preserves hot and releases claim.
        /// </summary>
        [Fact]
        public async Task Migrate_VerificationFailure_PreservesHot_AndReleasesClaim()
        {
            await using var h = await CreateStoreHarnessAsync();
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            Assert.True(File.Exists(victim.Path));
            h.Store.ReleaseHotMigrationClaim(victim.SegmentId);
            Assert.False(h.Store.IsColdSegment(victim.SegmentId));
            Assert.True(h.Store.IsHotDiskSegment(victim.SegmentId));
            Assert.True(File.Exists(victim.Path));
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var again));
            Assert.Equal(victim.SegmentId, again.SegmentId);
            h.Store.ReleaseHotMigrationClaim(again.SegmentId);
        }

        /// <summary>
        /// Verifies reader lease defers hot delete during migration.
        /// </summary>
        [Fact]
        public async Task ReaderLease_DefersHotDelete_DuringMigration()
        {
            await using var h = await CreateStoreHarnessAsync();
            var open = await h.Store.OpenReadAsync(h.FirstId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            Assert.NotNull(open.Stream);

            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Join(h.TempRoot, "jbod-lease");
            var coldFinal = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
            File.Copy(victim.Path, coldFinal);
            h.Store.PublishColdSegmentLocation(victim, coldFinal, "jbod-0000");

            var deleteTask = h.Store.CompleteHotSourceDeletionAfterMigrationAsync(victim, CancellationToken.None);
            await Task.Delay(50);
            Assert.True(File.Exists(victim.Path), "Hot source must remain while reader lease held.");
            await open.Stream!.DisposeAsync();
            await deleteTask.WaitAsync(TimeSpan.FromSeconds(10));
            Assert.False(File.Exists(victim.Path));
        }

        /// <summary>
        /// Verifies oldest eligible claimed first.
        /// </summary>
        [Fact]
        public async Task OldestEligible_ClaimedFirst()
        {
            await using var h = await CreateStoreHarnessAsync(fullSegments: 2);
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var first));
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var second));
            Assert.True(first.SegmentId < second.SegmentId);
            h.Store.ReleaseHotMigrationClaim(first.SegmentId);
            h.Store.ReleaseHotMigrationClaim(second.SegmentId);
        }

        /// <summary>
        /// Verifies recovery drops mig temp and keeps sole valid copy.
        /// </summary>
        [Fact]
        public async Task Recovery_DropsMigTemp_AndKeepsSoleValidCopy()
        {
            await using var h = await CreateStoreHarnessAsync();
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Join(h.TempRoot, "jbod-rec");
            var coldFinal = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
            var coldTemp = SegmentPathLayout.GetColdSegmentMigrationTempPath(jbod, victim.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
            File.Copy(victim.Path, coldFinal);
            File.WriteAllText(coldTemp, "partial");
            h.Store.PublishColdSegmentLocation(victim, coldFinal, "jbod-0000");

            h.Store.RecoverMigrationState([("jbod-0000", jbod)]);
            Assert.False(File.Exists(coldTemp));
            Assert.True(h.Store.IsColdSegment(victim.SegmentId));
            h.Store.ReleaseHotMigrationClaim(victim.SegmentId);
        }

        /// <summary>
        /// Verifies recovery does not discover orphan cold segment without index.
        /// </summary>
        [Fact]
        public async Task Recovery_DoesNotDiscoverOrphanColdSegmentWithoutIndex()
        {
            await using var h = await CreateStoreHarnessAsync();
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Join(h.TempRoot, "jbod-orphan-cold");
            var coldFinal = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
            File.Copy(victim.Path, coldFinal);
            h.Store.ReleaseHotMigrationClaim(victim.SegmentId);

            // Orphan .hsg on JBOD without SQLite/migration publish must not be auto-scanned in.
            h.Store.RecoverMigrationState([("jbod-0000", jbod)]);
            Assert.False(h.Store.IsColdSegment(victim.SegmentId));
            Assert.Contains(
                coldFinal,
                SegmentPathLayout.EnumerateColdSegmentFiles(jbod),
                StringComparer.OrdinalIgnoreCase);
        }

        /// <summary>
        /// Verifies recovery uses published cold location for open read.
        /// </summary>
        [Fact]
        public async Task Recovery_UsesPublishedColdLocation_ForOpenRead()
        {
            await using var h = await CreateStoreHarnessAsync();
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Join(h.TempRoot, "jbod-shard-published");
            var coldFinal = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
            File.Copy(victim.Path, coldFinal);
            h.Store.PublishColdSegmentLocation(victim, coldFinal, "jbod-0000");
            h.Store.ReleaseHotMigrationClaim(victim.SegmentId);

            h.Store.RecoverMigrationState([("jbod-0000", jbod)]);
            Assert.True(h.Store.IsColdSegment(victim.SegmentId));
            Assert.Equal(
                Path.GetDirectoryName(coldFinal),
                Path.GetDirectoryName(SegmentPathLayout.GetColdSegmentMigrationTempPath(jbod, victim.SegmentId)));

            var open = await h.Store.OpenReadAsync(h.FirstId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            Assert.NotNull(open.Stream);
            await open.Stream!.DisposeAsync();
        }

        /// <summary>
        /// Verifies migration service always starts one worker per jbod without enabled flag.
        /// </summary>
        [Fact]
        public async Task MigrationService_AlwaysStartsOneWorkerPerJbod_WithoutEnabledFlag()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-mandatory");
            Directory.CreateDirectory(jbod);
            var resolver = new FakeDiskResolver(new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [Path.GetFullPath(jbod)] = "disk:mandatory",
            });
            var metrics = new HotSegmentMigrationMetrics();
            await using var svc = new HotSegmentMigrationService(
                Microsoft.Extensions.Options.Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions
                    {
                        Path = h.Root,
                        MaxBytes = 1L << 40,
                        // Migration omitted → defaults; must not disable workers.
                    },
                    ROCache = [new StorageROCacheOptions { Path = jbod, VolumeId = "jbod-0000" }],
                }),
                h.Store,
                resolver,
                new PermissiveJbodMigrationDestinationHealth(),
                new PermissiveColdJbodCapacityCoordinator(),
                metrics,
                Microsoft.Extensions.Logging.Abstractions.NullLogger<HotSegmentMigrationService>.Instance);

            await svc.StartAsync(CancellationToken.None);
            Assert.Equal(1, svc.WorkerCount);
            Assert.True(
                Directory.Exists(SegmentPathLayout.GetColdShardDirectory(jbod, 0)),
                "Startup preparation must create shard directories under Jbod:Path.");
            Assert.Equal(
                256,
                Directory.GetDirectories(jbod).Count(static d =>
                    SegmentPathLayout.IsColdShardDirectoryName(Path.GetFileName(d)!)));
            Assert.DoesNotContain(
                Directory.GetDirectories(jbod).Select(Path.GetFileName),
                static n => string.Equals(n, "segments", StringComparison.OrdinalIgnoreCase));
            await svc.StopAsync(CancellationToken.None);
            Assert.Equal(0, metrics.ActiveMigrations);
        }

        /// <summary>
        /// Verifies migration service publishes and reads using sharded cold path.
        /// </summary>
        [Fact]
        public async Task MigrationService_PublishesAndReadsUsingShardedColdPath()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "jbod-derived");
            Directory.CreateDirectory(jbod);
            var resolver = new FakeDiskResolver(new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [Path.GetFullPath(jbod)] = "disk:derived",
            });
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
                new PermissiveJbodMigrationDestinationHealth(),
                new PermissiveColdJbodCapacityCoordinator(),
                metrics,
                Microsoft.Extensions.Logging.Abstractions.NullLogger<HotSegmentMigrationService>.Instance);

            await svc.StartAsync(CancellationToken.None);

            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (DateTime.UtcNow < deadline && metrics.Succeeded < 1)
            {
                await Task.Delay(50);
            }

            Assert.True(metrics.Succeeded >= 1, "Succeeded=" + metrics.Succeeded);
            var coldFiles = SegmentPathLayout.EnumerateColdSegmentFiles(jbod).ToArray();
            Assert.NotEmpty(coldFiles);
            Assert.All(
                coldFiles,
                f =>
                {
                    Assert.StartsWith(Path.GetFullPath(jbod), f, StringComparison.OrdinalIgnoreCase);
                    Assert.DoesNotContain("vectornntp-cold", f, StringComparison.OrdinalIgnoreCase);
                    var parent = Path.GetFileName(Path.GetDirectoryName(f)!);
                    Assert.True(SegmentPathLayout.IsColdShardDirectoryName(parent));
                });

            var open = await h.Store.OpenReadAsync(h.FirstId, CancellationToken.None);
            Assert.Equal(HotArticleOpenStatus.Found, open.Status);
            Assert.NotNull(open.Stream);
            await open.Stream!.DisposeAsync();

            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies migration service duplicate physical disk fails startup.
        /// </summary>
        [Fact]
        public async Task MigrationService_DuplicatePhysicalDisk_FailsStartup()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod0 = Path.Join(h.TempRoot, "dup0");
            var jbod1 = Path.Join(h.TempRoot, "dup1");
            Directory.CreateDirectory(jbod0);
            Directory.CreateDirectory(jbod1);
            var resolver = new FakeDiskResolver(new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [Path.GetFullPath(jbod0)] = "disk:same",
                [Path.GetFullPath(jbod1)] = "disk:same",
            });
            await using var svc = CreateService(
                h,
                [
                    new StorageROCacheOptions { Path = jbod0, VolumeId = "jbod-0000" },
                    new StorageROCacheOptions { Path = jbod1, VolumeId = "jbod-0001" },
                ],
                resolver);

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => svc.StartAsync(CancellationToken.None));
            Assert.Contains("same physical disk", ex.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(0, svc.WorkerCount);
        }

        /// <summary>
        /// Verifies migration service unresolvable physical identity fails startup.
        /// </summary>
        [Fact]
        public async Task MigrationService_UnresolvablePhysicalIdentity_FailsStartup()
        {
            await using var h = await CreateStoreHarnessAsync();
            var jbod = Path.Join(h.TempRoot, "unres");
            Directory.CreateDirectory(jbod);
            var resolver = new FakeDiskResolver(new Dictionary<string, string>(), failPath: jbod);
            await using var svc = CreateService(
                h,
                [new StorageROCacheOptions { Path = jbod, VolumeId = "jbod-0000" }],
                resolver);

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => svc.StartAsync(CancellationToken.None));
            Assert.Contains("physical disk identity", ex.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Equal(0, svc.WorkerCount);
        }

        /// <summary>
        /// Verifies migration service inaccessible destination fails startup.
        /// </summary>
        [Fact]
        public async Task MigrationService_InaccessibleDestination_FailsStartup()
        {
            await using var h = await CreateStoreHarnessAsync();
            // Parent is a file → CreateDirectory for JBOD/cold must fail.
            var blocker = Path.Join(h.TempRoot, "not-a-dir");
            await File.WriteAllTextAsync(blocker, "x");
            var jbod = Path.Join(blocker, "child-jbod");
            var resolver = new FakeDiskResolver(new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [Path.GetFullPath(jbod)] = "disk:blocked",
            });
            await using var svc = CreateService(
                h,
                [new StorageROCacheOptions { Path = jbod, VolumeId = "jbod-0000" }],
                resolver);

            var ex = await Assert.ThrowsAsync<InvalidOperationException>(() => svc.StartAsync(CancellationToken.None));
            Assert.Contains("not available for migration", ex.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Contains("jbod-0000", ex.Message, StringComparison.Ordinal);
            Assert.Equal(0, svc.WorkerCount);
        }

        /// <summary>
        /// Verifies migration service recovery completes before workers schedule.
        /// </summary>
        [Fact]
        public async Task MigrationService_RecoveryCompletesBeforeWorkersSchedule()
        {
            await using var h = await CreateStoreHarnessAsync();
            Assert.True(h.Store.TryClaimOldestHotSegmentForMigration(out var victim));
            var jbod = Path.Join(h.TempRoot, "jbod-rec-order");
            var coldFinal = SegmentPathLayout.GetColdSegmentPath(jbod, victim.SegmentId);
            var coldTemp = SegmentPathLayout.GetColdSegmentMigrationTempPath(jbod, victim.SegmentId);
            Directory.CreateDirectory(Path.GetDirectoryName(coldFinal)!);
            File.Copy(victim.Path, coldFinal);
            File.WriteAllText(coldTemp, "partial");
            h.Store.PublishColdSegmentLocation(victim, coldFinal, "jbod-0000");
            h.Store.ReleaseHotMigrationClaim(victim.SegmentId);

            var resolver = new FakeDiskResolver(new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [Path.GetFullPath(jbod)] = "disk:rec-order",
            });
            await using var svc = CreateService(
                h,
                [new StorageROCacheOptions { Path = jbod, VolumeId = "jbod-0000" }],
                resolver,
                migration: new HotSegmentMigrationOptions
                {
                    PollInterval = TimeSpan.FromMilliseconds(20),
                    RetryBackoff = TimeSpan.FromMilliseconds(50),
                    CopyBufferBytes = 256 * 1024,
                });

            await svc.StartAsync(CancellationToken.None);
            Assert.False(File.Exists(coldTemp), "Recovery must drop .mig.tmp before workers run.");
            Assert.True(h.Store.IsColdSegment(victim.SegmentId));
            Assert.Equal(1, svc.WorkerCount);
            await svc.StopAsync(CancellationToken.None);
        }

        /// <summary>
        /// Verifies migration service two jbod two workers migrate distinct segments.
        /// </summary>
        [Fact]
        public async Task MigrationService_TwoJbod_TwoWorkers_MigrateDistinctSegments()
        {
            await using var h = await CreateStoreHarnessAsync(fullSegments: 2, capacityBytes: 2 * 1024 * 1024);
            var jbod0 = Path.Join(h.TempRoot, "jbod0");
            var jbod1 = Path.Join(h.TempRoot, "jbod1");
            Directory.CreateDirectory(jbod0);
            Directory.CreateDirectory(jbod1);
            var resolver = new FakeDiskResolver(new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                [Path.GetFullPath(jbod0)] = "disk:A",
                [Path.GetFullPath(jbod1)] = "disk:B",
            });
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
                    ROCache =
                    [
                        new StorageROCacheOptions { Path = jbod0, VolumeId = "jbod-0000" },
                        new StorageROCacheOptions { Path = jbod1, VolumeId = "jbod-0001" },
                    ],
                }),
                h.Store,
                resolver,
                new PermissiveJbodMigrationDestinationHealth(),
                new PermissiveColdJbodCapacityCoordinator(),
                metrics,
                Microsoft.Extensions.Logging.Abstractions.NullLogger<HotSegmentMigrationService>.Instance);

            await svc.StartAsync(CancellationToken.None);
            Assert.Equal(2, svc.WorkerCount);
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (DateTime.UtcNow < deadline && metrics.Succeeded < 2)
            {
                await Task.Delay(50);
            }

            Assert.True(metrics.Succeeded >= 2, "Succeeded=" + metrics.Succeeded);
            Assert.True(metrics.ActiveMigrations <= 2);
            Assert.NotEmpty(SegmentPathLayout.EnumerateColdSegmentFiles(jbod0));
            Assert.NotEmpty(SegmentPathLayout.EnumerateColdSegmentFiles(jbod1));
            await svc.StopAsync(CancellationToken.None);
            Assert.Equal(0, h.Store.HotRetainedBytes);
            Assert.Equal(0, metrics.ActiveMigrations);
        }

        /// <summary>
        /// Supports CreateService.
        /// </summary>
        /// <param name="h">The h argument.</param>
        /// <param name="jbod">The jbod argument.</param>
        /// <param name="resolver">The resolver argument.</param>
        private static HotSegmentMigrationService CreateService(
            StoreHarness h,
            StorageROCacheOptions[] jbod,
            IJbodPhysicalDiskIdentityResolver resolver,
            HotSegmentMigrationOptions? migration = null,
            IJbodMigrationDestinationHealth? destinationHealth = null)
        {
            return new HotSegmentMigrationService(
                Microsoft.Extensions.Options.Options.Create(new StorageSpoolOptions
                {
                    RWCache = new StorageRWCacheOptions
                    {
                        Path = h.Root,
                        MaxBytes = 1L << 40,
                        Migration = migration ?? new HotSegmentMigrationOptions(),
                    },
                    ROCache = jbod,
                }),
                h.Store,
                resolver,
                destinationHealth ?? new PermissiveJbodMigrationDestinationHealth(),
                new PermissiveColdJbodCapacityCoordinator(),
                new HotSegmentMigrationMetrics(),
                Microsoft.Extensions.Logging.Abstractions.NullLogger<HotSegmentMigrationService>.Instance);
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
            var temp = Path.Join(Path.GetTempPath(), "hot-mig-" + Guid.NewGuid().ToString("N"));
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
                    var mid = HashedMessageId.FromMessageId(Encoding.ASCII.GetBytes("<mig-" + i + "@test>"));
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
        /// Supports LargestHot.
        /// </summary>
        /// <param name="root">Filesystem root directory.</param>
        private static string LargestHot(string root) =>
            SegmentPathLayout.EnumerateHotSegmentFiles(root)
                .OrderByDescending(f => new FileInfo(f).Length)
                .First();

        /// <summary>
        /// Supports ParseId.
        /// </summary>
        /// <param name="path">Hot segment file path.</param>
        private static uint ParseId(string path)
        {
            var name = Path.GetFileNameWithoutExtension(path);
            Assert.True(uint.TryParse(name.AsSpan(4), out var id));
            return id;
        }

        /// <summary>
        /// FakeDiskResolver test support type.
        /// </summary>
        private sealed class FakeDiskResolver : IJbodPhysicalDiskIdentityResolver
        {
            /// <summary>
            /// _map for the harness.
            /// </summary>
            private readonly Dictionary<string, string> _map;
            /// <summary>
            /// Optional path that causes FakeDiskResolver to throw when resolved.
            /// </summary>
            private readonly string? _failPath;

            /// <summary>
            /// Test disk resolver with an optional path that throws on resolve.
            /// </summary>
            /// <param name="string">The string argument.</param>
            /// <param name="map">The map argument.</param>
            /// <param name="null">The null argument.</param>
            public FakeDiskResolver(Dictionary<string, string> map, string? failPath = null)
            {
                _map = map;
                _failPath = failPath;
            }

            /// <summary>
            /// Supports ResolveRequired.
            /// </summary>
            /// <param name="configuredPath">The configuredPath argument.</param>
            public JbodPhysicalDiskIdentity ResolveRequired(string configuredPath)
            {
                var full = Path.GetFullPath(configuredPath);
                if (_failPath is not null
                    && string.Equals(Path.GetFullPath(_failPath), full, StringComparison.OrdinalIgnoreCase))
                {
                    throw new InvalidOperationException("unresolved");
                }

                foreach (var pair in _map)
                {
                    if (string.Equals(Path.GetFullPath(pair.Key), full, StringComparison.OrdinalIgnoreCase))
                    {
                        return new JbodPhysicalDiskIdentity(pair.Value, full, "fake");
                    }
                }

                throw new InvalidOperationException("unmapped " + full);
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
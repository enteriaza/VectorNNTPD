using System.Text;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Checkpoint;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Catalogue
{
    /// <summary>SQLite backup, restore, high-water sidecar, and stale-restore fail-closed contracts.</summary>
    public sealed class NumberingAllocatorBackupTests
    {
        /// <summary>Backup uses SQLite online backup and restore recovers reservation watermarks and owner generation.</summary>
        [Fact]
        public void BackupAndRestore_PreservesReservedHighAndOwnerGeneration()
        {
            var source = NumberingTestSupport.CreateTempDirectory();
            var backup = NumberingTestSupport.CreateTempDirectory();
            var restore = NumberingTestSupport.CreateTempDirectory();
            var group = "alt.test"u8.ToArray();
            var hash = HashGroup();
            try
            {
                OwnerLease lease;
                using (var store = new SqliteAllocatorStore(Path.Combine(source, NumberingCatalogue.DatabaseFileName), TimeProvider.System))
                {
                    lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    store.ReserveRanges(lease, [new ReservationRequest(group, hash, 250)]);
                    Assert.True(store.ReleaseOwnership(lease));
                }

                CreateEmptyMembership(source);
                NumberingAllocatorBackup.Backup(source, backup);
                NumberingAllocatorBackup.Restore(backup, restore, confirmLatestBackup: true);

                using var restored = new SqliteAllocatorStore(Path.Combine(restore, NumberingCatalogue.DatabaseFileName), TimeProvider.System);
                restored.VerifyIntegrity();
                var loaded = restored.TryGetCheckpoint(group);
                Assert.NotNull(loaded);
                Assert.Equal(250UL, loaded.ReservedHigh);
                Assert.Equal(lease.Generation, restored.ReadOwnerState().Generation);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, source);
                NumberingLiveMySql.DisposeCatalogue(null, backup);
                NumberingLiveMySql.DisposeCatalogue(null, restore);
            }
        }

        /// <summary>Restore into an empty directory without latest-backup confirmation fails closed.</summary>
        [Fact]
        public void RestoreWithoutRecencyProof_FailsClosed()
        {
            var source = NumberingTestSupport.CreateTempDirectory();
            var backup = NumberingTestSupport.CreateTempDirectory();
            var restore = NumberingTestSupport.CreateTempDirectory();
            try
            {
                using (var store = new SqliteAllocatorStore(Path.Combine(source, NumberingCatalogue.DatabaseFileName), TimeProvider.System))
                {
                    var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    store.ReserveRanges(lease, [new ReservationRequest("alt.test"u8.ToArray(), HashGroup(), 100)]);
                }

                CreateEmptyMembership(source);
                NumberingAllocatorBackup.Backup(source, backup);
                var ex = Assert.Throws<InvalidOperationException>(() =>
                    NumberingAllocatorBackup.Restore(backup, restore, confirmLatestBackup: false));
                Assert.Contains("cannot prove", ex.Message, StringComparison.OrdinalIgnoreCase);
                Assert.False(File.Exists(Path.Combine(restore, NumberingCatalogue.DatabaseFileName)));
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, source);
                NumberingLiveMySql.DisposeCatalogue(null, backup);
                NumberingLiveMySql.DisposeCatalogue(null, restore);
            }
        }

        /// <summary>An older backup cannot replace a destination whose sidecar still records a higher watermark.</summary>
        [Fact]
        public void StaleRestore_AgainstNewerHighWater_FailsClosed()
        {
            var source = NumberingTestSupport.CreateTempDirectory();
            var backup = NumberingTestSupport.CreateTempDirectory();
            var group = "alt.test"u8.ToArray();
            var hash = HashGroup();
            try
            {
                using (var store = new SqliteAllocatorStore(Path.Combine(source, NumberingCatalogue.DatabaseFileName), TimeProvider.System))
                {
                    var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    store.ReserveRanges(lease, [new ReservationRequest(group, hash, 100)]);
                }

                CreateEmptyMembership(source);
                NumberingAllocatorBackup.Backup(source, backup);

                using (var store = new SqliteAllocatorStore(Path.Combine(source, NumberingCatalogue.DatabaseFileName), TimeProvider.System))
                {
                    store.ExpireLease();
                    var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    store.ReserveRanges(lease, [new ReservationRequest(group, hash, 50)]);
                    Assert.Equal(150UL, store.TryGetCheckpoint(group)!.ReservedHigh);
                }

                var ex = Assert.Throws<InvalidOperationException>(() =>
                    NumberingAllocatorBackup.Restore(backup, source, confirmLatestBackup: true));
                Assert.Contains("rewound", ex.Message, StringComparison.OrdinalIgnoreCase);

                using var current = new SqliteAllocatorStore(Path.Combine(source, NumberingCatalogue.DatabaseFileName), TimeProvider.System);
                Assert.Equal(150UL, current.TryGetCheckpoint(group)!.ReservedHigh);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, source);
                NumberingLiveMySql.DisposeCatalogue(null, backup);
            }
        }

        /// <summary>Replacing SQLite with an older file while the sidecar remains fails closed on open.</summary>
        [Fact]
        public void RewoundSqlite_BehindHighWaterSidecar_FailsClosed()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var group = "alt.test"u8.ToArray();
            var hash = HashGroup();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            try
            {
                using (var store = new SqliteAllocatorStore(path, TimeProvider.System))
                {
                    var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    store.ReserveRanges(lease, [new ReservationRequest(group, hash, 100)]);
                }

                var staleCopy = path + ".stale";
                File.Copy(path, staleCopy);
                using (var store = new SqliteAllocatorStore(path, TimeProvider.System))
                {
                    store.ExpireLease();
                    var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    store.ReserveRanges(lease, [new ReservationRequest(group, hash, 40)]);
                }

                File.Copy(staleCopy, path, overwrite: true);
                File.Delete(path + "-wal");
                File.Delete(path + "-shm");
                var ex = Assert.Throws<InvalidOperationException>(() => new SqliteAllocatorStore(path, TimeProvider.System));
                Assert.Contains("behind", ex.Message, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>A checkpoint that claims a reservation ahead of SQLite cannot be backed up as a trusted set.</summary>
        [Fact]
        public void Backup_WhenCheckpointAheadOfSqlite_FailsClosed()
        {
            var source = NumberingTestSupport.CreateTempDirectory();
            var backup = NumberingTestSupport.CreateTempDirectory();
            var group = "alt.test"u8.ToArray();
            var hash = HashGroup();
            try
            {
                using (var store = new SqliteAllocatorStore(Path.Combine(source, NumberingCatalogue.DatabaseFileName), TimeProvider.System))
                {
                    var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    store.ReserveRanges(lease, [new ReservationRequest(group, hash, 100)]);
                }

                CreateEmptyMembership(source);
                var checkpoints = Path.Combine(source, NumberingAllocatorBackup.CheckpointDirectoryName);
                Directory.CreateDirectory(checkpoints);
                var record = new CheckpointRecord
                {
                    GroupHash = hash,
                    GroupOctets = group,
                    NextArticle = 202,
                    ReservedHigh = 200,
                    AllocatedHigh = 201,
                    NextAllocationGeneration = 202,
                    OwnerGeneration = 1,
                    AvailableHigh = 0,
                    AvailabilityVersion = 0,
                    CheckpointUnixMs = 1,
                };
                File.WriteAllBytes(Path.Combine(checkpoints, "part-000"), record.Encode());

                var ex = Assert.Throws<InvalidOperationException>(() => NumberingAllocatorBackup.Backup(source, backup));
                Assert.Contains("ahead", ex.Message, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, source);
                NumberingLiveMySql.DisposeCatalogue(null, backup);
            }
        }

        /// <summary>Backup fails closed when <c>membership.sqlite</c> is absent.</summary>
        [Fact]
        public void BackupWithoutMembership_FailsClosed()
        {
            var source = NumberingTestSupport.CreateTempDirectory();
            var backup = NumberingTestSupport.CreateTempDirectory();
            try
            {
                using (var store = new SqliteAllocatorStore(Path.Combine(source, NumberingCatalogue.DatabaseFileName), TimeProvider.System))
                {
                    var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    store.ReserveRanges(lease, [new ReservationRequest("alt.test"u8.ToArray(), HashGroup(), 10)]);
                }

                var ex = Assert.Throws<InvalidOperationException>(() => NumberingAllocatorBackup.Backup(source, backup));
                Assert.Contains("membership", ex.Message, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, source);
                NumberingLiveMySql.DisposeCatalogue(null, backup);
            }
        }

        /// <summary>A populated membership restore returns the original article number for an existing identity.</summary>
        [Fact]
        public void RestorePopulatedMembership_ReturnsOriginalArticleNumber()
        {
            var source = NumberingTestSupport.CreateTempDirectory();
            var backup = NumberingTestSupport.CreateTempDirectory();
            var restore = NumberingTestSupport.CreateTempDirectory();
            var group = "alt.test"u8.ToArray();
            var messageId = "<restore@example.test>"u8.ToArray();
            try
            {
                using (var store = new SqliteAllocatorStore(Path.Combine(source, NumberingCatalogue.DatabaseFileName), TimeProvider.System))
                {
                    var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    store.ReserveRanges(lease, [new ReservationRequest(group, HashGroup(), 100)]);
                    Assert.True(store.ReleaseOwnership(lease));
                }

                InsertMembership(source, group, messageId, 7);
                NumberingAllocatorBackup.Backup(source, backup);
                NumberingAllocatorBackup.Restore(backup, restore, confirmLatestBackup: true);

                using var identities = NumberingTestSupport.OpenMembershipIndex(restore);
                var identity = BuildIdentity(group, messageId);
                Assert.True(identities.TryGet(identity, group, messageId, out var stored));
                Assert.Equal(7UL, stored!.ArticleNumber);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, source);
                NumberingLiveMySql.DisposeCatalogue(null, backup);
                NumberingLiveMySql.DisposeCatalogue(null, restore);
            }
        }

        /// <summary>An interrupted backup without a manifest is refused.</summary>
        [Fact]
        public void InterruptedBackup_MissingManifest_FailsClosed()
        {
            var source = NumberingTestSupport.CreateTempDirectory();
            var backup = NumberingTestSupport.CreateTempDirectory();
            var restore = NumberingTestSupport.CreateTempDirectory();
            try
            {
                using (var store = new SqliteAllocatorStore(Path.Combine(source, NumberingCatalogue.DatabaseFileName), TimeProvider.System))
                {
                    var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    store.ReserveRanges(lease, [new ReservationRequest("alt.test"u8.ToArray(), HashGroup(), 20)]);
                }

                CreateEmptyMembership(source);
                NumberingAllocatorBackup.Backup(source, backup);
                File.Delete(Path.Combine(backup, NumberingAllocatorBackup.ManifestFileName));
                var ex = Assert.Throws<InvalidOperationException>(() =>
                    NumberingAllocatorBackup.Restore(backup, restore, confirmLatestBackup: true));
                Assert.Contains("incomplete", ex.Message, StringComparison.OrdinalIgnoreCase);
                Assert.False(File.Exists(Path.Combine(restore, NumberingCatalogue.DatabaseFileName)));
                Assert.False(File.Exists(Path.Combine(restore, NumberingAllocatorBackup.MembershipDatabaseFileName)));
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, source);
                NumberingLiveMySql.DisposeCatalogue(null, backup);
                NumberingLiveMySql.DisposeCatalogue(null, restore);
            }
        }

        /// <summary>Restore refuses a backup that is missing <c>membership.sqlite</c>.</summary>
        [Fact]
        public void IncompleteRestore_MissingMembership_FailsClosed()
        {
            var source = NumberingTestSupport.CreateTempDirectory();
            var backup = NumberingTestSupport.CreateTempDirectory();
            var restore = NumberingTestSupport.CreateTempDirectory();
            try
            {
                using (var store = new SqliteAllocatorStore(Path.Combine(source, NumberingCatalogue.DatabaseFileName), TimeProvider.System))
                {
                    var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    store.ReserveRanges(lease, [new ReservationRequest("alt.test"u8.ToArray(), HashGroup(), 20)]);
                }

                CreateEmptyMembership(source);
                NumberingAllocatorBackup.Backup(source, backup);
                File.Delete(Path.Combine(backup, NumberingAllocatorBackup.MembershipDatabaseFileName));
                var ex = Assert.Throws<InvalidOperationException>(() =>
                    NumberingAllocatorBackup.Restore(backup, restore, confirmLatestBackup: true));
                Assert.Contains("incomplete", ex.Message, StringComparison.OrdinalIgnoreCase);
                Assert.False(File.Exists(Path.Combine(restore, NumberingCatalogue.DatabaseFileName)));
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, source);
                NumberingLiveMySql.DisposeCatalogue(null, backup);
                NumberingLiveMySql.DisposeCatalogue(null, restore);
            }
        }

        /// <summary>Backup taken while memberships are being inserted still restores a committed identity.</summary>
        [Fact]
        public async Task ConcurrentBackup_RestoresCommittedMembership()
        {
            var source = NumberingTestSupport.CreateTempDirectory();
            var backup = NumberingTestSupport.CreateTempDirectory();
            var restore = NumberingTestSupport.CreateTempDirectory();
            var group = "alt.test"u8.ToArray();
            try
            {
                using (var store = new SqliteAllocatorStore(Path.Combine(source, NumberingCatalogue.DatabaseFileName), TimeProvider.System))
                {
                    var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    store.ReserveRanges(lease, [new ReservationRequest(group, HashGroup(), 500)]);
                }

                using var membership = new MembershipStore(Path.Combine(source, NumberingAllocatorBackup.MembershipDatabaseFileName));
                InsertMembership(membership, group, "<live-0@example.test>"u8.ToArray(), 1);
                var writer = Task.Run(() =>
                {
                    for (var i = 2; i <= 40; i++)
                    {
                        InsertMembership(membership, group, Encoding.ASCII.GetBytes("<live-" + i + "@example.test>"), (ulong)i);
                    }
                });

                NumberingAllocatorBackup.Backup(source, backup);
                await writer;
                NumberingAllocatorBackup.Restore(backup, restore, confirmLatestBackup: true);
                using var identities = NumberingTestSupport.OpenMembershipIndex(restore);
                var messageId = "<live-0@example.test>"u8.ToArray();
                Assert.True(identities.TryGet(BuildIdentity(group, messageId), group, messageId, out var stored));
                Assert.Equal(1UL, stored!.ArticleNumber);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, source);
                NumberingLiveMySql.DisposeCatalogue(null, backup);
                NumberingLiveMySql.DisposeCatalogue(null, restore);
            }
        }

        /// <summary>Hashes <c>alt.test</c> with the numbering group-hash function.</summary>
        /// <returns>A 32-byte group hash.</returns>
        private static byte[] HashGroup()
        {
            var hash = new byte[NumberingLimits.HashLength];
            NumberingIdentity.HashGroup("alt.test"u8, hash);
            return hash;
        }

        /// <summary>Creates an empty membership database in <paramref name="directory"/>.</summary>
        /// <param name="directory">Numbering data directory.</param>
        private static void CreateEmptyMembership(string directory)
        {
            using var store = new MembershipStore(Path.Combine(directory, NumberingAllocatorBackup.MembershipDatabaseFileName));
        }

        /// <summary>Inserts one membership row into a closed source directory.</summary>
        private static void InsertMembership(string directory, byte[] group, byte[] messageId, ulong articleNumber)
        {
            using var store = new MembershipStore(Path.Combine(directory, NumberingAllocatorBackup.MembershipDatabaseFileName));
            InsertMembership(store, group, messageId, articleNumber);
        }

        /// <summary>Inserts one membership row into an open store.</summary>
        private static void InsertMembership(MembershipStore store, byte[] group, byte[] messageId, ulong articleNumber)
        {
            store.Insert(
            [
                new AllocationRecord
                {
                    Identity = BuildIdentity(group, messageId),
                    ArticleNumber = articleNumber,
                    AllocationGeneration = articleNumber,
                    OwnerGeneration = 1,
                    ProducerId = 1,
                    ProducerSeq = articleNumber,
                    AllocatedUnixMs = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
                    State = AllocationState.Allocated,
                    GroupOctets = group,
                    MessageIdOctets = messageId,
                    GroupHash = HashBytes(group, groupHash: true),
                    MessageIdHash = HashBytes(messageId, groupHash: false),
                    OverviewPayload = [1, 2, 3],
                },
            ]);
        }

        /// <summary>Builds the 64-byte numbering identity for exact group and Message-ID octets.</summary>
        private static byte[] BuildIdentity(byte[] group, byte[] messageId)
        {
            var identity = new byte[NumberingLimits.IdentityLength];
            NumberingIdentity.WriteIdentity(HashBytes(group, groupHash: true), HashBytes(messageId, groupHash: false), identity);
            return identity;
        }

        /// <summary>Hashes group or Message-ID octets.</summary>
        private static byte[] HashBytes(byte[] octets, bool groupHash)
        {
            var hash = new byte[NumberingLimits.HashLength];
            if (groupHash)
            {
                NumberingIdentity.HashGroup(octets, hash);
            }
            else
            {
                NumberingIdentity.HashMessageId(octets, hash);
            }

            return hash;
        }
    }
}

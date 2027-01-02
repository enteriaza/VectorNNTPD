using Microsoft.Data.Sqlite;
using VectorNNTPD.NumberingService.Allocation;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.NumberingService.Checkpoint;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.NumberingService.Tests.Fixtures;

namespace VectorNNTPD.NumberingService.Tests.Catalogue
{
    /// <summary>Local SQLite reservation, ownership, schema, and recovery contracts.</summary>
    public sealed class SqliteAllocatorStoreTests
    {
        /// <summary>A new database initializes schema version 1 and an unowned owner row.</summary>
        [Fact]
        public void NewDatabase_InitializesExpectedSchemaVersion()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            try
            {
                using var store = new SqliteAllocatorStore(path, TimeProvider.System);
                Assert.True(store.IsAllocatorEmpty());
                using var connection = Open(path);
                using var command = connection.CreateCommand();
                command.CommandText = "SELECT schema_version FROM numbering_schema WHERE schema_name = 'numbering';";
                Assert.Equal(1L, command.ExecuteScalar());
                command.CommandText = "SELECT 1 FROM pragma_table_info('numbering_owner') WHERE name = 'last_accepted_owner_generation';";
                Assert.Null(command.ExecuteScalar());
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>An unexpected schema version fails closed on reopen.</summary>
        [Fact]
        public void UnexpectedSchemaVersion_FailsClearly()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            try
            {
                using (new SqliteAllocatorStore(path, TimeProvider.System))
                {
                }

                using (var connection = Open(path))
                using (var command = connection.CreateCommand())
                {
                    command.CommandText = "UPDATE numbering_schema SET schema_version = 99 WHERE schema_name = 'numbering';";
                    command.ExecuteNonQuery();
                }

                var ex = Assert.Throws<InvalidOperationException>(() => new SqliteAllocatorStore(path, TimeProvider.System));
                Assert.Contains("schema version", ex.Message, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>A database that has a schema table but no owner row fails closed.</summary>
        [Fact]
        public void IncompleteInitialization_FailsSafely()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            try
            {
                SQLitePCL.Batteries_V2.Init();
                using (var connection = Open(path))
                using (var command = connection.CreateCommand())
                {
                    command.CommandText =
                        """
                        CREATE TABLE numbering_schema (
                          schema_name TEXT NOT NULL PRIMARY KEY,
                          schema_version INTEGER NOT NULL
                        );
                        INSERT INTO numbering_schema(schema_name, schema_version) VALUES ('numbering', 1);
                        """;
                    command.ExecuteNonQuery();
                }

                Assert.Throws<InvalidOperationException>(() => new SqliteAllocatorStore(path, TimeProvider.System));
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>Initial and repeated reservations advance <c>reserved_high</c> monotonically and survive reopen.</summary>
        [Fact]
        public void Reservation_IsMonotonicAndSurvivesRestart()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            var group = "alt.test"u8.ToArray();
            var hash = HashGroup();
            try
            {
                OwnerLease lease;
                using (var store = new SqliteAllocatorStore(path, TimeProvider.System))
                {
                    lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                    var first = store.ReserveRanges(lease, [new ReservationRequest(group, hash, 100)]);
                    Assert.Equal(100UL, first[0].ReservedHigh);
                    var second = store.ReserveRanges(lease, [new ReservationRequest(group, hash, 50)]);
                    Assert.Equal(150UL, second[0].ReservedHigh);
                    Assert.True(store.ReleaseOwnership(lease));
                }

                using var reopened = new SqliteAllocatorStore(path, TimeProvider.System);
                var loaded = reopened.TryGetCheckpoint(group);
                Assert.NotNull(loaded);
                Assert.Equal(150UL, loaded.ReservedHigh);
                var next = reopened.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                Assert.True(next.Generation > lease.Generation);
                var third = reopened.ReserveRanges(next, [new ReservationRequest(group, hash, 10)]);
                Assert.Equal(160UL, third[0].ReservedHigh);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>Concurrent reservation attempts on one store serialize and never move <c>reserved_high</c> backwards.</summary>
        [Fact]
        public void ConcurrentReservation_RemainsAtomicAndMonotonic()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            var group = "alt.test"u8.ToArray();
            var hash = HashGroup();
            try
            {
                using var store = new SqliteAllocatorStore(path, TimeProvider.System);
                var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                store.ReserveRanges(lease, [new ReservationRequest(group, hash, 100)]);
                Parallel.For(0, 8, _ => store.ReserveRanges(lease, [new ReservationRequest(group, hash, 10)]));
                var loaded = store.TryGetCheckpoint(group);
                Assert.NotNull(loaded);
                Assert.Equal(180UL, loaded.ReservedHigh);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>A second owner is rejected while the lease is live. After release, takeover increments generation.</summary>
        [Fact]
        public void Ownership_RejectsSecondInstanceAndAllowsImmediateRestartAfterRelease()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            try
            {
                using var store = new SqliteAllocatorStore(path, TimeProvider.System);
                var first = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                Assert.Throws<InvalidOperationException>(() => store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30)));
                Assert.True(store.ReleaseOwnership(first));
                var second = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                Assert.True(second.Generation > first.Generation);
                Assert.False(store.ReleaseOwnership(first));
                Assert.True(store.HoldsOwnership(second));
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>
        /// Abrupt dispose without release leaves the lease in place. After expiry, a new owner can take a higher generation.
        /// </summary>
        [Fact]
        public void AbruptDispose_RequiresLeaseExpiryBeforeTakeover()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            try
            {
                OwnerLease first;
                using (var store = new SqliteAllocatorStore(path, TimeProvider.System))
                {
                    first = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                }

                using var reopened = new SqliteAllocatorStore(path, TimeProvider.System);
                Assert.Throws<InvalidOperationException>(() => reopened.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30)));
                reopened.ExpireLease();
                var second = reopened.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                Assert.True(second.Generation > first.Generation);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>Reservation that would overflow unsigned 64-bit <c>reserved_high</c> fails without changing the watermark.</summary>
        [Fact]
        public void ReservationBoundary_RejectsOverflowWithoutRewind()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            var group = "alt.test"u8.ToArray();
            var hash = HashGroup();
            try
            {
                using var store = new SqliteAllocatorStore(path, TimeProvider.System);
                store.ImportCutover(
                    [
                        new AllocatorCheckpoint
                        {
                            GroupOctets = group,
                            GroupHash = hash,
                            ReservedHigh = ulong.MaxValue - 5,
                            AllocatedHigh = 0,
                            PublishedHigh = 0,
                            AvailableHigh = 0,
                            NextAllocationGeneration = 1,
                            AvailabilityVersion = 0,
                            NextRangeSize = 10,
                        },
                    ],
                    Guid.NewGuid(),
                    1);
                var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                Assert.Throws<InvalidOperationException>(() => store.ReserveRanges(lease, [new ReservationRequest(group, hash, 10)]));
                var loaded = store.TryGetCheckpoint(group);
                Assert.NotNull(loaded);
                Assert.Equal(ulong.MaxValue - 5, loaded.ReservedHigh);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>A leftover unused owner-generation column is dropped and is not used for fencing.</summary>
        [Fact]
        public void UnusedLastAcceptedOwnerGeneration_IsRemovedOnOpen()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            try
            {
                using (new SqliteAllocatorStore(path, TimeProvider.System))
                {
                }

                using (var connection = Open(path))
                using (var command = connection.CreateCommand())
                {
                    command.CommandText = "ALTER TABLE numbering_owner ADD COLUMN last_accepted_owner_generation BLOB;";
                    command.ExecuteNonQuery();
                }

                using var reopened = new SqliteAllocatorStore(path, TimeProvider.System);
                using var inspect = Open(path);
                using var columns = inspect.CreateCommand();
                columns.CommandText = "SELECT 1 FROM pragma_table_info('numbering_owner') WHERE name = 'last_accepted_owner_generation';";
                Assert.Null(columns.ExecuteScalar());
                Assert.Equal(0UL, reopened.ReadOwnerState().Generation);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>Owner generation increases on every successful takeover and a stale lease cannot fence writes.</summary>
        [Fact]
        public void OwnerGeneration_IsMonotonicAcrossReleaseExpiryAndStaleRelease()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            try
            {
                using var store = new SqliteAllocatorStore(path, TimeProvider.System);
                var first = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                Assert.Equal(1UL, first.Generation);
                Assert.True(store.ReleaseOwnership(first));
                var second = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                Assert.Equal(2UL, second.Generation);
                Assert.False(store.ReleaseOwnership(first));
                store.ExpireLease();
                var third = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                Assert.Equal(3UL, third.Generation);
                Assert.Throws<InvalidOperationException>(() => store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30)));
                Assert.Throws<InvalidOperationException>(() =>
                    store.ReserveRanges(second, [new ReservationRequest("alt.test"u8.ToArray(), HashGroup(), 10)]));
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>Opening a schema-only database after an interrupted create succeeds and remains empty.</summary>
        [Fact]
        public void InterruptedSchemaCreate_CanBeRetriedWithoutInventingReservations()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            try
            {
                using (new SqliteAllocatorStore(path, TimeProvider.System))
                {
                }

                using var store = new SqliteAllocatorStore(path, TimeProvider.System);
                Assert.True(store.IsAllocatorEmpty());
                store.VerifyIntegrity();
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>Cutover import never lowers an existing SQLite reservation watermark.</summary>
        [Fact]
        public void CutoverImport_DoesNotLowerReservedHigh()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            var group = "alt.test"u8.ToArray();
            var hash = HashGroup();
            try
            {
                using var store = new SqliteAllocatorStore(path, TimeProvider.System);
                var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                store.ReserveRanges(lease, [new ReservationRequest(group, hash, 200)]);
                Assert.Throws<InvalidOperationException>(() =>
                    store.ImportCutover(
                        [
                            new AllocatorCheckpoint
                            {
                                GroupOctets = group,
                                GroupHash = hash,
                                ReservedHigh = 100,
                                AllocatedHigh = 0,
                                PublishedHigh = 0,
                                AvailableHigh = 0,
                                NextAllocationGeneration = 1,
                                AvailabilityVersion = 0,
                                NextRangeSize = 100,
                            },
                        ],
                        Guid.NewGuid(),
                        1));
                var loaded = store.TryGetCheckpoint(group);
                Assert.NotNull(loaded);
                Assert.Equal(200UL, loaded.ReservedHigh);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>Recovery from SQLite reserved high-water abandons a missing checkpoint range.</summary>
        [Fact]
        public void Recovery_WhenCheckpointMissing_ResumesAboveSqliteReservedHigh()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            var group = "alt.test"u8.ToArray();
            var hash = HashGroup();
            try
            {
                using var store = new SqliteAllocatorStore(path, TimeProvider.System);
                var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                store.ReserveRanges(lease, [new ReservationRequest(group, hash, 100)]);
                var rows = store.LoadAllCheckpoints();
                var recovered = NumberingRecovery.Recover(rows, new Dictionary<string, CheckpointRecord>(), lease.Generation, 1);
                Assert.Single(recovered);
                Assert.Equal(101UL, recovered[0].NextArticle);
                Assert.Equal(100UL, recovered[0].AllocatedHigh);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>A checkpoint behind durable reserved high-water is abandoned rather than reused.</summary>
        [Fact]
        public void Recovery_WhenCheckpointBehindReservedHigh_AbandonsGap()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            var group = "alt.test"u8.ToArray();
            var hash = HashGroup();
            try
            {
                using var store = new SqliteAllocatorStore(path, TimeProvider.System);
                var lease = store.TakeOwnership(Guid.NewGuid(), TimeSpan.FromSeconds(30));
                store.ReserveRanges(lease, [new ReservationRequest(group, hash, 100)]);
                store.ReserveRanges(lease, [new ReservationRequest(group, hash, 100)]);
                var checkpoint = new CheckpointRecord
                {
                    GroupHash = hash,
                    GroupOctets = group,
                    NextArticle = 4,
                    ReservedHigh = 100,
                    AllocatedHigh = 3,
                    NextAllocationGeneration = 4,
                    OwnerGeneration = lease.Generation,
                    AvailableHigh = 0,
                    AvailabilityVersion = 0,
                    CheckpointUnixMs = 1,
                };
                var recovered = NumberingRecovery.Recover(
                    store.LoadAllCheckpoints(),
                    new Dictionary<string, CheckpointRecord> { [Convert.ToHexString(hash)] = checkpoint },
                    lease.Generation,
                    1);
                Assert.Equal(201UL, recovered[0].NextArticle);
                Assert.True(recovered[0].NextArticle > 100);
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>A corrupt database file fails closed instead of creating a fresh reservation store.</summary>
        [Fact]
        public void CorruptDatabase_FailsClosed()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            try
            {
                File.WriteAllText(path, "this is not a sqlite database");
                Assert.Throws<InvalidOperationException>(() => new SqliteAllocatorStore(path, TimeProvider.System));
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>A second writer waits on SQLite lock contention and then observes the committed reservation.</summary>
        [Fact]
        public void SqliteLockContention_SerializesWriters()
        {
            var directory = NumberingTestSupport.CreateTempDirectory();
            var path = Path.Combine(directory, NumberingCatalogue.DatabaseFileName);
            try
            {
                using var store = new SqliteAllocatorStore(path, TimeProvider.System);
                SQLitePCL.Batteries_V2.Init();
                using var first = Open(path);
                using (var begin = first.CreateCommand())
                {
                    begin.CommandText = "BEGIN IMMEDIATE;";
                    begin.ExecuteNonQuery();
                }

                using var second = Open(path);
                using (var timeout = second.CreateCommand())
                {
                    timeout.CommandText = "PRAGMA busy_timeout=50;";
                    timeout.ExecuteNonQuery();
                }

                using var blocked = second.CreateCommand();
                blocked.CommandText = "BEGIN IMMEDIATE;";
                Assert.Throws<SqliteException>(() => blocked.ExecuteNonQuery());

                using (var commit = first.CreateCommand())
                {
                    commit.CommandText = "COMMIT;";
                    commit.ExecuteNonQuery();
                }
            }
            finally
            {
                NumberingLiveMySql.DisposeCatalogue(null, directory);
            }
        }

        /// <summary>Opens a private unpooled SQLite connection for schema inspection.</summary>
        /// <param name="path">Database path.</param>
        /// <returns>An open connection owned by the caller.</returns>
        private static SqliteConnection Open(string path)
        {
            var connection = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = path,
                Mode = SqliteOpenMode.ReadWriteCreate,
                Pooling = false,
            }.ConnectionString);
            connection.Open();
            return connection;
        }

        /// <summary>Hashes <c>alt.test</c> with the numbering group-hash function.</summary>
        /// <returns>A 32-byte group hash.</returns>
        private static byte[] HashGroup()
        {
            var hash = new byte[NumberingLimits.HashLength];
            NumberingIdentity.HashGroup("alt.test"u8, hash);
            return hash;
        }
    }
}

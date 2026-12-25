using Microsoft.Data.Sqlite;

namespace VectorNNTPD.NumberingService.Catalogue
{
    /// <summary>
    /// Local SQLite store for numbering schema version, owner fencing, and durable reservation state.
    /// </summary>
    /// <remarks>
    /// The database file lives under the NumberingService data directory. Access is serialized on one
    /// connection. WAL plus <c>synchronous=FULL</c> makes each committed reservation durable before the
    /// caller can allocate from the new range. This store does not fence a second host that uses a
    /// different data directory.
    /// </remarks>
    internal sealed class SqliteAllocatorStore : IDisposable
    {
        /// <summary>Required schema version for this implementation.</summary>
        internal const int SchemaVersion = 1;

        /// <summary>Busy wait applied to SQLite lock contention.</summary>
        internal const int BusyTimeoutMs = 5_000;

        /// <summary>Serializes all SQLite access on the shared connection.</summary>
        private readonly Lock _gate = new();

        /// <summary>Clock used for lease expiry comparisons.</summary>
        private readonly TimeProvider _timeProvider;

        /// <summary>Absolute database path.</summary>
        private readonly string _databasePath;

        /// <summary>Open connection. Null after dispose.</summary>
        private SqliteConnection? _connection;

        /// <summary>Opens or creates the allocator database and applies durability pragmas.</summary>
        /// <param name="databasePath">Absolute path of <c>allocator.sqlite</c>.</param>
        /// <param name="timeProvider">Clock used for lease timestamps.</param>
        /// <exception cref="ArgumentException"><paramref name="databasePath"/> is empty.</exception>
        /// <exception cref="InvalidOperationException">The database cannot be opened or initialized.</exception>
        internal SqliteAllocatorStore(string databasePath, TimeProvider timeProvider)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
            ArgumentNullException.ThrowIfNull(timeProvider);
            _databasePath = databasePath;
            _timeProvider = timeProvider;
            SQLitePCL.Batteries_V2.Init();
            OpenAndInitialize();
        }

        /// <summary>Gets the absolute database path.</summary>
        internal string DatabasePath => _databasePath;

        /// <summary>Gets whether the allocator table currently has no group rows.</summary>
        /// <returns><see langword="true"/> when no reservation rows exist.</returns>
        internal bool IsAllocatorEmpty()
        {
            lock (_gate)
            {
                using var command = Connection.CreateCommand();
                command.CommandText = "SELECT 1 FROM numbering_allocator_state LIMIT 1;";
                return command.ExecuteScalar() is null;
            }
        }

        /// <summary>Takes exclusive ownership and increments owner generation.</summary>
        /// <param name="instanceId">Process instance identity stored with the lease.</param>
        /// <param name="lease">Requested lease duration.</param>
        /// <returns>The new owner lease, including the incremented generation.</returns>
        /// <exception cref="InvalidOperationException">Another instance currently holds an unexpired lease.</exception>
        internal OwnerLease TakeOwnership(Guid instanceId, TimeSpan lease)
        {
            lock (_gate)
            {
                BeginImmediate();
                try
                {
                    var now = NowUnixMs();
                    var until = now + LeaseMilliseconds(lease);
                    var current = ReadOwnerGenerationUnlocked();
                    if (current == ulong.MaxValue)
                    {
                        throw new InvalidOperationException("Owner generation overflow.");
                    }

                    using (var update = Connection.CreateCommand())
                    {
                        update.CommandText =
                            """
                            UPDATE numbering_owner
                            SET instance_id = $instance,
                                lease_until_unix_ms = $until,
                                generation = $generation
                            WHERE owner_id = 1
                              AND (lease_until_unix_ms < $now OR instance_id = $instance);
                            """;

                        update.Parameters.AddWithValue("$instance", instanceId.ToByteArray());
                        update.Parameters.AddWithValue("$until", until);
                        update.Parameters.AddWithValue("$generation", NumberingSqliteBinary.EncodeUInt64(current + 1));
                        update.Parameters.AddWithValue("$now", now);
                        if (update.ExecuteNonQuery() != 1)
                        {
                            throw new InvalidOperationException("NumberingService ownership is held by another instance.");
                        }
                    }

                    var generation = ReadOwnerGenerationUnlocked();
                    if (generation != current + 1)
                    {
                        throw new InvalidOperationException("Owner generation did not advance.");
                    }

                    Commit();
                    return new OwnerLease(instanceId, generation);
                }
                catch
                {
                    Rollback();
                    throw;
                }
            }
        }

        /// <summary>Renews the current owner lease. Returns false when generation no longer matches.</summary>
        /// <param name="lease">The lease previously returned by <see cref="TakeOwnership"/>.</param>
        /// <param name="duration">Renewed lease duration.</param>
        /// <returns><see langword="true"/> when instance identity and owner generation still match.</returns>
        internal bool TryRenewLease(OwnerLease lease, TimeSpan duration)
        {
            lock (_gate)
            {
                using var command = Connection.CreateCommand();
                command.CommandText =
                    """
                    UPDATE numbering_owner
                    SET lease_until_unix_ms = $until
                    WHERE owner_id = 1 AND instance_id = $instance AND generation = $generation;
                    """;
                command.Parameters.AddWithValue("$until", NowUnixMs() + LeaseMilliseconds(duration));
                command.Parameters.AddWithValue("$instance", lease.InstanceId.ToByteArray());
                command.Parameters.AddWithValue("$generation", NumberingSqliteBinary.EncodeUInt64(lease.Generation));
                return command.ExecuteNonQuery() == 1;
            }
        }

        /// <summary>Expires the current owner lease when <paramref name="lease"/> still matches.</summary>
        /// <param name="lease">The lease to release.</param>
        /// <returns><see langword="true"/> when the matching lease was expired.</returns>
        internal bool ReleaseOwnership(OwnerLease lease)
        {
            lock (_gate)
            {
                using var command = Connection.CreateCommand();
                command.CommandText =
                    """
                    UPDATE numbering_owner
                    SET lease_until_unix_ms = $until
                    WHERE owner_id = 1 AND instance_id = $instance AND generation = $generation;
                    """;
                command.Parameters.AddWithValue("$until", NowUnixMs() - 1_000);
                command.Parameters.AddWithValue("$instance", lease.InstanceId.ToByteArray());
                command.Parameters.AddWithValue("$generation", NumberingSqliteBinary.EncodeUInt64(lease.Generation));
                return command.ExecuteNonQuery() == 1;
            }
        }

        /// <summary>Returns whether the process still holds <paramref name="lease"/>.</summary>
        /// <param name="lease">The lease to verify.</param>
        /// <returns><see langword="true"/> when identity, generation, and an unexpired lease all match.</returns>
        internal bool HoldsOwnership(OwnerLease lease)
        {
            lock (_gate)
            {
                using var command = Connection.CreateCommand();
                command.CommandText =
                    """
                    SELECT 1 FROM numbering_owner
                    WHERE owner_id = 1 AND instance_id = $instance AND generation = $generation AND lease_until_unix_ms >= $now;
                    """;
                command.Parameters.AddWithValue("$instance", lease.InstanceId.ToByteArray());
                command.Parameters.AddWithValue("$generation", NumberingSqliteBinary.EncodeUInt64(lease.Generation));
                command.Parameters.AddWithValue("$now", NowUnixMs());
                return command.ExecuteScalar() is not null;
            }
        }

        /// <summary>Expires the owner lease regardless of instance. Used by live tests that share a data directory.</summary>
        internal void ExpireLease()
        {
            lock (_gate)
            {
                using var command = Connection.CreateCommand();
                command.CommandText = "UPDATE numbering_owner SET lease_until_unix_ms = 0 WHERE owner_id = 1;";
                command.ExecuteNonQuery();
            }
        }

        /// <summary>Loads every allocator row.</summary>
        /// <returns>Durable allocator checkpoints.</returns>
        internal IReadOnlyList<AllocatorCheckpoint> LoadAllCheckpoints()
        {
            lock (_gate)
            {
                using var command = Connection.CreateCommand();
                command.CommandText =
                    """
                    SELECT group_name, group_hash, reserved_high, allocated_high, published_high, available_high,
                           next_allocation_generation, availability_version, next_range_size
                    FROM numbering_allocator_state;
                    """;
                using var reader = command.ExecuteReader();
                var rows = new List<AllocatorCheckpoint>();
                while (reader.Read())
                {
                    rows.Add(ReadCheckpoint(reader));
                }

                return rows;
            }
        }

        /// <summary>Loads allocator state for a group, or null when none exists.</summary>
        /// <param name="groupOctets">Exact UTF-8 group octets.</param>
        /// <returns>The durable checkpoint, or <see langword="null"/>.</returns>
        internal AllocatorCheckpoint? TryGetCheckpoint(ReadOnlyMemory<byte> groupOctets)
        {
            lock (_gate)
            {
                return TryGetCheckpointUnlocked(groupOctets.ToArray());
            }
        }

        /// <summary>CAS-advances <c>reserved_high</c> for the supplied groups under the current owner fence.</summary>
        /// <param name="lease">The current owner lease.</param>
        /// <param name="requests">Per-group reservation requests whose groups have already been confirmed in <c>nntpgroups</c>.</param>
        /// <returns>Checkpoints in request order.</returns>
        internal IReadOnlyList<AllocatorCheckpoint> ReserveRanges(OwnerLease lease, IReadOnlyList<ReservationRequest> requests)
        {
            IReadOnlyList<AllocatorCheckpoint> results;
            lock (_gate)
            {
                BeginImmediate();
                try
                {
                    VerifyOwnerFenceUnlocked(lease);
                    var reserved = new List<AllocatorCheckpoint>(requests.Count);
                    foreach (var request in requests)
                    {
                        var existing = TryGetCheckpointUnlocked(request.GroupOctets);
                        if (request.RangeSize == 0)
                        {
                            throw new InvalidOperationException("Range reservation size must be positive.");
                        }

                        if (existing is null)
                        {
                            InsertReservationUnlocked(request);
                            reserved.Add(new AllocatorCheckpoint
                            {
                                GroupOctets = request.GroupOctets,
                                GroupHash = request.GroupHash,
                                ReservedHigh = request.RangeSize,
                                AllocatedHigh = 0,
                                PublishedHigh = 0,
                                AvailableHigh = 0,
                                NextAllocationGeneration = 1,
                                AvailabilityVersion = 0,
                                NextRangeSize = request.RangeSize,
                            });
                            continue;
                        }

                        if (request.RangeSize == 0 || existing.ReservedHigh > ulong.MaxValue - request.RangeSize)
                        {
                            throw new InvalidOperationException("Range reservation overflow.");
                        }

                        var nextReserved = existing.ReservedHigh + request.RangeSize;
                        CasReservationUnlocked(request, existing.ReservedHigh, nextReserved);
                        existing.ReservedHigh = nextReserved;
                        existing.NextRangeSize = request.RangeSize;
                        reserved.Add(existing);
                    }

                    Commit();
                    results = reserved;
                }
                catch
                {
                    Rollback();
                    throw;
                }

                PersistHighWaterUnlocked();
                return results;
            }
        }

        /// <summary>Writes availability fields. Does not update <c>reserved_high</c> or <c>nntpgroups</c>.</summary>
        /// <param name="lease">The current owner lease.</param>
        /// <param name="checkpoint">Allocator watermarks to persist.</param>
        internal void WriteAvailability(OwnerLease lease, AllocatorCheckpoint checkpoint)
        {
            lock (_gate)
            {
                BeginImmediate();
                try
                {
                    VerifyOwnerFenceUnlocked(lease);
                    using var update = Connection.CreateCommand();
                    update.CommandText =
                        """
                        UPDATE numbering_allocator_state
                        SET allocated_high = $allocated, published_high = $published, available_high = $available,
                            next_allocation_generation = $generation, availability_version = $version, updated_unix_ms = $now
                        WHERE group_name = $name;
                        """;
                    update.Parameters.AddWithValue("$allocated", NumberingSqliteBinary.EncodeUInt64(checkpoint.AllocatedHigh));
                    update.Parameters.AddWithValue("$published", NumberingSqliteBinary.EncodeUInt64(checkpoint.PublishedHigh));
                    update.Parameters.AddWithValue("$available", NumberingSqliteBinary.EncodeUInt64(checkpoint.AvailableHigh));
                    update.Parameters.AddWithValue("$generation", NumberingSqliteBinary.EncodeUInt64(checkpoint.NextAllocationGeneration));
                    update.Parameters.AddWithValue("$version", NumberingSqliteBinary.EncodeUInt64(checkpoint.AvailabilityVersion));
                    update.Parameters.AddWithValue("$now", NowUnixMs());
                    update.Parameters.AddWithValue("$name", checkpoint.GroupOctets);
                    update.ExecuteNonQuery();
                    Commit();
                }
                catch
                {
                    Rollback();
                    throw;
                }
            }
        }

        /// <summary>Inserts or replaces allocator rows. Never lowers an existing <c>reserved_high</c> or owner generation.</summary>
        /// <param name="rows">Allocator checkpoints to persist.</param>
        /// <param name="ownerInstanceId">Owner instance identity to store.</param>
        /// <param name="ownerGeneration">Owner generation to store.</param>
        internal void ImportCutover(IReadOnlyList<AllocatorCheckpoint> rows, Guid ownerInstanceId, ulong ownerGeneration)
        {
            lock (_gate)
            {
                BeginImmediate();
                try
                {
                    var currentGeneration = ReadOwnerGenerationUnlocked();
                    if (ownerGeneration < currentGeneration)
                    {
                        throw new InvalidOperationException("SQLite owner generation is already ahead of the imported value.");
                    }

                    foreach (var row in rows)
                    {
                        var existing = TryGetCheckpointUnlocked(row.GroupOctets);
                        if (existing is not null && existing.ReservedHigh > row.ReservedHigh)
                        {
                            throw new InvalidOperationException("SQLite reservation high-water is already ahead of the imported row.");
                        }

                        using var upsert = Connection.CreateCommand();
                        upsert.CommandText =
                            """
                            INSERT INTO numbering_allocator_state(
                              group_name, group_hash, reserved_high, allocated_high, published_high, available_high,
                              next_allocation_generation, availability_version, next_range_size, updated_unix_ms)
                            VALUES ($name, $hash, $reserved, $allocated, $published, $available, $generation, $version, $range, $now)
                            ON CONFLICT(group_name) DO UPDATE SET
                              reserved_high = excluded.reserved_high,
                              allocated_high = excluded.allocated_high,
                              published_high = excluded.published_high,
                              available_high = excluded.available_high,
                              next_allocation_generation = excluded.next_allocation_generation,
                              availability_version = excluded.availability_version,
                              next_range_size = excluded.next_range_size,
                              updated_unix_ms = excluded.updated_unix_ms;
                            """;
                        BindCheckpoint(upsert, row);
                        upsert.ExecuteNonQuery();
                    }

                    using (var owner = Connection.CreateCommand())
                    {
                        owner.CommandText =
                            """
                            UPDATE numbering_owner
                            SET instance_id = $instance, generation = $generation, lease_until_unix_ms = 0
                            WHERE owner_id = 1;
                            """;
                        owner.Parameters.AddWithValue("$instance", ownerInstanceId.ToByteArray());
                        owner.Parameters.AddWithValue("$generation", NumberingSqliteBinary.EncodeUInt64(ownerGeneration));
                        owner.ExecuteNonQuery();
                    }

                    Commit();
                }
                catch
                {
                    Rollback();
                    throw;
                }

                PersistHighWaterUnlocked();
            }
        }

        /// <summary>Reads the current owner row.</summary>
        /// <returns>Instance identity, generation, and lease expiry.</returns>
        internal OwnerState ReadOwnerState()
        {
            lock (_gate)
            {
                using var command = Connection.CreateCommand();
                command.CommandText = "SELECT instance_id, generation, lease_until_unix_ms FROM numbering_owner WHERE owner_id = 1;";
                using var reader = command.ExecuteReader();
                if (!reader.Read())
                {
                    throw new InvalidOperationException("Numbering allocator SQLite owner row is missing.");
                }

                var instance = ReadBlob(reader, 0);
                if (instance.Length != 16)
                {
                    throw new InvalidOperationException("Numbering allocator SQLite owner instance identity is malformed.");
                }

                return new OwnerState(new Guid(instance), NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 1)), reader.GetInt64(2));
            }
        }

        /// <summary>Fails closed unless SQLite reports a clean integrity check.</summary>
        internal void VerifyIntegrity()
        {
            lock (_gate)
            {
                using var command = Connection.CreateCommand();
                command.CommandText = "PRAGMA integrity_check;";
                var result = command.ExecuteScalar() as string;
                if (!string.Equals(result, "ok", StringComparison.OrdinalIgnoreCase))
                {
                    throw new InvalidOperationException("Numbering allocator SQLite integrity check failed.");
                }
            }
        }

        /// <inheritdoc />
        public void Dispose()
        {
            lock (_gate)
            {
                _connection?.Dispose();
                _connection = null;
            }
        }

        /// <summary>Opens the database, applies pragmas, and verifies or creates schema version 1.</summary>
        private void OpenAndInitialize()
        {
            var directory = Path.GetDirectoryName(_databasePath);
            if (!string.IsNullOrEmpty(directory))
            {
                Directory.CreateDirectory(directory);
            }

            var builder = new SqliteConnectionStringBuilder
            {
                DataSource = _databasePath,
                Mode = SqliteOpenMode.ReadWriteCreate,
                Cache = SqliteCacheMode.Private,
                Pooling = false,
            };

            try
            {
                var connection = new SqliteConnection(builder.ConnectionString);
                connection.Open();
                Execute(connection, "PRAGMA journal_mode=WAL;");
                Execute(connection, "PRAGMA synchronous=FULL;");
                Execute(connection, "PRAGMA busy_timeout=" + BusyTimeoutMs.ToString(System.Globalization.CultureInfo.InvariantCulture) + ";");
                Execute(connection, "PRAGMA temp_store=MEMORY;");
                Execute(connection, "PRAGMA foreign_keys=ON;");
                _connection = connection;
                EnsureSchema();
                VerifyIntegrity();
                AllocatorHighWater.VerifySqliteNotRewound(HighWaterPath, LoadAllCheckpoints());
            }
            catch (InvalidOperationException)
            {
                _connection?.Dispose();
                _connection = null;
                throw;
            }
            catch (Exception ex) when (ex is SqliteException or IOException or UnauthorizedAccessException)
            {
                _connection?.Dispose();
                _connection = null;
                throw new InvalidOperationException("Numbering allocator SQLite database could not be opened at '" + _databasePath + "'.", ex);
            }
        }

        /// <summary>Creates schema version 1 on an empty database, or fails closed on any other version.</summary>
        private void EnsureSchema()
        {
            using (var exists = Connection.CreateCommand())
            {
                exists.CommandText = "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'numbering_schema';";
                if (exists.ExecuteScalar() is null)
                {
                    BeginImmediate();
                    try
                    {
                        Execute(
                            Connection,
                            """
                            CREATE TABLE numbering_schema (
                              schema_name TEXT NOT NULL PRIMARY KEY,
                              schema_version INTEGER NOT NULL
                            );
                            """);
                        Execute(
                            Connection,
                            """
                            CREATE TABLE numbering_allocator_state (
                              group_name BLOB NOT NULL PRIMARY KEY,
                              group_hash BLOB NOT NULL UNIQUE,
                              reserved_high BLOB NOT NULL,
                              allocated_high BLOB NOT NULL,
                              published_high BLOB NOT NULL,
                              available_high BLOB NOT NULL,
                              next_allocation_generation BLOB NOT NULL,
                              availability_version BLOB NOT NULL,
                              next_range_size BLOB NOT NULL,
                              updated_unix_ms INTEGER NOT NULL
                            );
                            """);
                        Execute(
                            Connection,
                            """
                            CREATE TABLE numbering_owner (
                              owner_id INTEGER NOT NULL PRIMARY KEY CHECK (owner_id = 1),
                              instance_id BLOB NOT NULL,
                              lease_until_unix_ms INTEGER NOT NULL,
                              generation BLOB NOT NULL
                            );
                            """);
                        using (var schema = Connection.CreateCommand())
                        {
                            schema.CommandText = "INSERT INTO numbering_schema(schema_name, schema_version) VALUES ('numbering', $version);";
                            schema.Parameters.AddWithValue("$version", SchemaVersion);
                            schema.ExecuteNonQuery();
                        }

                        using (var owner = Connection.CreateCommand())
                        {
                            owner.CommandText =
                                """
                                INSERT INTO numbering_owner(owner_id, instance_id, lease_until_unix_ms, generation)
                                VALUES (1, $instance, 0, $generation);
                                """;
                            owner.Parameters.AddWithValue("$instance", Guid.Empty.ToByteArray());
                            owner.Parameters.AddWithValue("$generation", NumberingSqliteBinary.EncodeUInt64(0));
                            owner.ExecuteNonQuery();
                        }

                        Commit();
                    }
                    catch
                    {
                        Rollback();
                        throw;
                    }
                }
            }

            using var version = Connection.CreateCommand();
            version.CommandText = "SELECT schema_version FROM numbering_schema WHERE schema_name = 'numbering';";
            var stored = version.ExecuteScalar();
            if (stored is not long storedVersion || storedVersion != SchemaVersion)
            {
                throw new InvalidOperationException("Numbering allocator SQLite schema version is missing or unsupported.");
            }

            DropUnusedOwnerGenerationColumn();
            ValidateOwnerRow();
        }

        /// <summary>Removes unused MySQL-era fencing state from an evaluation database that still has the column.</summary>
        private void DropUnusedOwnerGenerationColumn()
        {
            using var columns = Connection.CreateCommand();
            columns.CommandText = "SELECT 1 FROM pragma_table_info('numbering_owner') WHERE name = 'last_accepted_owner_generation';";
            if (columns.ExecuteScalar() is null)
            {
                return;
            }

            Execute(Connection, "ALTER TABLE numbering_owner DROP COLUMN last_accepted_owner_generation;");
        }

        /// <summary>Fails closed when the singleton owner row is missing or malformed.</summary>
        private void ValidateOwnerRow()
        {
            using var ownerRow = Connection.CreateCommand();
            ownerRow.CommandText = "SELECT instance_id, generation FROM numbering_owner WHERE owner_id = 1;";
            using var reader = ownerRow.ExecuteReader();
            if (!reader.Read())
            {
                throw new InvalidOperationException("Numbering allocator SQLite owner row is missing.");
            }

            var instance = reader.GetValue(0) as byte[];
            var generation = reader.GetValue(1) as byte[];
            if (instance is null || instance.Length != 16 || generation is null || generation.Length != 8)
            {
                throw new InvalidOperationException("Numbering allocator SQLite owner row is malformed.");
            }
        }

        /// <summary>Gets the sidecar path beside the SQLite database.</summary>
        private string HighWaterPath => Path.Combine(Path.GetDirectoryName(_databasePath) ?? string.Empty, AllocatorHighWater.FileName);

        /// <summary>Writes the current reservation watermarks after a durable SQLite commit. Caller holds <see cref="_gate"/>.</summary>
        private void PersistHighWaterUnlocked() =>
            AllocatorHighWater.Write(HighWaterPath, LoadAllCheckpointsUnlocked());

        /// <summary>Loads every allocator row. Caller holds <see cref="_gate"/>.</summary>
        /// <returns>Durable allocator checkpoints.</returns>
        private List<AllocatorCheckpoint> LoadAllCheckpointsUnlocked()
        {
            using var command = Connection.CreateCommand();
            command.CommandText =
                """
                SELECT group_name, group_hash, reserved_high, allocated_high, published_high, available_high,
                       next_allocation_generation, availability_version, next_range_size
                FROM numbering_allocator_state;
                """;
            using var reader = command.ExecuteReader();
            var rows = new List<AllocatorCheckpoint>();
            while (reader.Read())
            {
                rows.Add(ReadCheckpoint(reader));
            }

            return rows;
        }

        /// <summary>Gets the open connection.</summary>
        /// <exception cref="ObjectDisposedException">The store has been disposed.</exception>
        private SqliteConnection Connection =>
            _connection ?? throw new ObjectDisposedException(nameof(SqliteAllocatorStore));

        /// <summary>Returns the current UTC time as Unix milliseconds.</summary>
        /// <returns>Unix milliseconds from <see cref="TimeProvider"/>.</returns>
        private long NowUnixMs() => _timeProvider.GetUtcNow().ToUnixTimeMilliseconds();

        /// <summary>Rounds a lease up to whole seconds, matching the previous MySQL lease interval.</summary>
        /// <param name="lease">Requested lease duration.</param>
        /// <returns>Lease duration in milliseconds.</returns>
        private static long LeaseMilliseconds(TimeSpan lease) =>
            (long)Math.Ceiling(lease.TotalSeconds) * 1_000;

        /// <summary>Starts an immediate write transaction so reservation CAS cannot race another writer.</summary>
        private void BeginImmediate() => Execute(Connection, "BEGIN IMMEDIATE;");

        /// <summary>Commits the current immediate transaction. <c>synchronous=FULL</c> makes the commit durable.</summary>
        private void Commit() => Execute(Connection, "COMMIT;");

        /// <summary>Rolls back the current transaction. Rollback failures are ignored after a failed write.</summary>
        private void Rollback()
        {
            try
            {
                Execute(Connection, "ROLLBACK;");
            }
            catch (SqliteException)
            {
            }
        }

        /// <summary>Reads the current owner generation. Caller holds <see cref="_gate"/>.</summary>
        /// <returns>The unsigned owner generation.</returns>
        /// <exception cref="InvalidOperationException">The owner row is missing.</exception>
        private ulong ReadOwnerGenerationUnlocked()
        {
            using var command = Connection.CreateCommand();
            command.CommandText = "SELECT generation FROM numbering_owner WHERE owner_id = 1;";
            var value = command.ExecuteScalar() as byte[]
                ?? throw new InvalidOperationException("Numbering allocator SQLite owner row is missing.");
            return NumberingSqliteBinary.DecodeUInt64(value);
        }

        /// <summary>Verifies instance identity, owner generation, and an unexpired lease. Caller holds <see cref="_gate"/>.</summary>
        /// <param name="lease">The lease that must still own the row.</param>
        /// <exception cref="InvalidOperationException">The owner row is missing, expired, or does not match <paramref name="lease"/>.</exception>
        private void VerifyOwnerFenceUnlocked(OwnerLease lease)
        {
            using var command = Connection.CreateCommand();
            command.CommandText =
                """
                SELECT instance_id, generation
                FROM numbering_owner
                WHERE owner_id = 1 AND lease_until_unix_ms >= $now;
                """;
            command.Parameters.AddWithValue("$now", NowUnixMs());
            using var reader = command.ExecuteReader();
            if (!reader.Read())
            {
                throw new InvalidOperationException("Owner generation mismatch.");
            }

            var instance = (byte[])reader[0];
            var generation = NumberingSqliteBinary.DecodeUInt64((byte[])reader[1]);
            if (!instance.AsSpan().SequenceEqual(lease.InstanceId.ToByteArray()) || generation != lease.Generation)
            {
                throw new InvalidOperationException("Owner generation mismatch.");
            }
        }

        /// <summary>Loads one allocator row. Caller holds <see cref="_gate"/>.</summary>
        /// <param name="groupOctets">Exact group octets.</param>
        /// <returns>The checkpoint, or <see langword="null"/> when no row exists.</returns>
        private AllocatorCheckpoint? TryGetCheckpointUnlocked(byte[] groupOctets)
        {
            using var command = Connection.CreateCommand();
            command.CommandText =
                """
                SELECT group_name, group_hash, reserved_high, allocated_high, published_high, available_high,
                       next_allocation_generation, availability_version, next_range_size
                FROM numbering_allocator_state WHERE group_name = $name;
                """;
            command.Parameters.AddWithValue("$name", groupOctets);
            using var reader = command.ExecuteReader();
            return reader.Read() ? ReadCheckpoint(reader) : null;
        }

        /// <summary>Inserts the first allocator row. Caller holds <see cref="_gate"/> and an open transaction.</summary>
        /// <param name="request">The first reservation.</param>
        private void InsertReservationUnlocked(ReservationRequest request)
        {
            using var insert = Connection.CreateCommand();
            insert.CommandText =
                """
                INSERT INTO numbering_allocator_state(
                  group_name, group_hash, reserved_high, allocated_high, published_high, available_high,
                  next_allocation_generation, availability_version, next_range_size, updated_unix_ms)
                VALUES ($name, $hash, $reserved, $zero, $zero, $zero, $one, $zero, $range, $now);
                """;
            insert.Parameters.AddWithValue("$name", request.GroupOctets);
            insert.Parameters.AddWithValue("$hash", request.GroupHash);
            insert.Parameters.AddWithValue("$reserved", NumberingSqliteBinary.EncodeUInt64(request.RangeSize));
            insert.Parameters.AddWithValue("$zero", NumberingSqliteBinary.EncodeUInt64(0));
            insert.Parameters.AddWithValue("$one", NumberingSqliteBinary.EncodeUInt64(1));
            insert.Parameters.AddWithValue("$range", NumberingSqliteBinary.EncodeUInt64(request.RangeSize));
            insert.Parameters.AddWithValue("$now", NowUnixMs());
            insert.ExecuteNonQuery();
        }

        /// <summary>CAS-advances <c>reserved_high</c>. Caller holds <see cref="_gate"/> and an open transaction.</summary>
        /// <param name="request">The reservation request.</param>
        /// <param name="previous">The previously observed <c>reserved_high</c>.</param>
        /// <param name="reserved">The new <c>reserved_high</c>.</param>
        /// <exception cref="InvalidOperationException">The CAS update did not affect exactly one row.</exception>
        private void CasReservationUnlocked(ReservationRequest request, ulong previous, ulong reserved)
        {
            using var update = Connection.CreateCommand();
            update.CommandText =
                """
                UPDATE numbering_allocator_state
                SET reserved_high = $reserved, next_range_size = $range, updated_unix_ms = $now
                WHERE group_name = $name AND reserved_high = $previous;
                """;
            update.Parameters.AddWithValue("$reserved", NumberingSqliteBinary.EncodeUInt64(reserved));
            update.Parameters.AddWithValue("$range", NumberingSqliteBinary.EncodeUInt64(request.RangeSize));
            update.Parameters.AddWithValue("$now", NowUnixMs());
            update.Parameters.AddWithValue("$name", request.GroupOctets);
            update.Parameters.AddWithValue("$previous", NumberingSqliteBinary.EncodeUInt64(previous));
            if (update.ExecuteNonQuery() != 1)
            {
                throw new InvalidOperationException("Range reservation CAS failed.");
            }
        }

        /// <summary>Binds one allocator checkpoint onto an insert or upsert command.</summary>
        /// <param name="command">The command receiving parameters.</param>
        /// <param name="row">The checkpoint to bind.</param>
        private void BindCheckpoint(SqliteCommand command, AllocatorCheckpoint row)
        {
            command.Parameters.AddWithValue("$name", row.GroupOctets);
            command.Parameters.AddWithValue("$hash", row.GroupHash);
            command.Parameters.AddWithValue("$reserved", NumberingSqliteBinary.EncodeUInt64(row.ReservedHigh));
            command.Parameters.AddWithValue("$allocated", NumberingSqliteBinary.EncodeUInt64(row.AllocatedHigh));
            command.Parameters.AddWithValue("$published", NumberingSqliteBinary.EncodeUInt64(row.PublishedHigh));
            command.Parameters.AddWithValue("$available", NumberingSqliteBinary.EncodeUInt64(row.AvailableHigh));
            command.Parameters.AddWithValue("$generation", NumberingSqliteBinary.EncodeUInt64(row.NextAllocationGeneration));
            command.Parameters.AddWithValue("$version", NumberingSqliteBinary.EncodeUInt64(row.AvailabilityVersion));
            command.Parameters.AddWithValue("$range", NumberingSqliteBinary.EncodeUInt64(row.NextRangeSize));
            command.Parameters.AddWithValue("$now", NowUnixMs());
        }

        /// <summary>Reads one allocator checkpoint from the current reader row.</summary>
        /// <param name="reader">A reader positioned on an allocator row.</param>
        /// <returns>The decoded checkpoint.</returns>
        private static AllocatorCheckpoint ReadCheckpoint(SqliteDataReader reader) =>
            new()
            {
                GroupOctets = ReadBlob(reader, 0),
                GroupHash = ReadBlob(reader, 1),
                ReservedHigh = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 2)),
                AllocatedHigh = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 3)),
                PublishedHigh = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 4)),
                AvailableHigh = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 5)),
                NextAllocationGeneration = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 6)),
                AvailabilityVersion = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 7)),
                NextRangeSize = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 8)),
            };

        /// <summary>Reads a BLOB column. Fails closed when the column is not a byte array.</summary>
        /// <param name="reader">Open reader.</param>
        /// <param name="ordinal">Zero-based column index.</param>
        /// <returns>The stored blob.</returns>
        /// <exception cref="InvalidOperationException">The column is not a BLOB.</exception>
        private static byte[] ReadBlob(SqliteDataReader reader, int ordinal) =>
            reader.GetValue(ordinal) as byte[]
            ?? throw new InvalidOperationException("SQLite allocator column is not a BLOB.");

        /// <summary>Executes a non-query statement on <paramref name="connection"/>.</summary>
        /// <param name="connection">Open SQLite connection.</param>
        /// <param name="sql">Statement text.</param>
        private static void Execute(SqliteConnection connection, string sql)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }
    }
}

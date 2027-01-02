using Microsoft.Data.Sqlite;
using VectorNNTPD.NumberingService.Checkpoint;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Catalogue
{
    /// <summary>
    /// Online backup and fail-closed restore of the local NumberingService data directory.
    /// </summary>
    /// <remarks>
    /// Authoritative recovery files are <c>allocator.sqlite</c> and <c>membership.sqlite</c> (including
    /// committed WAL pages captured by SQLite online backup), <c>allocator.hwm</c>, and <c>checkpoints/</c>.
    /// <c>allocator.lock</c> is a process lock and is not part of the backup set. Checkpoint files are
    /// copied before the allocator snapshot so a newer checkpoint cannot outrun the backed-up reservation
    /// watermark. Membership is snapshotted after the allocator so every membership article number can be
    /// checked against the backed-up <c>reserved_high</c>. An inconsistent pair fails closed. Restore never
    /// reconstructs <c>reserved_high</c> from MySQL <c>count_high</c>.
    /// </remarks>
    internal static class NumberingAllocatorBackup
    {
        /// <summary>Command-line flag that writes a coordinated backup.</summary>
        internal const string BackupFlag = "--backup-allocator";

        /// <summary>Backup destination directory argument.</summary>
        internal const string BackupDestinationFlag = "--backup-destination";

        /// <summary>Command-line flag that restores a backup into a data directory.</summary>
        internal const string RestoreFlag = "--restore-allocator";

        /// <summary>Backup source directory argument.</summary>
        internal const string RestoreSourceFlag = "--restore-source";

        /// <summary>Restore destination data directory argument.</summary>
        internal const string RestoreDestinationFlag = "--restore-destination";

        /// <summary>
        /// Operator attestation that the backup is the latest known numbering state after disk loss.
        /// </summary>
        internal const string ConfirmLatestFlag = "--confirm-latest-backup";

        /// <summary>Backup manifest file name.</summary>
        internal const string ManifestFileName = "backup.manifest";

        /// <summary>Checkpoint subdirectory name under a data or backup directory.</summary>
        internal const string CheckpointDirectoryName = "checkpoints";

        /// <summary>Membership database file name under a data or backup directory.</summary>
        internal const string MembershipDatabaseFileName = Allocation.MembershipIndex.DatabaseFileName;

        /// <summary>Live-backup retries when a concurrent allocation makes the two SQLite snapshots inconsistent.</summary>
        private const int LiveSnapshotAttempts = 8;

        /// <summary>
        /// Writes a coordinated backup of <paramref name="dataDirectory"/> into <paramref name="backupDirectory"/>.
        /// </summary>
        /// <param name="dataDirectory">Live or stopped NumberingService data directory.</param>
        /// <param name="backupDirectory">Empty or new destination directory for the backup set.</param>
        /// <exception cref="InvalidOperationException">
        /// The source database is missing or corrupt, the destination already contains a backup, or
        /// checkpoint files record a reservation watermark ahead of the SQLite snapshot.
        /// </exception>
        internal static void Backup(string dataDirectory, string backupDirectory)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(dataDirectory);
            ArgumentException.ThrowIfNullOrWhiteSpace(backupDirectory);
            var databasePath = Path.Combine(dataDirectory, NumberingCatalogue.DatabaseFileName);
            var membershipPath = Path.Combine(dataDirectory, MembershipDatabaseFileName);
            if (!File.Exists(databasePath))
            {
                throw new InvalidOperationException("Numbering allocator SQLite database is missing. Backup refuses to invent reservation state.");
            }

            if (!File.Exists(membershipPath))
            {
                throw new InvalidOperationException("Numbering membership SQLite database is missing. Backup refuses an incomplete numbering state.");
            }

            Directory.CreateDirectory(backupDirectory);
            if (File.Exists(Path.Combine(backupDirectory, NumberingCatalogue.DatabaseFileName))
                || File.Exists(Path.Combine(backupDirectory, MembershipDatabaseFileName))
                || File.Exists(Path.Combine(backupDirectory, ManifestFileName)))
            {
                throw new InvalidOperationException("Backup destination already contains numbering state. Choose an empty directory.");
            }

            InvalidOperationException? lastInconsistency = null;
            for (var attempt = 1; attempt <= LiveSnapshotAttempts; attempt++)
            {
                try
                {
                    WriteSnapshot(dataDirectory, backupDirectory, databasePath, membershipPath);
                    return;
                }
                catch (InvalidOperationException ex) when (ex.Message.Contains("inconsistent", StringComparison.OrdinalIgnoreCase) && attempt < LiveSnapshotAttempts)
                {
                    lastInconsistency = ex;
                    ClearBackupContents(backupDirectory);
                }
            }

            throw lastInconsistency ?? new InvalidOperationException("Numbering backup could not capture a consistent allocator and membership snapshot.");
        }

        /// <summary>Writes one allocator-then-membership snapshot and validates the pair.</summary>
        private static void WriteSnapshot(string dataDirectory, string backupDirectory, string databasePath, string membershipPath)
        {
            CopyCheckpoints(Path.Combine(dataDirectory, CheckpointDirectoryName), Path.Combine(backupDirectory, CheckpointDirectoryName));
            BackupSqlite(databasePath, Path.Combine(backupDirectory, NumberingCatalogue.DatabaseFileName));
            BackupSqlite(membershipPath, Path.Combine(backupDirectory, MembershipDatabaseFileName));
            VerifySqliteIntegrity(Path.Combine(backupDirectory, NumberingCatalogue.DatabaseFileName));
            VerifySqliteIntegrity(Path.Combine(backupDirectory, MembershipDatabaseFileName));
            VerifyMembershipSchema(Path.Combine(backupDirectory, MembershipDatabaseFileName));

            using var store = new SqliteAllocatorStore(Path.Combine(backupDirectory, NumberingCatalogue.DatabaseFileName), TimeProvider.System);
            var rows = store.LoadAllCheckpoints();
            var owner = store.ReadOwnerState();
            var membershipCount = VerifyMembershipWithinReservations(Path.Combine(backupDirectory, MembershipDatabaseFileName), rows);
            AllocatorHighWater.Write(Path.Combine(backupDirectory, AllocatorHighWater.FileName), rows);
            VerifyCheckpointsNotAheadOfSqlite(Path.Combine(backupDirectory, CheckpointDirectoryName), rows);
            WriteManifest(backupDirectory, owner, rows, membershipCount);
        }

        /// <summary>
        /// Restores a backup into <paramref name="destinationDirectory"/>.
        /// </summary>
        /// <param name="backupDirectory">Directory previously written by <see cref="Backup"/>.</param>
        /// <param name="destinationDirectory">Separate data directory that will receive the restored files.</param>
        /// <param name="confirmLatestBackup">
        /// <see langword="true"/> when the operator attests that this backup is the latest known numbering
        /// state. Required when the destination has no independent high-water evidence.
        /// </param>
        /// <exception cref="InvalidOperationException">
        /// Integrity, schema, checkpoint, or high-water verification failed, the destination already holds
        /// a higher reservation watermark, or recency cannot be proved without operator confirmation.
        /// </exception>
        internal static void Restore(string backupDirectory, string destinationDirectory, bool confirmLatestBackup)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(backupDirectory);
            ArgumentException.ThrowIfNullOrWhiteSpace(destinationDirectory);
            var backupDatabase = Path.Combine(backupDirectory, NumberingCatalogue.DatabaseFileName);
            var backupMembership = Path.Combine(backupDirectory, MembershipDatabaseFileName);
            if (!File.Exists(backupDatabase)
                || !File.Exists(backupMembership)
                || !File.Exists(Path.Combine(backupDirectory, ManifestFileName)))
            {
                throw new InvalidOperationException("Backup is incomplete. Restore requires allocator.sqlite, membership.sqlite, and backup.manifest.");
            }

            VerifySqliteIntegrity(backupDatabase);
            VerifySqliteIntegrity(backupMembership);
            VerifyMembershipSchema(backupMembership);
            using (var backupStore = new SqliteAllocatorStore(backupDatabase, TimeProvider.System))
            {
                var backupRows = backupStore.LoadAllCheckpoints();
                var membershipCount = VerifyMembershipWithinReservations(backupMembership, backupRows);
                VerifyManifest(backupDirectory, backupStore, backupRows, membershipCount);
                VerifyCheckpointsNotAheadOfSqlite(Path.Combine(backupDirectory, CheckpointDirectoryName), backupRows);
                AllocatorHighWater.VerifySqliteNotRewound(Path.Combine(backupDirectory, AllocatorHighWater.FileName), backupRows);
                RefuseRewindAgainstDestination(destinationDirectory, backupRows);
            }

            var destinationHasEvidence = DestinationHasReservationEvidence(destinationDirectory);
            if (!destinationHasEvidence && !confirmLatestBackup)
            {
                throw new InvalidOperationException(
                    "Restore cannot prove that this backup is recent enough to avoid reusing exposed article numbers. "
                    + "Re-run with --confirm-latest-backup only after confirming this is the latest known numbering backup.");
            }

            Directory.CreateDirectory(destinationDirectory);
            BackupSqlite(backupDatabase, Path.Combine(destinationDirectory, NumberingCatalogue.DatabaseFileName));
            BackupSqlite(backupMembership, Path.Combine(destinationDirectory, MembershipDatabaseFileName));
            CopyFileIfExists(Path.Combine(backupDirectory, AllocatorHighWater.FileName), Path.Combine(destinationDirectory, AllocatorHighWater.FileName));
            ReplaceCheckpoints(Path.Combine(backupDirectory, CheckpointDirectoryName), Path.Combine(destinationDirectory, CheckpointDirectoryName));

            using var restored = new SqliteAllocatorStore(Path.Combine(destinationDirectory, NumberingCatalogue.DatabaseFileName), TimeProvider.System);
            var restoredRows = restored.LoadAllCheckpoints();
            VerifySqliteIntegrity(Path.Combine(destinationDirectory, MembershipDatabaseFileName));
            VerifyMembershipSchema(Path.Combine(destinationDirectory, MembershipDatabaseFileName));
            _ = VerifyMembershipWithinReservations(Path.Combine(destinationDirectory, MembershipDatabaseFileName), restoredRows);
            AllocatorHighWater.VerifySqliteNotRewound(Path.Combine(destinationDirectory, AllocatorHighWater.FileName), restoredRows);
            VerifyCheckpointsNotAheadOfSqlite(Path.Combine(destinationDirectory, CheckpointDirectoryName), restoredRows);
        }

        /// <summary>Copies checkpoint files when the source directory exists.</summary>
        /// <param name="source">Source checkpoints directory.</param>
        /// <param name="destination">Destination checkpoints directory.</param>
        private static void CopyCheckpoints(string source, string destination)
        {
            if (!Directory.Exists(source))
            {
                return;
            }

            Directory.CreateDirectory(destination);
            foreach (var file in Directory.GetFiles(source))
            {
                File.Copy(file, Path.Combine(destination, Path.GetFileName(file)), overwrite: true);
            }

            DurableFile.FlushDirectory(destination);
        }

        /// <summary>Replaces destination checkpoint files with the backup set.</summary>
        /// <param name="source">Backup checkpoints directory.</param>
        /// <param name="destination">Restore destination checkpoints directory.</param>
        private static void ReplaceCheckpoints(string source, string destination)
        {
            if (Directory.Exists(destination))
            {
                Directory.Delete(destination, recursive: true);
            }

            CopyCheckpoints(source, destination);
        }

        /// <summary>Uses SQLite online backup so WAL pages are included in a consistent snapshot.</summary>
        /// <param name="sourcePath">Source database path.</param>
        /// <param name="destinationPath">Destination database path.</param>
        private static void BackupSqlite(string sourcePath, string destinationPath)
        {
            SQLitePCL.Batteries_V2.Init();
            var sourceBuilder = new SqliteConnectionStringBuilder
            {
                DataSource = sourcePath,
                Mode = SqliteOpenMode.ReadWrite,
                Pooling = false,
            };
            var destinationBuilder = new SqliteConnectionStringBuilder
            {
                DataSource = destinationPath,
                Mode = SqliteOpenMode.ReadWriteCreate,
                Pooling = false,
            };

            using var source = new SqliteConnection(sourceBuilder.ConnectionString);
            using var destination = new SqliteConnection(destinationBuilder.ConnectionString);
            source.Open();
            destination.Open();
            source.BackupDatabase(destination);
        }

        /// <summary>Fails closed unless <c>PRAGMA integrity_check</c> returns <c>ok</c>.</summary>
        /// <param name="databasePath">Database to verify.</param>
        private static void VerifySqliteIntegrity(string databasePath)
        {
            SQLitePCL.Batteries_V2.Init();
            using var connection = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = databasePath,
                Mode = SqliteOpenMode.ReadOnly,
                Pooling = false,
            }.ConnectionString);
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = "PRAGMA integrity_check;";
            var result = command.ExecuteScalar() as string;
            if (!string.Equals(result, "ok", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException("SQLite integrity check failed for '" + databasePath + "'.");
            }
        }

        /// <summary>
        /// Fails closed when a checkpoint record claims a reservation watermark ahead of SQLite.
        /// </summary>
        /// <param name="checkpointDirectory">Checkpoint directory to inspect. A missing directory is allowed.</param>
        /// <param name="rows">SQLite allocator rows from the same snapshot boundary.</param>
        private static void VerifyCheckpointsNotAheadOfSqlite(string checkpointDirectory, IReadOnlyList<AllocatorCheckpoint> rows)
        {
            if (!Directory.Exists(checkpointDirectory))
            {
                return;
            }

            var byHash = new Dictionary<string, AllocatorCheckpoint>(StringComparer.Ordinal);
            foreach (var row in rows)
            {
                byHash[Convert.ToHexString(row.GroupHash)] = row;
            }

            foreach (var file in Directory.GetFiles(checkpointDirectory, "part-*"))
            {
                var bytes = File.ReadAllBytes(file);
                var offset = 0;
                while (offset < bytes.Length)
                {
                    if (!CheckpointRecord.TryDecode(bytes, ref offset, out var record, out var truncated) || record is null)
                    {
                        if (truncated)
                        {
                            break;
                        }

                        throw new InvalidOperationException("Checkpoint file is corrupt. Backup or restore refuses an untrusted recovery set.");
                    }

                    if (!byHash.TryGetValue(Convert.ToHexString(record.GroupHash), out var sqlite)
                        || record.ReservedHigh > sqlite.ReservedHigh
                        || record.AllocatedHigh > sqlite.ReservedHigh
                        || record.NextArticle > sqlite.ReservedHigh + 1)
                    {
                        throw new InvalidOperationException(
                            "Checkpoint reservation state is ahead of the SQLite snapshot. Backup or restore refuses a split recovery set.");
                    }
                }
            }
        }

        /// <summary>Writes a text manifest of schema version, owner generation, membership count, and reservation watermarks.</summary>
        /// <param name="backupDirectory">Backup directory receiving the manifest.</param>
        /// <param name="owner">Owner row captured from the backup store.</param>
        /// <param name="rows">Allocator rows captured from the backup store.</param>
        /// <param name="membershipCount">Membership rows captured from the membership snapshot.</param>
        private static void WriteManifest(string backupDirectory, OwnerState owner, IReadOnlyList<AllocatorCheckpoint> rows, long membershipCount)
        {
            using var writer = new StreamWriter(Path.Combine(backupDirectory, ManifestFileName), append: false);
            writer.WriteLine("schema_version=" + SqliteAllocatorStore.SchemaVersion.ToString(System.Globalization.CultureInfo.InvariantCulture));
            writer.WriteLine("membership_schema_version=" + Allocation.MembershipStore.SchemaVersion.ToString(System.Globalization.CultureInfo.InvariantCulture));
            writer.WriteLine("membership_count=" + membershipCount.ToString(System.Globalization.CultureInfo.InvariantCulture));
            writer.WriteLine("owner_generation=" + owner.Generation.ToString(System.Globalization.CultureInfo.InvariantCulture));
            writer.WriteLine("owner_instance=" + owner.InstanceId.ToString("D"));
            writer.WriteLine("group_count=" + rows.Count.ToString(System.Globalization.CultureInfo.InvariantCulture));
            foreach (var row in rows.OrderBy(static item => Convert.ToHexString(item.GroupOctets), StringComparer.Ordinal))
            {
                writer.WriteLine(
                    "group=" + Convert.ToHexString(row.GroupOctets)
                    + " reserved_high=" + row.ReservedHigh.ToString(System.Globalization.CultureInfo.InvariantCulture));
            }

            writer.Flush();
        }

        /// <summary>Verifies that the backup manifest matches the opened SQLite snapshot.</summary>
        /// <param name="backupDirectory">Backup directory containing the manifest.</param>
        /// <param name="store">Opened backup store.</param>
        /// <param name="rows">Allocator rows from the backup store.</param>
        /// <param name="membershipCount">Membership rows captured from the membership snapshot.</param>
        private static void VerifyManifest(string backupDirectory, SqliteAllocatorStore store, IReadOnlyList<AllocatorCheckpoint> rows, long membershipCount)
        {
            var lines = File.ReadAllLines(Path.Combine(backupDirectory, ManifestFileName));
            var owner = store.ReadOwnerState();
            if (!lines.Contains("schema_version=" + SqliteAllocatorStore.SchemaVersion.ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparer.Ordinal)
                || !lines.Contains("membership_schema_version=" + Allocation.MembershipStore.SchemaVersion.ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparer.Ordinal)
                || !lines.Contains("membership_count=" + membershipCount.ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparer.Ordinal)
                || !lines.Contains("owner_generation=" + owner.Generation.ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparer.Ordinal)
                || !lines.Contains("group_count=" + rows.Count.ToString(System.Globalization.CultureInfo.InvariantCulture), StringComparer.Ordinal))
            {
                throw new InvalidOperationException("Backup manifest does not match the restored SQLite schema, membership snapshot, owner generation, or group count.");
            }

            foreach (var row in rows)
            {
                var expected = "group=" + Convert.ToHexString(row.GroupOctets)
                    + " reserved_high=" + row.ReservedHigh.ToString(System.Globalization.CultureInfo.InvariantCulture);
                if (!lines.Contains(expected, StringComparer.Ordinal))
                {
                    throw new InvalidOperationException("Backup manifest reservation high-water does not match SQLite.");
                }
            }
        }

        /// <summary>
        /// Fails closed when the destination already records a higher reservation watermark than the backup.
        /// </summary>
        /// <param name="destinationDirectory">Restore destination.</param>
        /// <param name="backupRows">Allocator rows from the backup.</param>
        private static void RefuseRewindAgainstDestination(string destinationDirectory, IReadOnlyList<AllocatorCheckpoint> backupRows)
        {
            var sidecar = Path.Combine(destinationDirectory, AllocatorHighWater.FileName);
            if (File.Exists(sidecar))
            {
                var recorded = AllocatorHighWater.Load(sidecar);
                foreach (var row in backupRows)
                {
                    if (recorded.TryGetValue(Convert.ToHexString(row.GroupOctets), out var destinationHigh)
                        && row.ReservedHigh < destinationHigh)
                    {
                        throw new InvalidOperationException(
                            "Restore would lower a destination reservation high-water mark. NumberingService refuses a rewound allocator.");
                    }
                }

                foreach (var pair in recorded)
                {
                    var match = backupRows.FirstOrDefault(row => Convert.ToHexString(row.GroupOctets) == pair.Key);
                    if (match is null || match.ReservedHigh < pair.Value)
                    {
                        throw new InvalidOperationException(
                            "Restore would drop or lower a destination reservation high-water mark. NumberingService refuses a rewound allocator.");
                    }
                }
            }

            var destinationDatabase = Path.Combine(destinationDirectory, NumberingCatalogue.DatabaseFileName);
            if (!File.Exists(destinationDatabase))
            {
                return;
            }

            using var destination = new SqliteAllocatorStore(destinationDatabase, TimeProvider.System);
            foreach (var existing in destination.LoadAllCheckpoints())
            {
                var match = backupRows.FirstOrDefault(row => row.GroupOctets.AsSpan().SequenceEqual(existing.GroupOctets));
                if (match is null || match.ReservedHigh < existing.ReservedHigh)
                {
                    throw new InvalidOperationException(
                        "Restore would lower an existing SQLite reservation high-water mark. NumberingService refuses a rewound allocator.");
                }
            }
        }

        /// <summary>Returns whether the destination already has SQLite or sidecar reservation evidence.</summary>
        /// <param name="destinationDirectory">Restore destination.</param>
        /// <returns><see langword="true"/> when independent high-water evidence is present.</returns>
        private static bool DestinationHasReservationEvidence(string destinationDirectory) =>
            File.Exists(Path.Combine(destinationDirectory, AllocatorHighWater.FileName))
            || File.Exists(Path.Combine(destinationDirectory, NumberingCatalogue.DatabaseFileName));

        /// <summary>Copies a file when it exists.</summary>
        /// <param name="source">Source path.</param>
        /// <param name="destination">Destination path.</param>
        private static void CopyFileIfExists(string source, string destination)
        {
            if (File.Exists(source))
            {
                File.Copy(source, destination, overwrite: true);
            }
        }

        /// <summary>Removes a partial backup so a live retry can write a fresh snapshot.</summary>
        /// <param name="backupDirectory">Backup directory being rewritten.</param>
        private static void ClearBackupContents(string backupDirectory)
        {
            foreach (var file in Directory.GetFiles(backupDirectory))
            {
                File.Delete(file);
            }

            var checkpoints = Path.Combine(backupDirectory, CheckpointDirectoryName);
            if (Directory.Exists(checkpoints))
            {
                Directory.Delete(checkpoints, recursive: true);
            }
        }

        /// <summary>Fails closed unless the membership snapshot has the required schema version and table.</summary>
        /// <param name="databasePath">Membership database path.</param>
        private static void VerifyMembershipSchema(string databasePath)
        {
            SQLitePCL.Batteries_V2.Init();
            using var connection = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = databasePath,
                Mode = SqliteOpenMode.ReadOnly,
                Pooling = false,
            }.ConnectionString);
            connection.Open();
            using (var version = connection.CreateCommand())
            {
                version.CommandText = "SELECT schema_version FROM membership_schema WHERE schema_name = 'membership';";
                var stored = version.ExecuteScalar();
                if (stored is not long storedVersion || storedVersion != Allocation.MembershipStore.SchemaVersion)
                {
                    throw new InvalidOperationException("Numbering membership SQLite schema version is missing or unsupported.");
                }
            }

            using var columns = connection.CreateCommand();
            columns.CommandText = "SELECT COUNT(*) FROM pragma_table_info('memberships');";
            if (columns.ExecuteScalar() is not long columnCount || columnCount != 13)
            {
                throw new InvalidOperationException("Numbering membership SQLite schema is incomplete.");
            }

            using var articles = connection.CreateCommand();
            articles.CommandText = "SELECT COUNT(*) FROM pragma_table_info('article_operations');";
            if (articles.ExecuteScalar() is not long articleColumns || articleColumns != 5)
            {
                throw new InvalidOperationException("Numbering membership SQLite article-operation schema is incomplete.");
            }
        }

        /// <summary>
        /// Fails closed when a membership article number is missing from the allocator snapshot or exceeds
        /// that group's reserved high-water mark.
        /// </summary>
        /// <param name="membershipPath">Membership snapshot path.</param>
        /// <param name="rows">Allocator rows from the same backup attempt.</param>
        /// <returns>The membership row count.</returns>
        private static long VerifyMembershipWithinReservations(string membershipPath, IReadOnlyList<AllocatorCheckpoint> rows)
        {
            var reserved = new Dictionary<string, ulong>(StringComparer.Ordinal);
            foreach (var row in rows)
            {
                reserved[Convert.ToHexString(row.GroupOctets)] = row.ReservedHigh;
            }

            SQLitePCL.Batteries_V2.Init();
            using var connection = new SqliteConnection(new SqliteConnectionStringBuilder
            {
                DataSource = membershipPath,
                Mode = SqliteOpenMode.ReadOnly,
                Pooling = false,
            }.ConnectionString);
            connection.Open();
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT group_octets, article_number FROM memberships;";
            using var reader = command.ExecuteReader();
            long count = 0;
            while (reader.Read())
            {
                count++;
                var group = reader.GetValue(0) as byte[]
                    ?? throw new InvalidOperationException("Membership group octets are not a BLOB.");
                var articleBlob = reader.GetValue(1) as byte[]
                    ?? throw new InvalidOperationException("Membership article number is not a BLOB.");
                var articleNumber = NumberingSqliteBinary.DecodeUInt64(articleBlob);
                if (articleNumber == 0
                    || !reserved.TryGetValue(Convert.ToHexString(group), out var reservedHigh)
                    || articleNumber > reservedHigh)
                {
                    throw new InvalidOperationException(
                        "Membership snapshot is inconsistent with allocator reservations. Backup or restore refuses a split recovery set.");
                }
            }

            return count;
        }
    }

    /// <summary>Durable owner row captured from SQLite.</summary>
    /// <param name="InstanceId">Stored owner instance identity.</param>
    /// <param name="Generation">Durable owner generation.</param>
    /// <param name="LeaseUntilUnixMs">Lease expiry as Unix milliseconds.</param>
    internal readonly record struct OwnerState(Guid InstanceId, ulong Generation, long LeaseUntilUnixMs);
}

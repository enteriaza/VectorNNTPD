using System.Globalization;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.Storage.Volumes
{
    /// <summary>
    /// SQLite-backed authoritative volume inventory in <c>{DbDir}/StorageMetadataDB.sqlite</c>.
    /// </summary>
    /// <remarks>
    /// Shares StorageMetadataDB with SMART history (separate connection and gate). Stable identity
    /// is <see cref="StorageVolumeInventoryRecord.VolumeId"/> (not mount path). Historical JSON
    /// inventory files are ignored. Temporary volume unavailability is a registry concern; this
    /// store persists only the document the registry saves.
    /// </remarks>
    public sealed class SqliteStorageVolumeInventoryStore : IStorageVolumeInventoryStore, IAsyncDisposable
    {
        /// <summary>Serializes inventory SQLite access on this store's connection.</summary>
        private readonly Lock _gate = new();

        /// <summary>Resolved StorageMetadataDB path.</summary>
        private readonly string _databasePath;

        /// <summary>Open connection; null until opened.</summary>
        private SqliteConnection? _connection;

        /// <summary>Creates a store under <see cref="StorageServerOptions.DbDir"/>.</summary>
        public SqliteStorageVolumeInventoryStore(IOptions<StorageServerOptions> serverOptions)
        {
            ArgumentNullException.ThrowIfNull(serverOptions);
            var dbDir = StorageDatabasePaths.ResolveDbDir(serverOptions.Value.DbDir);
            StorageDatabasePaths.EnsureDbDirWritable(dbDir);
            _databasePath = StorageDatabasePaths.StorageMetadataDbPath(dbDir);
        }

        /// <summary>Test constructor with an explicit StorageMetadataDB path.</summary>
        internal SqliteStorageVolumeInventoryStore(string databasePath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
            _databasePath = Path.GetFullPath(databasePath);
            Directory.CreateDirectory(Path.GetDirectoryName(_databasePath)!);
        }

        /// <inheritdoc />
        public string InventoryFilePath => _databasePath;

        /// <summary>Resolved StorageMetadataDB path.</summary>
        public string DatabasePath => _databasePath;

        /// <summary>Opens StorageMetadataDB and ensures the shared schema. Idempotent.</summary>
        public void Open()
        {
            lock (_gate)
            {
                OpenLocked();
            }
        }

        /// <inheritdoc />
        public StorageVolumeInventoryDocument Load()
        {
            lock (_gate)
            {
                OpenLocked();
                var connection = _connection ?? throw new InvalidOperationException("StorageMetadataDB is not open.");
                using var meta = connection.CreateCommand();
                meta.CommandText = "SELECT version, updated_at_utc FROM inventory_meta WHERE id = 1;";
                using var metaReader = meta.ExecuteReader();
                var version = 1;
                var updated = DateTimeOffset.UtcNow;
                if (metaReader.Read())
                {
                    version = metaReader.GetInt32(0);
                    updated = DateTimeOffset.Parse(
                        metaReader.GetString(1),
                        CultureInfo.InvariantCulture,
                        DateTimeStyles.RoundtripKind);
                }

                var volumes = new List<StorageVolumeInventoryRecord>();
                using (var cmd = connection.CreateCommand())
                {
                    cmd.CommandText =
                        """
                        SELECT volume_id, generation, configured_path, expected_wwn, expected_serial,
                               expected_filesystem_uuid, expected_filesystem_type, controller_id,
                               last_operational_state, provisioning_state, provisioned_at_utc
                        FROM volumes
                        ORDER BY volume_id ASC;
                        """;
                    using var reader = cmd.ExecuteReader();
                    while (reader.Read())
                    {
                        var volumeId = reader.GetString(0);
                        volumes.Add(new StorageVolumeInventoryRecord
                        {
                            VolumeId = volumeId,
                            Generation = reader.GetInt32(1),
                            ConfiguredPath = reader.GetString(2),
                            ExpectedWwn = reader.IsDBNull(3) ? null : reader.GetString(3),
                            ExpectedSerial = reader.IsDBNull(4) ? null : reader.GetString(4),
                            ExpectedFilesystemUuid = reader.IsDBNull(5) ? null : reader.GetString(5),
                            ExpectedFilesystemType = reader.IsDBNull(6) ? null : reader.GetString(6),
                            ControllerId = reader.IsDBNull(7) ? null : reader.GetString(7),
                            LastOperationalState = reader.GetString(8),
                            ProvisioningState = reader.GetString(9),
                            ProvisionedAtUtc = reader.IsDBNull(10)
                                ? null
                                : DateTimeOffset.Parse(
                                    reader.GetString(10),
                                    CultureInfo.InvariantCulture,
                                    DateTimeStyles.RoundtripKind),
                            History = LoadHistoryLocked(connection, volumeId),
                        });
                    }
                }

                return new StorageVolumeInventoryDocument
                {
                    Version = version,
                    UpdatedAtUtc = updated,
                    Volumes = volumes,
                };
            }
        }

        /// <inheritdoc />
        public void Save(StorageVolumeInventoryDocument document)
        {
            ArgumentNullException.ThrowIfNull(document);
            document.UpdatedAtUtc = DateTimeOffset.UtcNow;
            document.Version = document.Version <= 0 ? 1 : document.Version;
            document.Volumes ??= [];

            lock (_gate)
            {
                OpenLocked();
                var connection = _connection ?? throw new InvalidOperationException("StorageMetadataDB is not open.");
                using var tx = connection.BeginTransaction();
                using (var clearHistory = connection.CreateCommand())
                {
                    clearHistory.Transaction = tx;
                    clearHistory.CommandText = "DELETE FROM volume_history;";
                    clearHistory.ExecuteNonQuery();
                }

                using (var clearVolumes = connection.CreateCommand())
                {
                    clearVolumes.Transaction = tx;
                    clearVolumes.CommandText = "DELETE FROM volumes;";
                    clearVolumes.ExecuteNonQuery();
                }

                foreach (var volume in document.Volumes)
                {
                    InsertVolumeLocked(connection, tx, volume);
                }

                using (var meta = connection.CreateCommand())
                {
                    meta.Transaction = tx;
                    meta.CommandText =
                        """
                        INSERT INTO inventory_meta (id, version, updated_at_utc)
                        VALUES (1, $version, $updated)
                        ON CONFLICT(id) DO UPDATE SET
                          version = excluded.version,
                          updated_at_utc = excluded.updated_at_utc;
                        """;
                    meta.Parameters.AddWithValue("$version", document.Version);
                    meta.Parameters.AddWithValue(
                        "$updated",
                        document.UpdatedAtUtc.UtcDateTime.ToString("o", CultureInfo.InvariantCulture));
                    meta.ExecuteNonQuery();
                }

                tx.Commit();
            }
        }

        /// <inheritdoc />
        public ValueTask DisposeAsync()
        {
            lock (_gate)
            {
                _connection?.Dispose();
                _connection = null;
            }

            return ValueTask.CompletedTask;
        }

        private void OpenLocked()
        {
            if (_connection is not null)
            {
                return;
            }

            SQLitePCL.Batteries_V2.Init();
            var csb = new SqliteConnectionStringBuilder
            {
                DataSource = _databasePath,
                Mode = SqliteOpenMode.ReadWriteCreate,
                Cache = SqliteCacheMode.Shared,
                Pooling = false,
            };
            var connection = new SqliteConnection(csb.ConnectionString);
            connection.Open();
            using (var pragma = connection.CreateCommand())
            {
                pragma.CommandText =
                    "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON;";
                pragma.ExecuteNonQuery();
            }

            StorageMetadataSchema.EnsureSchema(connection);
            _connection = connection;
        }

        private static List<StorageVolumeHistoryEntry> LoadHistoryLocked(SqliteConnection connection, string volumeId)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText =
                """
                SELECT at_utc, kind, generation, detail
                FROM volume_history
                WHERE volume_id = $volume
                ORDER BY id ASC;
                """;
            cmd.Parameters.AddWithValue("$volume", volumeId);
            var list = new List<StorageVolumeHistoryEntry>();
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                list.Add(new StorageVolumeHistoryEntry
                {
                    AtUtc = DateTimeOffset.Parse(
                        reader.GetString(0),
                        CultureInfo.InvariantCulture,
                        DateTimeStyles.RoundtripKind),
                    Kind = reader.GetString(1),
                    Generation = reader.GetInt32(2),
                    Detail = reader.IsDBNull(3) ? null : reader.GetString(3),
                });
            }

            return list;
        }

        private static void InsertVolumeLocked(
            SqliteConnection connection,
            SqliteTransaction tx,
            StorageVolumeInventoryRecord volume)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(volume.VolumeId);
            using (var insert = connection.CreateCommand())
            {
                insert.Transaction = tx;
                insert.CommandText =
                    """
                    INSERT INTO volumes (
                      volume_id, generation, configured_path, expected_wwn, expected_serial,
                      expected_filesystem_uuid, expected_filesystem_type, controller_id,
                      last_operational_state, provisioning_state, provisioned_at_utc)
                    VALUES (
                      $id, $generation, $path, $wwn, $serial,
                      $fsuuid, $fstype, $controller,
                      $state, $provisioning, $provisioned);
                    """;
                insert.Parameters.AddWithValue("$id", volume.VolumeId);
                insert.Parameters.AddWithValue("$generation", volume.Generation);
                insert.Parameters.AddWithValue("$path", volume.ConfiguredPath ?? string.Empty);
                insert.Parameters.AddWithValue("$wwn", (object?)volume.ExpectedWwn ?? DBNull.Value);
                insert.Parameters.AddWithValue("$serial", (object?)volume.ExpectedSerial ?? DBNull.Value);
                insert.Parameters.AddWithValue("$fsuuid", (object?)volume.ExpectedFilesystemUuid ?? DBNull.Value);
                insert.Parameters.AddWithValue("$fstype", (object?)volume.ExpectedFilesystemType ?? DBNull.Value);
                insert.Parameters.AddWithValue("$controller", (object?)volume.ControllerId ?? DBNull.Value);
                insert.Parameters.AddWithValue("$state", volume.LastOperationalState ?? nameof(StorageVolumeState.Unconfigured));
                insert.Parameters.AddWithValue("$provisioning", volume.ProvisioningState ?? "Configured");
                insert.Parameters.AddWithValue(
                    "$provisioned",
                    volume.ProvisionedAtUtc is { } p
                        ? p.UtcDateTime.ToString("o", CultureInfo.InvariantCulture)
                        : DBNull.Value);
                insert.ExecuteNonQuery();
            }

            foreach (var entry in volume.History ?? [])
            {
                using var history = connection.CreateCommand();
                history.Transaction = tx;
                history.CommandText =
                    """
                    INSERT INTO volume_history (volume_id, at_utc, kind, generation, detail)
                    VALUES ($volume, $at, $kind, $generation, $detail);
                    """;
                history.Parameters.AddWithValue("$volume", volume.VolumeId);
                history.Parameters.AddWithValue(
                    "$at",
                    entry.AtUtc.UtcDateTime.ToString("o", CultureInfo.InvariantCulture));
                history.Parameters.AddWithValue("$kind", entry.Kind ?? string.Empty);
                history.Parameters.AddWithValue("$generation", entry.Generation);
                history.Parameters.AddWithValue("$detail", (object?)entry.Detail ?? DBNull.Value);
                history.ExecuteNonQuery();
            }
        }
    }
}

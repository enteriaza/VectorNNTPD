using System.Globalization;
using System.Text.Json;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Storage;

namespace VectorNNTPD.StorageService.Storage.Smart
{
    /// <summary>
    /// SQLite-backed SMART observation history in <c>{DbDir}/StorageMetadataDB.sqlite</c>.
    /// </summary>
    /// <remarks>
    /// Shares StorageMetadataDB with volume inventory (separate connection and gate). Observations
    /// are complete snapshots. Retention is time-based and independent per retention bucket:
    /// <c>volume_id</c> when present, otherwise <c>device_key</c>. Default retention is six months.
    /// Historical JSON files are ignored.
    /// </remarks>
    public sealed class SqliteSmartObservationStore : ISmartObservationStore, IAsyncDisposable
    {
        /// <summary>Minimum retained history window per volume/device bucket.</summary>
        public static readonly TimeSpan DefaultRetention = TimeSpan.FromDays(183);

        /// <summary>Serializes SMART SQLite access on this store's connection.</summary>
        private readonly Lock _gate = new();

        /// <summary>Clock for retention cutoff.</summary>
        private readonly TimeProvider _time;

        /// <summary>Retention window (default six months).</summary>
        private readonly TimeSpan _retention;

        /// <summary>Resolved StorageMetadataDB path.</summary>
        private readonly string _databasePath;

        /// <summary>Open connection; null until <see cref="Open"/>.</summary>
        private SqliteConnection? _connection;

        /// <summary>Compact JSON for ata counters / reasons columns.</summary>
        private static readonly JsonSerializerOptions JsonOptions = new()
        {
            WriteIndented = false,
            PropertyNamingPolicy = JsonNamingPolicy.CamelCase,
        };

        /// <summary>Creates a store under <see cref="StorageServerOptions.DbDir"/>.</summary>
        public SqliteSmartObservationStore(
            IOptions<StorageServerOptions> serverOptions,
            IOptions<StorageSmartOptions> smartOptions,
            TimeProvider? time = null)
        {
            ArgumentNullException.ThrowIfNull(serverOptions);
            ArgumentNullException.ThrowIfNull(smartOptions);
            var dbDir = StorageDatabasePaths.ResolveDbDir(serverOptions.Value.DbDir);
            StorageDatabasePaths.EnsureDbDirWritable(dbDir);
            _databasePath = StorageDatabasePaths.StorageMetadataDbPath(dbDir);
            _time = time ?? TimeProvider.System;
            var days = smartOptions.Value.ObservationRetentionDays;
            _retention = days > 0 ? TimeSpan.FromDays(days) : DefaultRetention;
        }

        /// <summary>Test constructor with an explicit StorageMetadataDB path.</summary>
        internal SqliteSmartObservationStore(string databasePath, TimeSpan retention, TimeProvider? time = null)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
            _databasePath = Path.GetFullPath(databasePath);
            Directory.CreateDirectory(Path.GetDirectoryName(_databasePath)!);
            _retention = retention <= TimeSpan.Zero ? DefaultRetention : retention;
            _time = time ?? TimeProvider.System;
        }

        /// <summary>Resolved StorageMetadataDB path.</summary>
        public string DatabasePath => _databasePath;

        /// <inheritdoc />
        public void EnsureReady() => Open();

        /// <summary>Opens StorageMetadataDB and ensures the shared schema. Idempotent.</summary>
        public void Open()
        {
            lock (_gate)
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
                    // foreign_keys=ON matches the inventory connection on the same MetadataDB file
                    // (SMART tables do not declare FKs; inventory volume_history does).
                    pragma.CommandText =
                        "PRAGMA journal_mode=WAL; PRAGMA synchronous=NORMAL; PRAGMA busy_timeout=5000; PRAGMA foreign_keys=ON;";
                    pragma.ExecuteNonQuery();
                }

                StorageMetadataSchema.EnsureSchema(connection);
                _connection = connection;
            }
        }

        /// <inheritdoc />
        public void Append(SmartObservation observation)
        {
            ArgumentNullException.ThrowIfNull(observation);
            Open();
            lock (_gate)
            {
                var connection = _connection ?? throw new InvalidOperationException("StorageMetadataDB is not open.");
                using var tx = connection.BeginTransaction();
                using (var insert = connection.CreateCommand())
                {
                    insert.Transaction = tx;
                    insert.CommandText =
                        """
                        INSERT INTO smart_observation (
                          schema_version, device_key, at_utc, collection_status, health, condition_category,
                          identity_confidence, durable_key, volume_id, generation, temperature_celsius,
                          nvme_media_errors, stale, ata_counters_json, reasons_json, retention_bucket)
                        VALUES (
                          $schema, $device, $at, $status, $health, $category,
                          $confidence, $durable, $volume, $generation, $temp,
                          $nvme, $stale, $ata, $reasons, $bucket);
                        """;
                    insert.Parameters.AddWithValue("$schema", observation.SchemaVersion);
                    insert.Parameters.AddWithValue("$device", observation.DeviceKey);
                    insert.Parameters.AddWithValue("$at", FormatUtc(observation.AtUtc));
                    insert.Parameters.AddWithValue("$status", (int)observation.CollectionStatus);
                    insert.Parameters.AddWithValue("$health", observation.Health is { } h ? (object)(int)h : DBNull.Value);
                    insert.Parameters.AddWithValue(
                        "$category",
                        observation.ConditionCategory is { } c ? (object)(int)c : DBNull.Value);
                    insert.Parameters.AddWithValue(
                        "$confidence",
                        observation.IdentityConfidence is { } id ? (object)(int)id : DBNull.Value);
                    insert.Parameters.AddWithValue("$durable", (object?)observation.DurableKey ?? DBNull.Value);
                    insert.Parameters.AddWithValue("$volume", (object?)observation.VolumeId ?? DBNull.Value);
                    insert.Parameters.AddWithValue("$generation", observation.Generation is { } g ? g : DBNull.Value);
                    insert.Parameters.AddWithValue(
                        "$temp",
                        observation.TemperatureCelsius is { } t ? t : DBNull.Value);
                    insert.Parameters.AddWithValue(
                        "$nvme",
                        observation.NvmeMediaErrors is { } n ? (long)n : DBNull.Value);
                    insert.Parameters.AddWithValue("$stale", observation.Stale ? 1 : 0);
                    insert.Parameters.AddWithValue(
                        "$ata",
                        observation.AtaCounters is { } ata
                            ? JsonSerializer.Serialize(ata, JsonOptions)
                            : DBNull.Value);
                    insert.Parameters.AddWithValue(
                        "$reasons",
                        JsonSerializer.Serialize(observation.Reasons ?? [], JsonOptions));
                    insert.Parameters.AddWithValue("$bucket", RetentionBucket(observation));
                    insert.ExecuteNonQuery();
                }

                TrimRetentionLocked(connection, tx, RetentionBucket(observation));
                tx.Commit();
            }
        }

        /// <inheritdoc />
        public SmartObservation? GetLatestSuccessful(string deviceKey) =>
            GetLatestSuccessful(deviceKey, volumeId: null, generation: null);

        /// <inheritdoc />
        public SmartObservation? GetLatestSuccessful(
            string deviceKey,
            string? volumeId,
            int? generation)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(deviceKey);
            Open();
            lock (_gate)
            {
                var history = GetHistoryLocked(deviceKey);
                for (var i = history.Count - 1; i >= 0; i--)
                {
                    var item = history[i];
                    if (item.CollectionStatus != SmartCollectionStatus.Succeeded || item.Health is null)
                    {
                        continue;
                    }

                    if (generation is { } gen)
                    {
                        if (item.Generation is { } itemGen && itemGen != gen)
                        {
                            continue;
                        }

                        if (!string.IsNullOrWhiteSpace(volumeId)
                            && !string.IsNullOrWhiteSpace(item.VolumeId)
                            && !string.Equals(item.VolumeId, volumeId, StringComparison.Ordinal))
                        {
                            continue;
                        }
                    }

                    return item;
                }

                return null;
            }
        }

        /// <inheritdoc />
        public IReadOnlyList<SmartObservation> GetHistory(string deviceKey)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(deviceKey);
            Open();
            lock (_gate)
            {
                return GetHistoryLocked(deviceKey);
            }
        }

        /// <summary>
        /// Observations for a volume identity in <paramref name="fromUtc"/>..<paramref name="toUtc"/> (inclusive), oldest first.
        /// </summary>
        public IReadOnlyList<SmartObservation> GetHistoryByVolume(
            string volumeId,
            DateTimeOffset fromUtc,
            DateTimeOffset toUtc)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(volumeId);
            Open();
            lock (_gate)
            {
                var connection = _connection ?? throw new InvalidOperationException("StorageMetadataDB is not open.");
                using var cmd = connection.CreateCommand();
                cmd.CommandText =
                    """
                    SELECT schema_version, device_key, at_utc, collection_status, health, condition_category,
                           identity_confidence, durable_key, volume_id, generation, temperature_celsius,
                           nvme_media_errors, stale, ata_counters_json, reasons_json
                    FROM smart_observation
                    WHERE volume_id = $volumeId
                    ORDER BY at_utc ASC, id ASC;
                    """;
                cmd.Parameters.AddWithValue("$volumeId", volumeId);
                var from = fromUtc.ToUniversalTime();
                var to = toUtc.ToUniversalTime();
                return ReadAll(cmd)
                    .Where(o => o.AtUtc >= from && o.AtUtc <= to)
                    .ToArray();
            }
        }

        /// <inheritdoc />
        public void MarkStale(string deviceKey)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(deviceKey);
            Open();
            lock (_gate)
            {
                var connection = _connection ?? throw new InvalidOperationException("StorageMetadataDB is not open.");
                using var cmd = connection.CreateCommand();
                cmd.CommandText = "UPDATE smart_observation SET stale = 1 WHERE device_key = $device AND stale = 0;";
                cmd.Parameters.AddWithValue("$device", deviceKey);
                cmd.ExecuteNonQuery();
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

        private IReadOnlyList<SmartObservation> GetHistoryLocked(string deviceKey)
        {
            var connection = _connection ?? throw new InvalidOperationException("StorageMetadataDB is not open.");
            using var cmd = connection.CreateCommand();
            cmd.CommandText =
                """
                SELECT schema_version, device_key, at_utc, collection_status, health, condition_category,
                       identity_confidence, durable_key, volume_id, generation, temperature_celsius,
                       nvme_media_errors, stale, ata_counters_json, reasons_json
                FROM smart_observation
                WHERE device_key = $device
                ORDER BY at_utc ASC, id ASC;
                """;
            cmd.Parameters.AddWithValue("$device", deviceKey);
            return ReadAll(cmd);
        }

        private void TrimRetentionLocked(SqliteConnection connection, SqliteTransaction tx, string bucket)
        {
            var cutoff = _time.GetUtcNow() - _retention;
            using var delete = connection.CreateCommand();
            delete.Transaction = tx;
            delete.CommandText =
                """
                DELETE FROM smart_observation
                WHERE retention_bucket = $bucket
                  AND at_utc < $cutoff;
                """;
            delete.Parameters.AddWithValue("$bucket", bucket);
            delete.Parameters.AddWithValue("$cutoff", FormatUtc(cutoff));
            delete.ExecuteNonQuery();
        }

        private static string FormatUtc(DateTimeOffset value) =>
            value.UtcDateTime.ToString("yyyy-MM-dd'T'HH:mm:ss.fffffff'Z'", CultureInfo.InvariantCulture);

        private static string RetentionBucket(SmartObservation observation) =>
            string.IsNullOrWhiteSpace(observation.VolumeId)
                ? "device:" + observation.DeviceKey
                : "volume:" + observation.VolumeId;

        private static List<SmartObservation> ReadAll(SqliteCommand cmd)
        {
            var list = new List<SmartObservation>();
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                list.Add(ReadRow(reader));
            }

            return list;
        }

        private static SmartObservation ReadRow(SqliteDataReader reader)
        {
            var ataJson = reader.IsDBNull(13) ? null : reader.GetString(13);
            var reasonsJson = reader.IsDBNull(14) ? "[]" : reader.GetString(14);
            return new SmartObservation
            {
                SchemaVersion = reader.GetInt32(0),
                DeviceKey = reader.GetString(1),
                AtUtc = DateTimeOffset.Parse(reader.GetString(2), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
                CollectionStatus = (SmartCollectionStatus)reader.GetInt32(3),
                Health = reader.IsDBNull(4) ? null : (SmartHealthState)reader.GetInt32(4),
                ConditionCategory = reader.IsDBNull(5) ? null : (SmartConditionCategory)reader.GetInt32(5),
                IdentityConfidence = reader.IsDBNull(6) ? null : (SmartIdentityConfidence)reader.GetInt32(6),
                DurableKey = reader.IsDBNull(7) ? null : reader.GetString(7),
                VolumeId = reader.IsDBNull(8) ? null : reader.GetString(8),
                Generation = reader.IsDBNull(9) ? null : reader.GetInt32(9),
                TemperatureCelsius = reader.IsDBNull(10) ? null : reader.GetInt32(10),
                NvmeMediaErrors = reader.IsDBNull(11) ? null : (ulong)reader.GetInt64(11),
                Stale = !reader.IsDBNull(12) && reader.GetInt32(12) != 0,
                AtaCounters = string.IsNullOrWhiteSpace(ataJson)
                    ? null
                    : JsonSerializer.Deserialize<Dictionary<string, ulong>>(ataJson, JsonOptions),
                Reasons = JsonSerializer.Deserialize<List<string>>(reasonsJson, JsonOptions) ?? [],
            };
        }
    }
}

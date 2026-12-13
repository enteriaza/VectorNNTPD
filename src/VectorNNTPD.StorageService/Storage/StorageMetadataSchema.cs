using Microsoft.Data.Sqlite;

namespace VectorNNTPD.StorageService.Storage
{
    /// <summary>
    /// Shared schema for <c>StorageMetadataDB.sqlite</c> (volume inventory + SMART observations).
    /// </summary>
    /// <remarks>
    /// Inventory and SMART stores each open their own connection to the same file. Both call
    /// <see cref="EnsureSchema"/> so concurrent startup is safe (<c>CREATE IF NOT EXISTS</c>).
    /// SMART <c>volume_id</c> is a stable string correlation key, not a foreign key to
    /// <c>volumes</c>: inventory <c>Save</c> replaces all volume rows, SMART may record
    /// observations before correlation or after a volume leaves inventory, and cascading
    /// deletes must never erase SMART history.
    /// </remarks>
    internal static class StorageMetadataSchema
    {
        /// <summary>
        /// Ensures inventory and SMART tables/indexes exist. Idempotent and safe under concurrent callers.
        /// </summary>
        /// <param name="connection">Open connection to StorageMetadataDB.</param>
        public static void EnsureSchema(SqliteConnection connection)
        {
            ArgumentNullException.ThrowIfNull(connection);
            using var cmd = connection.CreateCommand();
            cmd.CommandText =
                """
                CREATE TABLE IF NOT EXISTS inventory_meta (
                  id INTEGER PRIMARY KEY CHECK (id = 1),
                  version INTEGER NOT NULL,
                  updated_at_utc TEXT NOT NULL
                );
                CREATE TABLE IF NOT EXISTS volumes (
                  volume_id TEXT PRIMARY KEY NOT NULL,
                  generation INTEGER NOT NULL,
                  configured_path TEXT NOT NULL,
                  expected_wwn TEXT NULL,
                  expected_serial TEXT NULL,
                  expected_filesystem_uuid TEXT NULL,
                  expected_filesystem_type TEXT NULL,
                  controller_id TEXT NULL,
                  last_operational_state TEXT NOT NULL,
                  provisioning_state TEXT NOT NULL,
                  provisioned_at_utc TEXT NULL
                );
                CREATE TABLE IF NOT EXISTS volume_history (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  volume_id TEXT NOT NULL,
                  at_utc TEXT NOT NULL,
                  kind TEXT NOT NULL,
                  generation INTEGER NOT NULL,
                  detail TEXT NULL,
                  FOREIGN KEY (volume_id) REFERENCES volumes(volume_id) ON DELETE CASCADE
                );
                CREATE INDEX IF NOT EXISTS ix_volume_history_volume
                  ON volume_history(volume_id, id);

                CREATE TABLE IF NOT EXISTS smart_observation (
                  id INTEGER PRIMARY KEY AUTOINCREMENT,
                  schema_version INTEGER NOT NULL,
                  device_key TEXT NOT NULL,
                  at_utc TEXT NOT NULL,
                  collection_status INTEGER NOT NULL,
                  health INTEGER NULL,
                  condition_category INTEGER NULL,
                  identity_confidence INTEGER NULL,
                  durable_key TEXT NULL,
                  volume_id TEXT NULL,
                  generation INTEGER NULL,
                  temperature_celsius INTEGER NULL,
                  nvme_media_errors INTEGER NULL,
                  stale INTEGER NOT NULL DEFAULT 0,
                  ata_counters_json TEXT NULL,
                  reasons_json TEXT NOT NULL DEFAULT '[]',
                  retention_bucket TEXT NOT NULL
                );
                CREATE INDEX IF NOT EXISTS ix_smart_obs_device_at
                  ON smart_observation(device_key, at_utc, id);
                CREATE INDEX IF NOT EXISTS ix_smart_obs_bucket_at
                  ON smart_observation(retention_bucket, at_utc);
                CREATE INDEX IF NOT EXISTS ix_smart_obs_volume_at
                  ON smart_observation(volume_id, at_utc);
                """;
            cmd.ExecuteNonQuery();
        }
    }
}

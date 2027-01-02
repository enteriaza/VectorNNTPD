-- OverviewDB placement catalogue upgrade from schema version 4 to version 5.
-- Operator-applied only. There is no application migration runner.
-- Apply after the version-4 locator shard map is already present.
-- Startup verifies overviewdb_schema.schema_version = 5 and fails closed otherwise.

CREATE TABLE IF NOT EXISTS overviewdb_locator_movements (
  movement_id BIGINT UNSIGNED NOT NULL,
  shard_id BIGINT UNSIGNED NOT NULL,
  source_server_id INT UNSIGNED NOT NULL,
  destination_server_id INT UNSIGNED NOT NULL,
  source_generation BIGINT UNSIGNED NOT NULL,
  phase VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
  source_log_seq BIGINT UNSIGNED NOT NULL,
  destination_log_seq BIGINT UNSIGNED NOT NULL,
  record_count INT NOT NULL,
  updated_utc DATETIME(3) NOT NULL,
  PRIMARY KEY (movement_id),
  KEY ix_overviewdb_locator_movements_shard (shard_id),
  CONSTRAINT fk_overviewdb_locator_movements_shard
    FOREIGN KEY (shard_id) REFERENCES overviewdb_locator_shards (shard_id),
  CONSTRAINT fk_overviewdb_locator_movements_source
    FOREIGN KEY (source_server_id) REFERENCES overviewdb_servers (server_id),
  CONSTRAINT fk_overviewdb_locator_movements_destination
    FOREIGN KEY (destination_server_id) REFERENCES overviewdb_servers (server_id),
  CONSTRAINT chk_overviewdb_locator_movements_id CHECK (movement_id >= 1),
  CONSTRAINT chk_overviewdb_locator_movements_generation CHECK (source_generation >= 1),
  CONSTRAINT chk_overviewdb_locator_movements_count CHECK (record_count >= 0),
  CONSTRAINT chk_overviewdb_locator_movements_phase CHECK (
    phase IN ('Preparing', 'Copying', 'Quiescing', 'Drained', 'CaughtUp', 'Switched', 'Activated', 'Completed', 'Failed', 'Cancelled')
  )
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci;

UPDATE overviewdb_schema
SET schema_version = 5, applied_utc = UTC_TIMESTAMP(3)
WHERE schema_name = 'placement' AND schema_version < 5;

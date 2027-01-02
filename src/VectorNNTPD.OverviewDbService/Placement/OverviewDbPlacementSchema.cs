using MySqlConnector;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>
    /// Applies the operator DDL for tests and lab bootstrap. Production startup does not create schema.
    /// </summary>
    public static class OverviewDbPlacementSchema
    {
        /// <summary>
        /// Creates catalogue tables when they are absent and records schema version 5.
        /// </summary>
        /// <param name="session">Open MySQL session.</param>
        /// <param name="cancellationToken">Cancellation token.</param>
        /// <returns>A task that completes when the schema is present.</returns>
        public static async Task EnsureCreatedAsync(INntpDbSession session, CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(session);
            foreach (var sql in Statements)
            {
                await using var command = session.CreateCommand();
                command.CommandText = sql;
                try
                {
                    await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }
                catch (MySqlException ex) when (IsIgnorableSchemaConflict(ex))
                {
                }
            }
        }

        private static bool IsIgnorableSchemaConflict(MySqlException exception) =>
            exception.ErrorCode is MySqlErrorCode.TableExists
                or MySqlErrorCode.DuplicateKeyEntry
                || exception.Number is 1826 or 1061 or 1022 or 1005 or 121 or 1060;

        private static readonly string[] Statements =
        [
            """
            CREATE TABLE IF NOT EXISTS overviewdb_schema (
              schema_name VARCHAR(64) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
              schema_version INT NOT NULL,
              applied_utc DATETIME(3) NOT NULL,
              PRIMARY KEY (schema_name),
              CONSTRAINT chk_overviewdb_schema_version CHECK (schema_version >= 1)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            INSERT INTO overviewdb_schema (schema_name, schema_version, applied_utc)
            SELECT 'placement', 4, UTC_TIMESTAMP(3)
            WHERE NOT EXISTS (
              SELECT 1 FROM overviewdb_schema WHERE schema_name = 'placement'
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS overviewdb_servers (
              server_id INT UNSIGNED NOT NULL,
              endpoint VARCHAR(256) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
              locator_endpoint VARCHAR(256) CHARACTER SET ascii COLLATE ascii_bin NULL,
              registered_utc DATETIME(3) NOT NULL,
              PRIMARY KEY (server_id),
              CONSTRAINT chk_overviewdb_servers_id CHECK (server_id BETWEEN 1 AND 255),
              CONSTRAINT chk_overviewdb_servers_endpoint CHECK (CHAR_LENGTH(endpoint) BETWEEN 1 AND 256),
              CONSTRAINT chk_overviewdb_servers_locator_endpoint CHECK (
                locator_endpoint IS NULL OR CHAR_LENGTH(locator_endpoint) BETWEEN 1 AND 256
              )
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            CREATE TABLE IF NOT EXISTS overviewdb_newsgroups (
              newsgroup_id BIGINT UNSIGNED NOT NULL,
              name VARBINARY(256) NOT NULL,
              tail_partition_id BIGINT UNSIGNED NULL,
              next_unallocated BIGINT UNSIGNED NOT NULL,
              allocation_exhausted TINYINT NOT NULL,
              grant_size BIGINT UNSIGNED NOT NULL,
              PRIMARY KEY (newsgroup_id),
              UNIQUE KEY uq_overviewdb_newsgroups_name (name),
              UNIQUE KEY uq_overviewdb_newsgroups_tail (tail_partition_id),
              CONSTRAINT chk_overviewdb_newsgroups_id CHECK (newsgroup_id >= 1),
              CONSTRAINT chk_overviewdb_newsgroups_grant_size CHECK (grant_size >= 1),
              CONSTRAINT chk_overviewdb_newsgroups_exhausted CHECK (allocation_exhausted IN (0, 1)),
              CONSTRAINT chk_overviewdb_newsgroups_next CHECK (
                (allocation_exhausted = 0 AND next_unallocated >= 1)
                OR (allocation_exhausted = 1 AND next_unallocated = 0)
              )
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            CREATE TABLE IF NOT EXISTS overviewdb_partitions (
              partition_id BIGINT UNSIGNED NOT NULL,
              newsgroup_id BIGINT UNSIGNED NOT NULL,
              server_id INT UNSIGNED NOT NULL,
              generation BIGINT UNSIGNED NOT NULL,
              state VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
              drain_state VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
              range_low BIGINT UNSIGNED NULL,
              range_high BIGINT UNSIGNED NULL,
              grant_id BIGINT UNSIGNED NULL,
              grant_low BIGINT UNSIGNED NULL,
              grant_high BIGINT UNSIGNED NULL,
              next_article_number BIGINT UNSIGNED NOT NULL,
              open_newsgroup_id BIGINT UNSIGNED
                GENERATED ALWAYS AS (CASE WHEN state = 'Open' THEN newsgroup_id ELSE NULL END) STORED,
              PRIMARY KEY (partition_id),
              UNIQUE KEY uq_overviewdb_partitions_open_newsgroup (open_newsgroup_id),
              KEY ix_overviewdb_partitions_server (server_id),
              KEY ix_overviewdb_partitions_newsgroup (newsgroup_id),
              CONSTRAINT fk_overviewdb_partitions_newsgroup
                FOREIGN KEY (newsgroup_id) REFERENCES overviewdb_newsgroups (newsgroup_id),
              CONSTRAINT fk_overviewdb_partitions_server
                FOREIGN KEY (server_id) REFERENCES overviewdb_servers (server_id),
              CONSTRAINT chk_overviewdb_partitions_id CHECK (partition_id >= 1),
              CONSTRAINT chk_overviewdb_partitions_generation CHECK (generation >= 1),
              CONSTRAINT chk_overviewdb_partitions_state CHECK (
                state IN ('Creating', 'Open', 'Sealed', 'Copying', 'Switching', 'Retired')
              ),
              CONSTRAINT chk_overviewdb_partitions_drain_state CHECK (
                drain_state IN ('None', 'Draining', 'Complete')
              ),
              CONSTRAINT chk_overviewdb_partitions_range CHECK (
                (range_low IS NULL AND range_high IS NULL)
                OR (range_low >= 1 AND (range_high IS NULL OR range_high >= range_low))
              ),
              CONSTRAINT chk_overviewdb_partitions_grant CHECK (
                (grant_id IS NULL AND grant_low IS NULL AND grant_high IS NULL)
                OR (grant_id >= 1 AND grant_low >= 1 AND grant_high >= grant_low)
              )
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            ALTER TABLE overviewdb_newsgroups
              ADD CONSTRAINT fk_overviewdb_newsgroups_tail
                FOREIGN KEY (tail_partition_id) REFERENCES overviewdb_partitions (partition_id)
            """,
            """
            CREATE TABLE IF NOT EXISTS overviewdb_grants (
              grant_id BIGINT UNSIGNED NOT NULL AUTO_INCREMENT,
              newsgroup_id BIGINT UNSIGNED NOT NULL,
              partition_id BIGINT UNSIGNED NOT NULL,
              generation BIGINT UNSIGNED NOT NULL,
              grant_low BIGINT UNSIGNED NOT NULL,
              grant_high BIGINT UNSIGNED NOT NULL,
              issued_utc DATETIME(3) NOT NULL,
              PRIMARY KEY (grant_id),
              UNIQUE KEY uq_overviewdb_grants_newsgroup_low (newsgroup_id, grant_low),
              UNIQUE KEY uq_overviewdb_grants_newsgroup_high (newsgroup_id, grant_high),
              KEY ix_overviewdb_grants_partition (partition_id, generation),
              CONSTRAINT fk_overviewdb_grants_newsgroup
                FOREIGN KEY (newsgroup_id) REFERENCES overviewdb_newsgroups (newsgroup_id),
              CONSTRAINT fk_overviewdb_grants_partition
                FOREIGN KEY (partition_id) REFERENCES overviewdb_partitions (partition_id),
              CONSTRAINT chk_overviewdb_grants_generation CHECK (generation >= 1),
              CONSTRAINT chk_overviewdb_grants_range CHECK (grant_low >= 1 AND grant_high >= grant_low)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            ALTER TABLE overviewdb_partitions
              ADD COLUMN drain_state VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL DEFAULT 'None'
            """,
            """
            UPDATE overviewdb_partitions
            SET drain_state = 'Draining'
            WHERE state = 'Sealed' AND drain_state = 'None'
            """,
            """
            CREATE TABLE IF NOT EXISTS overviewdb_producer_streams (
              partition_id BIGINT UNSIGNED NOT NULL,
              producer_id BIGINT UNSIGNED NOT NULL,
              last_assigned_seq BIGINT UNSIGNED NOT NULL,
              PRIMARY KEY (partition_id, producer_id),
              CONSTRAINT fk_overviewdb_producer_streams_partition
                FOREIGN KEY (partition_id) REFERENCES overviewdb_partitions (partition_id),
              CONSTRAINT chk_overviewdb_producer_streams_producer CHECK (producer_id >= 1),
              CONSTRAINT chk_overviewdb_producer_streams_seq CHECK (last_assigned_seq >= 1)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            UPDATE overviewdb_schema
            SET schema_version = 2, applied_utc = UTC_TIMESTAMP(3)
            WHERE schema_name = 'placement' AND schema_version = 1
            """,
            """
            CREATE TABLE IF NOT EXISTS overviewdb_partition_allocator (
              allocator_id TINYINT UNSIGNED NOT NULL,
              next_partition_id BIGINT UNSIGNED NOT NULL,
              PRIMARY KEY (allocator_id),
              CONSTRAINT chk_overviewdb_partition_allocator_id CHECK (allocator_id = 1),
              CONSTRAINT chk_overviewdb_partition_allocator_next CHECK (next_partition_id >= 1)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            INSERT INTO overviewdb_partition_allocator (allocator_id, next_partition_id)
            SELECT 1, 1
            WHERE NOT EXISTS (
              SELECT 1 FROM overviewdb_partition_allocator WHERE allocator_id = 1
            )
            """,
            """
            CREATE TABLE IF NOT EXISTS overviewdb_tail_successors (
              previous_partition_id BIGINT UNSIGNED NOT NULL,
              replacement_partition_id BIGINT UNSIGNED NOT NULL,
              newsgroup_id BIGINT UNSIGNED NOT NULL,
              owner_server_id INT UNSIGNED NOT NULL,
              published_utc DATETIME(3) NULL,
              PRIMARY KEY (previous_partition_id),
              UNIQUE KEY uq_overviewdb_tail_successors_replacement (replacement_partition_id),
              CONSTRAINT fk_overviewdb_tail_successors_previous
                FOREIGN KEY (previous_partition_id) REFERENCES overviewdb_partitions (partition_id),
              CONSTRAINT fk_overviewdb_tail_successors_replacement
                FOREIGN KEY (replacement_partition_id) REFERENCES overviewdb_partitions (partition_id),
              CONSTRAINT fk_overviewdb_tail_successors_newsgroup
                FOREIGN KEY (newsgroup_id) REFERENCES overviewdb_newsgroups (newsgroup_id),
              CONSTRAINT fk_overviewdb_tail_successors_owner
                FOREIGN KEY (owner_server_id) REFERENCES overviewdb_servers (server_id)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            UPDATE overviewdb_schema
            SET schema_version = 3, applied_utc = UTC_TIMESTAMP(3)
            WHERE schema_name = 'placement' AND schema_version = 2
            """,
            """
            ALTER TABLE overviewdb_servers
              ADD COLUMN locator_endpoint VARCHAR(256) CHARACTER SET ascii COLLATE ascii_bin NULL
            """,
            """
            CREATE TABLE IF NOT EXISTS overviewdb_locator_shards (
              shard_id BIGINT UNSIGNED NOT NULL,
              server_id INT UNSIGNED NOT NULL,
              generation BIGINT UNSIGNED NOT NULL,
              state VARCHAR(16) CHARACTER SET ascii COLLATE ascii_bin NOT NULL,
              destination_server_id INT UNSIGNED NULL,
              movement_source_generation BIGINT UNSIGNED NULL,
              store_initialized TINYINT NOT NULL,
              updated_utc DATETIME(3) NOT NULL,
              PRIMARY KEY (shard_id),
              KEY ix_overviewdb_locator_shards_server (server_id),
              CONSTRAINT fk_overviewdb_locator_shards_server
                FOREIGN KEY (server_id) REFERENCES overviewdb_servers (server_id),
              CONSTRAINT fk_overviewdb_locator_shards_destination
                FOREIGN KEY (destination_server_id) REFERENCES overviewdb_servers (server_id),
              CONSTRAINT chk_overviewdb_locator_shards_id CHECK (shard_id >= 1),
              CONSTRAINT chk_overviewdb_locator_shards_generation CHECK (generation >= 1),
              CONSTRAINT chk_overviewdb_locator_shards_initialized CHECK (store_initialized IN (0, 1)),
              CONSTRAINT chk_overviewdb_locator_shards_state CHECK (
                state IN ('Open', 'Copying', 'Quiescing', 'Unavailable', 'Rebuilding')
              )
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            CREATE TABLE IF NOT EXISTS overviewdb_locator_buckets (
              bucket_id SMALLINT UNSIGNED NOT NULL,
              shard_id BIGINT UNSIGNED NOT NULL,
              PRIMARY KEY (bucket_id),
              KEY ix_overviewdb_locator_buckets_shard (shard_id),
              CONSTRAINT fk_overviewdb_locator_buckets_shard
                FOREIGN KEY (shard_id) REFERENCES overviewdb_locator_shards (shard_id),
              CONSTRAINT chk_overviewdb_locator_buckets_id CHECK (bucket_id <= 65535)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            CREATE TABLE IF NOT EXISTS overviewdb_locator_shard_allocator (
              allocator_id TINYINT UNSIGNED NOT NULL,
              next_shard_id BIGINT UNSIGNED NOT NULL,
              PRIMARY KEY (allocator_id),
              CONSTRAINT chk_overviewdb_locator_shard_allocator_id CHECK (allocator_id = 1),
              CONSTRAINT chk_overviewdb_locator_shard_allocator_next CHECK (next_shard_id >= 1)
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            INSERT INTO overviewdb_servers (server_id, endpoint, registered_utc)
            SELECT 1, '127.0.0.1:11990', UTC_TIMESTAMP(3)
            WHERE NOT EXISTS (
              SELECT 1 FROM overviewdb_servers WHERE server_id = 1
            )
            """,
            """
            INSERT INTO overviewdb_locator_shards
              (shard_id, server_id, generation, state, destination_server_id, movement_source_generation, store_initialized, updated_utc)
            WITH RECURSIVE seq AS (
              SELECT 1 AS n
              UNION ALL
              SELECT n + 1 FROM seq WHERE n < 256
            )
            SELECT n, 1, 1, 'Open', NULL, NULL, 0, UTC_TIMESTAMP(3)
            FROM seq
            WHERE NOT EXISTS (
              SELECT 1 FROM overviewdb_locator_shards LIMIT 1
            )
            """,
            """
            SET SESSION cte_max_recursion_depth = 70000
            """,
            """
            INSERT INTO overviewdb_locator_buckets (bucket_id, shard_id)
            WITH RECURSIVE seq AS (
              SELECT 0 AS n
              UNION ALL
              SELECT n + 1 FROM seq WHERE n < 65535
            )
            SELECT n, (n DIV 256) + 1
            FROM seq
            WHERE NOT EXISTS (
              SELECT 1 FROM overviewdb_locator_buckets LIMIT 1
            )
            """,
            """
            INSERT INTO overviewdb_locator_shard_allocator (allocator_id, next_shard_id)
            SELECT 1, 257
            WHERE NOT EXISTS (
              SELECT 1 FROM overviewdb_locator_shard_allocator WHERE allocator_id = 1
            )
            """,
            """
            UPDATE overviewdb_schema
            SET schema_version = 4, applied_utc = UTC_TIMESTAMP(3)
            WHERE schema_name = 'placement' AND schema_version < 4
            """,
            """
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
            ) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci
            """,
            """
            UPDATE overviewdb_schema
            SET schema_version = 5, applied_utc = UTC_TIMESTAMP(3)
            WHERE schema_name = 'placement' AND schema_version < 5
            """,
        ];
    }
}

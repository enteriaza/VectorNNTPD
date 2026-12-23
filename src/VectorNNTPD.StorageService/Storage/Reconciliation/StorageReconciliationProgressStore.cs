using System.Globalization;
using Microsoft.Data.Sqlite;

namespace VectorNNTPD.StorageService.Storage.Reconciliation
{
    /// <summary>
    /// Sidecar SQLite store for per-volume reconciliation checkpoints (not the authoritative article index).
    /// </summary>
    /// <remarks>
    /// Progress persistence is independent of article/segment durability. Closing or losing this
    /// database does not affect the authoritative index; workers simply restart from defaults.
    /// </remarks>
    internal sealed class StorageReconciliationProgressStore : IAsyncDisposable
    {
        /// <summary>Serializes all SQLite access.</summary>
        private readonly object _gate = new();

        /// <summary>Open connection when the store is open.</summary>
        private SqliteConnection? _connection;

        /// <summary>Resolved database path after open.</summary>
        private string? _databasePath;

        /// <summary>0 = closed; 1 = open.</summary>
        private int _open;

        /// <summary>Resolved database path when open.</summary>
        /// <value>Absolute path, or <see langword="null"/> when closed.</value>
        public string? DatabasePath => _databasePath;

        /// <summary>Opens or creates the progress database.</summary>
        /// <param name="directory">Directory for the sidecar database.</param>
        /// <param name="fileName">Database file name.</param>
        /// <param name="cancellationToken">Cancels open.</param>
        /// <returns>A completed task when open finishes.</returns>
        public Task OpenAsync(string directory, string fileName, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            ArgumentException.ThrowIfNullOrWhiteSpace(directory);
            ArgumentException.ThrowIfNullOrWhiteSpace(fileName);

            lock (_gate)
            {
                if (_connection is not null)
                {
                    return Task.CompletedTask;
                }

                var dir = Path.IsPathRooted(directory)
                    ? Path.GetFullPath(directory)
                    : Path.GetFullPath(Path.Join(AppContext.BaseDirectory, directory));
                var dbPath = StorageRelativePath.CombineUnder(dir, fileName);
                Directory.CreateDirectory(dir);
                _databasePath = dbPath;

                SQLitePCL.Batteries_V2.Init();
                var csb = new SqliteConnectionStringBuilder
                {
                    DataSource = dbPath,
                    Mode = SqliteOpenMode.ReadWriteCreate,
                    Cache = SqliteCacheMode.Shared,
                };
                var connection = new SqliteConnection(csb.ConnectionString);
                connection.Open();
                using (var cmd = connection.CreateCommand())
                {
                    cmd.CommandText = "PRAGMA journal_mode=WAL;";
                    cmd.ExecuteNonQuery();
                }

                using (var cmd = connection.CreateCommand())
                {
                    cmd.CommandText =
                        """
                        CREATE TABLE IF NOT EXISTS reconcile_progress (
                          durable_volume_key TEXT NOT NULL PRIMARY KEY,
                          volume_id TEXT NOT NULL,
                          scan_generation INTEGER NOT NULL,
                          last_completed_relative_path TEXT NULL,
                          current_path TEXT NULL,
                          worker_state TEXT NOT NULL,
                          files_discovered INTEGER NOT NULL,
                          segments_validated INTEGER NOT NULL,
                          articles_examined INTEGER NOT NULL,
                          bytes_read INTEGER NOT NULL,
                          missing_physical INTEGER NOT NULL,
                          orphan_physical INTEGER NOT NULL,
                          missing_sqlite_articles INTEGER NOT NULL,
                          stale_sqlite_articles INTEGER NOT NULL,
                          article_conflicts INTEGER NOT NULL,
                          corrupt_incomplete INTEGER NOT NULL,
                          skipped_lifecycle INTEGER NOT NULL,
                          full_traversal_completed INTEGER NOT NULL,
                          last_error TEXT NULL,
                          last_success_utc TEXT NULL,
                          updated_utc TEXT NOT NULL
                        );
                        """;
                    cmd.ExecuteNonQuery();
                }

                _connection = connection;
                Volatile.Write(ref _open, 1);
            }

            return Task.CompletedTask;
        }

        /// <summary>Loads checkpoint for <paramref name="durableVolumeKey"/>, or defaults when absent.</summary>
        /// <param name="durableVolumeKey">Durable progress key.</param>
        /// <param name="volumeId">Logical volume id used when creating defaults.</param>
        /// <returns>Persisted or default progress row.</returns>
        public ProgressRow LoadOrCreate(string durableVolumeKey, string volumeId)
        {
            EnsureOpen();
            lock (_gate)
            {
                using var cmd = _connection!.CreateCommand();
                cmd.CommandText =
                    """
                    SELECT durable_volume_key, volume_id, scan_generation, last_completed_relative_path,
                           current_path, worker_state, files_discovered, segments_validated, articles_examined,
                           bytes_read, missing_physical, orphan_physical, missing_sqlite_articles,
                           stale_sqlite_articles, article_conflicts, corrupt_incomplete, skipped_lifecycle,
                           full_traversal_completed, last_error, last_success_utc
                    FROM reconcile_progress WHERE durable_volume_key = $key;
                    """;
                cmd.Parameters.AddWithValue("$key", durableVolumeKey);
                using var reader = cmd.ExecuteReader();
                if (reader.Read())
                {
                    return ReadRow(reader);
                }
            }

            return new ProgressRow(
                durableVolumeKey,
                volumeId,
                ScanGeneration: 1,
                LastCompletedRelativePath: null,
                CurrentPath: null,
                WorkerState: nameof(StorageReconciliationWorkerState.NotStarted),
                FilesDiscovered: 0,
                SegmentsValidated: 0,
                ArticlesExamined: 0,
                BytesRead: 0,
                MissingPhysical: 0,
                OrphanPhysical: 0,
                MissingSqliteArticles: 0,
                StaleSqliteArticles: 0,
                ArticleConflicts: 0,
                CorruptIncomplete: 0,
                SkippedLifecycle: 0,
                FullTraversalCompleted: false,
                LastError: null,
                LastSuccessUtc: null);
        }

        /// <summary>Upserts a progress row.</summary>
        /// <param name="row">Row to persist.</param>
        public void Save(ProgressRow row)
        {
            EnsureOpen();
            lock (_gate)
            {
                using var cmd = _connection!.CreateCommand();
                cmd.CommandText =
                    """
                    INSERT INTO reconcile_progress (
                      durable_volume_key, volume_id, scan_generation, last_completed_relative_path,
                      current_path, worker_state, files_discovered, segments_validated, articles_examined,
                      bytes_read, missing_physical, orphan_physical, missing_sqlite_articles,
                      stale_sqlite_articles, article_conflicts, corrupt_incomplete, skipped_lifecycle,
                      full_traversal_completed, last_error, last_success_utc, updated_utc)
                    VALUES (
                      $key, $vid, $gen, $last, $cur, $state, $fd, $sv, $ae, $br, $mp, $op, $msa, $ssa,
                      $ac, $ci, $sl, $ft, $err, $ok, $upd)
                    ON CONFLICT(durable_volume_key) DO UPDATE SET
                      volume_id = excluded.volume_id,
                      scan_generation = excluded.scan_generation,
                      last_completed_relative_path = excluded.last_completed_relative_path,
                      current_path = excluded.current_path,
                      worker_state = excluded.worker_state,
                      files_discovered = excluded.files_discovered,
                      segments_validated = excluded.segments_validated,
                      articles_examined = excluded.articles_examined,
                      bytes_read = excluded.bytes_read,
                      missing_physical = excluded.missing_physical,
                      orphan_physical = excluded.orphan_physical,
                      missing_sqlite_articles = excluded.missing_sqlite_articles,
                      stale_sqlite_articles = excluded.stale_sqlite_articles,
                      article_conflicts = excluded.article_conflicts,
                      corrupt_incomplete = excluded.corrupt_incomplete,
                      skipped_lifecycle = excluded.skipped_lifecycle,
                      full_traversal_completed = excluded.full_traversal_completed,
                      last_error = excluded.last_error,
                      last_success_utc = excluded.last_success_utc,
                      updated_utc = excluded.updated_utc;
                    """;
                cmd.Parameters.AddWithValue("$key", row.DurableVolumeKey);
                cmd.Parameters.AddWithValue("$vid", row.VolumeId);
                cmd.Parameters.AddWithValue("$gen", row.ScanGeneration);
                cmd.Parameters.AddWithValue("$last", (object?)row.LastCompletedRelativePath ?? DBNull.Value);
                cmd.Parameters.AddWithValue("$cur", (object?)row.CurrentPath ?? DBNull.Value);
                cmd.Parameters.AddWithValue("$state", row.WorkerState);
                cmd.Parameters.AddWithValue("$fd", row.FilesDiscovered);
                cmd.Parameters.AddWithValue("$sv", row.SegmentsValidated);
                cmd.Parameters.AddWithValue("$ae", row.ArticlesExamined);
                cmd.Parameters.AddWithValue("$br", row.BytesRead);
                cmd.Parameters.AddWithValue("$mp", row.MissingPhysical);
                cmd.Parameters.AddWithValue("$op", row.OrphanPhysical);
                cmd.Parameters.AddWithValue("$msa", row.MissingSqliteArticles);
                cmd.Parameters.AddWithValue("$ssa", row.StaleSqliteArticles);
                cmd.Parameters.AddWithValue("$ac", row.ArticleConflicts);
                cmd.Parameters.AddWithValue("$ci", row.CorruptIncomplete);
                cmd.Parameters.AddWithValue("$sl", row.SkippedLifecycle);
                cmd.Parameters.AddWithValue("$ft", row.FullTraversalCompleted ? 1 : 0);
                cmd.Parameters.AddWithValue("$err", (object?)row.LastError ?? DBNull.Value);
                cmd.Parameters.AddWithValue(
                    "$ok",
                    row.LastSuccessUtc?.UtcDateTime.ToString("o", CultureInfo.InvariantCulture) ?? (object)DBNull.Value);
                cmd.Parameters.AddWithValue(
                    "$upd",
                    DateTimeOffset.UtcNow.UtcDateTime.ToString("o", CultureInfo.InvariantCulture));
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
                Volatile.Write(ref _open, 0);
            }

            return ValueTask.CompletedTask;
        }

        /// <summary>Throws when the store is not open.</summary>
        /// <exception cref="InvalidOperationException">Thrown when closed.</exception>
        private void EnsureOpen()
        {
            if (Volatile.Read(ref _open) == 0 || _connection is null)
            {
                throw new InvalidOperationException("Reconciliation progress store is not open.");
            }
        }

        /// <summary>Maps the current reader row to a <see cref="ProgressRow"/>.</summary>
        /// <param name="reader">Positioned data reader.</param>
        /// <returns>Mapped progress row.</returns>
        private static ProgressRow ReadRow(SqliteDataReader reader) =>
            new(
                reader.GetString(0),
                reader.GetString(1),
                reader.GetInt64(2),
                reader.IsDBNull(3) ? null : reader.GetString(3),
                reader.IsDBNull(4) ? null : reader.GetString(4),
                reader.GetString(5),
                reader.GetInt64(6),
                reader.GetInt64(7),
                reader.GetInt64(8),
                reader.GetInt64(9),
                reader.GetInt64(10),
                reader.GetInt64(11),
                reader.GetInt64(12),
                reader.GetInt64(13),
                reader.GetInt64(14),
                reader.GetInt64(15),
                reader.GetInt64(16),
                reader.GetInt64(17) != 0,
                reader.IsDBNull(18) ? null : reader.GetString(18),
                reader.IsDBNull(19)
                    ? null
                    : DateTimeOffset.Parse(reader.GetString(19), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));

        /// <summary>One persisted progress row for a durable volume key.</summary>
        /// <param name="DurableVolumeKey">Checkpoint primary key.</param>
        /// <param name="VolumeId">Logical volume id.</param>
        /// <param name="ScanGeneration">Current scan generation.</param>
        /// <param name="LastCompletedRelativePath">Resume checkpoint.</param>
        /// <param name="CurrentPath">Path under validation when saved.</param>
        /// <param name="WorkerState">Worker state name.</param>
        /// <param name="FilesDiscovered">Files discovered counter.</param>
        /// <param name="SegmentsValidated">Segments validated counter.</param>
        /// <param name="ArticlesExamined">Articles examined counter.</param>
        /// <param name="BytesRead">Bytes read counter.</param>
        /// <param name="MissingPhysical">Missing physical segment counter.</param>
        /// <param name="OrphanPhysical">Orphan physical segment counter.</param>
        /// <param name="MissingSqliteArticles">Missing SQLite article counter.</param>
        /// <param name="StaleSqliteArticles">Stale SQLite article counter.</param>
        /// <param name="ArticleConflicts">Article conflict counter.</param>
        /// <param name="CorruptIncomplete">Corrupt/incomplete counter.</param>
        /// <param name="SkippedLifecycle">Lifecycle skip counter.</param>
        /// <param name="FullTraversalCompleted">Whether the generation finished its listing.</param>
        /// <param name="LastError">Last error text.</param>
        /// <param name="LastSuccessUtc">Last successful progress timestamp.</param>
        internal readonly record struct ProgressRow(
            string DurableVolumeKey,
            string VolumeId,
            long ScanGeneration,
            string? LastCompletedRelativePath,
            string? CurrentPath,
            string WorkerState,
            long FilesDiscovered,
            long SegmentsValidated,
            long ArticlesExamined,
            long BytesRead,
            long MissingPhysical,
            long OrphanPhysical,
            long MissingSqliteArticles,
            long StaleSqliteArticles,
            long ArticleConflicts,
            long CorruptIncomplete,
            long SkippedLifecycle,
            bool FullTraversalCompleted,
            string? LastError,
            DateTimeOffset? LastSuccessUtc);
    }
}

using System.Diagnostics;
using System.Globalization;
using Microsoft.Data.Sqlite;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Core;
using VectorNNTPD.StorageService.Configuration;
using VectorNNTPD.StorageService.Diagnostics.Prometheus;
using VectorNNTPD.StorageService.Storage.Hot;
using VectorNNTPD.StorageService.Storage.Hot.Segments;

namespace VectorNNTPD.StorageService.Storage.Index
{
    /// <summary>
    /// SQLite-backed durable article/segment index (WAL, shared connection, prepared statements).
    /// </summary>
    /// <remarks>
    /// <para>
    /// This is the authoritative durable index for published segments and article locators.
    /// Normal startup loads the in-memory published index from SQLite only (no published
    /// <c>.hsg</c> content scan). Orphan files without rows require explicit
    /// <see cref="StorageIndexRebuilder"/> maintenance.
    /// </para>
    /// <para>
    /// Durability contract: segment files are published first; this index is updated only after a
    /// published <c>.hsg</c> exists. WAL + configurable <c>synchronous</c> (default <c>NORMAL</c>)
    /// protects committed index transactions against process crash; sudden OS/power loss can still
    /// lose the last WAL commit(s) under NORMAL. It does not replace segment-file integrity.
    /// Connection pooling is disabled so dispose closes the handle and allows a last-connection
    /// checkpoint; <c>journal_size_limit</c> bounds residual WAL file size after checkpoints.
    /// </para>
    /// <para>
    /// A single connection is serialized by <see cref="_gate"/>. Hot-path TAKETHIS does not call
    /// SQLite; dump/migration/eviction/recovery do. Open fails closed when the database cannot be
    /// opened — there is no silent full-pool scan fallback.
    /// </para>
    /// </remarks>
    public sealed class StorageSqliteIndex : IStorageSqliteIndex
    {
        /// <summary>Primary SQLite result code <c>SQLITE_BUSY</c>.</summary>
        private const int SqliteBusyErrorCode = 5;

        /// <summary>Primary SQLite result code <c>SQLITE_LOCKED</c>.</summary>
        private const int SqliteLockedErrorCode = 6;

        /// <summary>Bound index options (enabled, busy timeout, synchronous mode).</summary>
        private readonly StorageIndexOptions _options;

        /// <summary>Configured <see cref="StorageServerOptions.DbDir"/> when using host composition.</summary>
        private readonly string? _configuredDbDir;

        /// <summary>Explicit database path for tests; bypasses DbDir resolution.</summary>
        private readonly string? _explicitDatabasePath;

        /// <summary>Serializes all SQLite access on the shared connection.</summary>
        private readonly object _gate = new();

        /// <summary>Open connection when the index is open; otherwise <see langword="null"/>.</summary>
        private SqliteConnection? _connection;

        /// <summary>Resolved database path after open.</summary>
        private string? _databasePath;

        /// <summary>0 = closed; 1 = open.</summary>
        private int _open;

        /// <summary>Creates an unopened index under <see cref="StorageServerOptions.DbDir"/>.</summary>
        /// <param name="indexOptions">Index behaviour options.</param>
        /// <param name="serverOptions">Host options including DbDir.</param>
        public StorageSqliteIndex(
            IOptions<StorageIndexOptions> indexOptions,
            IOptions<StorageServerOptions> serverOptions)
        {
            ArgumentNullException.ThrowIfNull(indexOptions);
            ArgumentNullException.ThrowIfNull(serverOptions);
            _options = indexOptions.Value;
            _configuredDbDir = serverOptions.Value.DbDir;
        }

        /// <summary>Test constructor with an explicit ArticlesDB path (skips legacy relocate).</summary>
        /// <param name="options">Index behaviour options.</param>
        /// <param name="databasePath">Absolute or relative SQLite path.</param>
        internal StorageSqliteIndex(IOptions<StorageIndexOptions> options, string databasePath)
        {
            ArgumentNullException.ThrowIfNull(options);
            ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
            _options = options.Value;
            _explicitDatabasePath = Path.GetFullPath(databasePath);
        }

        /// <inheritdoc />
        public bool IsOpen => Volatile.Read(ref _open) != 0 && _connection is not null;

        /// <inheritdoc />
        public string? DatabasePath => _databasePath;

        /// <inheritdoc />
        public Task OpenAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (!_options.Enabled)
            {
                return Task.CompletedTask;
            }

            lock (_gate)
            {
                if (_connection is not null)
                {
                    return Task.CompletedTask;
                }

                string dbPath;
                try
                {
                    if (_explicitDatabasePath is not null)
                    {
                        var dir = Path.GetDirectoryName(_explicitDatabasePath);
                        if (!string.IsNullOrWhiteSpace(dir))
                        {
                            Directory.CreateDirectory(dir);
                        }

                        dbPath = _explicitDatabasePath;
                    }
                    else
                    {
                        var dbDir = StorageDatabasePaths.ResolveDbDir(
                            _configuredDbDir ?? StorageServerOptions.DefaultDbDir);
                        dbPath = StorageDatabasePaths.ResolveArticlesDatabasePath(dbDir, out _);
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException)
                {
                    throw new InvalidOperationException(
                        "ArticlesDB path under StorageServer:DbDir could not be resolved. "
                        + "Normal startup does not rebuild from segment files. "
                        + ex.Message,
                        ex);
                }

                _databasePath = dbPath;

                SQLitePCL.Batteries_V2.Init();

                // Pooling=False: this type owns one long-lived connection serialized by _gate.
                // Default pooling would return the handle to the process pool on Dispose and defer
                // the last-connection WAL checkpoint until ClearAllPools / process exit.
                var csb = new SqliteConnectionStringBuilder
                {
                    DataSource = dbPath,
                    Mode = SqliteOpenMode.ReadWriteCreate,
                    Cache = SqliteCacheMode.Shared,
                    Pooling = false,
                };

                try
                {
                    var connection = new SqliteConnection(csb.ConnectionString);
                    connection.Open();
                    ApplyPragmas(connection);
                    EnsureSchema(connection);
                    _connection = connection;
                    Volatile.Write(ref _open, 1);
                }
                catch (Exception ex) when (!VectorNNTPD.Common.Core.ExceptionHelpers.IsFatal(ex))
                {
                    throw new InvalidOperationException(
                        "StorageIndex SQLite database could not be opened at '"
                        + dbPath
                        + "'. Normal startup does not rebuild from segment files; repair the database "
                        + "or run an explicit StorageIndexRebuilder maintenance rebuild.",
                        ex);
                }
            }

            return Task.CompletedTask;
        }

        /// <inheritdoc />
        public void CommitHotSegmentPublished(
            uint segmentId,
            string relativePath,
            long fileLengthBytes,
            IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> articles,
            DateTimeOffset utcNow)
        {
            if (!IsOpen)
            {
                return;
            }

            ArgumentException.ThrowIfNullOrWhiteSpace(relativePath);
            ArgumentNullException.ThrowIfNull(articles);
            var fileName = Path.GetFileName(relativePath.Replace('/', Path.DirectorySeparatorChar));
            lock (_gate)
            {
                var started = Stopwatch.GetTimestamp();
                int inserted;
                try
                {
                    using var tx = _connection!.BeginTransaction();
                    UpsertSegment(
                        tx,
                        new IndexedSegmentRow(
                            segmentId,
                            StorageIndexConstants.HotVolumeId,
                            IndexedStorageTier.Hot,
                            NormalizeRelative(relativePath),
                            fileName,
                            fileLengthBytes,
                            IndexedSegmentState.Published,
                            utcNow,
                            utcNow,
                            utcNow));
                    inserted = InsertArticlesIgnore(tx, articles, utcNow);
                    tx.Commit();
                }
                catch (Exception ex)
                {
                    RecordTransactionFailure(StoragePrometheusOperations.IndexPublish, ex);
                    throw;
                }

                RecordTransactionCommit(StoragePrometheusOperations.IndexPublish, started);
                TryRecordHotPublishRows(articles.Count, inserted);
            }
        }

        /// <inheritdoc />
        public void CommitColdSegmentLocation(
            uint segmentId,
            string jbodVolumeId,
            string relativePath,
            long fileLengthBytes,
            DateTimeOffset utcNow)
        {
            if (!IsOpen)
            {
                return;
            }

            ArgumentException.ThrowIfNullOrWhiteSpace(jbodVolumeId);
            ArgumentException.ThrowIfNullOrWhiteSpace(relativePath);
            var fileName = Path.GetFileName(relativePath.Replace('/', Path.DirectorySeparatorChar));
            lock (_gate)
            {
                var started = Stopwatch.GetTimestamp();
                int updated;
                try
                {
                    using var tx = _connection!.BeginTransaction();
                    using var cmd = _connection.CreateCommand();
                    cmd.Transaction = tx;
                    cmd.CommandText =
                        """
                        UPDATE segments
                        SET storage_volume_id = $vol,
                            storage_tier = $tier,
                            relative_path = $rel,
                            file_name = $name,
                            file_length_bytes = $len,
                            segment_state = $state,
                            published_utc = $pub,
                            last_verified_utc = $ver
                        WHERE segment_id = $id;
                        """;
                    cmd.Parameters.AddWithValue("$vol", jbodVolumeId.Trim());
                    cmd.Parameters.AddWithValue("$tier", (int)IndexedStorageTier.Cold);
                    cmd.Parameters.AddWithValue("$rel", NormalizeRelative(relativePath));
                    cmd.Parameters.AddWithValue("$name", fileName);
                    cmd.Parameters.AddWithValue("$len", fileLengthBytes);
                    cmd.Parameters.AddWithValue("$state", (int)IndexedSegmentState.Published);
                    cmd.Parameters.AddWithValue("$pub", utcNow.UtcDateTime.ToString("o", CultureInfo.InvariantCulture));
                    cmd.Parameters.AddWithValue("$ver", utcNow.UtcDateTime.ToString("o", CultureInfo.InvariantCulture));
                    cmd.Parameters.AddWithValue("$id", unchecked((long)segmentId));
                    updated = cmd.ExecuteNonQuery();
                    if (updated == 0)
                    {
                        // Migration of a segment that never made it into SQLite (legacy/crash) — insert row.
                        UpsertSegment(
                            tx,
                            new IndexedSegmentRow(
                                segmentId,
                                jbodVolumeId.Trim(),
                                IndexedStorageTier.Cold,
                                NormalizeRelative(relativePath),
                                fileName,
                                fileLengthBytes,
                                IndexedSegmentState.Published,
                                utcNow,
                                utcNow,
                                utcNow));
                    }

                    tx.Commit();
                }
                catch (Exception ex)
                {
                    RecordTransactionFailure(StoragePrometheusOperations.LocationUpdate, ex);
                    throw;
                }

                RecordTransactionCommit(StoragePrometheusOperations.LocationUpdate, started);
                TryRecordSqliteRows(
                    StoragePrometheusOperations.LocationUpdate,
                    updated == 0 ? StoragePrometheusSqliteOpTypes.Insert : StoragePrometheusSqliteOpTypes.Update,
                    updated == 0 ? 1 : updated);
            }
        }

        /// <inheritdoc />
        public void MarkSegmentPendingDelete(uint segmentId, DateTimeOffset utcNow)
        {
            if (!IsOpen)
            {
                return;
            }

            lock (_gate)
            {
                using var cmd = _connection!.CreateCommand();
                cmd.CommandText =
                    """
                    UPDATE segments
                    SET segment_state = $state, last_verified_utc = $ver
                    WHERE segment_id = $id;
                    """;
                cmd.Parameters.AddWithValue("$state", (int)IndexedSegmentState.PendingDelete);
                cmd.Parameters.AddWithValue("$ver", utcNow.UtcDateTime.ToString("o", CultureInfo.InvariantCulture));
                cmd.Parameters.AddWithValue("$id", unchecked((long)segmentId));
                cmd.ExecuteNonQuery();
            }
        }

        /// <inheritdoc />
        public void DeleteSegmentCascade(uint segmentId)
        {
            if (!IsOpen)
            {
                return;
            }

            lock (_gate)
            {
                var started = Stopwatch.GetTimestamp();
                long deleted;
                try
                {
                    using var tx = _connection!.BeginTransaction();
                    using (var delArts = _connection.CreateCommand())
                    {
                        delArts.Transaction = tx;
                        delArts.CommandText = "DELETE FROM articles WHERE segment_id = $id;";
                        delArts.Parameters.AddWithValue("$id", unchecked((long)segmentId));
                        deleted = delArts.ExecuteNonQuery();
                    }

                    using (var delSeg = _connection.CreateCommand())
                    {
                        delSeg.Transaction = tx;
                        delSeg.CommandText = "DELETE FROM segments WHERE segment_id = $id;";
                        delSeg.Parameters.AddWithValue("$id", unchecked((long)segmentId));
                        deleted += delSeg.ExecuteNonQuery();
                    }

                    tx.Commit();
                }
                catch (Exception ex)
                {
                    RecordTransactionFailure(StoragePrometheusOperations.IndexDelete, ex);
                    throw;
                }

                RecordTransactionCommit(StoragePrometheusOperations.IndexDelete, started);
                TryRecordSqliteRows(
                    StoragePrometheusOperations.IndexDelete,
                    StoragePrometheusSqliteOpTypes.Delete,
                    deleted);
            }
        }

        /// <inheritdoc />
        public void MarkSegmentMissing(uint segmentId, DateTimeOffset utcNow)
        {
            if (!IsOpen)
            {
                return;
            }

            lock (_gate)
            {
                using var cmd = _connection!.CreateCommand();
                cmd.CommandText =
                    """
                    UPDATE segments
                    SET segment_state = $state, last_verified_utc = $ver
                    WHERE segment_id = $id;
                    """;
                cmd.Parameters.AddWithValue("$state", (int)IndexedSegmentState.Missing);
                cmd.Parameters.AddWithValue("$ver", utcNow.UtcDateTime.ToString("o", CultureInfo.InvariantCulture));
                cmd.Parameters.AddWithValue("$id", unchecked((long)segmentId));
                cmd.ExecuteNonQuery();
            }
        }

        /// <inheritdoc />
        public IReadOnlyList<IndexedSegmentRow> ListPublishedSegments()
        {
            if (!IsOpen)
            {
                return [];
            }

            lock (_gate)
            {
                return QuerySegments("WHERE segment_state = " + ((int)IndexedSegmentState.Published).ToString(CultureInfo.InvariantCulture));
            }
        }

        /// <inheritdoc />
        public IReadOnlyList<IndexedSegmentRow> ListAllSegments()
        {
            if (!IsOpen)
            {
                return [];
            }

            lock (_gate)
            {
                return QuerySegments(where: null);
            }
        }

        /// <inheritdoc />
        public uint GetMaxSegmentId()
        {
            if (!IsOpen)
            {
                return 0;
            }

            lock (_gate)
            {
                using var cmd = _connection!.CreateCommand();
                cmd.CommandText = "SELECT COALESCE(MAX(segment_id), 0) FROM segments;";
                var value = cmd.ExecuteScalar();
                return value is long l ? unchecked((uint)l) : 0;
            }
        }

        /// <inheritdoc />
        public bool TryGetSegment(uint segmentId, out IndexedSegmentRow row)
        {
            row = default;
            if (!IsOpen)
            {
                return false;
            }

            lock (_gate)
            {
                using var cmd = _connection!.CreateCommand();
                cmd.CommandText =
                    """
                    SELECT segment_id, storage_volume_id, storage_tier, relative_path, file_name,
                           file_length_bytes, segment_state, created_utc, published_utc, last_verified_utc
                    FROM segments WHERE segment_id = $id LIMIT 1;
                    """;
                cmd.Parameters.AddWithValue("$id", unchecked((long)segmentId));
                using var reader = cmd.ExecuteReader();
                if (!reader.Read())
                {
                    return false;
                }

                row = ReadSegment(reader);
                return true;
            }
        }

        /// <inheritdoc />
        public bool TryGetArticle(HashedMessageId key, out IndexedArticleRow row)
        {
            row = default;
            if (!IsOpen)
            {
                return false;
            }

            lock (_gate)
            {
                using var cmd = _connection!.CreateCommand();
                cmd.CommandText =
                    """
                    SELECT a.article_key, a.segment_id, a.record_offset, a.record_length,
                           a.payload_offset, a.payload_length, a.created_utc
                    FROM articles a
                    INNER JOIN segments s ON s.segment_id = a.segment_id
                    WHERE a.article_key = $key AND s.segment_state = $published
                    LIMIT 1;
                    """;
                cmd.Parameters.AddWithValue("$key", key.ToByteArray());
                cmd.Parameters.AddWithValue("$published", (int)IndexedSegmentState.Published);
                using var reader = cmd.ExecuteReader();
                if (!reader.Read())
                {
                    return false;
                }

                row = ReadArticle(reader);
                return true;
            }
        }

        /// <inheritdoc />
        public IReadOnlyList<IndexedArticleRow> ListArticlesForSegment(uint segmentId)
        {
            if (!IsOpen)
            {
                return [];
            }

            lock (_gate)
            {
                var list = new List<IndexedArticleRow>();
                using var cmd = _connection!.CreateCommand();
                cmd.CommandText =
                    """
                    SELECT article_key, segment_id, record_offset, record_length,
                           payload_offset, payload_length, created_utc
                    FROM articles WHERE segment_id = $id;
                    """;
                cmd.Parameters.AddWithValue("$id", unchecked((long)segmentId));
                using var reader = cmd.ExecuteReader();
                while (reader.Read())
                {
                    list.Add(ReadArticle(reader));
                }

                return list;
            }
        }

        /// <inheritdoc />
        public IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> ListPublishedArticleEntries()
        {
            if (!IsOpen)
            {
                return [];
            }

            var list = new List<(HashedMessageId, SegmentIndexEntry)>();
            ForEachPublishedArticle(
                (key, segmentId, recordOffset, payloadLength) =>
                {
                    list.Add((key, new SegmentIndexEntry(segmentId, recordOffset, payloadLength)));
                });
            return list;
        }

        /// <inheritdoc />
        public long CountPublishedArticles()
        {
            if (!IsOpen)
            {
                return 0;
            }

            lock (_gate)
            {
                using var cmd = _connection!.CreateCommand();
                cmd.CommandText =
                    """
                    SELECT COUNT(*)
                    FROM articles a
                    INNER JOIN segments s ON s.segment_id = a.segment_id
                    WHERE s.segment_state = $published;
                    """;
                cmd.Parameters.AddWithValue("$published", (int)IndexedSegmentState.Published);
                var value = cmd.ExecuteScalar();
                return value is long l ? l : Convert.ToInt64(value, CultureInfo.InvariantCulture);
            }
        }

        /// <inheritdoc />
        public long ForEachPublishedArticle(Action<HashedMessageId, uint, long, int> visitor)
        {
            ArgumentNullException.ThrowIfNull(visitor);
            if (!IsOpen)
            {
                return 0;
            }

            lock (_gate)
            {
                using var cmd = _connection!.CreateCommand();
                cmd.CommandText =
                    """
                    SELECT a.article_key, a.segment_id, a.record_offset, a.payload_length
                    FROM articles a
                    INNER JOIN segments s ON s.segment_id = a.segment_id
                    WHERE s.segment_state = $published;
                    """;
                cmd.Parameters.AddWithValue("$published", (int)IndexedSegmentState.Published);
                using var reader = cmd.ExecuteReader();
                long visited = 0;
                while (reader.Read())
                {
                    var keyBytes = (byte[])reader.GetValue(0);
                    var key = HashedMessageId.FromDigest(keyBytes);
                    var segmentId = unchecked((uint)reader.GetInt64(1));
                    var recordOffset = reader.GetInt64(2);
                    var payloadLength = reader.GetInt32(3);
                    visitor(key, segmentId, recordOffset, payloadLength);
                    visited++;
                }

                return visited;
            }
        }

        /// <inheritdoc />
        public void CommitRecoveredPublishedSegment(
            IndexedSegmentRow segment,
            IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> articles)
        {
            if (!IsOpen)
            {
                return;
            }

            ArgumentNullException.ThrowIfNull(articles);
            lock (_gate)
            {
                var started = Stopwatch.GetTimestamp();
                int inserted;
                try
                {
                    using var tx = _connection!.BeginTransaction();
                    UpsertSegment(tx, segment);
                    inserted = InsertArticlesIgnore(tx, articles, segment.PublishedUtc);
                    tx.Commit();
                }
                catch (Exception ex)
                {
                    RecordTransactionFailure(StoragePrometheusOperations.IndexPublish, ex);
                    throw;
                }

                RecordTransactionCommit(StoragePrometheusOperations.IndexPublish, started);
                TryRecordHotPublishRows(articles.Count, inserted);
            }
        }

        /// <summary>Records a committed ArticlesDB transaction and its duration on the ambient Prometheus metrics.</summary>
        /// <param name="operation">One of <see cref="StoragePrometheusOperations"/>.</param>
        /// <param name="startTimestamp"><see cref="Stopwatch.GetTimestamp"/> taken when the transaction began.</param>
        private static void RecordTransactionCommit(string operation, long startTimestamp)
        {
            try
            {
                var prometheus = StoragePrometheusMetrics.Current;
                prometheus.RecordSqliteTransaction(
                    StoragePrometheusDatabases.Articles,
                    operation,
                    StoragePrometheusOutcomes.Sqlite.Commit);
                prometheus.ObserveSqliteTransactionSeconds(
                    StoragePrometheusDatabases.Articles,
                    operation,
                    Stopwatch.GetElapsedTime(startTimestamp).TotalSeconds);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <summary>
        /// Records a failed ArticlesDB transaction (and a busy/locked event when SQLite reported one).
        /// The caller rethrows; this method never throws for the failure it observes.
        /// </summary>
        /// <param name="operation">One of <see cref="StoragePrometheusOperations"/>.</param>
        /// <param name="failure">Exception that aborted the transaction.</param>
        private static void RecordTransactionFailure(string operation, Exception failure)
        {
            try
            {
                var prometheus = StoragePrometheusMetrics.Current;
                prometheus.RecordSqliteTransaction(
                    StoragePrometheusDatabases.Articles,
                    operation,
                    StoragePrometheusOutcomes.Sqlite.Error);
                if (failure is SqliteException { SqliteErrorCode: SqliteBusyErrorCode or SqliteLockedErrorCode })
                {
                    prometheus.RecordSqliteBusy(StoragePrometheusDatabases.Articles);
                }
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <summary>Records durable publish row counts without allowing metrics faults to escape.</summary>
        private static void TryRecordHotPublishRows(int articleCount, int inserted)
        {
            try
            {
                var prometheus = StoragePrometheusMetrics.Current;
                prometheus.RecordArticlesSqliteCommitted(articleCount);
                prometheus.RecordSqliteRows(
                    StoragePrometheusDatabases.Articles,
                    StoragePrometheusOperations.IndexPublish,
                    StoragePrometheusSqliteOpTypes.Insert,
                    inserted);
                prometheus.RecordSqliteRows(
                    StoragePrometheusDatabases.Articles,
                    StoragePrometheusOperations.IndexPublish,
                    StoragePrometheusSqliteOpTypes.Ignore,
                    articleCount - inserted);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <summary>Records SQLite row counts without allowing metrics faults to escape.</summary>
        private static void TryRecordSqliteRows(string operation, string opType, long rows)
        {
            try
            {
                StoragePrometheusMetrics.Current.RecordSqliteRows(
                    StoragePrometheusDatabases.Articles,
                    operation,
                    opType,
                    rows);
            }
            catch (Exception ex) when (!ExceptionHelpers.IsFatal(ex))
            {
                ExpectedException.Ignore(ex);
            }
        }

        /// <inheritdoc />
        public async ValueTask DisposeAsync()
        {
            lock (_gate)
            {
                _connection?.Dispose();
                _connection = null;
                Volatile.Write(ref _open, 0);
            }

            await Task.CompletedTask.ConfigureAwait(false);
        }

        /// <summary>
        /// Reads a connection-local pragma from the owned ArticlesDB connection (tests only).
        /// </summary>
        /// <param name="pragmaName">Pragma identifier without the <c>PRAGMA</c> keyword.</param>
        /// <returns>Scalar string form of the pragma value.</returns>
        internal string ReadPragmaForTests(string pragmaName)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(pragmaName);
            if (!IsOpen)
            {
                throw new InvalidOperationException("ArticlesDB is not open.");
            }

            lock (_gate)
            {
                using var cmd = _connection!.CreateCommand();
                cmd.CommandText = "PRAGMA " + pragmaName.Trim() + ";";
                var value = cmd.ExecuteScalar();
                return Convert.ToString(value, CultureInfo.InvariantCulture) ?? string.Empty;
            }
        }

        /// <summary>
        /// Applies WAL, synchronous mode, temp_store, foreign keys, busy timeout, and WAL size bound.
        /// </summary>
        /// <param name="connection">Open connection.</param>
        /// <remarks>
        /// <c>journal_size_limit</c> caps residual WAL file size after checkpoints (default SQLite is
        /// unlimited). Autocheckpoint remains enabled; this does not force a checkpoint per segment.
        /// </remarks>
        private void ApplyPragmas(SqliteConnection connection)
        {
            Execute(connection, "PRAGMA journal_mode=WAL;");
            var sync = string.IsNullOrWhiteSpace(_options.Synchronous) ? "NORMAL" : _options.Synchronous.Trim().ToUpperInvariant();
            if (sync is not ("OFF" or "NORMAL" or "FULL" or "EXTRA"))
            {
                sync = "NORMAL";
            }

            Execute(connection, "PRAGMA synchronous=" + sync + ";");
            Execute(connection, "PRAGMA temp_store=MEMORY;");
            Execute(connection, "PRAGMA foreign_keys=ON;");
            Execute(connection, "PRAGMA busy_timeout=" + _options.BusyTimeoutMs.ToString(CultureInfo.InvariantCulture) + ";");
            // 64 MiB: truncates the WAL after successful checkpoints once it exceeds this size.
            Execute(connection, "PRAGMA journal_size_limit=67108864;");
        }

        /// <summary>Creates <c>meta</c>, <c>segments</c>, <c>articles</c>, and indexes if absent.</summary>
        /// <param name="connection">Open connection.</param>
        private static void EnsureSchema(SqliteConnection connection)
        {
            Execute(
                connection,
                """
                CREATE TABLE IF NOT EXISTS meta (
                  key TEXT PRIMARY KEY NOT NULL,
                  value TEXT NOT NULL
                );
                """);
            Execute(
                connection,
                """
                CREATE TABLE IF NOT EXISTS segments (
                  segment_id INTEGER PRIMARY KEY NOT NULL,
                  storage_volume_id TEXT NOT NULL,
                  storage_tier INTEGER NOT NULL,
                  relative_path TEXT NOT NULL,
                  file_name TEXT NOT NULL,
                  file_length_bytes INTEGER NOT NULL,
                  segment_state INTEGER NOT NULL,
                  created_utc TEXT NOT NULL,
                  published_utc TEXT NOT NULL,
                  last_verified_utc TEXT NULL
                );
                """);
            Execute(
                connection,
                """
                CREATE TABLE IF NOT EXISTS articles (
                  article_key BLOB PRIMARY KEY NOT NULL,
                  segment_id INTEGER NOT NULL,
                  record_offset INTEGER NOT NULL,
                  record_length INTEGER NOT NULL,
                  payload_offset INTEGER NOT NULL,
                  payload_length INTEGER NOT NULL,
                  created_utc TEXT NOT NULL,
                  FOREIGN KEY (segment_id) REFERENCES segments(segment_id)
                );
                """);
            Execute(connection, "CREATE INDEX IF NOT EXISTS ix_articles_segment_id ON articles(segment_id);");
            Execute(connection, "CREATE INDEX IF NOT EXISTS ix_segments_volume ON segments(storage_volume_id);");
            Execute(connection, "CREATE INDEX IF NOT EXISTS ix_segments_state ON segments(segment_state);");

            using var cmd = connection.CreateCommand();
            cmd.CommandText = "INSERT OR IGNORE INTO meta(key, value) VALUES ('schema_version', $v);";
            cmd.Parameters.AddWithValue("$v", StorageIndexConstants.SchemaVersion.ToString(CultureInfo.InvariantCulture));
            cmd.ExecuteNonQuery();
        }

        /// <summary>Inserts or updates a segment row (optional transaction).</summary>
        /// <param name="tx">Active transaction, or <see langword="null"/> for auto-commit.</param>
        /// <param name="row">Segment row to upsert.</param>
        private void UpsertSegment(SqliteTransaction? tx, IndexedSegmentRow row)
        {
            using var cmd = _connection!.CreateCommand();
            if (tx is not null)
            {
                cmd.Transaction = tx;
            }

            cmd.CommandText =
                """
                INSERT INTO segments (
                  segment_id, storage_volume_id, storage_tier, relative_path, file_name,
                  file_length_bytes, segment_state, created_utc, published_utc, last_verified_utc)
                VALUES ($id, $vol, $tier, $rel, $name, $len, $state, $created, $pub, $ver)
                ON CONFLICT(segment_id) DO UPDATE SET
                  storage_volume_id = excluded.storage_volume_id,
                  storage_tier = excluded.storage_tier,
                  relative_path = excluded.relative_path,
                  file_name = excluded.file_name,
                  file_length_bytes = excluded.file_length_bytes,
                  segment_state = excluded.segment_state,
                  published_utc = excluded.published_utc,
                  last_verified_utc = excluded.last_verified_utc;
                """;
            cmd.Parameters.AddWithValue("$id", unchecked((long)row.SegmentId));
            cmd.Parameters.AddWithValue("$vol", row.StorageVolumeId);
            cmd.Parameters.AddWithValue("$tier", (int)row.Tier);
            cmd.Parameters.AddWithValue("$rel", row.RelativePath);
            cmd.Parameters.AddWithValue("$name", row.FileName);
            cmd.Parameters.AddWithValue("$len", row.FileLengthBytes);
            cmd.Parameters.AddWithValue("$state", (int)row.State);
            cmd.Parameters.AddWithValue("$created", row.CreatedUtc.UtcDateTime.ToString("o", CultureInfo.InvariantCulture));
            cmd.Parameters.AddWithValue("$pub", row.PublishedUtc.UtcDateTime.ToString("o", CultureInfo.InvariantCulture));
            cmd.Parameters.AddWithValue(
                "$ver",
                row.LastVerifiedUtc?.UtcDateTime.ToString("o", CultureInfo.InvariantCulture) ?? (object)DBNull.Value);
            cmd.ExecuteNonQuery();
        }

        /// <summary>
        /// Inserts article rows with <c>INSERT OR IGNORE</c> (first-wins) under <paramref name="tx"/>.
        /// </summary>
        /// <param name="tx">Active transaction.</param>
        /// <param name="articles">Locators to insert.</param>
        /// <param name="utcNow">Created timestamp for new rows.</param>
        /// <returns>Rows actually inserted; duplicates ignored by <c>INSERT OR IGNORE</c> are not counted.</returns>
        private int InsertArticlesIgnore(
            SqliteTransaction tx,
            IReadOnlyList<(HashedMessageId Key, SegmentIndexEntry Entry)> articles,
            DateTimeOffset utcNow)
        {
            using var cmd = _connection!.CreateCommand();
            cmd.Transaction = tx;
            cmd.CommandText =
                """
                INSERT OR IGNORE INTO articles (
                  article_key, segment_id, record_offset, record_length,
                  payload_offset, payload_length, created_utc)
                VALUES ($key, $seg, $roff, $rlen, $poff, $plen, $created);
                """;
            var pKey = cmd.Parameters.Add("$key", SqliteType.Blob);
            var pSeg = cmd.Parameters.Add("$seg", SqliteType.Integer);
            var pRoff = cmd.Parameters.Add("$roff", SqliteType.Integer);
            var pRlen = cmd.Parameters.Add("$rlen", SqliteType.Integer);
            var pPoff = cmd.Parameters.Add("$poff", SqliteType.Integer);
            var pPlen = cmd.Parameters.Add("$plen", SqliteType.Integer);
            var pCreated = cmd.Parameters.Add("$created", SqliteType.Text);
            var created = utcNow.UtcDateTime.ToString("o", CultureInfo.InvariantCulture);

            var inserted = 0;
            foreach (var (key, entry) in articles)
            {
                pKey.Value = key.ToByteArray();
                pSeg.Value = unchecked((long)entry.SegmentId);
                pRoff.Value = entry.RecordOffset;
                pRlen.Value = entry.RecordLength;
                pPoff.Value = entry.PayloadOffset;
                pPlen.Value = entry.PayloadLength;
                pCreated.Value = created;
                inserted += cmd.ExecuteNonQuery();
            }

            return inserted;
        }

        /// <summary>Loads segment rows matching an optional SQL <c>WHERE</c> clause.</summary>
        /// <param name="where">Optional clause including the <c>WHERE</c> keyword, or <see langword="null"/>.</param>
        /// <returns>Matching rows.</returns>
        private List<IndexedSegmentRow> QuerySegments(string? where)
        {
            var list = new List<IndexedSegmentRow>();
            using var cmd = _connection!.CreateCommand();
            cmd.CommandText =
                """
                SELECT segment_id, storage_volume_id, storage_tier, relative_path, file_name,
                       file_length_bytes, segment_state, created_utc, published_utc, last_verified_utc
                FROM segments
                """
                + (string.IsNullOrEmpty(where) ? string.Empty : " " + where)
                + ";";
            using var reader = cmd.ExecuteReader();
            while (reader.Read())
            {
                list.Add(ReadSegment(reader));
            }

            return list;
        }

        /// <summary>Maps the current reader row to an <see cref="IndexedSegmentRow"/>.</summary>
        /// <param name="reader">Positioned data reader.</param>
        /// <returns>Mapped segment row.</returns>
        private static IndexedSegmentRow ReadSegment(SqliteDataReader reader) =>
            new(
                unchecked((uint)reader.GetInt64(0)),
                reader.GetString(1),
                (IndexedStorageTier)reader.GetInt32(2),
                reader.GetString(3),
                reader.GetString(4),
                reader.GetInt64(5),
                (IndexedSegmentState)reader.GetInt32(6),
                DateTimeOffset.Parse(reader.GetString(7), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
                DateTimeOffset.Parse(reader.GetString(8), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind),
                reader.IsDBNull(9)
                    ? null
                    : DateTimeOffset.Parse(reader.GetString(9), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));

        /// <summary>Maps the current reader row to an <see cref="IndexedArticleRow"/>.</summary>
        /// <param name="reader">Positioned data reader.</param>
        /// <returns>Mapped article row.</returns>
        private static IndexedArticleRow ReadArticle(SqliteDataReader reader)
        {
            var keyBytes = (byte[])reader.GetValue(0);
            return new IndexedArticleRow(
                HashedMessageId.FromDigest(keyBytes),
                unchecked((uint)reader.GetInt64(1)),
                reader.GetInt64(2),
                reader.GetInt64(3),
                reader.GetInt64(4),
                reader.GetInt32(5),
                DateTimeOffset.Parse(reader.GetString(6), CultureInfo.InvariantCulture, DateTimeStyles.RoundtripKind));
        }

        /// <summary>Executes a non-query SQL statement on <paramref name="connection"/>.</summary>
        /// <param name="connection">Open connection.</param>
        /// <param name="sql">SQL text.</param>
        private static void Execute(SqliteConnection connection, string sql)
        {
            using var cmd = connection.CreateCommand();
            cmd.CommandText = sql;
            cmd.ExecuteNonQuery();
        }

        /// <summary>Normalizes relative paths to forward-slash form without a leading slash.</summary>
        /// <param name="relativePath">Raw relative path.</param>
        /// <returns>Normalized relative path.</returns>
        private static string NormalizeRelative(string relativePath) =>
            relativePath.Replace('\\', '/').Trim().TrimStart('/');
    }
}

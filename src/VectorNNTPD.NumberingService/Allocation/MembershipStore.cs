using Microsoft.Data.Sqlite;
using VectorNNTPD.NumberingService.Catalogue;
using VectorNNTPD.Common.Messaging.Numbering;

namespace VectorNNTPD.NumberingService.Allocation
{
    /// <summary>
    /// Durable exact membership index in <c>membership.sqlite</c>.
    /// </summary>
    /// <remarks>
    /// Identity is the complete group octets and Message-ID octets. Hashes are stored only as
    /// accelerators and replay metadata. WAL with <c>synchronous=FULL</c> fsyncs each membership
    /// commit before the caller continues. Input acknowledgement follows membership publication, and
    /// callback acknowledgement follows confirmation commit, so membership durability must survive
    /// power loss as well as process crash. Concurrent inserts are group-committed so the allocation
    /// path does not open one durable transaction per article.
    /// </remarks>
    internal sealed class MembershipStore : IDisposable
    {
        /// <summary>Required schema version for this implementation.</summary>
        internal const int SchemaVersion = 2;

        /// <summary>Busy wait applied to SQLite lock contention.</summary>
        internal const int BusyTimeoutMs = 5_000;

        /// <summary>Maximum insert batches combined into one writer commit.</summary>
        private const int MaxCommitBatch = 128;

        /// <summary>Maximum confirmation marks combined into one confirmation commit.</summary>
        private const int MaxConfirmCommitMarks = 4_096;

        /// <summary>Absolute database path.</summary>
        private readonly string _databasePath;

        /// <summary>Serializes writer-connection commands.</summary>
        private readonly Lock _writeGate = new();

        /// <summary>Connection string used by pooled lookup connections.</summary>
        private readonly string _connectionString;

        /// <summary>Pending insert batches waiting for the next group commit.</summary>
        private readonly Queue<PendingInsert> _pending = new();

        /// <summary>1 while a caller is committing the pending insert queue.</summary>
        private int _committing;

        /// <summary>Pending confirmation requests waiting for the next group commit.</summary>
        private readonly Queue<PendingConfirm> _pendingConfirm = new();

        /// <summary>1 while a caller is committing the pending confirmation queue.</summary>
        private int _confirming;

        /// <summary>Open writer connection. Null after dispose.</summary>
        private SqliteConnection? _writerConnection;

        /// <summary>
        /// Dedicated confirmation connection. Kept off the insert writer lock so callback confirmation
        /// does not serialize behind membership group-commit bookkeeping.
        /// </summary>
        private SqliteConnection? _confirmConnection;

        /// <summary>Prepared insert command owned by the writer connection.</summary>
        private SqliteCommand? _insertCommand;

        /// <summary>Prepared conflict-check command owned by the writer connection.</summary>
        private SqliteCommand? _conflictCommand;

        /// <summary>Prepared expired-row replacement command owned by the writer connection.</summary>
        private SqliteCommand? _replaceCommand;

        /// <summary>Prepared first-confirmation command owned by the confirmation connection.</summary>
        private SqliteCommand? _confirmCommand;

        /// <summary>Prepared article-operation insert owned by the writer connection.</summary>
        private SqliteCommand? _articleInsertCommand;

        /// <summary>Prepared article-operation lookup owned by the writer connection.</summary>
        private SqliteCommand? _articleLookupCommand;

        /// <summary>Prepared article-operation confirmation update owned by the confirmation connection.</summary>
        private SqliteCommand? _articleConfirmCommand;

        /// <summary>1 after dispose begins.</summary>
        private int _disposed;

        /// <summary>1 while the store is usable.</summary>
        private int _healthy = 1;

        /// <summary>Completed insert group-commit transactions.</summary>
        private long _insertCommits;

        /// <summary>Insert requests covered by completed group-commit transactions.</summary>
        private long _insertCommitRequests;

        /// <summary>Completed confirmation group-commit transactions.</summary>
        private long _confirmCommits;

        /// <summary>Confirmation marks covered by completed group-commit transactions.</summary>
        private long _confirmCommitMarks;

        /// <summary>Opens or creates the membership database, verifies schema, and starts the writer.</summary>
        /// <param name="databasePath">Absolute path of <c>membership.sqlite</c>.</param>
        /// <exception cref="ArgumentException"><paramref name="databasePath"/> is empty.</exception>
        /// <exception cref="InvalidOperationException">The database cannot be opened, is corrupt, or has an incomplete schema.</exception>
        internal MembershipStore(string databasePath)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(databasePath);
            _databasePath = databasePath;
            _connectionString = new SqliteConnectionStringBuilder
            {
                DataSource = databasePath,
                Mode = SqliteOpenMode.ReadWriteCreate,
                Pooling = true,
            }.ConnectionString;
            SQLitePCL.Batteries_V2.Init();
            OpenAndInitialize();
        }

        /// <summary>Gets the absolute database path.</summary>
        internal string DatabasePath => _databasePath;

        /// <summary>Gets whether the store is still usable after open and subsequent operations.</summary>
        internal bool IsHealthy => Volatile.Read(ref _healthy) == 1 && Volatile.Read(ref _disposed) == 0;

        /// <summary>Gets completed insert group-commit transactions.</summary>
        internal long InsertCommits => Interlocked.Read(ref _insertCommits);

        /// <summary>Gets insert requests covered by completed group-commit transactions.</summary>
        internal long InsertCommitRequests => Interlocked.Read(ref _insertCommitRequests);

        /// <summary>Gets completed confirmation group-commit transactions.</summary>
        internal long ConfirmCommits => Interlocked.Read(ref _confirmCommits);

        /// <summary>Gets confirmation marks covered by completed group-commit transactions.</summary>
        internal long ConfirmCommitMarks => Interlocked.Read(ref _confirmCommitMarks);

        /// <summary>Reads the writer-connection <c>PRAGMA synchronous</c> value. FULL is 2.</summary>
        /// <returns>The SQLite synchronous mode currently applied to membership writes.</returns>
        internal int QuerySynchronous()
        {
            ThrowIfUnhealthy();
            lock (_writeGate)
            {
                using var command = Writer.CreateCommand();
                command.CommandText = "PRAGMA synchronous;";
                return Convert.ToInt32(command.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture);
            }
        }

        /// <summary>Reads the writer-connection <c>PRAGMA wal_autocheckpoint</c> value. SQLite default is 1000 pages.</summary>
        /// <returns>The autocheckpoint threshold in WAL frames.</returns>
        internal int QueryWalAutocheckpoint()
        {
            ThrowIfUnhealthy();
            lock (_writeGate)
            {
                using var command = Writer.CreateCommand();
                command.CommandText = "PRAGMA wal_autocheckpoint;";
                return Convert.ToInt32(command.ExecuteScalar(), System.Globalization.CultureInfo.InvariantCulture);
            }
        }

        /// <summary>Looks up one unexpired identity by exact group and Message-ID octets.</summary>
        /// <param name="groupOctets">Exact UTF-8 group octets.</param>
        /// <param name="messageIdOctets">Exact Message-ID octets.</param>
        /// <param name="cutoffUnixMs">Identities allocated at or before this timestamp are treated as expired.</param>
        /// <param name="record">The stored allocation when lookup succeeds; otherwise <see langword="null"/>.</param>
        /// <returns><see langword="true"/> when an unexpired exact identity is present.</returns>
        internal bool TryGet(ReadOnlySpan<byte> groupOctets, ReadOnlySpan<byte> messageIdOctets, long cutoffUnixMs, out AllocationRecord? record)
        {
            record = null;
            ThrowIfUnhealthy();
            using var connection = OpenPooledConnection();
            using var command = connection.CreateCommand();
            command.CommandText =
                """
                SELECT group_octets, message_id_octets, article_number, allocation_generation, owner_generation,
                       producer_id, producer_seq, allocated_unix_ms, group_hash, message_id_hash, identity, overview_payload,
                       allocation_state
                FROM memberships
                WHERE group_octets = $group AND message_id_octets = $msgid AND allocated_unix_ms > $cutoff;
                """;
            command.Parameters.AddWithValue("$group", groupOctets.ToArray());
            command.Parameters.AddWithValue("$msgid", messageIdOctets.ToArray());
            command.Parameters.AddWithValue("$cutoff", cutoffUnixMs);
            using var reader = command.ExecuteReader();
            if (!reader.Read())
            {
                return false;
            }

            record = ReadRecord(reader);
            return true;
        }

        /// <summary>Looks up confirmation fields without loading the overview payload.</summary>
        /// <param name="groupOctets">Exact UTF-8 group octets.</param>
        /// <param name="messageIdOctets">Exact Message-ID octets.</param>
        /// <param name="cutoffUnixMs">Identities allocated at or before this timestamp are treated as expired.</param>
        /// <param name="confirmation">Stored confirmation fields when lookup succeeds.</param>
        /// <returns><see langword="true"/> when an unexpired exact identity is present.</returns>
        internal bool TryGetConfirmation(
            ReadOnlySpan<byte> groupOctets,
            ReadOnlySpan<byte> messageIdOctets,
            long cutoffUnixMs,
            out MembershipConfirmation confirmation)
        {
            confirmation = default;
            ThrowIfUnhealthy();
            using var connection = OpenPooledConnection();
            using var command = connection.CreateCommand();
            command.CommandText =
                """
                SELECT article_number, allocation_generation, allocation_state, allocated_unix_ms, producer_id, producer_seq
                FROM memberships
                WHERE group_octets = $group AND message_id_octets = $msgid AND allocated_unix_ms > $cutoff;
                """;
            command.Parameters.AddWithValue("$group", groupOctets.ToArray());
            command.Parameters.AddWithValue("$msgid", messageIdOctets.ToArray());
            command.Parameters.AddWithValue("$cutoff", cutoffUnixMs);
            using var reader = command.ExecuteReader();
            if (!reader.Read())
            {
                return false;
            }

            confirmation = new MembershipConfirmation(
                NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 0)),
                NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 1)),
                (AllocationState)reader.GetInt32(2),
                reader.GetInt64(3),
                NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 4)),
                NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 5)));
            return true;
        }

        /// <summary>
        /// Marks matching memberships <see cref="AllocationState.Confirmed"/> and reports first membership
        /// confirmation plus article-operation completion.
        /// </summary>
        /// <param name="marks">Matched identities from one callback batch. Duplicate keys in one batch confirm once.</param>
        /// <returns>
        /// Outcomes aligned with <paramref name="marks"/>. A membership is first-confirmed only when that identity
        /// changed from a non-confirmed state to <see cref="AllocationState.Confirmed"/>. An article completes only
        /// when that first confirmation makes the durable confirmed count equal the allocated membership count.
        /// </returns>
        /// <remarks>
        /// Confirmation is durable membership and article-operation state. Redelivered callbacks that match an
        /// already confirmed identity leave both rows unchanged. Membership confirmation and article completion
        /// commit in one transaction so a crash cannot persist one without the other. Concurrent confirmation
        /// requests are group-committed so <c>synchronous=FULL</c> does not fsync once per callback delivery.
        /// </remarks>
        internal MembershipConfirmOutcome[] MarkConfirmed(IReadOnlyList<MembershipConfirmMark> marks)
        {
            ArgumentNullException.ThrowIfNull(marks);
            if (marks.Count == 0)
            {
                return [];
            }

            ThrowIfUnhealthy();
            var pending = new PendingConfirm(marks);
            lock (_pendingConfirm)
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
                _pendingConfirm.Enqueue(pending);
            }

            if (Interlocked.CompareExchange(ref _confirming, 1, 0) == 0)
            {
                CommitPendingConfirms();
            }

            pending.Wait();
            try
            {
                if (pending.Error is not null)
                {
                    throw pending.Error;
                }

                return pending.Outcomes;
            }
            finally
            {
                pending.Dispose();
            }
        }

        /// <summary>Commits queued confirmation requests until the pending queue is empty.</summary>
        private void CommitPendingConfirms()
        {
            while (true)
            {
                while (TryDequeueConfirmBatch(out var batch))
                {
                    ConfirmBatch(batch);
                }

                lock (_pendingConfirm)
                {
                    if (_pendingConfirm.Count == 0)
                    {
                        Volatile.Write(ref _confirming, 0);
                        return;
                    }
                }
            }
        }

        /// <summary>Collects pending confirmation requests up to <see cref="MaxConfirmCommitMarks"/>.</summary>
        /// <param name="batch">The dequeued requests.</param>
        /// <returns><see langword="true"/> when at least one request was dequeued.</returns>
        private bool TryDequeueConfirmBatch(out List<PendingConfirm> batch)
        {
            batch = [];
            var marks = 0;
            lock (_pendingConfirm)
            {
                while (_pendingConfirm.Count > 0)
                {
                    var next = _pendingConfirm.Peek();
                    if (batch.Count > 0 && marks + next.Marks.Count > MaxConfirmCommitMarks)
                    {
                        break;
                    }

                    batch.Add(_pendingConfirm.Dequeue());
                    marks += next.Marks.Count;
                    if (marks >= MaxConfirmCommitMarks)
                    {
                        break;
                    }
                }
            }

            return batch.Count > 0;
        }

        /// <summary>Confirms every mark in <paramref name="batch"/> in one transaction and completes the waiters.</summary>
        /// <param name="batch">Confirmation requests covered by one commit.</param>
        private void ConfirmBatch(List<PendingConfirm> batch)
        {
            Exception? error = null;
            try
            {
                var combined = new List<MembershipConfirmMark>();
                foreach (var pending in batch)
                {
                    combined.AddRange(pending.Marks);
                }

                var outcomes = ConfirmUnlocked(combined);
                var offset = 0;
                foreach (var pending in batch)
                {
                    var slice = new MembershipConfirmOutcome[pending.Marks.Count];
                    Array.Copy(outcomes, offset, slice, 0, slice.Length);
                    pending.Outcomes = slice;
                    offset += slice.Length;
                }
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                error = ex;
            }

            foreach (var pending in batch)
            {
                pending.Complete(error);
            }
        }

        /// <summary>Runs one confirmation transaction for the combined marks.</summary>
        /// <param name="marks">Marks covered by one confirmation commit.</param>
        /// <returns>Outcomes aligned with <paramref name="marks"/>.</returns>
        private MembershipConfirmOutcome[] ConfirmUnlocked(List<MembershipConfirmMark> marks)
        {
            var outcomes = new MembershipConfirmOutcome[marks.Count];
            var confirm = _confirmCommand ?? throw new ObjectDisposedException(nameof(MembershipStore));
            var articleConfirm = _articleConfirmCommand ?? throw new ObjectDisposedException(nameof(MembershipStore));
            var connection = _confirmConnection ?? throw new ObjectDisposedException(nameof(MembershipStore));
            try
            {
                Execute(connection, "BEGIN IMMEDIATE;");
                try
                {
                    for (var i = 0; i < marks.Count; i++)
                    {
                        confirm.Parameters["$group"].Value = marks[i].GroupOctets;
                        confirm.Parameters["$msgid"].Value = marks[i].MessageIdOctets;
                        var firstConfirmed = confirm.ExecuteNonQuery() == 1;
                        var articleCompleted = false;
                        if (firstConfirmed)
                        {
                            articleCompleted = CompleteArticleIfReady(articleConfirm, marks[i].ProducerId, marks[i].ProducerSeq);
                        }

                        outcomes[i] = new MembershipConfirmOutcome(firstConfirmed, articleCompleted);
                    }

                    Execute(connection, "COMMIT;");
                    Interlocked.Increment(ref _confirmCommits);
                    Interlocked.Add(ref _confirmCommitMarks, marks.Count);
                }
                catch
                {
                    try
                    {
                        Execute(connection, "ROLLBACK;");
                    }
                    catch (SqliteException)
                    {
                    }

                    throw;
                }
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                if (ex is SqliteException or IOException)
                {
                    MarkUnhealthy();
                }

                throw ex is InvalidOperationException
                    ? ex
                    : new InvalidOperationException("Numbering membership confirmation write failed.", ex);
            }

            return outcomes;
        }

        /// <summary>Counts article operations that have been accepted and are not yet fully confirmed.</summary>
        /// <returns>The number of incomplete durable article operations.</returns>
        internal long CountIncompleteArticles()
        {
            ThrowIfUnhealthy();
            using var connection = OpenPooledConnection();
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT COUNT(*) FROM article_operations WHERE completed = 0;";
            return (long)(command.ExecuteScalar() ?? 0L);
        }

        /// <summary>Returns whether <paramref name="producerId"/> and <paramref name="producerSeq"/> still have an incomplete remainder.</summary>
        /// <param name="producerId">Producer identifier.</param>
        /// <param name="producerSeq">Producer sequence.</param>
        /// <returns><see langword="true"/> when a durable remainder exists and is not yet complete.</returns>
        internal bool HasIncompleteArticleOperation(ulong producerId, ulong producerSeq)
        {
            ThrowIfUnhealthy();
            using var connection = OpenPooledConnection();
            using var command = connection.CreateCommand();
            command.CommandText =
                """
                SELECT completed
                FROM article_operations
                WHERE producer_id = $producer AND producer_seq = $seq;
                """;
            command.Parameters.AddWithValue("$producer", NumberingSqliteBinary.EncodeUInt64(producerId));
            command.Parameters.AddWithValue("$seq", NumberingSqliteBinary.EncodeUInt64(producerSeq));
            var completed = command.ExecuteScalar();
            return completed is not null && Convert.ToInt64(completed, System.Globalization.CultureInfo.InvariantCulture) == 0;
        }

        /// <summary>Durably inserts memberships and waits for the covering group commit.</summary>
        /// <param name="records">Newly allocated memberships. A cross-post is committed as one batch.</param>
        /// <exception cref="InvalidOperationException">
        /// The store is unhealthy, an identity is already associated with a different article number,
        /// a producer sequence is still incomplete for a different identity, or the writer failed.
        /// </exception>
        /// <remarks>
        /// This overload never replaces an existing row, including an expired occupant. Production
        /// allocation uses <see cref="Insert(IReadOnlyList{AllocationRecord}, long)"/> with the retention cutoff.
        /// </remarks>
        internal void Insert(IReadOnlyList<AllocationRecord> records) => Insert(records, long.MinValue);

        /// <summary>Durably inserts memberships, replacing expired occupants, and waits for the covering group commit.</summary>
        /// <param name="records">Newly allocated memberships. A cross-post is committed as one batch.</param>
        /// <param name="cutoffUnixMs">
        /// Identities allocated at or before this timestamp are expired and may be replaced by a new article number.
        /// </param>
        /// <returns>
        /// The number of newly inserted identities. Expired-row replacements are excluded because those
        /// occupants remain in the unexpired count until cleanup, and incrementing again would double-count.
        /// </returns>
        /// <exception cref="InvalidOperationException">
        /// The store is unhealthy, a live identity is already associated with a different article number,
        /// a producer sequence is still incomplete for a different identity, or the writer failed.
        /// </exception>
        /// <remarks>
        /// Lookup treats an expired row as a miss even before physical deletion. Insert must therefore
        /// replace that occupant; otherwise a replay after expiry would fail closed until cleanup ran.
        /// An incomplete producer sequence cannot be reused for a different identity; the original
        /// remainder and memberships stay unchanged when that insert is rejected.
        /// </remarks>
        internal int Insert(IReadOnlyList<AllocationRecord> records, long cutoffUnixMs)
        {
            ArgumentNullException.ThrowIfNull(records);
            if (records.Count == 0)
            {
                return 0;
            }

            ThrowIfUnhealthy();
            var pending = new PendingInsert(records, cutoffUnixMs);
            lock (_pending)
            {
                ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
                _pending.Enqueue(pending);
            }

            if (Interlocked.CompareExchange(ref _committing, 1, 0) == 0)
            {
                CommitPending();
            }

            pending.Wait();
            try
            {
                if (pending.Error is not null)
                {
                    throw pending.Error;
                }

                return pending.LiveAdds;
            }
            finally
            {
                pending.Dispose();
            }
        }

        /// <summary>Deletes up to <paramref name="batchSize"/> identities allocated at or before <paramref name="cutoffUnixMs"/>.</summary>
        /// <param name="cutoffUnixMs">Expiry cutoff. Identities allocated at or before this timestamp are eligible.</param>
        /// <param name="batchSize">Maximum rows deleted by this call.</param>
        /// <returns>The number of rows deleted.</returns>
        internal int DeleteExpired(long cutoffUnixMs, int batchSize)
        {
            ThrowIfUnhealthy();
            lock (_writeGate)
            {
                using var command = Writer.CreateCommand();
                command.CommandText =
                    """
                    DELETE FROM memberships
                    WHERE (group_octets, message_id_octets) IN (
                      SELECT group_octets, message_id_octets
                      FROM memberships
                      WHERE allocated_unix_ms <= $cutoff
                      LIMIT $batch);
                    """;
                command.Parameters.AddWithValue("$cutoff", cutoffUnixMs);
                command.Parameters.AddWithValue("$batch", batchSize);
                return command.ExecuteNonQuery();
            }
        }

        /// <summary>Counts unexpired membership rows.</summary>
        /// <param name="cutoffUnixMs">Identities allocated at or before this timestamp are excluded.</param>
        /// <returns>The unexpired row count.</returns>
        internal long CountUnexpired(long cutoffUnixMs)
        {
            ThrowIfUnhealthy();
            using var connection = OpenPooledConnection();
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT COUNT(*) FROM memberships WHERE allocated_unix_ms > $cutoff;";
            command.Parameters.AddWithValue("$cutoff", cutoffUnixMs);
            return (long)(command.ExecuteScalar() ?? 0L);
        }

        /// <summary>
        /// Returns the highest stored article number for every group that still has a membership row.
        /// </summary>
        /// <returns>
        /// Map of uppercase hex group octets to the maximum article number. Expired rows are included
        /// because an exposed number must not be reused after identity expiry.
        /// </returns>
        internal Dictionary<string, ulong> LoadAllocatedHighByGroup()
        {
            ThrowIfUnhealthy();
            var highs = new Dictionary<string, ulong>(StringComparer.Ordinal);
            using var connection = OpenPooledConnection();
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT group_octets, article_number FROM memberships;";
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                var key = Convert.ToHexString(ReadBlob(reader, 0));
                var articleNumber = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 1));
                if (!highs.TryGetValue(key, out var current) || articleNumber > current)
                {
                    highs[key] = articleNumber;
                }
            }

            return highs;
        }

        /// <summary>Invokes <paramref name="visitor"/> for every unexpired identity hash. Does not retain rows in memory.</summary>
        /// <param name="cutoffUnixMs">Identities allocated at or before this timestamp are skipped.</param>
        /// <param name="visitor">Receives each stored 64-byte identity.</param>
        internal void ScanUnexpiredIdentities(long cutoffUnixMs, Action<byte[]> visitor)
        {
            ArgumentNullException.ThrowIfNull(visitor);
            ThrowIfUnhealthy();
            using var connection = OpenPooledConnection();
            using var command = connection.CreateCommand();
            command.CommandText = "SELECT identity FROM memberships WHERE allocated_unix_ms > $cutoff;";
            command.Parameters.AddWithValue("$cutoff", cutoffUnixMs);
            using var reader = command.ExecuteReader();
            while (reader.Read())
            {
                visitor(ReadBlob(reader, 0));
            }
        }

        /// <summary>
        /// Runs <c>PRAGMA wal_checkpoint(PASSIVE)</c> on the writer connection.
        /// </summary>
        /// <returns>Busy flag and WAL page counts. A busy result means a reader or writer prevented a full checkpoint.</returns>
        /// <remarks>
        /// PASSIVE does not truncate the WAL file. File length can remain at the high-water mark after frames
        /// have been copied into the main database.
        /// </remarks>
        internal MembershipWalCheckpointResult CheckpointPassive()
        {
            ThrowIfUnhealthy();
            lock (_writeGate)
            {
                using var command = Writer.CreateCommand();
                command.CommandText = "PRAGMA wal_checkpoint(PASSIVE);";
                using var reader = command.ExecuteReader();
                if (!reader.Read())
                {
                    throw new InvalidOperationException("Membership WAL checkpoint did not return a result.");
                }

                return new MembershipWalCheckpointResult(reader.GetInt32(0), reader.GetInt32(1), reader.GetInt32(2));
            }
        }

        /// <summary>Gets the main database file size in bytes, including WAL and SHM when present.</summary>
        /// <returns>The combined on-disk size, or 0 when the files cannot be read.</returns>
        internal long DatabaseBytes()
        {
            try
            {
                return FileLength(_databasePath) + FileLength(_databasePath + "-wal") + FileLength(_databasePath + "-shm");
            }
            catch (IOException)
            {
                return 0;
            }
        }

        /// <summary>Stops the writer, checkpoints WAL, and closes both connections.</summary>
        public void Dispose()
        {
            if (Interlocked.Exchange(ref _disposed, 1) == 1)
            {
                return;
            }

            lock (_writeGate)
            {
                try
                {
                    if (_writerConnection is not null)
                    {
                        Execute(_writerConnection, "PRAGMA wal_checkpoint(TRUNCATE);");
                    }
                }
                catch (SqliteException)
                {
                }

                _insertCommand?.Dispose();
                _insertCommand = null;
                _conflictCommand?.Dispose();
                _conflictCommand = null;
                _replaceCommand?.Dispose();
                _replaceCommand = null;
                _confirmCommand?.Dispose();
                _confirmCommand = null;
                _articleInsertCommand?.Dispose();
                _articleInsertCommand = null;
                _articleLookupCommand?.Dispose();
                _articleLookupCommand = null;
                _writerConnection?.Dispose();
                _writerConnection = null;
            }

            _confirmCommand?.Dispose();
            _confirmCommand = null;
            _articleConfirmCommand?.Dispose();
            _articleConfirmCommand = null;
            _confirmConnection?.Dispose();
            _confirmConnection = null;
            SqliteConnection.ClearAllPools();
        }

        /// <summary>Opens writer and reader connections, applies pragmas, and validates schema.</summary>
        private void OpenAndInitialize()
        {
            try
            {
                _writerConnection = OpenConnection(_connectionString);
                EnsureSchema();
                VerifyIntegrity();
                PrepareWriterCommands();
                _confirmConnection = OpenConnection(_connectionString);
                PrepareConfirmCommand();
            }
            catch (InvalidOperationException)
            {
                DisposeConnections();
                throw;
            }
            catch (Exception ex) when (ex is SqliteException or IOException or UnauthorizedAccessException)
            {
                DisposeConnections();
                throw new InvalidOperationException("Numbering membership SQLite database could not be opened at '" + _databasePath + "'.", ex);
            }
        }

        /// <summary>Opens one connection and applies membership-index pragmas.</summary>
        /// <param name="connectionString">SQLite connection string.</param>
        /// <returns>The open connection.</returns>
        private static SqliteConnection OpenConnection(string connectionString)
        {
            var connection = new SqliteConnection(connectionString);
            connection.Open();
            Execute(connection, "PRAGMA journal_mode=WAL;");
            Execute(connection, "PRAGMA synchronous=FULL;");
            Execute(connection, "PRAGMA busy_timeout=" + BusyTimeoutMs.ToString(System.Globalization.CultureInfo.InvariantCulture) + ";");
            Execute(connection, "PRAGMA temp_store=MEMORY;");
            Execute(connection, "PRAGMA foreign_keys=ON;");
            return connection;
        }

        /// <summary>Creates schema version 2 on an empty database, or fails closed on any other version.</summary>
        private void EnsureSchema()
        {
            using (var exists = Writer.CreateCommand())
            {
                exists.CommandText = "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = 'membership_schema';";
                if (exists.ExecuteScalar() is null)
                {
                    Execute(Writer, "BEGIN IMMEDIATE;");
                    try
                    {
                        Execute(
                            Writer,
                            """
                            CREATE TABLE membership_schema (
                              schema_name TEXT NOT NULL PRIMARY KEY,
                              schema_version INTEGER NOT NULL
                            );
                            """);
                        Execute(
                            Writer,
                            """
                            CREATE TABLE memberships (
                              group_octets BLOB NOT NULL,
                              message_id_octets BLOB NOT NULL,
                              article_number BLOB NOT NULL,
                              allocation_generation BLOB NOT NULL,
                              owner_generation BLOB NOT NULL,
                              producer_id BLOB NOT NULL,
                              producer_seq BLOB NOT NULL,
                              allocated_unix_ms INTEGER NOT NULL,
                              group_hash BLOB NOT NULL,
                              message_id_hash BLOB NOT NULL,
                              identity BLOB NOT NULL,
                              overview_payload BLOB NOT NULL,
                              allocation_state INTEGER NOT NULL,
                              PRIMARY KEY (group_octets, message_id_octets)
                            ) WITHOUT ROWID;
                            """);
                        Execute(Writer, "CREATE INDEX ix_memberships_allocated ON memberships(allocated_unix_ms);");
                        Execute(
                            Writer,
                            """
                            CREATE TABLE article_operations (
                              producer_id BLOB NOT NULL,
                              producer_seq BLOB NOT NULL,
                              membership_count INTEGER NOT NULL,
                              confirmed_count INTEGER NOT NULL,
                              completed INTEGER NOT NULL,
                              PRIMARY KEY (producer_id, producer_seq)
                            ) WITHOUT ROWID;
                            """);
                        using (var schema = Writer.CreateCommand())
                        {
                            schema.CommandText = "INSERT INTO membership_schema(schema_name, schema_version) VALUES ('membership', $version);";
                            schema.Parameters.AddWithValue("$version", SchemaVersion);
                            schema.ExecuteNonQuery();
                        }

                        Execute(Writer, "COMMIT;");
                    }
                    catch
                    {
                        Execute(Writer, "ROLLBACK;");
                        throw;
                    }
                }
            }

            using var version = Writer.CreateCommand();
            version.CommandText = "SELECT schema_version FROM membership_schema WHERE schema_name = 'membership';";
            var stored = version.ExecuteScalar();
            if (stored is not long storedVersion || storedVersion != SchemaVersion)
            {
                throw new InvalidOperationException("Numbering membership SQLite schema version is missing or unsupported.");
            }

            using var columns = Writer.CreateCommand();
            columns.CommandText = "SELECT COUNT(*) FROM pragma_table_info('memberships');";
            if (columns.ExecuteScalar() is not long columnCount || columnCount != 13)
            {
                throw new InvalidOperationException("Numbering membership SQLite schema is incomplete.");
            }

            using var articles = Writer.CreateCommand();
            articles.CommandText = "SELECT COUNT(*) FROM pragma_table_info('article_operations');";
            if (articles.ExecuteScalar() is not long articleColumns || articleColumns != 5)
            {
                throw new InvalidOperationException("Numbering membership SQLite article-operation schema is incomplete.");
            }
        }

        /// <summary>Fails closed unless SQLite reports a clean integrity check.</summary>
        private void VerifyIntegrity()
        {
            using var command = Writer.CreateCommand();
            command.CommandText = "PRAGMA integrity_check;";
            var result = command.ExecuteScalar() as string;
            if (!string.Equals(result, "ok", StringComparison.OrdinalIgnoreCase))
            {
                throw new InvalidOperationException("Numbering membership SQLite integrity check failed.");
            }
        }

        /// <summary>Commits queued insert batches until the pending queue is empty, then releases commit ownership.</summary>
        private void CommitPending()
        {
            while (true)
            {
                while (TryDequeueBatch(out var batch))
                {
                    CommitBatch(batch);
                }

                lock (_pending)
                {
                    if (_pending.Count == 0)
                    {
                        Volatile.Write(ref _committing, 0);
                        return;
                    }
                }
            }
        }

        /// <summary>Collects up to <see cref="MaxCommitBatch"/> pending insert requests.</summary>
        /// <param name="batch">The dequeued requests.</param>
        /// <returns><see langword="true"/> when at least one request was dequeued.</returns>
        private bool TryDequeueBatch(out List<PendingInsert> batch)
        {
            batch = [];
            lock (_pending)
            {
                while (_pending.Count > 0 && batch.Count < MaxCommitBatch)
                {
                    batch.Add(_pending.Dequeue());
                }
            }

            return batch.Count > 0;
        }

        /// <summary>Inserts every membership in <paramref name="batch"/> in one transaction and completes the waiters.</summary>
        /// <param name="batch">Insert requests covered by one commit.</param>
        private void CommitBatch(List<PendingInsert> batch)
        {
            Exception? error = null;
            try
            {
                lock (_writeGate)
                {
                    Execute(Writer, "BEGIN IMMEDIATE;");
                    try
                    {
                        foreach (var pending in batch)
                        {
                            EnsureProducerSequencesAcceptInsertUnlocked(pending.Records);
                            var liveAdds = 0;
                            foreach (var record in pending.Records)
                            {
                                if (InsertRecordUnlocked(record, pending.CutoffUnixMs))
                                {
                                    liveAdds++;
                                }
                            }

                            pending.LiveAdds = liveAdds;
                            InsertArticleOperationUnlocked(pending.Records);
                        }

                        Execute(Writer, "COMMIT;");
                        Interlocked.Increment(ref _insertCommits);
                        Interlocked.Add(ref _insertCommitRequests, batch.Count);
                    }
                    catch
                    {
                        try
                        {
                            Execute(Writer, "ROLLBACK;");
                        }
                        catch (SqliteException)
                        {
                        }

                        throw;
                    }
                }
            }
            catch (Exception ex) when (ex is not OutOfMemoryException)
            {
                error = ex is InvalidOperationException
                    ? ex
                    : new InvalidOperationException("Numbering membership SQLite insert failed.", ex);
                if (ex is SqliteException or IOException)
                {
                    MarkUnhealthy();
                }
            }

            foreach (var pending in batch)
            {
                pending.Complete(error);
            }
        }

        /// <summary>Inserts one membership, replaces an expired occupant, or verifies an idempotent live replay.</summary>
        /// <param name="record">The membership to persist.</param>
        /// <param name="cutoffUnixMs">Identities allocated at or before this timestamp are expired.</param>
        /// <returns><see langword="true"/> when a new row was inserted. Expired replacements and idempotent live replays return <see langword="false"/>.</returns>
        /// <exception cref="InvalidOperationException">A live identity already exists with a different article number.</exception>
        private bool InsertRecordUnlocked(AllocationRecord record, long cutoffUnixMs)
        {
            var insert = _insertCommand ?? throw new ObjectDisposedException(nameof(MembershipStore));
            BindMembership(insert, record);
            if (insert.ExecuteNonQuery() == 1)
            {
                return true;
            }

            var existing = _conflictCommand ?? throw new ObjectDisposedException(nameof(MembershipStore));
            existing.Parameters["$group"].Value = record.GroupOctets;
            existing.Parameters["$msgid"].Value = record.MessageIdOctets;
            ulong articleNumber;
            ulong generation;
            long allocatedUnixMs;
            using (var reader = existing.ExecuteReader())
            {
                if (!reader.Read())
                {
                    throw new InvalidOperationException("Membership insert did not persist the identity.");
                }

                articleNumber = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 0));
                generation = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 1));
                allocatedUnixMs = reader.GetInt64(2);
            }

            if (allocatedUnixMs <= cutoffUnixMs)
            {
                var replace = _replaceCommand ?? throw new ObjectDisposedException(nameof(MembershipStore));
                BindMembership(replace, record);
                if (replace.ExecuteNonQuery() != 1)
                {
                    throw new InvalidOperationException("Membership insert did not replace the expired identity.");
                }

                return false;
            }

            if (articleNumber != record.ArticleNumber || generation != record.AllocationGeneration)
            {
                throw new InvalidOperationException("Membership identity is already associated with a different article number.");
            }

            return false;
        }

        /// <summary>Binds membership columns onto an insert or replace command.</summary>
        /// <param name="command">Prepared writer command.</param>
        /// <param name="record">The membership to persist.</param>
        private static void BindMembership(SqliteCommand command, AllocationRecord record)
        {
            command.Parameters["$group"].Value = record.GroupOctets;
            command.Parameters["$msgid"].Value = record.MessageIdOctets;
            command.Parameters["$article"].Value = NumberingSqliteBinary.EncodeUInt64(record.ArticleNumber);
            command.Parameters["$generation"].Value = NumberingSqliteBinary.EncodeUInt64(record.AllocationGeneration);
            command.Parameters["$owner"].Value = NumberingSqliteBinary.EncodeUInt64(record.OwnerGeneration);
            command.Parameters["$producer"].Value = NumberingSqliteBinary.EncodeUInt64(record.ProducerId);
            command.Parameters["$seq"].Value = NumberingSqliteBinary.EncodeUInt64(record.ProducerSeq);
            command.Parameters["$allocated"].Value = record.AllocatedUnixMs;
            command.Parameters["$ghash"].Value = record.GroupHash;
            command.Parameters["$mhash"].Value = record.MessageIdHash;
            command.Parameters["$identity"].Value = record.Identity;
            command.Parameters["$payload"].Value = record.OverviewPayload;
            command.Parameters["$state"].Value = (int)record.State;
        }

        /// <summary>Creates prepared writer commands after schema validation.</summary>
        private void PrepareWriterCommands()
        {
            _insertCommand = Writer.CreateCommand();
            _insertCommand.CommandText =
                """
                INSERT INTO memberships(
                  group_octets, message_id_octets, article_number, allocation_generation, owner_generation,
                  producer_id, producer_seq, allocated_unix_ms, group_hash, message_id_hash, identity, overview_payload,
                  allocation_state)
                VALUES ($group, $msgid, $article, $generation, $owner, $producer, $seq, $allocated, $ghash, $mhash, $identity, $payload,
                  $state)
                ON CONFLICT(group_octets, message_id_octets) DO NOTHING;
                """;
            _insertCommand.Parameters.Add("$group", SqliteType.Blob);
            _insertCommand.Parameters.Add("$msgid", SqliteType.Blob);
            _insertCommand.Parameters.Add("$article", SqliteType.Blob);
            _insertCommand.Parameters.Add("$generation", SqliteType.Blob);
            _insertCommand.Parameters.Add("$owner", SqliteType.Blob);
            _insertCommand.Parameters.Add("$producer", SqliteType.Blob);
            _insertCommand.Parameters.Add("$seq", SqliteType.Blob);
            _insertCommand.Parameters.Add("$allocated", SqliteType.Integer);
            _insertCommand.Parameters.Add("$ghash", SqliteType.Blob);
            _insertCommand.Parameters.Add("$mhash", SqliteType.Blob);
            _insertCommand.Parameters.Add("$identity", SqliteType.Blob);
            _insertCommand.Parameters.Add("$payload", SqliteType.Blob);
            _insertCommand.Parameters.Add("$state", SqliteType.Integer);
            _insertCommand.Prepare();

            _conflictCommand = Writer.CreateCommand();
            _conflictCommand.CommandText =
                """
                SELECT article_number, allocation_generation, allocated_unix_ms
                FROM memberships
                WHERE group_octets = $group AND message_id_octets = $msgid;
                """;
            _conflictCommand.Parameters.Add("$group", SqliteType.Blob);
            _conflictCommand.Parameters.Add("$msgid", SqliteType.Blob);
            _conflictCommand.Prepare();

            _replaceCommand = Writer.CreateCommand();
            _replaceCommand.CommandText =
                """
                UPDATE memberships
                SET article_number = $article,
                    allocation_generation = $generation,
                    owner_generation = $owner,
                    producer_id = $producer,
                    producer_seq = $seq,
                    allocated_unix_ms = $allocated,
                    group_hash = $ghash,
                    message_id_hash = $mhash,
                    identity = $identity,
                    overview_payload = $payload,
                    allocation_state = $state
                WHERE group_octets = $group AND message_id_octets = $msgid;
                """;
            _replaceCommand.Parameters.Add("$group", SqliteType.Blob);
            _replaceCommand.Parameters.Add("$msgid", SqliteType.Blob);
            _replaceCommand.Parameters.Add("$article", SqliteType.Blob);
            _replaceCommand.Parameters.Add("$generation", SqliteType.Blob);
            _replaceCommand.Parameters.Add("$owner", SqliteType.Blob);
            _replaceCommand.Parameters.Add("$producer", SqliteType.Blob);
            _replaceCommand.Parameters.Add("$seq", SqliteType.Blob);
            _replaceCommand.Parameters.Add("$allocated", SqliteType.Integer);
            _replaceCommand.Parameters.Add("$ghash", SqliteType.Blob);
            _replaceCommand.Parameters.Add("$mhash", SqliteType.Blob);
            _replaceCommand.Parameters.Add("$identity", SqliteType.Blob);
            _replaceCommand.Parameters.Add("$payload", SqliteType.Blob);
            _replaceCommand.Parameters.Add("$state", SqliteType.Integer);
            _replaceCommand.Prepare();

            _articleInsertCommand = Writer.CreateCommand();
            _articleInsertCommand.CommandText =
                """
                INSERT INTO article_operations(producer_id, producer_seq, membership_count, confirmed_count, completed)
                VALUES ($producer, $seq, $count, 0, 0)
                ON CONFLICT(producer_id, producer_seq) DO UPDATE SET
                  membership_count = excluded.membership_count,
                  confirmed_count = 0,
                  completed = 0
                WHERE article_operations.completed = 1;
                """;
            _articleInsertCommand.Parameters.Add("$producer", SqliteType.Blob);
            _articleInsertCommand.Parameters.Add("$seq", SqliteType.Blob);
            _articleInsertCommand.Parameters.Add("$count", SqliteType.Integer);
            _articleInsertCommand.Prepare();

            _articleLookupCommand = Writer.CreateCommand();
            _articleLookupCommand.CommandText =
                """
                SELECT membership_count, confirmed_count, completed
                FROM article_operations
                WHERE producer_id = $producer AND producer_seq = $seq;
                """;
            _articleLookupCommand.Parameters.Add("$producer", SqliteType.Blob);
            _articleLookupCommand.Parameters.Add("$seq", SqliteType.Blob);
            _articleLookupCommand.Prepare();
        }

        /// <summary>Creates the prepared confirmation command on the dedicated confirmation connection.</summary>
        private void PrepareConfirmCommand()
        {
            var connection = _confirmConnection ?? throw new ObjectDisposedException(nameof(MembershipStore));
            _confirmCommand = connection.CreateCommand();
            _confirmCommand.CommandText =
                """
                UPDATE memberships
                SET allocation_state = $confirmed
                WHERE group_octets = $group AND message_id_octets = $msgid AND allocation_state <> $confirmed;
                """;
            _confirmCommand.Parameters.Add("$confirmed", SqliteType.Integer).Value = (int)AllocationState.Confirmed;
            _confirmCommand.Parameters.Add("$group", SqliteType.Blob);
            _confirmCommand.Parameters.Add("$msgid", SqliteType.Blob);
            _confirmCommand.Prepare();

            _articleConfirmCommand = connection.CreateCommand();
            _articleConfirmCommand.CommandText =
                """
                UPDATE article_operations
                SET confirmed_count = confirmed_count + 1,
                    completed = CASE WHEN confirmed_count + 1 >= membership_count THEN 1 ELSE completed END
                WHERE producer_id = $producer AND producer_seq = $seq AND completed = 0
                RETURNING completed;
                """;
            _articleConfirmCommand.Parameters.Add("$producer", SqliteType.Blob);
            _articleConfirmCommand.Parameters.Add("$seq", SqliteType.Blob);
            _articleConfirmCommand.Prepare();
        }

        /// <summary>
        /// Records the durable article operation for one insert batch.
        /// </summary>
        /// <param name="records">Memberships committed in one insert batch. Empty batches are ignored.</param>
        /// <remarks>
        /// Consecutive memberships that share a producer identity and sequence form one article remainder.
        /// An incomplete remainder for the same producer identity and sequence is left unchanged so
        /// insert retry cannot reset confirmation progress. A completed remainder is replaced when a
        /// later fresh allocation reuses that producer sequence for a new article. Reuse of an
        /// incomplete sequence for a different identity is rejected before memberships are written.
        /// </remarks>
        private void InsertArticleOperationUnlocked(IReadOnlyList<AllocationRecord> records)
        {
            if (records.Count == 0)
            {
                return;
            }

            var insert = _articleInsertCommand ?? throw new ObjectDisposedException(nameof(MembershipStore));
            var start = 0;
            while (start < records.Count)
            {
                var producerId = records[start].ProducerId;
                var producerSeq = records[start].ProducerSeq;
                var count = 1;
                while (start + count < records.Count
                    && records[start + count].ProducerId == producerId
                    && records[start + count].ProducerSeq == producerSeq)
                {
                    count++;
                }

                insert.Parameters["$producer"].Value = NumberingSqliteBinary.EncodeUInt64(producerId);
                insert.Parameters["$seq"].Value = NumberingSqliteBinary.EncodeUInt64(producerSeq);
                insert.Parameters["$count"].Value = count;
                insert.ExecuteNonQuery();
                start += count;
            }
        }

        /// <summary>
        /// Rejects an insert that would attach new memberships to an incomplete producer sequence.
        /// </summary>
        /// <param name="records">Memberships about to be committed in the current writer transaction.</param>
        /// <exception cref="InvalidOperationException">
        /// An incomplete remainder already exists for a producer identity and sequence, and the incoming
        /// memberships are not an idempotent retry of that original article.
        /// </exception>
        /// <remarks>
        /// A valid retry of the original incomplete article leaves the remainder unchanged. A completed
        /// remainder may be reused. The original incomplete remainder and its memberships stay intact
        /// when this method throws, because the covering transaction has not yet inserted the new rows.
        /// </remarks>
        private void EnsureProducerSequencesAcceptInsertUnlocked(IReadOnlyList<AllocationRecord> records)
        {
            if (records.Count == 0)
            {
                return;
            }

            var lookup = _articleLookupCommand ?? throw new ObjectDisposedException(nameof(MembershipStore));
            var start = 0;
            while (start < records.Count)
            {
                var producerId = records[start].ProducerId;
                var producerSeq = records[start].ProducerSeq;
                var count = 1;
                while (start + count < records.Count
                    && records[start + count].ProducerId == producerId
                    && records[start + count].ProducerSeq == producerSeq)
                {
                    count++;
                }

                lookup.Parameters["$producer"].Value = NumberingSqliteBinary.EncodeUInt64(producerId);
                lookup.Parameters["$seq"].Value = NumberingSqliteBinary.EncodeUInt64(producerSeq);
                long membershipCount;
                long completed;
                using (var reader = lookup.ExecuteReader())
                {
                    if (!reader.Read())
                    {
                        start += count;
                        continue;
                    }

                    membershipCount = reader.GetInt64(0);
                    completed = reader.GetInt64(2);
                }

                if (completed == 0 && !IsIdempotentIncompleteRetryUnlocked(records, start, count, membershipCount))
                {
                    throw new InvalidOperationException("Producer sequence is still incomplete.");
                }

                start += count;
            }
        }

        /// <summary>
        /// Returns whether the incoming memberships are an insert retry of the original incomplete article.
        /// </summary>
        /// <param name="records">Insert batch.</param>
        /// <param name="start">Index of the first membership in the producer-sequence group.</param>
        /// <param name="count">Memberships in the producer-sequence group.</param>
        /// <param name="membershipCount">Durable remainder membership count.</param>
        /// <returns><see langword="true"/> when every incoming identity is already stored with the original article number.</returns>
        private bool IsIdempotentIncompleteRetryUnlocked(
            IReadOnlyList<AllocationRecord> records,
            int start,
            int count,
            long membershipCount)
        {
            if (membershipCount != count)
            {
                return false;
            }

            var existing = _conflictCommand ?? throw new ObjectDisposedException(nameof(MembershipStore));
            for (var i = 0; i < count; i++)
            {
                var record = records[start + i];
                existing.Parameters["$group"].Value = record.GroupOctets;
                existing.Parameters["$msgid"].Value = record.MessageIdOctets;
                using var reader = existing.ExecuteReader();
                if (!reader.Read())
                {
                    return false;
                }

                var articleNumber = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 0));
                if (articleNumber != record.ArticleNumber)
                {
                    return false;
                }
            }

            return true;
        }

        /// <summary>
        /// Increments the durable confirmed count for one article and reports whether that increment completed it.
        /// </summary>
        /// <param name="command">Prepared confirmation-connection command.</param>
        /// <param name="producerId">Producer identifier stored with the membership.</param>
        /// <param name="producerSeq">Producer sequence stored with the membership.</param>
        /// <returns><see langword="true"/> when this increment completed the article operation.</returns>
        /// <exception cref="InvalidOperationException">The durable article operation is missing.</exception>
        private static bool CompleteArticleIfReady(SqliteCommand command, ulong producerId, ulong producerSeq)
        {
            command.Parameters["$producer"].Value = NumberingSqliteBinary.EncodeUInt64(producerId);
            command.Parameters["$seq"].Value = NumberingSqliteBinary.EncodeUInt64(producerSeq);
            var completed = command.ExecuteScalar();
            if (completed is null)
            {
                throw new InvalidOperationException("Membership confirmation could not find the durable article operation.");
            }

            return Convert.ToInt64(completed, System.Globalization.CultureInfo.InvariantCulture) == 1;
        }

        /// <summary>Opens a pooled lookup connection.</summary>
        /// <returns>An open pooled connection. The caller owns disposal back to the pool.</returns>
        private SqliteConnection OpenPooledConnection()
        {
            var connection = new SqliteConnection(_connectionString);
            connection.Open();
            Execute(connection, "PRAGMA busy_timeout=" + BusyTimeoutMs.ToString(System.Globalization.CultureInfo.InvariantCulture) + ";");
            Execute(connection, "PRAGMA synchronous=FULL;");
            return connection;
        }

        /// <summary>Reads one membership row into an allocation record.</summary>
        /// <param name="reader">Reader positioned on a membership row.</param>
        /// <returns>The reconstructed allocation.</returns>
        private static AllocationRecord ReadRecord(SqliteDataReader reader) =>
            new()
            {
                GroupOctets = ReadBlob(reader, 0),
                MessageIdOctets = ReadBlob(reader, 1),
                ArticleNumber = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 2)),
                AllocationGeneration = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 3)),
                OwnerGeneration = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 4)),
                ProducerId = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 5)),
                ProducerSeq = NumberingSqliteBinary.DecodeUInt64(ReadBlob(reader, 6)),
                AllocatedUnixMs = reader.GetInt64(7),
                GroupHash = ReadBlob(reader, 8),
                MessageIdHash = ReadBlob(reader, 9),
                Identity = ReadBlob(reader, 10),
                OverviewPayload = ReadBlob(reader, 11),
                State = (AllocationState)reader.GetInt32(12),
            };

        /// <summary>Reads a BLOB column. Fails closed when the column is not a byte array.</summary>
        /// <param name="reader">Open reader.</param>
        /// <param name="ordinal">Zero-based column index.</param>
        /// <returns>The stored blob.</returns>
        private static byte[] ReadBlob(SqliteDataReader reader, int ordinal) =>
            reader.GetValue(ordinal) as byte[]
            ?? throw new InvalidOperationException("SQLite membership column is not a BLOB.");

        /// <summary>Gets the length of <paramref name="path"/>, or 0 when the file is absent.</summary>
        /// <param name="path">File path.</param>
        /// <returns>File length in bytes.</returns>
        private static long FileLength(string path) => File.Exists(path) ? new FileInfo(path).Length : 0;

        /// <summary>Executes a non-query statement.</summary>
        /// <param name="connection">Open SQLite connection.</param>
        /// <param name="sql">Statement text.</param>
        private static void Execute(SqliteConnection connection, string sql)
        {
            using var command = connection.CreateCommand();
            command.CommandText = sql;
            command.ExecuteNonQuery();
        }

        /// <summary>Closes both connections after a failed open.</summary>
        private void DisposeConnections()
        {
            _insertCommand?.Dispose();
            _insertCommand = null;
            _conflictCommand?.Dispose();
            _conflictCommand = null;
            _replaceCommand?.Dispose();
            _replaceCommand = null;
            _confirmCommand?.Dispose();
            _confirmCommand = null;
            _articleInsertCommand?.Dispose();
            _articleInsertCommand = null;
            _articleLookupCommand?.Dispose();
            _articleLookupCommand = null;
            _articleConfirmCommand?.Dispose();
            _articleConfirmCommand = null;
            _confirmConnection?.Dispose();
            _confirmConnection = null;
            _writerConnection?.Dispose();
            _writerConnection = null;
        }

        /// <summary>Marks the store unusable so later allocation fails closed.</summary>
        private void MarkUnhealthy() => Interlocked.Exchange(ref _healthy, 0);

        /// <summary>Throws when the store can no longer serve lookups or inserts.</summary>
        private void ThrowIfUnhealthy()
        {
            ObjectDisposedException.ThrowIf(Volatile.Read(ref _disposed) == 1, this);
            if (!IsHealthy)
            {
                throw new InvalidOperationException("Numbering membership SQLite store is unhealthy.");
            }
        }

        /// <summary>Gets the writer connection.</summary>
        private SqliteConnection Writer =>
            _writerConnection ?? throw new ObjectDisposedException(nameof(MembershipStore));

        /// <summary>One insert request waiting for group commit.</summary>
        private sealed class PendingInsert : IDisposable
        {
            /// <summary>Completion signal set after commit or failure.</summary>
            private readonly ManualResetEventSlim _done = new(false);

            /// <summary>Creates a waiter for <paramref name="records"/>.</summary>
            /// <param name="records">Memberships to persist.</param>
            /// <param name="cutoffUnixMs">Retention cutoff used to replace expired occupants.</param>
            internal PendingInsert(IReadOnlyList<AllocationRecord> records, long cutoffUnixMs)
            {
                Records = records;
                CutoffUnixMs = cutoffUnixMs;
            }

            /// <summary>Gets the memberships to persist.</summary>
            internal IReadOnlyList<AllocationRecord> Records { get; }

            /// <summary>Gets the retention cutoff used while committing this request.</summary>
            internal long CutoffUnixMs { get; }

            /// <summary>Gets or sets the number of identities that became newly live.</summary>
            internal int LiveAdds { get; set; }

            /// <summary>Gets the commit failure, if any.</summary>
            internal Exception? Error { get; private set; }

            /// <summary>Blocks until the covering commit completes.</summary>
            internal void Wait() => _done.Wait();

            /// <summary>Records the commit outcome and releases waiters.</summary>
            /// <param name="error">Commit failure, or <see langword="null"/> on success.</param>
            internal void Complete(Exception? error)
            {
                Error = error;
                _done.Set();
            }

            /// <summary>Releases the completion signal.</summary>
            public void Dispose() => _done.Dispose();
        }

        /// <summary>One confirmation request waiting for group commit.</summary>
        private sealed class PendingConfirm : IDisposable
        {
            /// <summary>Completion signal set after commit or failure.</summary>
            private readonly ManualResetEventSlim _done = new(false);

            /// <summary>Creates a waiter for <paramref name="marks"/>.</summary>
            /// <param name="marks">Matched identities from one callback delivery.</param>
            internal PendingConfirm(IReadOnlyList<MembershipConfirmMark> marks)
            {
                Marks = marks;
                Outcomes = [];
            }

            /// <summary>Gets the marks to confirm.</summary>
            internal IReadOnlyList<MembershipConfirmMark> Marks { get; }

            /// <summary>Gets or sets outcomes aligned with <see cref="Marks"/>.</summary>
            internal MembershipConfirmOutcome[] Outcomes { get; set; }

            /// <summary>Gets the commit failure, if any.</summary>
            internal Exception? Error { get; private set; }

            /// <summary>Blocks until the covering commit completes.</summary>
            internal void Wait() => _done.Wait();

            /// <summary>Records the commit outcome and releases waiters.</summary>
            /// <param name="error">Commit failure, or <see langword="null"/> on success.</param>
            internal void Complete(Exception? error)
            {
                Error = error;
                _done.Set();
            }

            /// <summary>Releases the completion signal.</summary>
            public void Dispose() => _done.Dispose();
        }
    }
}

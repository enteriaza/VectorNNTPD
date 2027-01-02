using System.Data;
using MySqlConnector;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>
    /// MySQL-primary placement catalogue and article-number grant authority.
    /// </summary>
    /// <remarks>
    /// Every fencing read and catalogue write uses a live primary session. This type never retains a
    /// last-known-good ownership snapshot. Append fencing holds a primary named <c>GET_LOCK</c> until
    /// the durable local append completes. The lock is connection-scoped and is not a process lease.
    /// </remarks>
    public sealed partial class MySqlOverviewDbPlacementCatalogue : IOverviewDbPlacementCatalogue
    {
        private readonly NntpDbService _nntpDb;

        /// <summary>Creates a catalogue over the started NntpDB service.</summary>
        /// <param name="nntpDb">Started database service.</param>
        /// <param name="localServerId">This process's server identity.</param>
        public MySqlOverviewDbPlacementCatalogue(NntpDbService nntpDb, int localServerId)
        {
            ArgumentNullException.ThrowIfNull(nntpDb);
            if (localServerId is < 1 or > 255)
            {
                throw new ArgumentOutOfRangeException(nameof(localServerId), "ServerId must be 1 through 255.");
            }

            _nntpDb = nntpDb;
            LocalServerId = localServerId;
        }

        /// <inheritdoc />
        public int LocalServerId { get; }

        /// <inheritdoc />
        public async Task VerifySchemaAsync(CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var command = session.CreateCommand();
            command.CommandText =
                "SELECT schema_version FROM overviewdb_schema WHERE schema_name = @name";
            command.Parameters.AddWithValue("@name", OverviewDbPlacementLimits.SchemaName);
            object? result;
            try
            {
                result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new OverviewDbPlacementException(
                    "OverviewDB placement catalogue schema is unavailable. Writes fail closed.",
                    ex);
            }

            if (result is null or DBNull)
            {
                throw new OverviewDbPlacementException(
                    "OverviewDB placement catalogue schema row is missing. Writes fail closed.");
            }

            var version = Convert.ToInt32(result, System.Globalization.CultureInfo.InvariantCulture);
            if (version != OverviewDbPlacementLimits.SchemaVersion)
            {
                throw new OverviewDbPlacementException(
                    "OverviewDB placement catalogue schema version "
                    + version
                    + " is not supported. Expected "
                    + OverviewDbPlacementLimits.SchemaVersion
                    + ".");
            }

            await VerifyLocatorSeedAsync(session, cancellationToken).ConfigureAwait(false);
            await VerifyMovementTableAsync(session, cancellationToken).ConfigureAwait(false);
        }

        /// <inheritdoc />
        public Task<OverviewDbServerRecord> EnsureLocalServerAsync(
            string endpoint,
            CancellationToken cancellationToken = default) =>
            EnsureLocalServerCoreAsync(endpoint, locatorEndpoint: null, cancellationToken);

        /// <inheritdoc />
        public Task<OverviewDbServerRecord> EnsureLocalServerAsync(
            string endpoint,
            string locatorEndpoint,
            CancellationToken cancellationToken = default) =>
            EnsureLocalServerCoreAsync(endpoint, locatorEndpoint, cancellationToken);

        private async Task<OverviewDbServerRecord> EnsureLocalServerCoreAsync(
            string endpoint,
            string? locatorEndpoint,
            CancellationToken cancellationToken)
        {
            ArgumentException.ThrowIfNullOrWhiteSpace(endpoint);
            if (locatorEndpoint is not null)
            {
                ArgumentException.ThrowIfNullOrWhiteSpace(locatorEndpoint);
            }

            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var transaction = await session.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                var existing = await TryReadServerAsync(session, transaction, LocalServerId, forUpdate: true, cancellationToken)
                    .ConfigureAwait(false);
                if (existing is null)
                {
                    await using var insert = session.CreateCommand();
                    insert.Transaction = transaction;
                    insert.CommandText =
                        """
                        INSERT INTO overviewdb_servers (server_id, endpoint, locator_endpoint, registered_utc)
                        VALUES (@id, @endpoint, @locator_endpoint, UTC_TIMESTAMP(3))
                        """;
                    insert.Parameters.AddWithValue("@id", LocalServerId);
                    insert.Parameters.AddWithValue("@endpoint", endpoint);
                    insert.Parameters.AddWithValue("@locator_endpoint", (object?)locatorEndpoint ?? DBNull.Value);
                    await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    existing = new OverviewDbServerRecord(LocalServerId, endpoint, locatorEndpoint);
                }
                else if (!string.Equals(existing.Endpoint, endpoint, StringComparison.Ordinal)
                    || (locatorEndpoint is not null
                        && !string.Equals(existing.LocatorEndpoint, locatorEndpoint, StringComparison.Ordinal)))
                {
                    await using var update = session.CreateCommand();
                    update.Transaction = transaction;
                    update.CommandText = locatorEndpoint is null
                        ? "UPDATE overviewdb_servers SET endpoint = @endpoint WHERE server_id = @id"
                        : """
                          UPDATE overviewdb_servers
                          SET endpoint = @endpoint, locator_endpoint = @locator_endpoint
                          WHERE server_id = @id
                          """;
                    update.Parameters.AddWithValue("@endpoint", endpoint);
                    update.Parameters.AddWithValue("@id", LocalServerId);
                    if (locatorEndpoint is not null)
                    {
                        update.Parameters.AddWithValue("@locator_endpoint", locatorEndpoint);
                    }

                    await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    existing = new OverviewDbServerRecord(
                        LocalServerId,
                        endpoint,
                        locatorEndpoint ?? existing.LocatorEndpoint);
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return existing;
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not OverviewDbPlacementException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw Wrap(ex, "Server registration failed.");
            }
        }

        /// <inheritdoc />
        public async Task<OverviewDbServerRecord> GetServerAsync(
            int serverId,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            var server = await TryReadServerAsync(session, transaction: null, serverId, forUpdate: false, cancellationToken)
                .ConfigureAwait(false);
            return server ?? throw new OverviewDbPlacementException("OverviewDB server is not present in the placement catalogue.");
        }

        /// <inheritdoc />
        public async Task<OverviewDbPartitionRecord> GetPartitionAsync(
            ulong partitionId,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            return await ReadPartitionAsync(session, transaction: null, partitionId, forUpdate: false, cancellationToken)
                .ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async Task<OverviewDbNewsgroupRecord> GetNewsgroupAsync(
            ulong newsgroupId,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            return await ReadNewsgroupAsync(session, transaction: null, newsgroupId, forUpdate: false, cancellationToken)
                .ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async Task<OverviewDbNewsgroupRecord> GetNewsgroupByNameAsync(
            ReadOnlyMemory<byte> name,
            CancellationToken cancellationToken = default)
        {
            if (name.IsEmpty)
            {
                throw new OverviewDbPlacementException("Newsgroup name is empty.");
            }

            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                SELECT newsgroup_id, name, tail_partition_id, next_unallocated, allocation_exhausted, grant_size
                FROM overviewdb_newsgroups
                WHERE name = @name
                """;
            command.Parameters.Add("@name", MySqlDbType.VarBinary).Value = name.ToArray();
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new OverviewDbPlacementException("Newsgroup is not present in the placement catalogue.");
            }

            var record = ReadNewsgroup(reader);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new OverviewDbPlacementException("Duplicate newsgroup catalogue rows. Writes fail closed.");
            }

            return record;
        }

        /// <inheritdoc />
        public async Task<OverviewDbPartitionRecord> CreateNewsgroupWithTailAsync(
            ulong newsgroupId,
            ReadOnlyMemory<byte> name,
            ulong partitionId,
            ulong grantSize,
            CancellationToken cancellationToken = default)
        {
            if (newsgroupId == 0 || partitionId == 0 || grantSize == 0 || name.IsEmpty)
            {
                throw new OverviewDbPlacementException("Newsgroup identity, partition identity, name, and grant size are required.");
            }

            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var transaction = await session.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                await using (var insertGroup = session.CreateCommand())
                {
                    insertGroup.Transaction = transaction;
                    insertGroup.CommandText =
                        """
                        INSERT INTO overviewdb_newsgroups
                          (newsgroup_id, name, tail_partition_id, next_unallocated, allocation_exhausted, grant_size)
                        VALUES
                          (@newsgroup_id, @name, NULL, 1, 0, @grant_size)
                        """;
                    OverviewDbUnsigned64.Add(insertGroup, "@newsgroup_id", newsgroupId);
                    insertGroup.Parameters.Add("@name", MySqlDbType.VarBinary).Value = name.ToArray();
                    OverviewDbUnsigned64.Add(insertGroup, "@grant_size", grantSize);
                    await insertGroup.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                await using (var insertPartition = session.CreateCommand())
                {
                    insertPartition.Transaction = transaction;
                    insertPartition.CommandText =
                        """
                        INSERT INTO overviewdb_partitions
                          (partition_id, newsgroup_id, server_id, generation, state, drain_state, range_low, range_high,
                           grant_id, grant_low, grant_high, next_article_number)
                        VALUES
                          (@partition_id, @newsgroup_id, @server_id, 1, 'Open', 'None', 1, NULL, NULL, NULL, NULL, 1)
                        """;
                    OverviewDbUnsigned64.Add(insertPartition, "@partition_id", partitionId);
                    OverviewDbUnsigned64.Add(insertPartition, "@newsgroup_id", newsgroupId);
                    insertPartition.Parameters.AddWithValue("@server_id", LocalServerId);
                    await insertPartition.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                await using (var setTail = session.CreateCommand())
                {
                    setTail.Transaction = transaction;
                    setTail.CommandText =
                        "UPDATE overviewdb_newsgroups SET tail_partition_id = @partition_id WHERE newsgroup_id = @newsgroup_id";
                    OverviewDbUnsigned64.Add(setTail, "@partition_id", partitionId);
                    OverviewDbUnsigned64.Add(setTail, "@newsgroup_id", newsgroupId);
                    await setTail.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not OverviewDbPlacementException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw Wrap(ex, "Newsgroup and tail creation failed.");
            }

            return await GetPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async Task<OverviewDbPartitionRecord> EnsureLocalOwnerAsync(
            ulong partitionId,
            CancellationToken cancellationToken = default)
        {
            var partition = await GetPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
            ValidateReadableOwner(partition, LocalServerId);
            return partition;
        }

        /// <inheritdoc />
        public async Task<IOverviewDbAppendFence> AcquireAppendFenceAsync(
            ulong partitionId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default)
        {
            var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                await AcquireNamedFenceAsync(session, partitionId, cancellationToken).ConfigureAwait(false);
                var partition = await ReadPartitionAsync(session, transaction: null, partitionId, forUpdate: false, cancellationToken)
                    .ConfigureAwait(false);
                ValidateWritableOwner(partition, LocalServerId, expectedGeneration);
                if (partition.DrainState == OverviewDbDrainState.Complete)
                {
                    throw new OverviewDbPlacementException(
                        "Sealed partition drain is complete. Further ingest is rejected.");
                }

                return new MySqlAppendFence(session, partition.PartitionId, partition.Generation, partition.ServerId);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await TryReleaseNamedFenceAsync(session, partitionId).ConfigureAwait(false);
                await session.DisposeAsync().ConfigureAwait(false);
                throw ex as OverviewDbPlacementException ?? Wrap(ex, "Append fence acquisition failed. Writes fail closed.");
            }
        }

        /// <inheritdoc />
        public async Task<OverviewDbGrantRecord> EnsureGrantAsync(
            ulong newsgroupId,
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var transaction = await session.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                var partition = await ReadPartitionAsync(session, transaction, partitionId, forUpdate: true, cancellationToken)
                    .ConfigureAwait(false);
                ValidateWritableOwner(partition, LocalServerId, generation);
                if (partition.NewsgroupId != newsgroupId)
                {
                    throw new OverviewDbPlacementException("Grant request partition does not belong to the requested newsgroup.");
                }

                var remainingGrant = partition.GrantId is { } currentGrantId
                    && partition.GrantLow is { } grantLow
                    && partition.GrantHigh is { } grantHigh
                    && partition.NextArticleNumber >= grantLow
                    && partition.NextArticleNumber <= grantHigh;
                if (partition.State == OverviewDbPartitionState.Sealed)
                {
                    if (!remainingGrant)
                    {
                        throw new OverviewDbPlacementException(
                            "Sealed partition cannot receive a new article-number grant. Drain uses only the remaining grant.");
                    }

                    var sealedGrant = await ReadGrantAsync(session, transaction, partition.GrantId!.Value, cancellationToken)
                        .ConfigureAwait(false);
                    if (sealedGrant.PartitionId != partitionId)
                    {
                        throw new OverviewDbPlacementException("Current grant does not belong to the sealed partition.");
                    }

                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return sealedGrant;
                }

                if (partition.State != OverviewDbPartitionState.Open)
                {
                    throw new OverviewDbPlacementException("Partition is not the writable tail.");
                }

                var newsgroup = await ReadNewsgroupAsync(session, transaction, newsgroupId, forUpdate: true, cancellationToken)
                    .ConfigureAwait(false);
                if (newsgroup.TailPartitionId != partitionId)
                {
                    throw new OverviewDbPlacementException("Only the current writable tail may receive an article-number grant.");
                }

                if (remainingGrant)
                {
                    var current = await ReadGrantAsync(session, transaction, partition.GrantId!.Value, cancellationToken)
                        .ConfigureAwait(false);
                    if (current.PartitionId != partitionId || current.Generation != generation)
                    {
                        throw new OverviewDbPlacementException("Current grant generation does not match the live owner.");
                    }

                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return current;
                }

                OverviewDbUnsigned64.ComputeGrantRange(
                    newsgroup.NextUnallocated,
                    newsgroup.GrantSize,
                    newsgroup.AllocationExhausted,
                    out var nextLow,
                    out var nextHigh,
                    out var nextAfter,
                    out var exhaustedAfter);

                ulong grantId;
                await using (var insert = session.CreateCommand())
                {
                    insert.Transaction = transaction;
                    insert.CommandText =
                        """
                        INSERT INTO overviewdb_grants
                          (newsgroup_id, partition_id, generation, grant_low, grant_high, issued_utc)
                        VALUES
                          (@newsgroup_id, @partition_id, @generation, @grant_low, @grant_high, UTC_TIMESTAMP(3))
                        """;
                    OverviewDbUnsigned64.Add(insert, "@newsgroup_id", newsgroupId);
                    OverviewDbUnsigned64.Add(insert, "@partition_id", partitionId);
                    OverviewDbUnsigned64.Add(insert, "@generation", generation);
                    OverviewDbUnsigned64.Add(insert, "@grant_low", nextLow);
                    OverviewDbUnsigned64.Add(insert, "@grant_high", nextHigh);
                    await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                await using (var identity = session.CreateCommand())
                {
                    identity.Transaction = transaction;
                    identity.CommandText = "SELECT LAST_INSERT_ID()";
                    var inserted = await identity.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                    grantId = OverviewDbUnsigned64.FromProviderValue(inserted, "grant_id");
                }

                await using (var updateGroup = session.CreateCommand())
                {
                    updateGroup.Transaction = transaction;
                    updateGroup.CommandText =
                        """
                        UPDATE overviewdb_newsgroups
                        SET next_unallocated = @next_unallocated,
                            allocation_exhausted = @exhausted
                        WHERE newsgroup_id = @newsgroup_id
                        """;
                    OverviewDbUnsigned64.Add(updateGroup, "@next_unallocated", nextAfter);
                    updateGroup.Parameters.AddWithValue("@exhausted", exhaustedAfter ? 1 : 0);
                    OverviewDbUnsigned64.Add(updateGroup, "@newsgroup_id", newsgroupId);
                    await updateGroup.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                await using (var updatePartition = session.CreateCommand())
                {
                    updatePartition.Transaction = transaction;
                    updatePartition.CommandText =
                        """
                        UPDATE overviewdb_partitions
                        SET grant_id = @grant_id,
                            grant_low = @grant_low,
                            grant_high = @grant_high,
                            next_article_number = @next_article_number
                        WHERE partition_id = @partition_id
                          AND generation = @generation
                          AND server_id = @server_id
                        """;
                    OverviewDbUnsigned64.Add(updatePartition, "@grant_id", grantId);
                    OverviewDbUnsigned64.Add(updatePartition, "@grant_low", nextLow);
                    OverviewDbUnsigned64.Add(updatePartition, "@grant_high", nextHigh);
                    OverviewDbUnsigned64.Add(updatePartition, "@next_article_number", nextLow);
                    OverviewDbUnsigned64.Add(updatePartition, "@partition_id", partitionId);
                    OverviewDbUnsigned64.Add(updatePartition, "@generation", generation);
                    updatePartition.Parameters.AddWithValue("@server_id", LocalServerId);
                    var affected = await updatePartition.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    if (affected != 1)
                    {
                        throw new OverviewDbPlacementException("Grant update lost the ownership race. Writes fail closed.");
                    }
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return new OverviewDbGrantRecord(grantId, newsgroupId, partitionId, generation, nextLow, nextHigh);
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not OverviewDbPlacementException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw Wrap(ex, "Article-number grant failed. Allocation fails closed.");
            }
        }

        /// <inheritdoc />
        public async Task PersistNextArticleNumberAsync(
            ulong partitionId,
            ulong generation,
            ulong nextArticleNumber,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                UPDATE overviewdb_partitions
                SET next_article_number = @next_article_number
                WHERE partition_id = @partition_id
                  AND generation = @generation
                  AND server_id = @server_id
                  AND grant_low IS NOT NULL
                  AND grant_high IS NOT NULL
                  AND (
                    (@next_article_number = 0 AND grant_high = 18446744073709551615)
                    OR (
                      @next_article_number >= grant_low
                      AND (
                        @next_article_number <= grant_high
                        OR (grant_high < 18446744073709551615 AND @next_article_number = grant_high + 1)
                      )
                    )
                  )
                """;
            OverviewDbUnsigned64.Add(command, "@next_article_number", nextArticleNumber);
            OverviewDbUnsigned64.Add(command, "@partition_id", partitionId);
            OverviewDbUnsigned64.Add(command, "@generation", generation);
            command.Parameters.AddWithValue("@server_id", LocalServerId);
            int affected;
            try
            {
                affected = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw Wrap(ex, "Grant consumption persist failed.");
            }

            if (affected != 1)
            {
                throw new OverviewDbPlacementException("Grant consumption was rejected. Allocation fails closed.");
            }
        }

        /// <inheritdoc />
        public async Task<OverviewDbPartitionRecord> TransitionOwnershipAsync(
            ulong partitionId,
            ulong expectedGeneration,
            int newServerId,
            OverviewDbPartitionState newState,
            CancellationToken cancellationToken = default)
        {
            if (newServerId is < 1 or > 255)
            {
                throw new OverviewDbPlacementException("Destination ServerId must be 1 through 255.");
            }

            if (expectedGeneration == ulong.MaxValue)
            {
                throw new OverviewDbPlacementException("Generation overflow. Ownership transition fails closed.");
            }

            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await AcquireNamedFenceAsync(session, partitionId, cancellationToken).ConfigureAwait(false);
            await using var transaction = await session.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                var partition = await ReadPartitionAsync(session, transaction, partitionId, forUpdate: true, cancellationToken)
                    .ConfigureAwait(false);
                if (partition.Generation != expectedGeneration)
                {
                    throw new OverviewDbPlacementException("Ownership transition observed a stale generation.");
                }

                if (partition.State == OverviewDbPartitionState.Sealed
                    && newState == OverviewDbPartitionState.Open)
                {
                    throw new OverviewDbPlacementException(
                        "A sealed partition cannot be reopened for ingest.");
                }

                if (newState == OverviewDbPartitionState.Sealed
                    && partition.State != OverviewDbPartitionState.Open)
                {
                    throw new OverviewDbPlacementException("Only an Open partition may be sealed.");
                }

                var drainState = newState == OverviewDbPartitionState.Sealed
                    ? OverviewDbDrainState.Draining
                    : partition.DrainState;
                if (newState == OverviewDbPartitionState.Open)
                {
                    drainState = OverviewDbDrainState.None;
                }

                await using var update = session.CreateCommand();
                update.Transaction = transaction;
                update.CommandText =
                    """
                    UPDATE overviewdb_partitions
                    SET generation = @new_generation,
                        server_id = @server_id,
                        state = @state,
                        drain_state = @drain_state
                    WHERE partition_id = @partition_id
                      AND generation = @expected_generation
                    """;
                OverviewDbUnsigned64.Add(update, "@new_generation", expectedGeneration + 1UL);
                update.Parameters.AddWithValue("@server_id", newServerId);
                update.Parameters.AddWithValue("@state", OverviewDbPartitionStateNames.ToCatalogueName(newState));
                update.Parameters.AddWithValue("@drain_state", OverviewDbDrainStateNames.ToCatalogueName(drainState));
                OverviewDbUnsigned64.Add(update, "@partition_id", partitionId);
                OverviewDbUnsigned64.Add(update, "@expected_generation", expectedGeneration);
                var affected = await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                if (affected != 1)
                {
                    throw new OverviewDbPlacementException("Ownership transition lost the generation race.");
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OverviewDbPlacementException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw Wrap(ex, "Ownership transition failed.");
            }
            finally
            {
                await TryReleaseNamedFenceAsync(session, partitionId).ConfigureAwait(false);
            }

            return await GetPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async Task<ulong> AssignProducerSequenceAsync(
            ulong partitionId,
            ulong producerId,
            ulong producerSeq,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            if (partitionId == 0 || producerId == 0 || producerSeq == 0 || generation == 0)
            {
                throw new OverviewDbPlacementException("Producer sequence assignment requires non-zero identity values.");
            }

            var confirmed = await TryConfirmAssignedSequenceAsync(partitionId, producerId, producerSeq, cancellationToken)
                .ConfigureAwait(false);
            if (confirmed is { } alreadyAssigned)
            {
                return alreadyAssigned;
            }

            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await AcquireNamedFenceAsync(session, partitionId, cancellationToken).ConfigureAwait(false);
            await using var transaction = await session.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                var partition = await ReadPartitionAsync(session, transaction, partitionId, forUpdate: true, cancellationToken)
                    .ConfigureAwait(false);
                if (partition.ServerId != LocalServerId)
                {
                    throw new OverviewDbPlacementException("Local server is not the recorded partition owner.");
                }

                var lastAssigned = await TryReadProducerStreamAsync(
                        session,
                        transaction,
                        partitionId,
                        producerId,
                        forUpdate: true,
                        cancellationToken)
                    .ConfigureAwait(false);

                if (lastAssigned is { } assigned && producerSeq <= assigned)
                {
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return assigned;
                }

                if (partition.State != OverviewDbPartitionState.Open
                    || partition.DrainState != OverviewDbDrainState.None)
                {
                    throw new OverviewDbPlacementException(
                        "A new producer sequence cannot be assigned after the partition is sealed.");
                }

                if (partition.Generation != generation)
                {
                    throw new OverviewDbPlacementException("Producer sequence assignment observed a stale generation.");
                }

                var expected = lastAssigned is { } current ? current + 1UL : 1UL;
                if (producerSeq != expected)
                {
                    throw new OverviewDbPlacementException(
                        "Producer sequence assignment is not the next sequence on this stream.");
                }

                if (lastAssigned is null)
                {
                    await using var insert = session.CreateCommand();
                    insert.Transaction = transaction;
                    insert.CommandText =
                        """
                        INSERT INTO overviewdb_producer_streams (partition_id, producer_id, last_assigned_seq)
                        VALUES (@partition_id, @producer_id, @last_assigned_seq)
                        """;
                    OverviewDbUnsigned64.Add(insert, "@partition_id", partitionId);
                    OverviewDbUnsigned64.Add(insert, "@producer_id", producerId);
                    OverviewDbUnsigned64.Add(insert, "@last_assigned_seq", producerSeq);
                    await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await using var update = session.CreateCommand();
                    update.Transaction = transaction;
                    update.CommandText =
                        """
                        UPDATE overviewdb_producer_streams
                        SET last_assigned_seq = @last_assigned_seq
                        WHERE partition_id = @partition_id
                          AND producer_id = @producer_id
                          AND last_assigned_seq = @expected_seq
                        """;
                    OverviewDbUnsigned64.Add(update, "@last_assigned_seq", producerSeq);
                    OverviewDbUnsigned64.Add(update, "@partition_id", partitionId);
                    OverviewDbUnsigned64.Add(update, "@producer_id", producerId);
                    OverviewDbUnsigned64.Add(update, "@expected_seq", lastAssigned.Value);
                    var affected = await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    if (affected != 1)
                    {
                        throw new OverviewDbPlacementException("Producer sequence assignment lost the stream race.");
                    }
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return producerSeq;
            }
            catch (OverviewDbPlacementException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw Wrap(ex, "Producer sequence assignment failed. Writes fail closed.");
            }
            finally
            {
                await TryReleaseNamedFenceAsync(session, partitionId).ConfigureAwait(false);
            }
        }

        /// <inheritdoc />
        public async Task<ulong> AssignProducerSequenceRangeAsync(
            ulong partitionId,
            ulong producerId,
            ulong firstProducerSeq,
            ulong lastProducerSeq,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            if (partitionId == 0 || producerId == 0 || firstProducerSeq == 0 || lastProducerSeq < firstProducerSeq || generation == 0)
            {
                throw new OverviewDbPlacementException("Producer sequence range assignment requires a contiguous non-zero range.");
            }

            if (firstProducerSeq == lastProducerSeq)
            {
                return await AssignProducerSequenceAsync(partitionId, producerId, firstProducerSeq, generation, cancellationToken)
                    .ConfigureAwait(false);
            }

            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await AcquireNamedFenceAsync(session, partitionId, cancellationToken).ConfigureAwait(false);
            await using var transaction = await session.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                var partition = await ReadPartitionAsync(session, transaction, partitionId, forUpdate: true, cancellationToken)
                    .ConfigureAwait(false);
                if (partition.ServerId != LocalServerId)
                {
                    throw new OverviewDbPlacementException("Local server is not the recorded partition owner.");
                }

                var lastAssigned = await TryReadProducerStreamAsync(
                        session,
                        transaction,
                        partitionId,
                        producerId,
                        forUpdate: true,
                        cancellationToken)
                    .ConfigureAwait(false);

                if (lastAssigned is { } assigned && lastProducerSeq <= assigned)
                {
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return assigned;
                }

                if (partition.State != OverviewDbPartitionState.Open
                    || partition.DrainState != OverviewDbDrainState.None)
                {
                    throw new OverviewDbPlacementException(
                        "A new producer sequence cannot be assigned after the partition is sealed.");
                }

                if (partition.Generation != generation)
                {
                    throw new OverviewDbPlacementException("Producer sequence assignment observed a stale generation.");
                }

                var expectedFirst = lastAssigned is { } current ? current + 1UL : 1UL;
                if (firstProducerSeq != expectedFirst)
                {
                    throw new OverviewDbPlacementException(
                        "Producer sequence assignment is not the next sequence on this stream.");
                }

                if (lastAssigned is { } existing && firstProducerSeq <= existing)
                {
                    throw new OverviewDbPlacementException(
                        "Producer sequence range overlaps an already assigned sequence.");
                }

                if (lastAssigned is null)
                {
                    await using var insert = session.CreateCommand();
                    insert.Transaction = transaction;
                    insert.CommandText =
                        """
                        INSERT INTO overviewdb_producer_streams (partition_id, producer_id, last_assigned_seq)
                        VALUES (@partition_id, @producer_id, @last_assigned_seq)
                        """;
                    OverviewDbUnsigned64.Add(insert, "@partition_id", partitionId);
                    OverviewDbUnsigned64.Add(insert, "@producer_id", producerId);
                    OverviewDbUnsigned64.Add(insert, "@last_assigned_seq", lastProducerSeq);
                    await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }
                else
                {
                    await using var update = session.CreateCommand();
                    update.Transaction = transaction;
                    update.CommandText =
                        """
                        UPDATE overviewdb_producer_streams
                        SET last_assigned_seq = @last_assigned_seq
                        WHERE partition_id = @partition_id
                          AND producer_id = @producer_id
                          AND last_assigned_seq = @expected_seq
                        """;
                    OverviewDbUnsigned64.Add(update, "@last_assigned_seq", lastProducerSeq);
                    OverviewDbUnsigned64.Add(update, "@partition_id", partitionId);
                    OverviewDbUnsigned64.Add(update, "@producer_id", producerId);
                    OverviewDbUnsigned64.Add(update, "@expected_seq", lastAssigned.Value);
                    var affected = await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    if (affected != 1)
                    {
                        throw new OverviewDbPlacementException("Producer sequence assignment lost the stream race.");
                    }
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return lastProducerSeq;
            }
            catch (OverviewDbPlacementException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw Wrap(ex, "Producer sequence assignment failed. Writes fail closed.");
            }
            finally
            {
                await TryReleaseNamedFenceAsync(session, partitionId).ConfigureAwait(false);
            }
        }

        /// <summary>
        /// Confirms an already assigned sequence from a live primary read without taking the append fence.
        /// </summary>
        /// <remarks>
        /// This path cannot assign a new sequence. A miss falls through to the fenced assignment path.
        /// Catalogue unreadability still fails closed.
        /// </remarks>
        private async Task<ulong?> TryConfirmAssignedSequenceAsync(
            ulong partitionId,
            ulong producerId,
            ulong producerSeq,
            CancellationToken cancellationToken)
        {
            var partition = await GetPartitionAsync(partitionId, cancellationToken).ConfigureAwait(false);
            if (partition.ServerId != LocalServerId)
            {
                throw new OverviewDbPlacementException("Local server is not the recorded partition owner.");
            }

            var streams = await GetProducerStreamsAsync(partitionId, cancellationToken).ConfigureAwait(false);
            for (var i = 0; i < streams.Length; i++)
            {
                if (streams[i].ProducerId == producerId && producerSeq <= streams[i].LastAssignedSeq)
                {
                    return streams[i].LastAssignedSeq;
                }
            }

            return null;
        }

        /// <inheritdoc />
        public async Task<OverviewDbProducerStreamRecord[]> GetProducerStreamsAsync(
            ulong partitionId,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                SELECT partition_id, producer_id, last_assigned_seq
                FROM overviewdb_producer_streams
                WHERE partition_id = @partition_id
                ORDER BY producer_id
                """;
            OverviewDbUnsigned64.Add(command, "@partition_id", partitionId);
            var streams = new List<OverviewDbProducerStreamRecord>();
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                streams.Add(new OverviewDbProducerStreamRecord(
                    OverviewDbUnsigned64.ReadRequired(reader, 0, "partition_id"),
                    OverviewDbUnsigned64.ReadRequired(reader, 1, "producer_id"),
                    OverviewDbUnsigned64.ReadRequired(reader, 2, "last_assigned_seq")));
            }

            return [.. streams];
        }

        /// <inheritdoc />
        public async Task<OverviewDbPartitionRecord> TryCompleteDrainAsync(
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await AcquireNamedFenceAsync(session, partitionId, cancellationToken).ConfigureAwait(false);
            try
            {
                return await MarkDrainCompleteUnlockedAsync(session, partitionId, generation, cancellationToken)
                    .ConfigureAwait(false);
            }
            finally
            {
                await TryReleaseNamedFenceAsync(session, partitionId).ConfigureAwait(false);
            }
        }

        /// <inheritdoc />
        public Task<OverviewDbPartitionRecord> MarkDrainCompleteAsync(
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken = default) =>
            MarkDrainCompleteCoreAsync(partitionId, generation, cancellationToken);

        private async Task<OverviewDbPartitionRecord> MarkDrainCompleteCoreAsync(
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            return await MarkDrainCompleteUnlockedAsync(session, partitionId, generation, cancellationToken)
                .ConfigureAwait(false);
        }

        private async Task<OverviewDbPartitionRecord> MarkDrainCompleteUnlockedAsync(
            INntpDbSession session,
            ulong partitionId,
            ulong generation,
            CancellationToken cancellationToken)
        {
            var partition = await ReadPartitionAsync(session, transaction: null, partitionId, forUpdate: false, cancellationToken)
                .ConfigureAwait(false);
            if (partition.ServerId != LocalServerId || partition.Generation != generation)
            {
                throw new OverviewDbPlacementException("Drain completion observed a stale owner or generation.");
            }

            if (partition.State != OverviewDbPartitionState.Sealed)
            {
                throw new OverviewDbPlacementException("Drain completion requires a sealed partition.");
            }

            if (partition.DrainState == OverviewDbDrainState.Complete)
            {
                return partition;
            }

            if (partition.DrainState != OverviewDbDrainState.Draining)
            {
                throw new OverviewDbPlacementException("Drain completion requires a draining sealed partition.");
            }

            await using var update = session.CreateCommand();
            update.CommandText =
                """
                UPDATE overviewdb_partitions
                SET drain_state = 'Complete'
                WHERE partition_id = @partition_id
                  AND generation = @generation
                  AND server_id = @server_id
                  AND state = 'Sealed'
                  AND drain_state = 'Draining'
                """;
            OverviewDbUnsigned64.Add(update, "@partition_id", partitionId);
            OverviewDbUnsigned64.Add(update, "@generation", generation);
            update.Parameters.AddWithValue("@server_id", LocalServerId);
            int affected;
            try
            {
                affected = await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw Wrap(ex, "Drain completion failed. Writes fail closed.");
            }

            if (affected != 1)
            {
                throw new OverviewDbPlacementException("Drain completion lost the generation race.");
            }

            return await ReadPartitionAsync(session, transaction: null, partitionId, forUpdate: false, cancellationToken)
                .ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async Task<OverviewDbPartitionRecord?> TryGetReplacementTailAsync(
            ulong previousPartitionId,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            var replacementId = await TryReadSuccessorAsync(session, transaction: null, previousPartitionId, cancellationToken)
                .ConfigureAwait(false);
            if (replacementId is null)
            {
                return null;
            }

            return await ReadPartitionAsync(session, transaction: null, replacementId.Value, forUpdate: false, cancellationToken)
                .ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async Task<OverviewDbPartitionRecord> BeginReplacementTailAsync(
            ulong newsgroupId,
            ulong previousPartitionId,
            int ownerServerId,
            CancellationToken cancellationToken = default)
        {
            if (newsgroupId == 0 || previousPartitionId == 0)
            {
                throw new OverviewDbPlacementException("Replacement publication requires non-zero newsgroup and predecessor identities.");
            }

            if (ownerServerId is < 1 or > 255)
            {
                throw new OverviewDbPlacementException("Replacement owner ServerId must be 1 through 255.");
            }

            if (ownerServerId != LocalServerId)
            {
                throw new OverviewDbPlacementException("Replacement publication must run on the intended owner.");
            }

            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await AcquireNamedFenceAsync(session, previousPartitionId, cancellationToken).ConfigureAwait(false);
            await using var transaction = await session.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                var previous = await ReadPartitionAsync(session, transaction, previousPartitionId, forUpdate: true, cancellationToken)
                    .ConfigureAwait(false);
                var newsgroup = await ReadNewsgroupAsync(session, transaction, newsgroupId, forUpdate: true, cancellationToken)
                    .ConfigureAwait(false);
                var existing = await TryReadSuccessorAsync(session, transaction, previousPartitionId, cancellationToken)
                    .ConfigureAwait(false);
                if (existing is { } existingId)
                {
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return await ReadPartitionAsync(session, transaction: null, existingId, forUpdate: false, cancellationToken)
                        .ConfigureAwait(false);
                }

                if (previous.NewsgroupId != newsgroupId || newsgroup.TailPartitionId != previousPartitionId)
                {
                    throw new OverviewDbPlacementException("Replacement publication requires the current sealed tail.");
                }

                if (previous.State != OverviewDbPartitionState.Sealed
                    || previous.DrainState != OverviewDbDrainState.Complete)
                {
                    throw new OverviewDbPlacementException(
                        "A replacement tail cannot be published until the previous tail is sealed and drain is complete.");
                }

                if (newsgroup.AllocationExhausted || newsgroup.NextUnallocated == 0)
                {
                    throw new OverviewDbPlacementException("Article-number allocation is exhausted.");
                }

                var owner = await TryReadServerAsync(session, transaction, ownerServerId, forUpdate: true, cancellationToken)
                    .ConfigureAwait(false);
                if (owner is null)
                {
                    throw new OverviewDbPlacementException("OverviewDB server is not present in the placement catalogue.");
                }

                if (!VectorNNTPD.Common.Articles.OverviewDb.OverviewMembershipEndpoint.TryParse(owner.Endpoint, out _, out _))
                {
                    throw new OverviewDbPlacementException("Replacement owner endpoint is not a valid host:port membership endpoint.");
                }

                var replacementId = await AllocatePartitionIdAsync(session, transaction, cancellationToken).ConfigureAwait(false);
                await using (var insertPartition = session.CreateCommand())
                {
                    insertPartition.Transaction = transaction;
                    insertPartition.CommandText =
                        """
                        INSERT INTO overviewdb_partitions
                          (partition_id, newsgroup_id, server_id, generation, state, drain_state, range_low, range_high,
                           grant_id, grant_low, grant_high, next_article_number)
                        VALUES
                          (@partition_id, @newsgroup_id, @server_id, 1, 'Creating', 'None', NULL, NULL, NULL, NULL, NULL, 1)
                        """;
                    OverviewDbUnsigned64.Add(insertPartition, "@partition_id", replacementId);
                    OverviewDbUnsigned64.Add(insertPartition, "@newsgroup_id", newsgroupId);
                    insertPartition.Parameters.AddWithValue("@server_id", ownerServerId);
                    await insertPartition.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                await using (var insertSuccessor = session.CreateCommand())
                {
                    insertSuccessor.Transaction = transaction;
                    insertSuccessor.CommandText =
                        """
                        INSERT INTO overviewdb_tail_successors
                          (previous_partition_id, replacement_partition_id, newsgroup_id, owner_server_id, published_utc)
                        VALUES
                          (@previous_partition_id, @replacement_partition_id, @newsgroup_id, @owner_server_id, NULL)
                        """;
                    OverviewDbUnsigned64.Add(insertSuccessor, "@previous_partition_id", previousPartitionId);
                    OverviewDbUnsigned64.Add(insertSuccessor, "@replacement_partition_id", replacementId);
                    OverviewDbUnsigned64.Add(insertSuccessor, "@newsgroup_id", newsgroupId);
                    insertSuccessor.Parameters.AddWithValue("@owner_server_id", ownerServerId);
                    await insertSuccessor.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return await ReadPartitionAsync(session, transaction: null, replacementId, forUpdate: false, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OverviewDbPlacementException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw Wrap(ex, "Replacement tail creation failed. Writes fail closed.");
            }
            finally
            {
                await TryReleaseNamedFenceAsync(session, previousPartitionId).ConfigureAwait(false);
            }
        }

        /// <inheritdoc />
        public async Task<OverviewDbPartitionRecord> CompleteReplacementTailAsync(
            ulong previousPartitionId,
            CancellationToken cancellationToken = default)
        {
            var known = await TryGetReplacementTailAsync(previousPartitionId, cancellationToken).ConfigureAwait(false)
                ?? throw new OverviewDbPlacementException("Replacement tail identity is not recorded.");
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await AcquireNamedFenceAsync(session, previousPartitionId, cancellationToken).ConfigureAwait(false);
            await AcquireNamedFenceAsync(session, known.PartitionId, cancellationToken).ConfigureAwait(false);
            await using var transaction = await session.BeginTransactionAsync(IsolationLevel.RepeatableRead, cancellationToken)
                .ConfigureAwait(false);
            try
            {
                var previous = await ReadPartitionAsync(session, transaction, previousPartitionId, forUpdate: true, cancellationToken)
                    .ConfigureAwait(false);
                var replacement = await ReadPartitionAsync(session, transaction, known.PartitionId, forUpdate: true, cancellationToken)
                    .ConfigureAwait(false);
                var newsgroup = await ReadNewsgroupAsync(session, transaction, previous.NewsgroupId, forUpdate: true, cancellationToken)
                    .ConfigureAwait(false);
                if (replacement.State == OverviewDbPartitionState.Open
                    && newsgroup.TailPartitionId == replacement.PartitionId)
                {
                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return replacement;
                }

                if (previous.State != OverviewDbPartitionState.Sealed
                    || previous.DrainState != OverviewDbDrainState.Complete)
                {
                    throw new OverviewDbPlacementException(
                        "A replacement tail cannot be published until the previous tail is sealed and drain is complete.");
                }

                if (replacement.ServerId != LocalServerId || replacement.State != OverviewDbPartitionState.Creating)
                {
                    throw new OverviewDbPlacementException("Replacement partition is not creating on this owner.");
                }

                if (newsgroup.TailPartitionId != previousPartitionId)
                {
                    throw new OverviewDbPlacementException("Replacement publication requires the current sealed tail.");
                }

                var grant = await IssueGrantAsync(
                        session,
                        transaction,
                        newsgroup,
                        replacement,
                        cancellationToken)
                    .ConfigureAwait(false);
                await using (var open = session.CreateCommand())
                {
                    open.Transaction = transaction;
                    open.CommandText =
                        """
                        UPDATE overviewdb_partitions
                        SET state = 'Open',
                            drain_state = 'None',
                            range_low = @range_low,
                            grant_id = @grant_id,
                            grant_low = @grant_low,
                            grant_high = @grant_high,
                            next_article_number = @next_article_number
                        WHERE partition_id = @partition_id
                          AND state = 'Creating'
                          AND server_id = @server_id
                        """;
                    OverviewDbUnsigned64.Add(open, "@range_low", grant.GrantLow);
                    OverviewDbUnsigned64.Add(open, "@grant_id", grant.GrantId);
                    OverviewDbUnsigned64.Add(open, "@grant_low", grant.GrantLow);
                    OverviewDbUnsigned64.Add(open, "@grant_high", grant.GrantHigh);
                    OverviewDbUnsigned64.Add(open, "@next_article_number", grant.GrantLow);
                    OverviewDbUnsigned64.Add(open, "@partition_id", replacement.PartitionId);
                    open.Parameters.AddWithValue("@server_id", LocalServerId);
                    var opened = await open.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    if (opened != 1)
                    {
                        throw new OverviewDbPlacementException("Replacement partition could not be opened.");
                    }
                }

                await using (var setTail = session.CreateCommand())
                {
                    setTail.Transaction = transaction;
                    setTail.CommandText =
                        """
                        UPDATE overviewdb_newsgroups
                        SET tail_partition_id = @replacement_partition_id
                        WHERE newsgroup_id = @newsgroup_id
                          AND tail_partition_id = @previous_partition_id
                        """;
                    OverviewDbUnsigned64.Add(setTail, "@replacement_partition_id", replacement.PartitionId);
                    OverviewDbUnsigned64.Add(setTail, "@newsgroup_id", previous.NewsgroupId);
                    OverviewDbUnsigned64.Add(setTail, "@previous_partition_id", previousPartitionId);
                    var updated = await setTail.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                    if (updated != 1)
                    {
                        throw new OverviewDbPlacementException("Replacement tail publication lost the tail race.");
                    }
                }

                await using (var published = session.CreateCommand())
                {
                    published.Transaction = transaction;
                    published.CommandText =
                        """
                        UPDATE overviewdb_tail_successors
                        SET published_utc = UTC_TIMESTAMP(3)
                        WHERE previous_partition_id = @previous_partition_id
                          AND replacement_partition_id = @replacement_partition_id
                        """;
                    OverviewDbUnsigned64.Add(published, "@previous_partition_id", previousPartitionId);
                    OverviewDbUnsigned64.Add(published, "@replacement_partition_id", replacement.PartitionId);
                    await published.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                return await ReadPartitionAsync(session, transaction: null, replacement.PartitionId, forUpdate: false, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OverviewDbPlacementException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                throw Wrap(ex, "Replacement tail publication failed. Writes fail closed.");
            }
            finally
            {
                await TryReleaseNamedFenceAsync(session, known.PartitionId).ConfigureAwait(false);
                await TryReleaseNamedFenceAsync(session, previousPartitionId).ConfigureAwait(false);
            }
        }

        private static string FenceName(ulong partitionId) =>
            "overviewdb:p:" + partitionId.ToString(System.Globalization.CultureInfo.InvariantCulture);

        private static async Task AcquireNamedFenceAsync(
            INntpDbSession session,
            ulong partitionId,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.CommandText = "SELECT GET_LOCK(@name, 50)";
            command.Parameters.AddWithValue("@name", FenceName(partitionId));
            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (result is null or DBNull || Convert.ToInt32(result, System.Globalization.CultureInfo.InvariantCulture) != 1)
            {
                throw new OverviewDbPlacementException("Partition write fence could not be acquired. Writes fail closed.");
            }
        }

        private static async Task TryReleaseNamedFenceAsync(INntpDbSession session, ulong partitionId)
        {
            try
            {
                await using var command = session.CreateCommand();
                command.CommandText = "SELECT RELEASE_LOCK(@name)";
                command.Parameters.AddWithValue("@name", FenceName(partitionId));
                await command.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        private async Task<INntpDbSession> OpenAsync(CancellationToken cancellationToken)
        {
            try
            {
                return await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new OverviewDbPlacementException("MySQL primary is unavailable. Writes fail closed.", ex);
            }
        }

        private static async Task<ulong?> TryReadSuccessorAsync(
            INntpDbSession session,
            MySqlTransaction? transaction,
            ulong previousPartitionId,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.Transaction = transaction;
            command.CommandText =
                """
                SELECT replacement_partition_id
                FROM overviewdb_tail_successors
                WHERE previous_partition_id = @previous_partition_id
                """;
            OverviewDbUnsigned64.Add(command, "@previous_partition_id", previousPartitionId);
            var value = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return value is null or DBNull ? null : OverviewDbUnsigned64.FromProviderValue(value, "replacement_partition_id");
        }

        private static async Task<ulong> AllocatePartitionIdAsync(
            INntpDbSession session,
            MySqlTransaction transaction,
            CancellationToken cancellationToken)
        {
            await using (var ensure = session.CreateCommand())
            {
                ensure.Transaction = transaction;
                ensure.CommandText =
                    """
                    INSERT INTO overviewdb_partition_allocator (allocator_id, next_partition_id)
                    SELECT 1, 1
                    WHERE NOT EXISTS (
                      SELECT 1 FROM overviewdb_partition_allocator WHERE allocator_id = 1
                    )
                    """;
                await ensure.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            ulong next;
            await using (var read = session.CreateCommand())
            {
                read.Transaction = transaction;
                read.CommandText =
                    """
                    SELECT next_partition_id
                    FROM overviewdb_partition_allocator
                    WHERE allocator_id = 1
                    FOR UPDATE
                    """;
                var value = await read.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                next = OverviewDbUnsigned64.FromProviderValue(value, "next_partition_id");
            }

            await using (var max = session.CreateCommand())
            {
                max.Transaction = transaction;
                max.CommandText = "SELECT CAST(COALESCE(MAX(partition_id), 0) AS UNSIGNED) FROM overviewdb_partitions";
                var value = await max.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                var highest = OverviewDbUnsigned64.FromProviderValue(value, "partition_id");
                if (highest >= next)
                {
                    if (highest == ulong.MaxValue)
                    {
                        throw new OverviewDbPlacementException("Partition identity allocation is exhausted.");
                    }

                    next = highest + 1UL;
                }
            }

            if (next == 0)
            {
                throw new OverviewDbPlacementException("Partition identity allocation is exhausted.");
            }

            var following = next == ulong.MaxValue ? next : next + 1UL;
            await using (var update = session.CreateCommand())
            {
                update.Transaction = transaction;
                update.CommandText =
                    """
                    UPDATE overviewdb_partition_allocator
                    SET next_partition_id = @next_partition_id
                    WHERE allocator_id = 1
                    """;
                OverviewDbUnsigned64.Add(update, "@next_partition_id", following);
                await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            return next;
        }

        private async Task<OverviewDbGrantRecord> IssueGrantAsync(
            INntpDbSession session,
            MySqlTransaction transaction,
            OverviewDbNewsgroupRecord newsgroup,
            OverviewDbPartitionRecord partition,
            CancellationToken cancellationToken)
        {
            OverviewDbUnsigned64.ComputeGrantRange(
                newsgroup.NextUnallocated,
                newsgroup.GrantSize,
                newsgroup.AllocationExhausted,
                out var nextLow,
                out var nextHigh,
                out var nextAfter,
                out var exhaustedAfter);

            ulong grantId;
            await using (var insert = session.CreateCommand())
            {
                insert.Transaction = transaction;
                insert.CommandText =
                    """
                    INSERT INTO overviewdb_grants
                      (newsgroup_id, partition_id, generation, grant_low, grant_high, issued_utc)
                    VALUES
                      (@newsgroup_id, @partition_id, @generation, @grant_low, @grant_high, UTC_TIMESTAMP(3))
                    """;
                OverviewDbUnsigned64.Add(insert, "@newsgroup_id", newsgroup.NewsgroupId);
                OverviewDbUnsigned64.Add(insert, "@partition_id", partition.PartitionId);
                OverviewDbUnsigned64.Add(insert, "@generation", partition.Generation);
                OverviewDbUnsigned64.Add(insert, "@grant_low", nextLow);
                OverviewDbUnsigned64.Add(insert, "@grant_high", nextHigh);
                await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await using (var identity = session.CreateCommand())
            {
                identity.Transaction = transaction;
                identity.CommandText = "SELECT LAST_INSERT_ID()";
                var inserted = await identity.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                grantId = OverviewDbUnsigned64.FromProviderValue(inserted, "grant_id");
            }

            await using (var updateGroup = session.CreateCommand())
            {
                updateGroup.Transaction = transaction;
                updateGroup.CommandText =
                    """
                    UPDATE overviewdb_newsgroups
                    SET next_unallocated = @next_unallocated,
                        allocation_exhausted = @exhausted
                    WHERE newsgroup_id = @newsgroup_id
                    """;
                OverviewDbUnsigned64.Add(updateGroup, "@next_unallocated", nextAfter);
                updateGroup.Parameters.AddWithValue("@exhausted", exhaustedAfter ? 1 : 0);
                OverviewDbUnsigned64.Add(updateGroup, "@newsgroup_id", newsgroup.NewsgroupId);
                await updateGroup.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            return new OverviewDbGrantRecord(
                grantId,
                newsgroup.NewsgroupId,
                partition.PartitionId,
                partition.Generation,
                nextLow,
                nextHigh);
        }

        private static async Task<OverviewDbServerRecord?> TryReadServerAsync(
            INntpDbSession session,
            MySqlTransaction? transaction,
            int serverId,
            bool forUpdate,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.Transaction = transaction;
            command.CommandText =
                "SELECT server_id, endpoint, locator_endpoint FROM overviewdb_servers WHERE server_id = @id"
                + (forUpdate ? " FOR UPDATE" : string.Empty);
            command.Parameters.AddWithValue("@id", serverId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                return null;
            }

            return new OverviewDbServerRecord(
                reader.GetInt32(0),
                reader.GetString(1),
                reader.IsDBNull(2) ? null : reader.GetString(2));
        }

        private static async Task<OverviewDbPartitionRecord> ReadPartitionAsync(
            INntpDbSession session,
            MySqlTransaction? transaction,
            ulong partitionId,
            bool forUpdate,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.Transaction = transaction;
            command.CommandText =
                """
                SELECT partition_id, newsgroup_id, server_id, generation, state, range_low, range_high,
                       grant_id, grant_low, grant_high, next_article_number, drain_state
                FROM overviewdb_partitions
                WHERE partition_id = @partition_id
                """
                + (forUpdate ? " FOR UPDATE" : string.Empty);
            OverviewDbUnsigned64.Add(command, "@partition_id", partitionId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new OverviewDbPlacementException("Partition is not present in the placement catalogue.");
            }

            var record = ReadPartition(reader);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new OverviewDbPlacementException("Duplicate partition catalogue rows. Writes fail closed.");
            }

            return record;
        }

        private static async Task<OverviewDbNewsgroupRecord> ReadNewsgroupAsync(
            INntpDbSession session,
            MySqlTransaction? transaction,
            ulong newsgroupId,
            bool forUpdate,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.Transaction = transaction;
            command.CommandText =
                """
                SELECT newsgroup_id, name, tail_partition_id, next_unallocated, allocation_exhausted, grant_size
                FROM overviewdb_newsgroups
                WHERE newsgroup_id = @newsgroup_id
                """
                + (forUpdate ? " FOR UPDATE" : string.Empty);
            OverviewDbUnsigned64.Add(command, "@newsgroup_id", newsgroupId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new OverviewDbPlacementException("Newsgroup is not present in the placement catalogue.");
            }

            var record = ReadNewsgroup(reader);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new OverviewDbPlacementException("Duplicate newsgroup catalogue rows. Writes fail closed.");
            }

            return record;
        }

        private static async Task<OverviewDbGrantRecord> ReadGrantAsync(
            INntpDbSession session,
            MySqlTransaction transaction,
            ulong grantId,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.Transaction = transaction;
            command.CommandText =
                """
                SELECT grant_id, newsgroup_id, partition_id, generation, grant_low, grant_high
                FROM overviewdb_grants
                WHERE grant_id = @grant_id
                """;
            OverviewDbUnsigned64.Add(command, "@grant_id", grantId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new OverviewDbPlacementException("Grant row is missing. Allocation fails closed.");
            }

            return new OverviewDbGrantRecord(
                OverviewDbUnsigned64.ReadRequired(reader, 0, "grant_id"),
                OverviewDbUnsigned64.ReadRequired(reader, 1, "newsgroup_id"),
                OverviewDbUnsigned64.ReadRequired(reader, 2, "partition_id"),
                OverviewDbUnsigned64.ReadRequired(reader, 3, "generation"),
                OverviewDbUnsigned64.ReadRequired(reader, 4, "grant_low"),
                OverviewDbUnsigned64.ReadRequired(reader, 5, "grant_high"));
        }

        private static OverviewDbPartitionRecord ReadPartition(MySqlDataReader reader) =>
            new(
                OverviewDbUnsigned64.ReadRequired(reader, 0, "partition_id"),
                OverviewDbUnsigned64.ReadRequired(reader, 1, "newsgroup_id"),
                reader.GetInt32(2),
                OverviewDbUnsigned64.ReadRequired(reader, 3, "generation"),
                OverviewDbPartitionStateNames.Parse(reader.GetString(4)),
                OverviewDbUnsigned64.ReadOptional(reader, 5, "range_low"),
                OverviewDbUnsigned64.ReadOptional(reader, 6, "range_high"),
                OverviewDbUnsigned64.ReadOptional(reader, 7, "grant_id"),
                OverviewDbUnsigned64.ReadOptional(reader, 8, "grant_low"),
                OverviewDbUnsigned64.ReadOptional(reader, 9, "grant_high"),
                OverviewDbUnsigned64.ReadRequired(reader, 10, "next_article_number"),
                OverviewDbDrainStateNames.Parse(reader.GetString(11)));

        private static async Task<ulong?> TryReadProducerStreamAsync(
            INntpDbSession session,
            MySqlTransaction transaction,
            ulong partitionId,
            ulong producerId,
            bool forUpdate,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.Transaction = transaction;
            command.CommandText =
                """
                SELECT last_assigned_seq
                FROM overviewdb_producer_streams
                WHERE partition_id = @partition_id
                  AND producer_id = @producer_id
                """
                + (forUpdate ? " FOR UPDATE" : string.Empty);
            OverviewDbUnsigned64.Add(command, "@partition_id", partitionId);
            OverviewDbUnsigned64.Add(command, "@producer_id", producerId);
            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            return result is null or DBNull
                ? null
                : OverviewDbUnsigned64.FromProviderValue(result, "last_assigned_seq");
        }

        private static OverviewDbNewsgroupRecord ReadNewsgroup(MySqlDataReader reader)
        {
            var name = (byte[])reader.GetValue(1);
            return new OverviewDbNewsgroupRecord(
                OverviewDbUnsigned64.ReadRequired(reader, 0, "newsgroup_id"),
                name,
                OverviewDbUnsigned64.ReadOptional(reader, 2, "tail_partition_id"),
                OverviewDbUnsigned64.ReadRequired(reader, 3, "next_unallocated"),
                reader.GetInt32(4) != 0,
                OverviewDbUnsigned64.ReadRequired(reader, 5, "grant_size"));
        }

        /// <summary>
        /// Allows a local owner to open an Open, Sealed, or Creating partition for recovery, lookup, and replacement open.
        /// </summary>
        private static void ValidateReadableOwner(OverviewDbPartitionRecord partition, int localServerId)
        {
            if (partition.ServerId != localServerId)
            {
                throw new OverviewDbPlacementException("Local server is not the recorded partition owner.");
            }

            if (partition.State is not (OverviewDbPartitionState.Open
                or OverviewDbPartitionState.Sealed
                or OverviewDbPartitionState.Creating))
            {
                throw new OverviewDbPlacementException("Partition is not open, sealed, or creating for local ownership.");
            }
        }

        private static void ValidateWritableOwner(
            OverviewDbPartitionRecord partition,
            int localServerId,
            ulong? expectedGeneration)
        {
            if (partition.ServerId != localServerId)
            {
                throw new OverviewDbPlacementException("Local server is not the recorded partition owner.");
            }

            if (expectedGeneration is { } generation && partition.Generation != generation)
            {
                throw new OverviewDbPlacementException("Partition generation does not match the live catalogue.");
            }

            if (partition.State is not (OverviewDbPartitionState.Open or OverviewDbPartitionState.Sealed))
            {
                throw new OverviewDbPlacementException("Partition is not open or sealed for durable append.");
            }
        }

        private static OverviewDbPlacementException Wrap(Exception exception, string message) =>
            exception as OverviewDbPlacementException ?? new OverviewDbPlacementException(message, exception);

        private static async Task TryRollbackAsync(MySqlTransaction transaction)
        {
            try
            {
                await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        /// <summary>
        /// Holds the primary named write fence until the durable append finishes.
        /// </summary>
        /// <remarks>
        /// The fence uses <c>GET_LOCK</c> on the MySQL primary so grant transactions can still update
        /// the partition row while an append is in flight. Ownership transitions acquire the same named
        /// lock and therefore wait until the append fence is released.
        /// </remarks>
        private sealed class MySqlAppendFence : IOverviewDbAppendFence
        {
            private readonly INntpDbSession _session;
            private int _disposed;

            public MySqlAppendFence(
                INntpDbSession session,
                ulong partitionId,
                ulong generation,
                int serverId)
            {
                _session = session;
                PartitionId = partitionId;
                Generation = generation;
                ServerId = serverId;
            }

            public ulong PartitionId { get; }

            public ulong Generation { get; }

            public int ServerId { get; }

            /// <inheritdoc />
            public async Task ConfirmHeldAsync(CancellationToken cancellationToken = default)
            {
                if (Volatile.Read(ref _disposed) == 1)
                {
                    throw new OverviewDbPlacementException("Append fence is no longer held. Writes fail closed.");
                }

                try
                {
                    await using var command = _session.CreateCommand();
                    command.CommandText = "SELECT CONNECTION_ID(), IS_USED_LOCK(@name)";
                    command.Parameters.AddWithValue("@name", FenceName(PartitionId));
                    await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                    if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                    {
                        throw new OverviewDbPlacementException("Append fence ownership could not be confirmed. Writes fail closed.");
                    }

                    var connectionId = Convert.ToInt64(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture);
                    if (reader.IsDBNull(1))
                    {
                        throw new OverviewDbPlacementException("Append fence is no longer held. Writes fail closed.");
                    }

                    var holderId = Convert.ToInt64(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture);
                    if (holderId != connectionId)
                    {
                        throw new OverviewDbPlacementException("Append fence is held by another session. Writes fail closed.");
                    }
                }
                catch (Exception ex) when (ex is not OperationCanceledException and not OverviewDbPlacementException)
                {
                    throw Wrap(ex, "Append fence connection was lost. Writes fail closed.");
                }
            }

            public async ValueTask DisposeAsync()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 1)
                {
                    return;
                }

                try
                {
                    await TryReleaseNamedFenceAsync(_session, PartitionId).ConfigureAwait(false);
                }
                finally
                {
                    await _session.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
    }
}

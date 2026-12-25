using MySqlConnector;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.Common.Articles.OverviewDb
{
    /// <summary>
    /// Live MySQL-primary placement reads used by Reader and Transit membership publishers.
    /// </summary>
    /// <remarks>
    /// Every read uses a live primary session. Last-known-good ownership caches are forbidden.
    /// Catalogue unavailability fails closed and is never treated as confirmed absence.
    /// </remarks>
    internal sealed class OverviewDbPlacementReader
    {
        private readonly NntpDbService _nntpDb;

        /// <summary>Creates a reader over the started NntpDB service.</summary>
        /// <param name="nntpDb">Started database service.</param>
        public OverviewDbPlacementReader(NntpDbService nntpDb)
        {
            ArgumentNullException.ThrowIfNull(nntpDb);
            _nntpDb = nntpDb;
        }

        /// <summary>Reads one newsgroup by canonical name octets.</summary>
        public async Task<OverviewDbPlacementNewsgroup> GetNewsgroupByNameAsync(
            ReadOnlyMemory<byte> name,
            CancellationToken cancellationToken = default)
        {
            if (name.IsEmpty)
            {
                throw new InvalidOperationException("Newsgroup name is empty.");
            }

            try
            {
                await using var session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
                await using var command = session.CreateCommand();
                command.CommandText =
                    """
                    SELECT newsgroup_id, name, tail_partition_id
                    FROM overviewdb_newsgroups
                    WHERE name = @name
                    """;
                command.Parameters.Add("@name", MySqlDbType.VarBinary).Value = name.ToArray();
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    throw new InvalidOperationException("Newsgroup is not present in the placement catalogue.");
                }

                var record = new OverviewDbPlacementNewsgroup(
                    ReadUInt64(reader.GetValue(0), "newsgroup_id"),
                    (byte[])reader.GetValue(1),
                    reader.IsDBNull(2) ? null : ReadUInt64(reader.GetValue(2), "tail_partition_id"));
                if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    throw new InvalidOperationException("Duplicate newsgroup catalogue rows.");
                }

                return record;
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not InvalidOperationException)
            {
                throw new InvalidOperationException("OverviewDB placement catalogue is unavailable.", ex);
            }
        }

        /// <summary>Reads one partition from the primary.</summary>
        public async Task<OverviewDbPlacementPartition> GetPartitionAsync(
            ulong partitionId,
            CancellationToken cancellationToken = default)
        {
            try
            {
                await using var session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
                await using var command = session.CreateCommand();
                command.CommandText =
                    """
                    SELECT partition_id, newsgroup_id, server_id, generation, state
                    FROM overviewdb_partitions
                    WHERE partition_id = @partition_id
                    """;
                command.Parameters.Add(new MySqlParameter("@partition_id", MySqlDbType.UInt64) { Value = partitionId });
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    throw new InvalidOperationException("Partition is not present in the placement catalogue.");
                }

                return new OverviewDbPlacementPartition(
                    ReadUInt64(reader.GetValue(0), "partition_id"),
                    ReadUInt64(reader.GetValue(1), "newsgroup_id"),
                    Convert.ToInt32(reader.GetValue(2), System.Globalization.CultureInfo.InvariantCulture),
                    ReadUInt64(reader.GetValue(3), "generation"),
                    reader.GetString(4));
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not InvalidOperationException)
            {
                throw new InvalidOperationException("OverviewDB placement catalogue is unavailable.", ex);
            }
        }

        /// <summary>
        /// Assigns or confirms one producer sequence on a partition stream.
        /// </summary>
        /// <remarks>
        /// The named partition fence serialises this write against seal. A new sequence is accepted
        /// only while the partition is Open. After seal, only an already assigned sequence is confirmed.
        /// </remarks>
        public async Task<ulong> AssignProducerSequenceAsync(
            ulong partitionId,
            ulong producerId,
            ulong producerSeq,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            if (partitionId == 0 || producerId == 0 || producerSeq == 0 || generation == 0)
            {
                throw new InvalidOperationException("Producer sequence assignment requires non-zero identity values.");
            }

            var confirmed = await TryConfirmAssignedSequenceAsync(partitionId, producerId, producerSeq, cancellationToken)
                .ConfigureAwait(false);
            if (confirmed is { } alreadyAssigned)
            {
                return alreadyAssigned;
            }

            INntpDbSession? session = null;
            try
            {
                session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
                await AcquireNamedFenceAsync(session, partitionId, cancellationToken).ConfigureAwait(false);
                await using var transaction = await session.BeginTransactionAsync(
                        System.Data.IsolationLevel.RepeatableRead,
                        cancellationToken)
                    .ConfigureAwait(false);
                try
                {
                    string state;
                    ulong liveGeneration;
                    await using (var partitionCommand = session.CreateCommand())
                    {
                        partitionCommand.Transaction = transaction;
                        partitionCommand.CommandText =
                            """
                            SELECT generation, state, drain_state
                            FROM overviewdb_partitions
                            WHERE partition_id = @partition_id
                            FOR UPDATE
                            """;
                        partitionCommand.Parameters.Add(new MySqlParameter("@partition_id", MySqlDbType.UInt64) { Value = partitionId });
                        await using var partitionReader = await partitionCommand.ExecuteReaderAsync(cancellationToken)
                            .ConfigureAwait(false);
                        if (!await partitionReader.ReadAsync(cancellationToken).ConfigureAwait(false))
                        {
                            throw new InvalidOperationException("Partition is not present in the placement catalogue.");
                        }

                        liveGeneration = ReadUInt64(partitionReader.GetValue(0), "generation");
                        state = partitionReader.GetString(1);
                        _ = partitionReader.GetString(2);
                    }

                    ulong lastAssigned = 0;
                    var hasStream = false;
                    await using (var streamCommand = session.CreateCommand())
                    {
                        streamCommand.Transaction = transaction;
                        streamCommand.CommandText =
                            """
                            SELECT last_assigned_seq
                            FROM overviewdb_producer_streams
                            WHERE partition_id = @partition_id
                              AND producer_id = @producer_id
                            FOR UPDATE
                            """;
                        streamCommand.Parameters.Add(new MySqlParameter("@partition_id", MySqlDbType.UInt64) { Value = partitionId });
                        streamCommand.Parameters.Add(new MySqlParameter("@producer_id", MySqlDbType.UInt64) { Value = producerId });
                        var existing = await streamCommand.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                        if (existing is not null and not DBNull)
                        {
                            hasStream = true;
                            lastAssigned = ReadUInt64(existing, "last_assigned_seq");
                        }
                    }

                    if (hasStream && producerSeq <= lastAssigned)
                    {
                        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                        return lastAssigned;
                    }

                    if (!string.Equals(state, "Open", StringComparison.Ordinal))
                    {
                        throw new InvalidOperationException(
                            "A new producer sequence cannot be assigned after the partition is sealed.");
                    }

                    if (liveGeneration != generation)
                    {
                        throw new InvalidOperationException("Producer sequence assignment observed a stale generation.");
                    }

                    var expected = hasStream ? lastAssigned + 1UL : 1UL;
                    if (producerSeq != expected)
                    {
                        throw new InvalidOperationException(
                            "Producer sequence assignment is not the next sequence on this stream.");
                    }

                    if (!hasStream)
                    {
                        await using var insert = session.CreateCommand();
                        insert.Transaction = transaction;
                        insert.CommandText =
                            """
                            INSERT INTO overviewdb_producer_streams (partition_id, producer_id, last_assigned_seq)
                            VALUES (@partition_id, @producer_id, @last_assigned_seq)
                            """;
                        insert.Parameters.Add(new MySqlParameter("@partition_id", MySqlDbType.UInt64) { Value = partitionId });
                        insert.Parameters.Add(new MySqlParameter("@producer_id", MySqlDbType.UInt64) { Value = producerId });
                        insert.Parameters.Add(new MySqlParameter("@last_assigned_seq", MySqlDbType.UInt64) { Value = producerSeq });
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
                        update.Parameters.Add(new MySqlParameter("@last_assigned_seq", MySqlDbType.UInt64) { Value = producerSeq });
                        update.Parameters.Add(new MySqlParameter("@partition_id", MySqlDbType.UInt64) { Value = partitionId });
                        update.Parameters.Add(new MySqlParameter("@producer_id", MySqlDbType.UInt64) { Value = producerId });
                        update.Parameters.Add(new MySqlParameter("@expected_seq", MySqlDbType.UInt64) { Value = lastAssigned });
                        var affected = await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                        if (affected != 1)
                        {
                            throw new InvalidOperationException("Producer sequence assignment lost the stream race.");
                        }
                    }

                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return producerSeq;
                }
                catch
                {
                    try
                    {
                        await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception)
                    {
                    }

                    throw;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not InvalidOperationException)
            {
                throw new InvalidOperationException("OverviewDB placement catalogue is unavailable.", ex);
            }
            finally
            {
                if (session is not null)
                {
                    await TryReleaseNamedFenceAsync(session, partitionId).ConfigureAwait(false);
                    await session.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        /// <summary>
        /// Assigns a contiguous producer-sequence range in one fenced catalogue transaction.
        /// </summary>
        public async Task<ulong> AssignProducerSequenceRangeAsync(
            ulong partitionId,
            ulong producerId,
            ulong firstProducerSeq,
            ulong lastProducerSeq,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            if (firstProducerSeq == lastProducerSeq)
            {
                return await AssignProducerSequenceAsync(partitionId, producerId, firstProducerSeq, generation, cancellationToken)
                    .ConfigureAwait(false);
            }

            if (partitionId == 0 || producerId == 0 || firstProducerSeq == 0 || lastProducerSeq < firstProducerSeq || generation == 0)
            {
                throw new InvalidOperationException("Producer sequence range assignment requires a contiguous non-zero range.");
            }

            INntpDbSession? session = null;
            try
            {
                session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
                await AcquireNamedFenceAsync(session, partitionId, cancellationToken).ConfigureAwait(false);
                await using var transaction = await session.BeginTransactionAsync(
                        System.Data.IsolationLevel.RepeatableRead,
                        cancellationToken)
                    .ConfigureAwait(false);
                try
                {
                    string state;
                    ulong liveGeneration;
                    await using (var partitionCommand = session.CreateCommand())
                    {
                        partitionCommand.Transaction = transaction;
                        partitionCommand.CommandText =
                            """
                            SELECT generation, state, drain_state
                            FROM overviewdb_partitions
                            WHERE partition_id = @partition_id
                            FOR UPDATE
                            """;
                        partitionCommand.Parameters.Add(new MySqlParameter("@partition_id", MySqlDbType.UInt64) { Value = partitionId });
                        await using var partitionReader = await partitionCommand.ExecuteReaderAsync(cancellationToken)
                            .ConfigureAwait(false);
                        if (!await partitionReader.ReadAsync(cancellationToken).ConfigureAwait(false))
                        {
                            throw new InvalidOperationException("Partition is not present in the placement catalogue.");
                        }

                        liveGeneration = ReadUInt64(partitionReader.GetValue(0), "generation");
                        state = partitionReader.GetString(1);
                        _ = partitionReader.GetString(2);
                    }

                    ulong lastAssigned = 0;
                    var hasStream = false;
                    await using (var streamCommand = session.CreateCommand())
                    {
                        streamCommand.Transaction = transaction;
                        streamCommand.CommandText =
                            """
                            SELECT last_assigned_seq
                            FROM overviewdb_producer_streams
                            WHERE partition_id = @partition_id
                              AND producer_id = @producer_id
                            FOR UPDATE
                            """;
                        streamCommand.Parameters.Add(new MySqlParameter("@partition_id", MySqlDbType.UInt64) { Value = partitionId });
                        streamCommand.Parameters.Add(new MySqlParameter("@producer_id", MySqlDbType.UInt64) { Value = producerId });
                        var existing = await streamCommand.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                        if (existing is not null and not DBNull)
                        {
                            hasStream = true;
                            lastAssigned = ReadUInt64(existing, "last_assigned_seq");
                        }
                    }

                    if (hasStream && lastProducerSeq <= lastAssigned)
                    {
                        await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                        return lastAssigned;
                    }

                    if (!string.Equals(state, "Open", StringComparison.Ordinal))
                    {
                        throw new InvalidOperationException(
                            "A new producer sequence cannot be assigned after the partition is sealed.");
                    }

                    if (liveGeneration != generation)
                    {
                        throw new InvalidOperationException("Producer sequence assignment observed a stale generation.");
                    }

                    var expectedFirst = hasStream ? lastAssigned + 1UL : 1UL;
                    if (firstProducerSeq != expectedFirst)
                    {
                        throw new InvalidOperationException(
                            "Producer sequence assignment is not the next sequence on this stream.");
                    }

                    if (!hasStream)
                    {
                        await using var insert = session.CreateCommand();
                        insert.Transaction = transaction;
                        insert.CommandText =
                            """
                            INSERT INTO overviewdb_producer_streams (partition_id, producer_id, last_assigned_seq)
                            VALUES (@partition_id, @producer_id, @last_assigned_seq)
                            """;
                        insert.Parameters.Add(new MySqlParameter("@partition_id", MySqlDbType.UInt64) { Value = partitionId });
                        insert.Parameters.Add(new MySqlParameter("@producer_id", MySqlDbType.UInt64) { Value = producerId });
                        insert.Parameters.Add(new MySqlParameter("@last_assigned_seq", MySqlDbType.UInt64) { Value = lastProducerSeq });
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
                        update.Parameters.Add(new MySqlParameter("@last_assigned_seq", MySqlDbType.UInt64) { Value = lastProducerSeq });
                        update.Parameters.Add(new MySqlParameter("@partition_id", MySqlDbType.UInt64) { Value = partitionId });
                        update.Parameters.Add(new MySqlParameter("@producer_id", MySqlDbType.UInt64) { Value = producerId });
                        update.Parameters.Add(new MySqlParameter("@expected_seq", MySqlDbType.UInt64) { Value = lastAssigned });
                        var affected = await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                        if (affected != 1)
                        {
                            throw new InvalidOperationException("Producer sequence assignment lost the stream race.");
                        }
                    }

                    await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
                    return lastProducerSeq;
                }
                catch
                {
                    try
                    {
                        await transaction.RollbackAsync(CancellationToken.None).ConfigureAwait(false);
                    }
                    catch (Exception)
                    {
                    }

                    throw;
                }
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not InvalidOperationException)
            {
                throw new InvalidOperationException("OverviewDB placement catalogue is unavailable.", ex);
            }
            finally
            {
                if (session is not null)
                {
                    await TryReleaseNamedFenceAsync(session, partitionId).ConfigureAwait(false);
                    await session.DisposeAsync().ConfigureAwait(false);
                }
            }
        }

        /// <summary>Confirms an already assigned sequence from a live primary read.</summary>
        private async Task<ulong?> TryConfirmAssignedSequenceAsync(
            ulong partitionId,
            ulong producerId,
            ulong producerSeq,
            CancellationToken cancellationToken)
        {
            await using var session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                SELECT last_assigned_seq
                FROM overviewdb_producer_streams
                WHERE partition_id = @partition_id
                  AND producer_id = @producer_id
                """;
            command.Parameters.Add(new MySqlParameter("@partition_id", MySqlDbType.UInt64) { Value = partitionId });
            command.Parameters.Add(new MySqlParameter("@producer_id", MySqlDbType.UInt64) { Value = producerId });
            var existing = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (existing is null or DBNull)
            {
                return null;
            }

            var lastAssigned = ReadUInt64(existing, "last_assigned_seq");
            return producerSeq <= lastAssigned ? lastAssigned : null;
        }

        /// <summary>Reads one server and its membership endpoint from the primary.</summary>
        public async Task<OverviewDbPlacementServer> GetServerAsync(
            int serverId,
            CancellationToken cancellationToken = default)
        {
            try
            {
                await using var session = await _nntpDb.OpenAsync(cancellationToken).ConfigureAwait(false);
                await using var command = session.CreateCommand();
                command.CommandText = "SELECT server_id, endpoint FROM overviewdb_servers WHERE server_id = @id";
                command.Parameters.AddWithValue("@id", serverId);
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    throw new InvalidOperationException("OverviewDB server is not present in the placement catalogue.");
                }

                return new OverviewDbPlacementServer(reader.GetInt32(0), reader.GetString(1));
            }
            catch (Exception ex) when (ex is not OperationCanceledException and not InvalidOperationException)
            {
                throw new InvalidOperationException("OverviewDB placement catalogue is unavailable.", ex);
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
                throw new InvalidOperationException("Partition write fence could not be acquired. Writes fail closed.");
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

        private static ulong ReadUInt64(object value, string column) =>
            value switch
            {
                ulong unsigned64 => unsigned64,
                uint unsigned32 => unsigned32,
                long signed64 when signed64 >= 0 => (ulong)signed64,
                int signed32 when signed32 >= 0 => (ulong)signed32,
                _ => throw new InvalidOperationException("MySQL column " + column + " is not an unsigned 64-bit integer."),
            };
    }
}

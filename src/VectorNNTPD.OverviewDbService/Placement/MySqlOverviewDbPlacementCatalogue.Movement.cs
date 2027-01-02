using System.Data;
using MySqlConnector;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>Durable locator-shard movement catalogue operations.</summary>
    public sealed partial class MySqlOverviewDbPlacementCatalogue
    {
        /// <inheritdoc />
        public async Task<OverviewDbLocatorMovementRecord?> GetLocatorMovementAsync(
            ulong shardId,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            return await ReadLatestMovementAsync(session, shardId, cancellationToken).ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async Task<OverviewDbLocatorMovementRecord> BeginLocatorMovementAsync(
            ulong shardId,
            int destinationServerId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default)
        {
            if (destinationServerId == LocalServerId)
            {
                throw new OverviewDbPlacementException("Locator movement destination is already the local owner.");
            }

            await using var fence = await AcquireShardControlFenceAsync(shardId, expectedGeneration, cancellationToken)
                .ConfigureAwait(false);
            var live = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
            if (live.State != OverviewDbLocatorShardState.Open && live.State != OverviewDbLocatorShardState.Copying)
            {
                throw new OverviewDbPlacementException("Locator shard is not in a movable state.");
            }

            var session = ((MySqlShardFence)fence).Session;
            var destination = await TryReadServerAsync(session, transaction: null, destinationServerId, forUpdate: false, cancellationToken)
                .ConfigureAwait(false);
            if (destination is null || string.IsNullOrWhiteSpace(destination.LocatorEndpoint))
            {
                throw new OverviewDbPlacementException("Locator movement destination is not registered or eligible.");
            }

            var existing = await ReadLatestMovementAsync(session, shardId, cancellationToken).ConfigureAwait(false);
            if (existing is not null && OverviewDbLocatorMovementPhaseNames.IsUnresolved(existing.Phase)
                && existing.Phase != OverviewDbLocatorMovementPhase.Failed)
            {
                if (existing.DestinationServerId == destinationServerId
                    && existing.SourceGeneration == expectedGeneration
                    && existing.SourceServerId == LocalServerId)
                {
                    await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                    return existing;
                }

                throw new OverviewDbPlacementException("A locator shard movement is already in progress.");
            }

            var movementId = await NextMovementIdAsync(session, cancellationToken).ConfigureAwait(false);
            await using (var insert = session.CreateCommand())
            {
                insert.CommandText =
                    """
                    INSERT INTO overviewdb_locator_movements
                      (movement_id, shard_id, source_server_id, destination_server_id, source_generation,
                       phase, source_log_seq, destination_log_seq, record_count, updated_utc)
                    VALUES
                      (@movement_id, @shard_id, @source_server_id, @destination_server_id, @source_generation,
                       'Preparing', 0, 0, 0, UTC_TIMESTAMP(3))
                    """;
                OverviewDbUnsigned64.Add(insert, "@movement_id", movementId);
                OverviewDbUnsigned64.Add(insert, "@shard_id", shardId);
                insert.Parameters.AddWithValue("@source_server_id", LocalServerId);
                insert.Parameters.AddWithValue("@destination_server_id", destinationServerId);
                OverviewDbUnsigned64.Add(insert, "@source_generation", expectedGeneration);
                await insert.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await using (var update = session.CreateCommand())
            {
                update.CommandText =
                    """
                    UPDATE overviewdb_locator_shards
                    SET state = 'Copying',
                        destination_server_id = @destination_server_id,
                        movement_source_generation = @source_generation,
                        updated_utc = UTC_TIMESTAMP(3)
                    WHERE shard_id = @shard_id
                      AND server_id = @server_id
                      AND generation = @generation
                    """;
                update.Parameters.AddWithValue("@destination_server_id", destinationServerId);
                OverviewDbUnsigned64.Add(update, "@source_generation", expectedGeneration);
                OverviewDbUnsigned64.Add(update, "@shard_id", shardId);
                update.Parameters.AddWithValue("@server_id", LocalServerId);
                OverviewDbUnsigned64.Add(update, "@generation", expectedGeneration);
                if (await update.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 1)
                {
                    throw new OverviewDbPlacementException("Locator movement prepare transition was rejected.");
                }
            }

            await UpdateMovementPhaseAsync(
                    session,
                    movementId,
                    OverviewDbLocatorMovementPhase.Copying,
                    0,
                    0,
                    0,
                    cancellationToken)
                .ConfigureAwait(false);
            await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
            return (await ReadMovementAsync(session, movementId, cancellationToken).ConfigureAwait(false))!;
        }

        /// <inheritdoc />
        public async Task<OverviewDbLocatorMovementRecord> UpdateLocatorMovementAsync(
            ulong movementId,
            OverviewDbLocatorMovementPhase phase,
            ulong sourceLogSeq,
            ulong destinationLogSeq,
            int recordCount,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            var movement = await ReadMovementAsync(session, movementId, cancellationToken).ConfigureAwait(false)
                ?? throw new OverviewDbPlacementException("Locator movement identity is not present.");
            await using var fence = await AcquireShardControlFenceAsync(
                    movement.ShardId,
                    (await ReadLocatorShardAsync(session, movement.ShardId, cancellationToken).ConfigureAwait(false)).Generation,
                    cancellationToken)
                .ConfigureAwait(false);
            var fenceSession = ((MySqlShardFence)fence).Session;
            var live = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
            await ApplyShardStateForPhaseAsync(fenceSession, live, phase, cancellationToken).ConfigureAwait(false);
            await UpdateMovementPhaseAsync(
                    fenceSession,
                    movementId,
                    phase,
                    sourceLogSeq,
                    destinationLogSeq,
                    recordCount,
                    cancellationToken)
                .ConfigureAwait(false);
            await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
            return (await ReadMovementAsync(fenceSession, movementId, cancellationToken).ConfigureAwait(false))!;
        }

        /// <inheritdoc />
        public async Task<OverviewDbLocatorShardRecord> SwitchLocatorMovementAsync(
            ulong movementId,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            var movement = await ReadMovementAsync(session, movementId, cancellationToken).ConfigureAwait(false)
                ?? throw new OverviewDbPlacementException("Locator movement identity is not present.");
            if (movement.SourceServerId != LocalServerId)
            {
                throw new OverviewDbPlacementException("Local server is not the recorded locator shard owner.");
            }

            await using var fence = await AcquireShardControlFenceAsync(
                    movement.ShardId,
                    movement.SourceGeneration,
                    cancellationToken)
                .ConfigureAwait(false);
            var fenceSession = ((MySqlShardFence)fence).Session;
            var live = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
            var current = await ReadMovementAsync(fenceSession, movementId, cancellationToken).ConfigureAwait(false)
                ?? throw new OverviewDbPlacementException("Locator movement identity is not present.");
            if (current.Phase == OverviewDbLocatorMovementPhase.Switched
                || current.Phase == OverviewDbLocatorMovementPhase.Activated
                || current.Phase == OverviewDbLocatorMovementPhase.Completed)
            {
                return await ReadLocatorShardAsync(fenceSession, movement.ShardId, cancellationToken).ConfigureAwait(false);
            }

            if (current.Phase != OverviewDbLocatorMovementPhase.CaughtUp
                || live.ServerId != LocalServerId
                || live.Generation != movement.SourceGeneration
                || live.DestinationServerId != movement.DestinationServerId
                || live.State != OverviewDbLocatorShardState.Unavailable)
            {
                throw new OverviewDbPlacementException("Locator ownership switch was rejected. Movement fails closed.");
            }

            await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
            var buckets = await fence.ListLocatorBucketsAsync(cancellationToken).ConfigureAwait(false);
            if (buckets.Length != OverviewDbPlacementLimits.LocatorBucketCount)
            {
                throw new OverviewDbPlacementException("Locator bucket map is incomplete. Movement fails closed.");
            }

            await using var transaction = await fenceSession.BeginTransactionAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                await using (var updateShard = fenceSession.CreateCommand())
                {
                    updateShard.Transaction = transaction;
                    updateShard.CommandText =
                        """
                        UPDATE overviewdb_locator_shards
                        SET server_id = @destination_server_id,
                            generation = generation + 1,
                            state = 'Unavailable',
                            destination_server_id = NULL,
                            movement_source_generation = NULL,
                            store_initialized = 0,
                            updated_utc = UTC_TIMESTAMP(3)
                        WHERE shard_id = @shard_id
                          AND server_id = @source_server_id
                          AND generation = @generation
                          AND state = 'Unavailable'
                        """;
                    updateShard.Parameters.AddWithValue("@destination_server_id", movement.DestinationServerId);
                    OverviewDbUnsigned64.Add(updateShard, "@shard_id", movement.ShardId);
                    updateShard.Parameters.AddWithValue("@source_server_id", movement.SourceServerId);
                    OverviewDbUnsigned64.Add(updateShard, "@generation", movement.SourceGeneration);
                    if (await updateShard.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 1)
                    {
                        throw new OverviewDbPlacementException("Locator ownership switch was rejected. Movement fails closed.");
                    }
                }

                await using (var updateMovement = fenceSession.CreateCommand())
                {
                    updateMovement.Transaction = transaction;
                    updateMovement.CommandText =
                        """
                        UPDATE overviewdb_locator_movements
                        SET phase = 'Switched', updated_utc = UTC_TIMESTAMP(3)
                        WHERE movement_id = @movement_id AND phase = 'CaughtUp'
                        """;
                    OverviewDbUnsigned64.Add(updateMovement, "@movement_id", movementId);
                    if (await updateMovement.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 1)
                    {
                        throw new OverviewDbPlacementException("Locator ownership switch was rejected. Movement fails closed.");
                    }
                }

                await transaction.CommitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception)
            {
                await TryRollbackAsync(transaction).ConfigureAwait(false);
                var resolved = await ResolveSwitchAsync(movement, cancellationToken).ConfigureAwait(false);
                if (resolved is not null)
                {
                    return resolved;
                }

                throw;
            }

            var committed = await ResolveSwitchAsync(movement, cancellationToken).ConfigureAwait(false);
            if (committed is null)
            {
                throw new OverviewDbPlacementException(
                    "Locator ownership switch outcome is indeterminate. Movement fails closed.");
            }

            return committed;
        }

        /// <inheritdoc />
        public async Task<OverviewDbLocatorMovementRecord> CancelLocatorMovementAsync(
            ulong movementId,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            var movement = await ReadMovementAsync(session, movementId, cancellationToken).ConfigureAwait(false)
                ?? throw new OverviewDbPlacementException("Locator movement identity is not present.");
            if (movement.Phase is OverviewDbLocatorMovementPhase.Switched
                or OverviewDbLocatorMovementPhase.Activated
                or OverviewDbLocatorMovementPhase.Completed)
            {
                throw new OverviewDbPlacementException("Locator movement ownership has already switched. Cancellation is refused.");
            }

            var live = await ReadLocatorShardAsync(session, movement.ShardId, cancellationToken).ConfigureAwait(false);
            await using var fence = await AcquireShardControlFenceAsync(movement.ShardId, live.Generation, cancellationToken)
                .ConfigureAwait(false);
            var fenceSession = ((MySqlShardFence)fence).Session;
            live = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
            if (live.ServerId != movement.SourceServerId || live.Generation != movement.SourceGeneration)
            {
                throw new OverviewDbPlacementException("Locator movement ownership has already switched. Cancellation is refused.");
            }

            await using (var restore = fenceSession.CreateCommand())
            {
                restore.CommandText =
                    """
                    UPDATE overviewdb_locator_shards
                    SET state = 'Open',
                        destination_server_id = NULL,
                        movement_source_generation = NULL,
                        updated_utc = UTC_TIMESTAMP(3)
                    WHERE shard_id = @shard_id
                      AND server_id = @server_id
                      AND generation = @generation
                    """;
                OverviewDbUnsigned64.Add(restore, "@shard_id", movement.ShardId);
                restore.Parameters.AddWithValue("@server_id", movement.SourceServerId);
                OverviewDbUnsigned64.Add(restore, "@generation", movement.SourceGeneration);
                await restore.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            }

            await UpdateMovementPhaseAsync(
                    fenceSession,
                    movementId,
                    OverviewDbLocatorMovementPhase.Cancelled,
                    movement.SourceLogSeq,
                    movement.DestinationLogSeq,
                    movement.RecordCount,
                    cancellationToken)
                .ConfigureAwait(false);
            await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
            return (await ReadMovementAsync(fenceSession, movementId, cancellationToken).ConfigureAwait(false))!;
        }

        /// <inheritdoc />
        public async Task<OverviewDbLocatorMovementRecord> CompleteLocatorMovementAsync(
            ulong movementId,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            var movement = await ReadMovementAsync(session, movementId, cancellationToken).ConfigureAwait(false)
                ?? throw new OverviewDbPlacementException("Locator movement identity is not present.");
            var live = await ReadLocatorShardAsync(session, movement.ShardId, cancellationToken).ConfigureAwait(false);
            if (live.ServerId != LocalServerId || live.ServerId != movement.DestinationServerId)
            {
                throw new OverviewDbPlacementException("Local server is not the recorded locator shard owner.");
            }

            await using var fence = await AcquireShardControlFenceAsync(movement.ShardId, live.Generation, cancellationToken)
                .ConfigureAwait(false);
            var fenceSession = ((MySqlShardFence)fence).Session;
            live = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
            if (live.State != OverviewDbLocatorShardState.Open)
            {
                await using var open = fenceSession.CreateCommand();
                open.CommandText =
                    """
                    UPDATE overviewdb_locator_shards
                    SET state = 'Open', store_initialized = 1, updated_utc = UTC_TIMESTAMP(3)
                    WHERE shard_id = @shard_id AND server_id = @server_id AND generation = @generation
                    """;
                OverviewDbUnsigned64.Add(open, "@shard_id", movement.ShardId);
                open.Parameters.AddWithValue("@server_id", live.ServerId);
                OverviewDbUnsigned64.Add(open, "@generation", live.Generation);
                if (await open.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 1)
                {
                    throw new OverviewDbPlacementException("Locator movement completion was rejected.");
                }
            }

            await UpdateMovementPhaseAsync(
                    fenceSession,
                    movementId,
                    OverviewDbLocatorMovementPhase.Completed,
                    movement.SourceLogSeq,
                    movement.DestinationLogSeq,
                    movement.RecordCount,
                    cancellationToken)
                .ConfigureAwait(false);
            await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
            return (await ReadMovementAsync(fenceSession, movementId, cancellationToken).ConfigureAwait(false))!;
        }

        private async Task<OverviewDbLocatorShardRecord?> ResolveSwitchAsync(
            OverviewDbLocatorMovementRecord movement,
            CancellationToken cancellationToken)
        {
            var live = await GetLocatorShardAsync(movement.ShardId, cancellationToken).ConfigureAwait(false);
            var current = await GetLocatorMovementAsync(movement.ShardId, cancellationToken).ConfigureAwait(false);
            if (current is not null
                && current.MovementId == movement.MovementId
                && live.ServerId == movement.DestinationServerId
                && live.Generation == movement.SourceGeneration + 1
                && current.Phase is OverviewDbLocatorMovementPhase.Switched
                    or OverviewDbLocatorMovementPhase.Activated
                    or OverviewDbLocatorMovementPhase.Completed)
            {
                return live;
            }

            return null;
        }

        private static async Task ApplyShardStateForPhaseAsync(
            INntpDbSession session,
            OverviewDbLocatorShardRecord live,
            OverviewDbLocatorMovementPhase phase,
            CancellationToken cancellationToken)
        {
            var target = phase switch
            {
                OverviewDbLocatorMovementPhase.Copying or OverviewDbLocatorMovementPhase.Preparing =>
                    OverviewDbLocatorShardState.Copying,
                OverviewDbLocatorMovementPhase.Quiescing =>
                    OverviewDbLocatorShardState.Quiescing,
                OverviewDbLocatorMovementPhase.Drained
                    or OverviewDbLocatorMovementPhase.CaughtUp
                    or OverviewDbLocatorMovementPhase.Failed =>
                    OverviewDbLocatorShardState.Unavailable,
                OverviewDbLocatorMovementPhase.Activated =>
                    OverviewDbLocatorShardState.Open,
                _ => live.State,
            };
            if (live.State == target)
            {
                return;
            }

            await using var command = session.CreateCommand();
            command.CommandText =
                """
                UPDATE overviewdb_locator_shards
                SET state = @state, updated_utc = UTC_TIMESTAMP(3)
                WHERE shard_id = @shard_id AND server_id = @server_id AND generation = @generation
                """;
            command.Parameters.AddWithValue("@state", OverviewDbLocatorShardStateNames.ToCatalogueName(target));
            OverviewDbUnsigned64.Add(command, "@shard_id", live.ShardId);
            command.Parameters.AddWithValue("@server_id", live.ServerId);
            OverviewDbUnsigned64.Add(command, "@generation", live.Generation);
            if (await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 1)
            {
                throw new OverviewDbPlacementException("Locator movement state transition was rejected.");
            }
        }

        private static async Task UpdateMovementPhaseAsync(
            INntpDbSession session,
            ulong movementId,
            OverviewDbLocatorMovementPhase phase,
            ulong sourceLogSeq,
            ulong destinationLogSeq,
            int recordCount,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                UPDATE overviewdb_locator_movements
                SET phase = @phase,
                    source_log_seq = @source_log_seq,
                    destination_log_seq = @destination_log_seq,
                    record_count = @record_count,
                    updated_utc = UTC_TIMESTAMP(3)
                WHERE movement_id = @movement_id
                """;
            command.Parameters.AddWithValue("@phase", OverviewDbLocatorMovementPhaseNames.ToCatalogueName(phase));
            OverviewDbUnsigned64.Add(command, "@source_log_seq", sourceLogSeq);
            OverviewDbUnsigned64.Add(command, "@destination_log_seq", destinationLogSeq);
            command.Parameters.AddWithValue("@record_count", recordCount);
            OverviewDbUnsigned64.Add(command, "@movement_id", movementId);
            if (await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false) != 1)
            {
                throw new OverviewDbPlacementException("Locator movement phase update was rejected.");
            }
        }

        private static async Task<ulong> NextMovementIdAsync(INntpDbSession session, CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.CommandText = "SELECT MAX(movement_id) FROM overviewdb_locator_movements";
            var value = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (value is null or DBNull)
            {
                return 1;
            }

            return OverviewDbUnsigned64.FromProviderValue(value, "movement_id") + 1;
        }

        private static async Task<OverviewDbLocatorMovementRecord?> ReadLatestMovementAsync(
            INntpDbSession session,
            ulong shardId,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                SELECT movement_id, shard_id, source_server_id, destination_server_id, source_generation,
                       phase, source_log_seq, destination_log_seq, record_count
                FROM overviewdb_locator_movements
                WHERE shard_id = @shard_id
                ORDER BY movement_id DESC
                LIMIT 1
                """;
            OverviewDbUnsigned64.Add(command, "@shard_id", shardId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? ReadMovement(reader) : null;
        }

        private static async Task<OverviewDbLocatorMovementRecord?> ReadMovementAsync(
            INntpDbSession session,
            ulong movementId,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                SELECT movement_id, shard_id, source_server_id, destination_server_id, source_generation,
                       phase, source_log_seq, destination_log_seq, record_count
                FROM overviewdb_locator_movements
                WHERE movement_id = @movement_id
                """;
            OverviewDbUnsigned64.Add(command, "@movement_id", movementId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            return await reader.ReadAsync(cancellationToken).ConfigureAwait(false) ? ReadMovement(reader) : null;
        }

        private static OverviewDbLocatorMovementRecord ReadMovement(MySqlConnector.MySqlDataReader reader) =>
            new(
                OverviewDbUnsigned64.ReadRequired(reader, 0, "movement_id"),
                OverviewDbUnsigned64.ReadRequired(reader, 1, "shard_id"),
                reader.GetInt32(2),
                reader.GetInt32(3),
                OverviewDbUnsigned64.ReadRequired(reader, 4, "source_generation"),
                OverviewDbLocatorMovementPhaseNames.Parse(reader.GetString(5)),
                OverviewDbUnsigned64.ReadRequired(reader, 6, "source_log_seq"),
                OverviewDbUnsigned64.ReadRequired(reader, 7, "destination_log_seq"),
                reader.GetInt32(8));
    }
}

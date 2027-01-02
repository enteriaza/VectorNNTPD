using System.Data;
using VectorNNTPD.Common.NntpDb;

namespace VectorNNTPD.OverviewDbService.Placement
{
    /// <summary>
    /// Locator-shard catalogue reads, independent named fencing, and Unavailable transitions.
    /// </summary>
    public sealed partial class MySqlOverviewDbPlacementCatalogue
    {
        /// <inheritdoc />
        public async Task<OverviewDbPartitionRecord[]> ListPartitionsAsync(CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                SELECT partition_id, newsgroup_id, server_id, generation, state, range_low, range_high,
                       grant_id, grant_low, grant_high, next_article_number, drain_state
                FROM overviewdb_partitions
                ORDER BY partition_id
                """;
            var rows = new List<OverviewDbPartitionRecord>();
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                rows.Add(ReadPartition(reader));
            }

            return [.. rows];
        }

        /// <inheritdoc />
        public Task<OverviewDbLocatorShardRecord[]> ListLocatorShardsAsync(CancellationToken cancellationToken = default) =>
            ListLocatorShardsAsync(serverId: null, cancellationToken);

        /// <inheritdoc />
        public Task<OverviewDbLocatorShardRecord[]> ListLocallyOwnedLocatorShardsAsync(
            CancellationToken cancellationToken = default) =>
            ListLocatorShardsAsync(LocalServerId, cancellationToken);

        /// <inheritdoc />
        public async Task<OverviewDbLocatorShardRecord> GetLocatorShardAsync(
            ulong shardId,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            return await ReadLocatorShardAsync(session, shardId, cancellationToken).ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async Task<IReadOnlyDictionary<ulong, OverviewDbLocatorShardRecord>> GetLocatorShardsAsync(
            IReadOnlyList<ulong> shardIds,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(shardIds);
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            return await ReadLocatorShardsAsync(session, shardIds, cancellationToken).ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async Task<ulong> GetLocatorBucketShardAsync(
            ushort bucketId,
            CancellationToken cancellationToken = default)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            return await ReadLocatorBucketShardAsync(session, bucketId, cancellationToken).ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async Task<IReadOnlyDictionary<ushort, ulong>> GetLocatorBucketShardsAsync(
            IReadOnlyList<ushort> bucketIds,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(bucketIds);
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            return await ReadLocatorBucketShardsAsync(session, bucketIds, cancellationToken).ConfigureAwait(false);
        }

        /// <inheritdoc />
        public Task<IOverviewDbShardFence> AcquireShardFenceAsync(
            ulong shardId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default) =>
            AcquireShardFenceCoreAsync(shardId, expectedGeneration, requireWritable: true, cancellationToken);

        /// <inheritdoc />
        public Task<IOverviewDbShardFence> AcquireShardControlFenceAsync(
            ulong shardId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default) =>
            AcquireShardFenceCoreAsync(shardId, expectedGeneration, requireWritable: false, cancellationToken);

        /// <inheritdoc />
        public async Task<OverviewDbLocatorShardRecord> MarkLocatorShardStoreInitializedAsync(
            ulong shardId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default)
        {
            await using var fence = await AcquireShardControlFenceAsync(shardId, expectedGeneration, cancellationToken)
                .ConfigureAwait(false);
            var session = ((MySqlShardFence)fence).Session;
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                UPDATE overviewdb_locator_shards
                SET store_initialized = 1, updated_utc = UTC_TIMESTAMP(3)
                WHERE shard_id = @shard_id
                  AND server_id = @server_id
                  AND generation = @generation
                """;
            OverviewDbUnsigned64.Add(command, "@shard_id", shardId);
            command.Parameters.AddWithValue("@server_id", LocalServerId);
            OverviewDbUnsigned64.Add(command, "@generation", expectedGeneration);
            var updated = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            if (updated != 1)
            {
                throw new OverviewDbPlacementException(
                    "Locator shard store initialisation was rejected by the live catalogue.");
            }

            await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
            return await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
        }

        /// <inheritdoc />
        public async Task<OverviewDbLocatorShardRecord> MarkLocatorShardUnavailableAsync(
            ulong shardId,
            ulong expectedGeneration,
            CancellationToken cancellationToken = default)
        {
            await using var fence = await AcquireShardControlFenceAsync(shardId, expectedGeneration, cancellationToken)
                .ConfigureAwait(false);
            var live = await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
            if (live.State == OverviewDbLocatorShardState.Unavailable)
            {
                await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                return live;
            }

            var session = ((MySqlShardFence)fence).Session;
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                UPDATE overviewdb_locator_shards
                SET state = 'Unavailable', updated_utc = UTC_TIMESTAMP(3)
                WHERE shard_id = @shard_id
                  AND server_id = @server_id
                  AND generation = @generation
                """;
            OverviewDbUnsigned64.Add(command, "@shard_id", shardId);
            command.Parameters.AddWithValue("@server_id", LocalServerId);
            OverviewDbUnsigned64.Add(command, "@generation", expectedGeneration);
            var updated = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
            if (updated != 1)
            {
                throw new OverviewDbPlacementException(
                    "Locator shard Unavailable transition was rejected by the live catalogue.");
            }

            await fence.ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
            return await fence.ReadLiveShardAsync(cancellationToken).ConfigureAwait(false);
        }

        private async Task<OverviewDbLocatorShardRecord[]> ListLocatorShardsAsync(
            int? serverId,
            CancellationToken cancellationToken)
        {
            await using var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                SELECT shard_id, server_id, generation, state, destination_server_id,
                       movement_source_generation, store_initialized
                FROM overviewdb_locator_shards
                """
                + (serverId is null ? string.Empty : " WHERE server_id = @server_id")
                + " ORDER BY shard_id";
            if (serverId is { } owner)
            {
                command.Parameters.AddWithValue("@server_id", owner);
            }

            var rows = new List<OverviewDbLocatorShardRecord>();
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                rows.Add(ReadLocatorShard(reader));
            }

            return [.. rows];
        }

        private async Task<IOverviewDbShardFence> AcquireShardFenceCoreAsync(
            ulong shardId,
            ulong expectedGeneration,
            bool requireWritable,
            CancellationToken cancellationToken)
        {
            if (shardId == 0)
            {
                throw new OverviewDbPlacementException("Locator shard identity is invalid. Writes fail closed.");
            }

            var session = await OpenAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                await AcquireShardNamedFenceAsync(session, shardId, cancellationToken).ConfigureAwait(false);
                await ConfirmShardLockHeldAsync(session, shardId, cancellationToken).ConfigureAwait(false);
                var shard = await ReadLocatorShardAsync(session, shardId, cancellationToken).ConfigureAwait(false);
                ValidateLocalShardOwner(shard, expectedGeneration, requireWritable);
                return new MySqlShardFence(session, shard.ShardId, shard.Generation, shard.ServerId);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                await TryReleaseShardNamedFenceAsync(session, shardId).ConfigureAwait(false);
                await session.DisposeAsync().ConfigureAwait(false);
                throw ex as OverviewDbPlacementException
                    ?? Wrap(ex, "Locator shard fence acquisition failed. Writes fail closed.");
            }
        }

        private static async Task VerifyLocatorSeedAsync(INntpDbSession session, CancellationToken cancellationToken)
        {
            try
            {
                await using var shards = session.CreateCommand();
                shards.CommandText = "SELECT COUNT(*) FROM overviewdb_locator_shards";
                var shardCount = Convert.ToInt32(
                    await shards.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false),
                    System.Globalization.CultureInfo.InvariantCulture);
                if (shardCount != OverviewDbPlacementLimits.InitialLocatorShardCount)
                {
                    throw new OverviewDbPlacementException(
                        "OverviewDB locator shard seed is incomplete. Writes fail closed.");
                }

                await using var buckets = session.CreateCommand();
                buckets.CommandText = "SELECT COUNT(*) FROM overviewdb_locator_buckets";
                var bucketCount = Convert.ToInt32(
                    await buckets.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false),
                    System.Globalization.CultureInfo.InvariantCulture);
                if (bucketCount != OverviewDbPlacementLimits.LocatorBucketCount)
                {
                    throw new OverviewDbPlacementException(
                        "OverviewDB locator bucket map is incomplete. Writes fail closed.");
                }

                await using var allocator = session.CreateCommand();
                allocator.CommandText =
                    "SELECT next_shard_id FROM overviewdb_locator_shard_allocator WHERE allocator_id = 1";
                var next = await allocator.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
                if (next is null or DBNull
                    || OverviewDbUnsigned64.FromProviderValue(next, "next_shard_id")
                    < OverviewDbPlacementLimits.NextLocatorShardIdAfterSeed)
                {
                    throw new OverviewDbPlacementException(
                        "OverviewDB locator shard allocator is missing or invalid. Writes fail closed.");
                }
            }
            catch (OverviewDbPlacementException)
            {
                throw;
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new OverviewDbPlacementException(
                    "OverviewDB locator catalogue schema is unavailable. Writes fail closed.",
                    ex);
            }
        }

        private static async Task VerifyMovementTableAsync(INntpDbSession session, CancellationToken cancellationToken)
        {
            try
            {
                await using var command = session.CreateCommand();
                command.CommandText = "SELECT COUNT(*) FROM overviewdb_locator_movements";
                _ = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                throw new OverviewDbPlacementException(
                    "OverviewDB locator movement catalogue is unavailable. Writes fail closed.",
                    ex);
            }
        }

        private static string ShardFenceName(ulong shardId) =>
            "overviewdb:l:" + shardId.ToString(System.Globalization.CultureInfo.InvariantCulture);

        private static async Task AcquireShardNamedFenceAsync(
            INntpDbSession session,
            ulong shardId,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.CommandText = "SELECT GET_LOCK(@name, 50)";
            command.Parameters.AddWithValue("@name", ShardFenceName(shardId));
            var result = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (result is null or DBNull
                || Convert.ToInt32(result, System.Globalization.CultureInfo.InvariantCulture) != 1)
            {
                throw new OverviewDbPlacementException("Locator shard write fence could not be acquired. Writes fail closed.");
            }
        }

        private static async Task ConfirmShardLockHeldAsync(
            INntpDbSession session,
            ulong shardId,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.CommandText = "SELECT CONNECTION_ID(), IS_USED_LOCK(@name)";
            command.Parameters.AddWithValue("@name", ShardFenceName(shardId));
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new OverviewDbPlacementException("Locator shard fence ownership could not be confirmed. Writes fail closed.");
            }

            var connectionId = Convert.ToInt64(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture);
            if (reader.IsDBNull(1))
            {
                throw new OverviewDbPlacementException("Locator shard fence is no longer held. Writes fail closed.");
            }

            var holderId = Convert.ToInt64(reader.GetValue(1), System.Globalization.CultureInfo.InvariantCulture);
            if (holderId != connectionId)
            {
                throw new OverviewDbPlacementException("Locator shard fence is held by another session. Writes fail closed.");
            }
        }

        private static async Task TryReleaseShardNamedFenceAsync(INntpDbSession session, ulong shardId)
        {
            try
            {
                await using var command = session.CreateCommand();
                command.CommandText = "SELECT RELEASE_LOCK(@name)";
                command.Parameters.AddWithValue("@name", ShardFenceName(shardId));
                await command.ExecuteScalarAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        private static async Task<OverviewDbLocatorShardRecord> ReadLocatorShardAsync(
            INntpDbSession session,
            ulong shardId,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                SELECT shard_id, server_id, generation, state, destination_server_id,
                       movement_source_generation, store_initialized
                FROM overviewdb_locator_shards
                WHERE shard_id = @shard_id
                """;
            OverviewDbUnsigned64.Add(command, "@shard_id", shardId);
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            if (!await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new OverviewDbPlacementException("Locator shard is not present in the placement catalogue.");
            }

            var record = ReadLocatorShard(reader);
            if (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                throw new OverviewDbPlacementException("Duplicate locator shard catalogue rows. Writes fail closed.");
            }

            return record;
        }

        private static async Task<IReadOnlyDictionary<ulong, OverviewDbLocatorShardRecord>> ReadLocatorShardsAsync(
            INntpDbSession session,
            IReadOnlyList<ulong> shardIds,
            CancellationToken cancellationToken)
        {
            var shards = new Dictionary<ulong, OverviewDbLocatorShardRecord>(shardIds.Count);
            if (shardIds.Count == 0)
            {
                return shards;
            }

            await using var command = session.CreateCommand();
            var sql = new System.Text.StringBuilder(
                """
                SELECT shard_id, server_id, generation, state, destination_server_id,
                       movement_source_generation, store_initialized
                FROM overviewdb_locator_shards
                WHERE shard_id IN (
                """);
            for (var i = 0; i < shardIds.Count; i++)
            {
                if (i > 0)
                {
                    sql.Append(',');
                }

                var name = "@s" + i.ToString(System.Globalization.CultureInfo.InvariantCulture);
                sql.Append(name);
                OverviewDbUnsigned64.Add(command, name, shardIds[i]);
            }

            sql.Append(')');
            command.CommandText = sql.ToString();
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var record = ReadLocatorShard(reader);
                shards[record.ShardId] = record;
            }

            var expected = 0;
            var seen = new HashSet<ulong>();
            for (var i = 0; i < shardIds.Count; i++)
            {
                if (seen.Add(shardIds[i]))
                {
                    expected++;
                }
            }

            if (shards.Count != expected)
            {
                throw new OverviewDbPlacementException("Locator shard is not present in the placement catalogue.");
            }

            return shards;
        }

        private static async Task<ulong> ReadLocatorBucketShardAsync(
            INntpDbSession session,
            ushort bucketId,
            CancellationToken cancellationToken)
        {
            await using var command = session.CreateCommand();
            command.CommandText =
                "SELECT shard_id FROM overviewdb_locator_buckets WHERE bucket_id = @bucket_id";
            command.Parameters.AddWithValue("@bucket_id", bucketId);
            var value = await command.ExecuteScalarAsync(cancellationToken).ConfigureAwait(false);
            if (value is null or DBNull)
            {
                throw new OverviewDbPlacementException("Locator bucket mapping is missing. Writes fail closed.");
            }

            return OverviewDbUnsigned64.FromProviderValue(value, "shard_id");
        }

        private static async Task<IReadOnlyDictionary<ushort, ulong>> ReadLocatorBucketShardsAsync(
            INntpDbSession session,
            IReadOnlyList<ushort> bucketIds,
            CancellationToken cancellationToken)
        {
            var mapped = new Dictionary<ushort, ulong>(bucketIds.Count);
            if (bucketIds.Count == 0)
            {
                return mapped;
            }

            await using var command = session.CreateCommand();
            var sql = new System.Text.StringBuilder(
                "SELECT bucket_id, shard_id FROM overviewdb_locator_buckets WHERE bucket_id IN (");
            for (var i = 0; i < bucketIds.Count; i++)
            {
                if (i > 0)
                {
                    sql.Append(',');
                }

                var name = "@b" + i.ToString(System.Globalization.CultureInfo.InvariantCulture);
                sql.Append(name);
                command.Parameters.AddWithValue(name, bucketIds[i]);
            }

            sql.Append(')');
            command.CommandText = sql.ToString();
            await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
            while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
            {
                var bucketId = Convert.ToUInt16(reader.GetValue(0), System.Globalization.CultureInfo.InvariantCulture);
                mapped[bucketId] = OverviewDbUnsigned64.FromProviderValue(reader.GetValue(1), "shard_id");
            }

            if (mapped.Count != bucketIds.Count)
            {
                throw new OverviewDbPlacementException("Locator bucket mapping is missing. Writes fail closed.");
            }

            return mapped;
        }

        private static OverviewDbLocatorShardRecord ReadLocatorShard(MySqlConnector.MySqlDataReader reader) =>
            new(
                OverviewDbUnsigned64.ReadRequired(reader, 0, "shard_id"),
                reader.GetInt32(1),
                OverviewDbUnsigned64.ReadRequired(reader, 2, "generation"),
                OverviewDbLocatorShardStateNames.Parse(reader.GetString(3)),
                reader.IsDBNull(4) ? null : reader.GetInt32(4),
                OverviewDbUnsigned64.ReadOptional(reader, 5, "movement_source_generation"),
                reader.GetInt32(6) != 0);

        private void ValidateLocalShardOwner(
            OverviewDbLocatorShardRecord shard,
            ulong expectedGeneration,
            bool requireWritable)
        {
            if (shard.ServerId != LocalServerId)
            {
                throw new OverviewDbPlacementException("Local server is not the recorded locator shard owner.");
            }

            if (shard.Generation != expectedGeneration)
            {
                throw new OverviewDbPlacementException("Locator shard generation does not match the live catalogue.");
            }

            if (requireWritable && !OverviewDbLocatorShardStateNames.IsWritable(shard.State))
            {
                throw new OverviewDbPlacementException("Locator shard is not writable. Writes fail closed.");
            }
        }

        /// <summary>
        /// Holds the primary named locator-shard fence on one connection until disposal.
        /// </summary>
        private sealed class MySqlShardFence : IOverviewDbShardFence
        {
            private int _disposed;

            public MySqlShardFence(INntpDbSession session, ulong shardId, ulong generation, int serverId)
            {
                Session = session;
                ShardId = shardId;
                Generation = generation;
                ServerId = serverId;
            }

            /// <summary>Primary session that holds the named lock.</summary>
            internal INntpDbSession Session { get; }

            /// <inheritdoc />
            public ulong ShardId { get; }

            /// <inheritdoc />
            public ulong Generation { get; }

            /// <inheritdoc />
            public int ServerId { get; }

            /// <inheritdoc />
            public async Task ConfirmHeldAsync(CancellationToken cancellationToken = default)
            {
                if (Volatile.Read(ref _disposed) == 1)
                {
                    throw new OverviewDbPlacementException("Locator shard fence is no longer held. Writes fail closed.");
                }

                try
                {
                    await ConfirmShardLockHeldAsync(Session, ShardId, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception ex) when (ex is not OperationCanceledException and not OverviewDbPlacementException)
                {
                    throw Wrap(ex, "Locator shard fence connection was lost. Writes fail closed.");
                }
            }

            /// <inheritdoc />
            public async Task<OverviewDbLocatorShardRecord> ReadLiveShardAsync(
                CancellationToken cancellationToken = default)
            {
                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                return await ReadLocatorShardAsync(Session, ShardId, cancellationToken).ConfigureAwait(false);
            }

            /// <inheritdoc />
            public async Task<ulong> ReadLiveBucketShardAsync(
                ushort bucketId,
                CancellationToken cancellationToken = default)
            {
                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                return await ReadLocatorBucketShardAsync(Session, bucketId, cancellationToken).ConfigureAwait(false);
            }

            /// <inheritdoc />
            public async Task<IReadOnlyDictionary<ushort, ulong>> ReadLiveBucketShardsAsync(
                IReadOnlyList<ushort> bucketIds,
                CancellationToken cancellationToken = default)
            {
                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                var mapped = await ReadLocatorBucketShardsAsync(Session, bucketIds, cancellationToken).ConfigureAwait(false);
                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                return mapped;
            }

            /// <inheritdoc />
            /// <remarks>
            /// Confirms the named lock, reads the live shard row and bucket mappings on the fencing
            /// connection, then confirms the lock again. A lost fence or missing mapping fails closed.
            /// </remarks>
            public async Task<(OverviewDbLocatorShardRecord Shard, IReadOnlyDictionary<ushort, ulong> Buckets)> ReadLiveWriteAuthorityAsync(
                IReadOnlyList<ushort> bucketIds,
                CancellationToken cancellationToken = default)
            {
                ArgumentNullException.ThrowIfNull(bucketIds);
                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                var shard = await ReadLocatorShardAsync(Session, ShardId, cancellationToken).ConfigureAwait(false);
                var buckets = await ReadLocatorBucketShardsAsync(Session, bucketIds, cancellationToken).ConfigureAwait(false);
                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                return (shard, buckets);
            }

            /// <inheritdoc />
            public async Task<OverviewDbPartitionRecord[]> ListPartitionsAsync(
                CancellationToken cancellationToken = default)
            {
                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                await using var command = Session.CreateCommand();
                command.CommandText =
                    """
                    SELECT partition_id, newsgroup_id, server_id, generation, state, range_low, range_high,
                           grant_id, grant_low, grant_high, next_article_number, drain_state
                    FROM overviewdb_partitions
                    ORDER BY partition_id
                    """;
                var rows = new List<OverviewDbPartitionRecord>();
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    rows.Add(ReadPartition(reader));
                }

                return [.. rows];
            }

            /// <inheritdoc />
            public async Task<OverviewDbPartitionRecord> GetPartitionAsync(
                ulong partitionId,
                CancellationToken cancellationToken = default)
            {
                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                return await ReadPartitionAsync(Session, transaction: null, partitionId, forUpdate: false, cancellationToken)
                    .ConfigureAwait(false);
            }

            /// <inheritdoc />
            public async Task<OverviewDbLocatorBucketRecord[]> ListLocatorBucketsAsync(
                CancellationToken cancellationToken = default)
            {
                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                await using var command = Session.CreateCommand();
                command.CommandText =
                    """
                    SELECT bucket_id, shard_id
                    FROM overviewdb_locator_buckets
                    ORDER BY bucket_id
                    """;
                var rows = new List<OverviewDbLocatorBucketRecord>(OverviewDbPlacementLimits.LocatorBucketCount);
                await using var reader = await command.ExecuteReaderAsync(cancellationToken).ConfigureAwait(false);
                while (await reader.ReadAsync(cancellationToken).ConfigureAwait(false))
                {
                    var bucketId = reader.GetFieldValue<ushort>(0);
                    rows.Add(new OverviewDbLocatorBucketRecord(bucketId, OverviewDbUnsigned64.ReadRequired(reader, 1, "shard_id")));
                }

                if (rows.Count != OverviewDbPlacementLimits.LocatorBucketCount)
                {
                    throw new OverviewDbPlacementException("OverviewDB locator bucket map is incomplete. Writes fail closed.");
                }

                return [.. rows];
            }

            /// <inheritdoc />
            public async Task<OverviewDbLocatorShardRecord> TransitionLocatorShardStateAsync(
                OverviewDbLocatorShardState newState,
                CancellationToken cancellationToken = default)
            {
                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                var live = await ReadLocatorShardAsync(Session, ShardId, cancellationToken).ConfigureAwait(false);
                if (live.ServerId != ServerId || live.Generation != Generation)
                {
                    throw new OverviewDbPlacementException(
                        "Locator shard ownership or generation changed during rebuild. Rebuild fails closed.");
                }

                if (live.State == newState)
                {
                    await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                    return live;
                }

                if (!OverviewDbLocatorRebuildTransitions.IsAllowed(live.State, newState))
                {
                    throw new OverviewDbPlacementException(
                        "Locator shard rebuild state transition was rejected by the live catalogue.");
                }

                await using var command = Session.CreateCommand();
                command.CommandText =
                    """
                    UPDATE overviewdb_locator_shards
                    SET state = @state, updated_utc = UTC_TIMESTAMP(3)
                    WHERE shard_id = @shard_id
                      AND server_id = @server_id
                      AND generation = @generation
                      AND state = @expected_state
                    """;
                command.Parameters.AddWithValue("@state", OverviewDbLocatorShardStateNames.ToCatalogueName(newState));
                OverviewDbUnsigned64.Add(command, "@shard_id", ShardId);
                command.Parameters.AddWithValue("@server_id", ServerId);
                OverviewDbUnsigned64.Add(command, "@generation", Generation);
                command.Parameters.AddWithValue("@expected_state", OverviewDbLocatorShardStateNames.ToCatalogueName(live.State));
                var updated = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                if (updated != 1)
                {
                    throw new OverviewDbPlacementException(
                        "Locator shard rebuild state transition was rejected by the live catalogue.");
                }

                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                return await ReadLocatorShardAsync(Session, ShardId, cancellationToken).ConfigureAwait(false);
            }

            /// <inheritdoc />
            public async Task<OverviewDbLocatorShardRecord> MarkStoreInitializedAsync(
                CancellationToken cancellationToken = default)
            {
                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                await using var command = Session.CreateCommand();
                command.CommandText =
                    """
                    UPDATE overviewdb_locator_shards
                    SET store_initialized = 1, updated_utc = UTC_TIMESTAMP(3)
                    WHERE shard_id = @shard_id
                      AND server_id = @server_id
                      AND generation = @generation
                    """;
                OverviewDbUnsigned64.Add(command, "@shard_id", ShardId);
                command.Parameters.AddWithValue("@server_id", ServerId);
                OverviewDbUnsigned64.Add(command, "@generation", Generation);
                var updated = await command.ExecuteNonQueryAsync(cancellationToken).ConfigureAwait(false);
                if (updated != 1)
                {
                    throw new OverviewDbPlacementException(
                        "Locator shard store initialisation was rejected by the live catalogue.");
                }

                await ConfirmHeldAsync(cancellationToken).ConfigureAwait(false);
                return await ReadLocatorShardAsync(Session, ShardId, cancellationToken).ConfigureAwait(false);
            }

            /// <inheritdoc />
            public async ValueTask DisposeAsync()
            {
                if (Interlocked.Exchange(ref _disposed, 1) == 1)
                {
                    return;
                }

                try
                {
                    await TryReleaseShardNamedFenceAsync(Session, ShardId).ConfigureAwait(false);
                }
                finally
                {
                    await Session.DisposeAsync().ConfigureAwait(false);
                }
            }
        }
    }
}

using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Locator;

namespace VectorNNTPD.OverviewDbService.Tests.Placement
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class MySqlLocatorCatalogueTests
    {
        [OverviewDbMySqlFact]
        public async Task SchemaVersionFive_VerifiesCompleteSeed()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.VerifySchemaAsync();
            var shards = await catalogue.ListLocatorShardsAsync();
            Assert.Equal(OverviewDbPlacementLimits.InitialLocatorShardCount, shards.Length);
            Assert.Equal(1UL, await catalogue.GetLocatorBucketShardAsync(0));
            Assert.Equal(1UL, await catalogue.GetLocatorBucketShardAsync(255));
            Assert.Equal(2UL, await catalogue.GetLocatorBucketShardAsync(256));
        }

        [OverviewDbMySqlFact]
        public async Task SchemaVersionThree_IsRejected()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            await using (var session = await database.OpenAsync())
            {
                await using var command = session.CreateCommand();
                command.CommandText = "UPDATE overviewdb_schema SET schema_version = 3 WHERE schema_name = 'placement'";
                await command.ExecuteNonQueryAsync();
            }

            try
            {
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
                var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(() => catalogue.VerifySchemaAsync());
                Assert.Contains("schema version", error.Message, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                await RestoreSchemaVersionAsync(database);
            }
        }

        [OverviewDbMySqlFact]
        public async Task IncompleteBucketMap_FailsClosed()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            await using (var session = await database.OpenAsync())
            {
                await using var command = session.CreateCommand();
                command.CommandText = "DELETE FROM overviewdb_locator_buckets WHERE bucket_id = 0";
                await command.ExecuteNonQueryAsync();
            }

            try
            {
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
                var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(() => catalogue.VerifySchemaAsync());
                Assert.Contains("bucket", error.Message, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                await using var session = await database.OpenAsync();
                await using var restore = session.CreateCommand();
                restore.CommandText =
                    """
                    INSERT INTO overviewdb_locator_buckets (bucket_id, shard_id)
                    SELECT 0, 1
                    WHERE NOT EXISTS (
                      SELECT 1 FROM overviewdb_locator_buckets WHERE bucket_id = 0
                    )
                    """;
                await restore.ExecuteNonQueryAsync();
            }
        }

        [OverviewDbMySqlFact]
        public async Task LiveReads_ReturnOwnerGenerationStateAndBucketMap()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.VerifySchemaAsync();
            var shard = await catalogue.GetLocatorShardAsync(1);
            Assert.Equal(1, shard.ServerId);
            Assert.Equal(1UL, shard.Generation);
            Assert.Equal(OverviewDbLocatorShardState.Open, shard.State);
            Assert.Equal(1UL, await catalogue.GetLocatorBucketShardAsync(0));
            var owned = await catalogue.ListLocallyOwnedLocatorShardsAsync();
            Assert.Equal(OverviewDbPlacementLimits.InitialLocatorShardCount, owned.Length);
        }

        [OverviewDbMySqlFact]
        public async Task PartitionList_IncludesSealedHistoricalPartitions()
        {
            await using var harness = await MySqlPlacementCatalogueTestsHarness.CreateAsync();
            await harness.Catalogue.TransitionOwnershipAsync(
                harness.PartitionId,
                1,
                1,
                OverviewDbPartitionState.Sealed);
            var partitions = await harness.Catalogue.ListPartitionsAsync();
            Assert.Contains(
                partitions,
                partition => partition.PartitionId == harness.PartitionId
                    && partition.State == OverviewDbPartitionState.Sealed);
        }

        [OverviewDbMySqlFact]
        public async Task EndpointRegistration_RecordsAdvertisedLocatorEndpoint()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.VerifySchemaAsync();
            var server = await catalogue.EnsureLocalServerAsync("127.0.0.1:11990", "127.0.0.1:11991");
            Assert.Equal("127.0.0.1:11991", server.LocatorEndpoint);
            var live = await catalogue.GetServerAsync(1);
            Assert.Equal("127.0.0.1:11991", live.LocatorEndpoint);
        }

        [OverviewDbMySqlFact]
        public async Task MarkUnavailable_IsConditionalAndIdempotent()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.VerifySchemaAsync();
            await catalogue.EnsureLocalServerAsync("127.0.0.1:11990", "127.0.0.1:11991");
            try
            {
                var marked = await catalogue.MarkLocatorShardUnavailableAsync(1, 1);
                Assert.Equal(OverviewDbLocatorShardState.Unavailable, marked.State);
                var again = await catalogue.MarkLocatorShardUnavailableAsync(1, 1);
                Assert.Equal(OverviewDbLocatorShardState.Unavailable, again.State);
                var stale = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                    () => catalogue.MarkLocatorShardUnavailableAsync(1, 2));
                Assert.Contains("generation", stale.Message, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                await RestoreShardAsync(database, 1);
            }
        }

        [OverviewDbMySqlFact]
        public async Task CorrectOwner_CanAcquireWriteFence()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.VerifySchemaAsync();
            await catalogue.EnsureLocalServerAsync("127.0.0.1:11990", "127.0.0.1:11991");
            await using var fence = await catalogue.AcquireShardFenceAsync(1, 1);
            await fence.ConfirmHeldAsync();
            var live = await fence.ReadLiveShardAsync();
            Assert.Equal(1, live.ServerId);
            Assert.Equal(1UL, await fence.ReadLiveBucketShardAsync(0));
            var mapped = await fence.ReadLiveBucketShardsAsync([0, 255]);
            Assert.Equal(1UL, mapped[0]);
            Assert.Equal(1UL, mapped[255]);
            var authority = await fence.ReadLiveWriteAuthorityAsync([0, 255]);
            Assert.Equal(1, authority.Shard.ServerId);
            Assert.Equal(1UL, authority.Shard.Generation);
            Assert.Equal(1UL, authority.Buckets[0]);
            Assert.Equal(1UL, authority.Buckets[255]);
            var catalogueMapped = await catalogue.GetLocatorBucketShardsAsync([0, 256]);
            Assert.Equal(1UL, catalogueMapped[0]);
            Assert.Equal(2UL, catalogueMapped[256]);
            var liveShards = await catalogue.GetLocatorShardsAsync([1UL, 2UL]);
            Assert.Equal(1, liveShards[1].ServerId);
            Assert.Equal(1, liveShards[2].ServerId);
            Assert.Equal(1UL, liveShards[1].Generation);
        }

        [OverviewDbMySqlFact]
        public async Task WrongOwner_CannotAcquireWriteFence()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var owner = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await owner.VerifySchemaAsync();
            await owner.EnsureLocalServerAsync("127.0.0.1:11990", "127.0.0.1:11991");
            var other = new MySqlOverviewDbPlacementCatalogue(database, 2);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(() => other.AcquireShardFenceAsync(1, 1));
            Assert.Contains("owner", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [OverviewDbMySqlFact]
        public async Task StaleGeneration_CannotAcquireWriteFence()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.VerifySchemaAsync();
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(() => catalogue.AcquireShardFenceAsync(1, 99));
            Assert.Contains("generation", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [OverviewDbMySqlFact]
        public async Task ShardFence_UsesLocatorLockAndNotPartitionLock()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.VerifySchemaAsync();
            await using var fence = await catalogue.AcquireShardFenceAsync(1, 1);
            await using var session = await database.OpenAsync();
            await using var locator = session.CreateCommand();
            locator.CommandText = "SELECT IS_USED_LOCK('overviewdb:l:1')";
            var locatorHolder = await locator.ExecuteScalarAsync();
            Assert.NotNull(locatorHolder);
            Assert.NotEqual(DBNull.Value, locatorHolder);

            await using var partition = session.CreateCommand();
            partition.CommandText = "SELECT IS_USED_LOCK('overviewdb:p:1')";
            var partitionHolder = await partition.ExecuteScalarAsync();
            Assert.True(partitionHolder is null or DBNull);
        }

        [OverviewDbMySqlFact]
        public async Task NamedLockLost_ConfirmHeldFailsClosed()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.VerifySchemaAsync();
            await using var fence = await catalogue.AcquireShardFenceAsync(1, 1);
            await using var session = await database.OpenAsync();
            await using var holder = session.CreateCommand();
            holder.CommandText = "SELECT IS_USED_LOCK('overviewdb:l:1')";
            var connectionId = await holder.ExecuteScalarAsync();
            Assert.NotNull(connectionId);
            Assert.NotEqual(DBNull.Value, connectionId);
            await using var kill = session.CreateCommand();
            kill.CommandText = "KILL " + Convert.ToInt64(connectionId, System.Globalization.CultureInfo.InvariantCulture)
                .ToString(System.Globalization.CultureInfo.InvariantCulture);
            await kill.ExecuteNonQueryAsync();
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(() => fence.ConfirmHeldAsync());
            Assert.Contains("fail closed", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [OverviewDbMySqlFact]
        public async Task TwoSessions_CannotHoldTheSameShardLock()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var first = new MySqlOverviewDbPlacementCatalogue(database, 1);
            var second = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await first.VerifySchemaAsync();
            await using var held = await first.AcquireShardFenceAsync(1, 1);
            var pending = second.AcquireShardFenceAsync(1, 1);
            Assert.False(pending.IsCompleted);
            await held.DisposeAsync();
            await using var acquired = await pending;
            await acquired.ConfirmHeldAsync();
        }

        [OverviewDbMySqlFact]
        public async Task FencedLocalWrite_SucceedsForRecordedOwner()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.VerifySchemaAsync();
            await catalogue.EnsureLocalServerAsync("127.0.0.1:11990", "127.0.0.1:11991");
            var directory = LocatorTestSupport.CreateDataDirectory();
            var messageId = LocatorTestSupport.MessageId("live-fence");
            var shardId = await catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId));
            var shard = await catalogue.GetLocatorShardAsync(shardId);
            try
            {
                await using var store = await LocatorShardStore.OpenAsync(LocatorTestSupport.Options(directory, shardId));
                await catalogue.MarkLocatorShardStoreInitializedAsync(shardId, shard.Generation);
                await using var facade = new LocatorFencedShard(catalogue, store, shard.Generation);
                var status = await facade.UpsertAsync(messageId, LocatorTestSupport.Group("alt.test"), 3, 10);
                Assert.Equal(LocatorUpsertStatus.Inserted, status);
            }
            finally
            {
                await RestoreShardAsync(database, shardId);
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task CatalogueOutage_FailsClosed()
        {
            var database = new NntpDbService(
                new MySqlNntpDbConnectionFactory(),
                Options.Create(new NntpDbOptions
                {
                    ConnectionString = "Server=127.0.0.1;Port=1;Database=nntp;User ID=overviewdb;Password=unused;Connection Timeout=1",
                    StartupTimeout = TimeSpan.FromSeconds(2),
                }),
                NullLogger<NntpDbService>.Instance);
            await Assert.ThrowsAnyAsync<Exception>(() => database.StartAsync(CancellationToken.None));
        }

        private static async Task RestoreSchemaVersionAsync(NntpDbService database)
        {
            await using var session = await database.OpenAsync();
            await using var restore = session.CreateCommand();
            restore.CommandText = "UPDATE overviewdb_schema SET schema_version = 5 WHERE schema_name = 'placement'";
            await restore.ExecuteNonQueryAsync();
        }

        private static async Task RestoreShardAsync(NntpDbService database, ulong shardId)
        {
            await using var session = await database.OpenAsync();
            await using var restore = session.CreateCommand();
            restore.CommandText =
                """
                UPDATE overviewdb_locator_shards
                SET server_id = 1, generation = 1, state = 'Open', store_initialized = 0
                WHERE shard_id = @shard_id
                """;
            OverviewDbUnsigned64.Add(restore, "@shard_id", shardId);
            await restore.ExecuteNonQueryAsync();
        }

        private sealed class MySqlPlacementCatalogueTestsHarness : IAsyncDisposable
        {
            private MySqlPlacementCatalogueTestsHarness(
                NntpDbService database,
                MySqlOverviewDbPlacementCatalogue catalogue,
                ulong newsgroupId,
                ulong partitionId)
            {
                Database = database;
                Catalogue = catalogue;
                NewsgroupId = newsgroupId;
                PartitionId = partitionId;
            }

            public NntpDbService Database { get; }

            public MySqlOverviewDbPlacementCatalogue Catalogue { get; }

            public ulong NewsgroupId { get; }

            public ulong PartitionId { get; }

            public static async Task<MySqlPlacementCatalogueTestsHarness> CreateAsync()
            {
                var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
                await catalogue.VerifySchemaAsync();
                await catalogue.EnsureLocalServerAsync("overviewdb-test");
                var newsgroupId = OverviewDbMySqlIntegration.UniqueId();
                var partitionId = OverviewDbMySqlIntegration.UniqueId();
                await catalogue.CreateNewsgroupWithTailAsync(
                    newsgroupId,
                    System.Text.Encoding.ASCII.GetBytes(
                        "d6.stage3." + newsgroupId.ToString(System.Globalization.CultureInfo.InvariantCulture)),
                    partitionId,
                    8);
                return new MySqlPlacementCatalogueTestsHarness(database, catalogue, newsgroupId, partitionId);
            }

            public async ValueTask DisposeAsync()
            {
                try
                {
                    await using var session = await Database.OpenAsync();
                    await DeleteAsync(session, "DELETE FROM overviewdb_grants WHERE newsgroup_id = @id", NewsgroupId);
                    await DeleteAsync(session, "UPDATE overviewdb_newsgroups SET tail_partition_id = NULL WHERE newsgroup_id = @id", NewsgroupId);
                    await DeleteAsync(session, "DELETE FROM overviewdb_tail_successors WHERE newsgroup_id = @id", NewsgroupId);
                    await DeleteAsync(session, "DELETE FROM overviewdb_producer_streams WHERE partition_id IN (SELECT partition_id FROM overviewdb_partitions WHERE newsgroup_id = @id)", NewsgroupId);
                    await DeleteAsync(session, "DELETE FROM overviewdb_partitions WHERE newsgroup_id = @id", NewsgroupId);
                    await DeleteAsync(session, "DELETE FROM overviewdb_newsgroups WHERE newsgroup_id = @id", NewsgroupId);
                }
                finally
                {
                    await Database.DisposeAsync();
                }
            }

            private static async Task DeleteAsync(INntpDbSession session, string sql, ulong id)
            {
                await using var command = session.CreateCommand();
                command.CommandText = sql;
                OverviewDbUnsigned64.Add(command, "@id", id);
                await command.ExecuteNonQueryAsync();
            }
        }
    }
}

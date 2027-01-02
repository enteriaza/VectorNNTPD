using System.Data;
using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using MySqlConnector;
using VectorNNTPD.Common.Configuration;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Catalogue;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;

namespace VectorNNTPD.OverviewDbService.Tests.Placement
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class MySqlPlacementCatalogueTests
    {
        [OverviewDbMySqlFact]
        public async Task Schema_CreateAndVerify_Succeeds()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
            await catalogue.VerifySchemaAsync();
            var server = await catalogue.EnsureLocalServerAsync("overviewdb-test");
            Assert.Equal(1, server.ServerId);
        }

        [OverviewDbMySqlFact]
        public async Task NewsgroupAndPartition_AreDistinctFromServerIdentity()
        {
            await using var harness = await Harness.CreateAsync();
            var partition = await harness.Catalogue.GetPartitionAsync(harness.PartitionId);
            var group = await harness.Catalogue.GetNewsgroupAsync(harness.NewsgroupId);
            Assert.Equal(harness.NewsgroupId, partition.NewsgroupId);
            Assert.Equal(harness.PartitionId, group.TailPartitionId);
            Assert.Equal(1, partition.ServerId);
            Assert.NotEqual((ulong)partition.ServerId, partition.PartitionId);
        }

        [OverviewDbMySqlFact]
        public async Task OpenTail_IsUniquePerNewsgroup()
        {
            await using var harness = await Harness.CreateAsync();
            await using var session = await harness.Database.OpenAsync();
            await using var command = session.CreateCommand();
            command.CommandText =
                """
                INSERT INTO overviewdb_partitions
                  (partition_id, newsgroup_id, server_id, generation, state, drain_state, range_low, range_high,
                   grant_id, grant_low, grant_high, next_article_number)
                VALUES
                  (@partition_id, @newsgroup_id, 1, 1, 'Open', 'None', 1, NULL, NULL, NULL, NULL, 1)
                """;
            OverviewDbUnsigned64.Add(command, "@partition_id", harness.PartitionId + 1UL);
            OverviewDbUnsigned64.Add(command, "@newsgroup_id", harness.NewsgroupId);
            var error = await Assert.ThrowsAsync<MySqlException>(() => command.ExecuteNonQueryAsync());
            Assert.Contains("Duplicate", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [OverviewDbMySqlFact]
        public async Task Grant_IsPersistedAndRecoveredWithoutReissue()
        {
            await using var harness = await Harness.CreateAsync(grantSize: 8);
            var first = await harness.Catalogue.EnsureGrantAsync(harness.NewsgroupId, harness.PartitionId, 1);
            var second = await harness.Catalogue.EnsureGrantAsync(harness.NewsgroupId, harness.PartitionId, 1);
            Assert.Equal(first.GrantId, second.GrantId);
            Assert.Equal(1UL, first.GrantLow);
            Assert.Equal(8UL, first.GrantHigh);
            var group = await harness.Catalogue.GetNewsgroupAsync(harness.NewsgroupId);
            Assert.Equal(9UL, group.NextUnallocated);
        }

        [OverviewDbMySqlFact]
        public async Task ConcurrentGrantRequests_DoNotOverlap()
        {
            await using var harness = await Harness.CreateAsync(grantSize: 4);
            var other = new MySqlOverviewDbPlacementCatalogue(harness.Database, 1);
            var first = harness.Catalogue.EnsureGrantAsync(harness.NewsgroupId, harness.PartitionId, 1);
            var second = other.EnsureGrantAsync(harness.NewsgroupId, harness.PartitionId, 1);
            var grants = await Task.WhenAll(first, second);
            Assert.Equal(grants[0].GrantId, grants[1].GrantId);
            Assert.Equal(grants[0].GrantLow, grants[1].GrantLow);
            Assert.Equal(grants[0].GrantHigh, grants[1].GrantHigh);
        }

        [OverviewDbMySqlFact]
        public async Task Restart_KeepsUnusedGrantNumbersOnTheSameGrant()
        {
            await using var harness = await Harness.CreateAsync(grantSize: 10);
            var grant = await harness.Catalogue.EnsureGrantAsync(harness.NewsgroupId, harness.PartitionId, 1);
            await harness.Catalogue.PersistNextArticleNumberAsync(harness.PartitionId, 1, 4);
            var recovered = await harness.Catalogue.EnsureGrantAsync(harness.NewsgroupId, harness.PartitionId, 1);
            Assert.Equal(grant.GrantId, recovered.GrantId);
            var partition = await harness.Catalogue.GetPartitionAsync(harness.PartitionId);
            Assert.Equal(4UL, partition.NextArticleNumber);
            var group = await harness.Catalogue.GetNewsgroupAsync(harness.NewsgroupId);
            Assert.Equal(11UL, group.NextUnallocated);
        }

        [OverviewDbMySqlFact]
        public async Task LostGrantResponse_RetryReturnsTheCommittedGrant()
        {
            await using var harness = await Harness.CreateAsync(grantSize: 5);
            var committed = await harness.Catalogue.EnsureGrantAsync(harness.NewsgroupId, harness.PartitionId, 1);
            var recovered = await harness.Catalogue.EnsureGrantAsync(harness.NewsgroupId, harness.PartitionId, 1);
            Assert.Equal(committed.GrantId, recovered.GrantId);
            Assert.Equal(committed.GrantLow, recovered.GrantLow);
        }

        [OverviewDbMySqlFact]
        public async Task ExhaustionAndUlongRange_RoundTripThroughMySql()
        {
            await using var harness = await Harness.CreateAsync(grantSize: 4);
            await using (var session = await harness.Database.OpenAsync())
            {
                await using var command = session.CreateCommand();
                command.CommandText =
                    """
                    UPDATE overviewdb_newsgroups
                    SET next_unallocated = @next, grant_size = @grant_size, allocation_exhausted = 0
                    WHERE newsgroup_id = @id
                    """;
                OverviewDbUnsigned64.Add(command, "@next", (ulong)long.MaxValue + 1UL);
                OverviewDbUnsigned64.Add(command, "@grant_size", 8);
                OverviewDbUnsigned64.Add(command, "@id", harness.NewsgroupId);
                await command.ExecuteNonQueryAsync();
            }

            var grant = await harness.Catalogue.EnsureGrantAsync(harness.NewsgroupId, harness.PartitionId, 1);
            Assert.Equal((ulong)long.MaxValue + 1UL, grant.GrantLow);
            Assert.True(grant.GrantHigh > (ulong)long.MaxValue);

            await using (var session = await harness.Database.OpenAsync())
            {
                await using var command = session.CreateCommand();
                command.CommandText =
                    """
                    UPDATE overviewdb_partitions
                    SET grant_id = NULL, grant_low = NULL, grant_high = NULL, next_article_number = 1
                    WHERE partition_id = @id
                    """;
                OverviewDbUnsigned64.Add(command, "@id", harness.PartitionId);
                await command.ExecuteNonQueryAsync();
                await using var exhaust = session.CreateCommand();
                exhaust.CommandText =
                    """
                    UPDATE overviewdb_newsgroups
                    SET next_unallocated = @next, grant_size = 4, allocation_exhausted = 0
                    WHERE newsgroup_id = @id
                    """;
                OverviewDbUnsigned64.Add(exhaust, "@next", ulong.MaxValue - 1UL);
                OverviewDbUnsigned64.Add(exhaust, "@id", harness.NewsgroupId);
                await exhaust.ExecuteNonQueryAsync();
            }

            var last = await harness.Catalogue.EnsureGrantAsync(harness.NewsgroupId, harness.PartitionId, 1);
            Assert.Equal(ulong.MaxValue, last.GrantHigh);
            var exhausted = await harness.Catalogue.GetNewsgroupAsync(harness.NewsgroupId);
            Assert.True(exhausted.AllocationExhausted);
            await harness.Catalogue.PersistNextArticleNumberAsync(harness.PartitionId, 1, 0);
            await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.Catalogue.EnsureGrantAsync(harness.NewsgroupId, harness.PartitionId, 1));
        }

        [OverviewDbMySqlFact]
        public async Task UnsignedTableRoundTrip_PreservesValuesAboveLongMaxValue()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            await using var session = await database.OpenAsync();
            await using var command = session.CreateCommand();
            command.CommandText = "SELECT CAST(@v AS UNSIGNED)";
            OverviewDbUnsigned64.Add(command, "@v", ulong.MaxValue);
            var raw = await command.ExecuteScalarAsync();
            Assert.Equal(ulong.MaxValue, OverviewDbUnsigned64.FromProviderValue(raw, "v"));
        }

        [OverviewDbMySqlFact]
        public async Task StaleGeneration_IsRejected()
        {
            await using var harness = await Harness.CreateAsync();
            await harness.Catalogue.TransitionOwnershipAsync(harness.PartitionId, 1, 1, OverviewDbPartitionState.Open);
            await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => harness.Catalogue.AcquireAppendFenceAsync(harness.PartitionId, 1));
            var fence = await harness.Catalogue.AcquireAppendFenceAsync(harness.PartitionId, 2);
            await fence.DisposeAsync();
        }

        [OverviewDbMySqlFact]
        public async Task OwnershipChange_WaitsForAppendFence()
        {
            await using var harness = await Harness.CreateAsync();
            var fence = await harness.Catalogue.AcquireAppendFenceAsync(harness.PartitionId, 1);
            var switched = false;
            var transition = Task.Run(async () =>
            {
                await harness.Catalogue.TransitionOwnershipAsync(harness.PartitionId, 1, 1, OverviewDbPartitionState.Open);
                switched = true;
            });
            await Task.Delay(200);
            Assert.False(switched);
            Assert.False(transition.IsCompleted);
            await fence.DisposeAsync();
            await transition;
            Assert.True(switched);
            var live = await harness.Catalogue.GetPartitionAsync(harness.PartitionId);
            Assert.Equal(2UL, live.Generation);
        }

        [OverviewDbMySqlFact]
        public async Task CatalogueUnavailable_FailsClosed()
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

        [OverviewDbMySqlFact]
        public async Task SchemaUpgradeFailure_FailsClosed()
        {
            await using var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            await using (var session = await database.OpenAsync())
            {
                await using var command = session.CreateCommand();
                command.CommandText = "UPDATE overviewdb_schema SET schema_version = 99 WHERE schema_name = 'placement'";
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
                await using var session = await database.OpenAsync();
                await using var restore = session.CreateCommand();
                restore.CommandText = "UPDATE overviewdb_schema SET schema_version = 5 WHERE schema_name = 'placement'";
                await restore.ExecuteNonQueryAsync();
            }
        }

        [OverviewDbMySqlFact]
        public async Task FencedIngest_RejectsStaleOwnerAndDoesNotAppend()
        {
            await using var harness = await Harness.CreateAsync(grantSize: 16);
            var directory = PartitionTestSupport.CreateDirectory();
            try
            {
                await using (var partition = await OverviewPartition.OpenAsync(new PartitionOptions
                {
                    Directory = directory,
                    PartitionId = harness.PartitionId,
                    Placement = harness.Catalogue,
                    MaxPendingRecords = 1,
                    CommitInterval = TimeSpan.Zero,
                }))
                {
                    await partition.FinaliseAsync();
                    await partition.IngestAsync(
                        PartitionTestSupport.Batch(1, 1, ("<d2-fence@example.com>", harness.GroupName, 10)));
                    Assert.Equal(1, partition.RecordCount);
                }

                var destination = new MySqlOverviewDbPlacementCatalogue(harness.Database, 2);
                await destination.EnsureLocalServerAsync("overviewdb-dest");
                await harness.Catalogue.TransitionOwnershipAsync(harness.PartitionId, 1, 2, OverviewDbPartitionState.Open);
                var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                    () => OverviewPartition.OpenAsync(new PartitionOptions
                    {
                        Directory = directory,
                        PartitionId = harness.PartitionId,
                        Placement = harness.Catalogue,
                    }));
                Assert.Contains("owner", error.Message, StringComparison.OrdinalIgnoreCase);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [OverviewDbMySqlFact]
        public async Task FenceConnectionLoss_CannotConfirmHoldAndReleasesTheNamedLock()
        {
            await using var harness = await Harness.CreateAsync();
            var fence = await harness.Catalogue.AcquireAppendFenceAsync(harness.PartitionId, 1);
            await fence.ConfirmHeldAsync();
            long holderId;
            await using (var session = await harness.Database.OpenAsync())
            {
                await using var command = session.CreateCommand();
                command.CommandText = "SELECT IS_USED_LOCK(@name)";
                command.Parameters.AddWithValue(
                    "@name",
                    "overviewdb:p:" + harness.PartitionId.ToString(System.Globalization.CultureInfo.InvariantCulture));
                var used = await command.ExecuteScalarAsync();
                Assert.NotNull(used);
                Assert.NotEqual(DBNull.Value, used);
                holderId = Convert.ToInt64(used, System.Globalization.CultureInfo.InvariantCulture);
            }

            await using (var session = await harness.Database.OpenAsync())
            {
                await using var kill = session.CreateCommand();
                kill.CommandText = "KILL " + holderId.ToString(System.Globalization.CultureInfo.InvariantCulture);
                await kill.ExecuteNonQueryAsync();
            }

            await Assert.ThrowsAsync<OverviewDbPlacementException>(() => fence.ConfirmHeldAsync());
            await fence.DisposeAsync();
            var replacement = await harness.Catalogue.AcquireAppendFenceAsync(harness.PartitionId, 1);
            await replacement.ConfirmHeldAsync();
            await replacement.DisposeAsync();
        }

        [OverviewDbMySqlFact]
        public async Task OpenPartition_CannotAppendAfterGenerationTransition()
        {
            await using var harness = await Harness.CreateAsync(grantSize: 16);
            var directory = PartitionTestSupport.CreateDirectory();
            try
            {
                await using var partition = await OverviewPartition.OpenAsync(new PartitionOptions
                {
                    Directory = directory,
                    PartitionId = harness.PartitionId,
                    Placement = harness.Catalogue,
                    MaxPendingRecords = 1,
                    CommitInterval = TimeSpan.Zero,
                });
                await partition.FinaliseAsync();
                await partition.IngestAsync(
                    PartitionTestSupport.Batch(1, 1, ("<d2-live@example.com>", harness.GroupName, 10)));
                Assert.Equal(1, partition.RecordCount);
                await harness.Catalogue.TransitionOwnershipAsync(
                    harness.PartitionId,
                    1,
                    1,
                    OverviewDbPartitionState.Open);
                var error = await Assert.ThrowsAsync<OverviewStoreException>(
                    () => partition.IngestAsync(
                        PartitionTestSupport.Batch(1, 2, ("<d2-stale@example.com>", harness.GroupName, 11))));
                Assert.Contains("generation", error.ToString(), StringComparison.OrdinalIgnoreCase);
                Assert.Equal(1, partition.RecordCount);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [OverviewDbMySqlFact]
        public async Task Destination_IsNotWritableBeforeRecordedTransition()
        {
            await using var harness = await Harness.CreateAsync();
            var destination = new MySqlOverviewDbPlacementCatalogue(harness.Database, 2);
            await destination.EnsureLocalServerAsync("overviewdb-dest");
            await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => destination.EnsureLocalOwnerAsync(harness.PartitionId));
            await harness.Catalogue.TransitionOwnershipAsync(
                harness.PartitionId,
                1,
                2,
                OverviewDbPartitionState.Open);
            var owned = await destination.EnsureLocalOwnerAsync(harness.PartitionId);
            Assert.Equal(2, owned.ServerId);
            Assert.Equal(2UL, owned.Generation);
        }

        private sealed class Harness : IAsyncDisposable
        {
            private Harness(
                NntpDbService database,
                MySqlOverviewDbPlacementCatalogue catalogue,
                ulong newsgroupId,
                ulong partitionId,
                string groupName)
            {
                Database = database;
                Catalogue = catalogue;
                NewsgroupId = newsgroupId;
                PartitionId = partitionId;
                GroupName = groupName;
            }

            public NntpDbService Database { get; }

            public MySqlOverviewDbPlacementCatalogue Catalogue { get; }

            public ulong NewsgroupId { get; }

            public ulong PartitionId { get; }

            public string GroupName { get; }

            public static async Task<Harness> CreateAsync(ulong grantSize = 16)
            {
                var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
                await catalogue.VerifySchemaAsync();
                await catalogue.EnsureLocalServerAsync("overviewdb-test");
                var newsgroupId = OverviewDbMySqlIntegration.UniqueId();
                var partitionId = OverviewDbMySqlIntegration.UniqueId();
                var groupName = "d2.test." + newsgroupId.ToString(System.Globalization.CultureInfo.InvariantCulture);
                await catalogue.CreateNewsgroupWithTailAsync(
                    newsgroupId,
                    Encoding.ASCII.GetBytes(groupName),
                    partitionId,
                    grantSize);
                return new Harness(database, catalogue, newsgroupId, partitionId, groupName);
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

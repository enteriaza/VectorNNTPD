using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.Common.Core;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Membership;

namespace VectorNNTPD.OverviewDbService.Tests.Hosting
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class OverviewDbLiveProductionHostTests
    {
        [OverviewDbMySqlFact]
        public async Task LiveProductionHost_PublishesMembershipThroughNormalLifecycle()
        {
            var connectionString = OverviewDbMySqlIntegration.TryGetConnectionString()
                ?? throw new InvalidOperationException(OverviewDbMySqlIntegration.SkipReason);
            var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var newsgroupId = OverviewDbMySqlIntegration.UniqueId();
            var partitionId = OverviewDbMySqlIntegration.UniqueId();
            var name = "d5.host." + newsgroupId.ToString(System.Globalization.CultureInfo.InvariantCulture);
            try
            {
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
                await catalogue.VerifySchemaAsync();
                await catalogue.CreateNewsgroupWithTailAsync(newsgroupId, Encoding.ASCII.GetBytes(name), partitionId, 8);
                using var host = OverviewDbHostTestSupport.CreateHost(
                    directory,
                    extra: new Dictionary<string, string?> { ["ConnectionStrings:NntpDB"] = connectionString },
                    useInfrastructureFakes: false);
                await host.StartAsync(TestContext.Current.CancellationToken);
                Assert.Equal(ApplicationState.Running, host.Services.GetRequiredService<ApplicationLifecycle>().State);

                var endpoint = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value.QueryEndpoint;
                using var journal = OverviewPublisherJournal.Open(Path.Combine(directory, "journal"));
                var entry = journal.Append(MembershipLiveHarness.CreateRecord("<live-host@example.com>", name));
                var partition = await catalogue.GetPartitionAsync(partitionId);
                var client = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(10));
                var publish = await client.CallAsync(
                    endpoint,
                    OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                    {
                        Article = OverviewArticleV1Codec.Decode(entry.Payload),
                        Newsgroup = Encoding.ASCII.GetBytes(name),
                        ProducerId = journal.ProducerId,
                        ProducerSeq = 1,
                        PartitionId = partitionId,
                        ServerId = 1,
                        Generation = partition.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(entry.Payload)).MessageId)),
                    }),
                    TestContext.Current.CancellationToken);
                Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, publish.Status);
                Assert.Equal(1UL, publish.ProducerSeq);

                await host.StopAsync(TestContext.Current.CancellationToken);
                await using var session = await database.OpenAsync();
                await DeleteAsync(session, "DELETE FROM overviewdb_grants WHERE newsgroup_id = @id", newsgroupId);
                await DeleteAsync(session, "UPDATE overviewdb_newsgroups SET tail_partition_id = NULL WHERE newsgroup_id = @id", newsgroupId);
                await DeleteAsync(session, "DELETE FROM overviewdb_tail_successors WHERE newsgroup_id = @id", newsgroupId);
                await DeleteAsync(session, "DELETE FROM overviewdb_producer_streams WHERE partition_id IN (SELECT partition_id FROM overviewdb_partitions WHERE newsgroup_id = @id)", newsgroupId);
                await DeleteAsync(session, "DELETE FROM overviewdb_partitions WHERE newsgroup_id = @id", newsgroupId);
                await DeleteAsync(session, "DELETE FROM overviewdb_newsgroups WHERE newsgroup_id = @id", newsgroupId);
            }
            finally
            {
                try
                {
                    await OverviewDbMySqlIntegration.RestoreLabLocatorShardSeedAsync(database);
                }
                finally
                {
                    await database.DisposeAsync();
                    Directory.Delete(directory, recursive: true);
                }
            }
        }

        private static async Task DeleteAsync(VectorNNTPD.Common.NntpDb.INntpDbSession session, string sql, ulong id)
        {
            await using var command = session.CreateCommand();
            command.CommandText = sql;
            OverviewDbUnsigned64.Add(command, "@id", id);
            await command.ExecuteNonQueryAsync();
        }
    }
}

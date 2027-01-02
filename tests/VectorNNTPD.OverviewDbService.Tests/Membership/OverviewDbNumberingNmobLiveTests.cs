using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Core;
using VectorNNTPD.Common.Messaging.Numbering;
using VectorNNTPD.Common.Messaging.RabbitMq;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Hosting;

namespace VectorNNTPD.OverviewDbService.Tests.Membership
{
    /// <summary>
    /// Live OverviewDB NMOB consume: NumberingService memberships become reader-visible catalogue entries.
    /// </summary>
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class OverviewDbNumberingNmobLiveTests
    {
        [OverviewDbMySqlFact]
        public async Task LiveNmob_CommitsAuthoritativeNumber_AndDuplicateKeepsOriginal()
        {
            var connectionString = OverviewDbMySqlIntegration.TryGetConnectionString()
                ?? throw new InvalidOperationException(OverviewDbMySqlIntegration.SkipReason);
            var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var newsgroupId = OverviewDbMySqlIntegration.UniqueId();
            var partitionId = OverviewDbMySqlIntegration.UniqueId();
            var name = "d5.nmob." + newsgroupId.ToString(System.Globalization.CultureInfo.InvariantCulture);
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

                using var journal = OverviewPublisherJournal.Open(Path.Combine(directory, "journal"));
                var entry = journal.Append(MembershipLiveHarness.CreateRecord("<live-nmob@example.com>", name));
                var article = OverviewArticleV1Codec.Decode(entry.Payload);
                await PublishNmobAsync(host, name, article, entry.Payload, articleNumber: 17);

                var endpoint = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value.QueryEndpoint;
                var client = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(10));
                var generation = (await catalogue.GetPartitionAsync(partitionId)).Generation;
                var lookup = await WaitForPresentAsync(client, endpoint, name, "<live-nmob@example.com>", partitionId, generation);
                Assert.Equal(17UL, lookup.ArticleNumber);

                await PublishNmobAsync(host, name, article, entry.Payload, articleNumber: 17);
                var duplicate = await WaitForPresentAsync(client, endpoint, name, "<live-nmob@example.com>", partitionId, generation);
                Assert.Equal(17UL, duplicate.ArticleNumber);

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

        private static async Task PublishNmobAsync(
            Microsoft.Extensions.Hosting.IHost host,
            string group,
            OverviewArticleV1 article,
            byte[] payload,
            ulong articleNumber)
        {
            var rabbit = host.Services.GetRequiredService<IRabbitMqService>();
            Assert.True(rabbit.TryGetCurrent(out var handle) && handle.IsCurrent);
            var groupOctets = Encoding.ASCII.GetBytes(group);
            var groupHash = new byte[NumberingLimits.HashLength];
            var messageIdHash = new byte[NumberingLimits.HashLength];
            NumberingIdentity.HashGroup(groupOctets, groupHash);
            NumberingIdentity.HashMessageId(article.MessageId, messageIdHash);
            var body = NmobCodec.Encode(
                1,
                [
                    new NmobRecord
                    {
                        OwnerGeneration = 1,
                        AllocationGeneration = articleNumber,
                        ArticleNumber = articleNumber,
                        GroupHash = groupHash,
                        MessageIdHash = messageIdHash,
                        GroupOctets = groupOctets,
                        OverviewPayload = payload,
                    },
                ]);
            await using var publisher = await handle.Connection.CreatePublishChannelAsync(
                handle.Generation,
                TestContext.Current.CancellationToken);
            await publisher.PublishConfirmedAsync(
                new RabbitMqConfirmedPublication(
                    NumberingTopology.Exchange,
                    NumberingTopology.OverviewDbInputQueue,
                    Guid.NewGuid().ToString("N"),
                    AppId: null,
                    CorrelationId: null,
                    ContentType: "application/octet-stream",
                    RequestIdHeader: null,
                    ExpirationMilliseconds: string.Empty,
                    Persistent: true,
                    Mandatory: true,
                    body),
                TestContext.Current.CancellationToken);
        }

        private static async Task<OverviewMembershipRpcResponse> WaitForPresentAsync(
            OverviewMembershipRpcClient client,
            string endpoint,
            string group,
            string messageId,
            ulong partitionId,
            ulong generation)
        {
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(20));
            OverviewMembershipRpcResponse? last = null;
            while (!cts.IsCancellationRequested)
            {
                last = await client.CallAsync(
                    endpoint,
                    OverviewMembershipRpc.EncodeLookup(
                        Encoding.ASCII.GetBytes(group),
                        Encoding.ASCII.GetBytes(messageId),
                        partitionId,
                        serverId: 1,
                        generation),
                    cts.Token);
                if (last.Status == (byte)OverviewMembershipLookupStatus.Present)
                {
                    return last;
                }

                await Task.Delay(100, cts.Token);
            }

            throw new TimeoutException("OverviewDB did not commit the NMOB membership. Last status=" + last?.Status);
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

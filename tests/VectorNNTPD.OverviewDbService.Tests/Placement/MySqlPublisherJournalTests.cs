using System.Text;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Catalogue;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;

namespace VectorNNTPD.OverviewDbService.Tests.Placement
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class MySqlPublisherJournalTests
    {
        [OverviewDbMySqlFact]
        public async Task LiveCatalogue_LostResponseReconcilesOriginalGrant()
        {
            await using var harness = await LiveHarness.CreateAsync();
            var journalDir = Path.Combine(harness.Root, "journal");
            using var journal = OverviewPublisherJournal.Open(journalDir);
            var entry = journal.Append(CreateRecord("<mysql-d4@example.com>", harness.GroupName));
            var group = journal.GetMemberships(entry.ProducerSeq)[0].Newsgroup;
            var target = await harness.FanOut.ResolveTargetAsync(group, TestContext.Current.CancellationToken);
            journal.RecordMembershipResolved(
                entry.ProducerSeq,
                group,
                target.NewsgroupId,
                target.PartitionId,
                target.ServerId,
                target.Generation);
            journal.AssignMembershipSequence(entry.ProducerSeq, group);
            var frozen = journal.GetMembership(entry.ProducerSeq, group)!;

            var committed = await harness.FanOut.PublishFrozenAsync(
                FanOutTestSupport.Article("<mysql-d4@example.com>", harness.GroupName),
                group,
                journal.ProducerId,
                frozen.ProducerSeq,
                frozen.PartitionId,
                frozen.Generation,
                TestContext.Current.CancellationToken);
            Assert.Equal(OverviewMembershipState.Durable, committed.State);
            journal.RecordMembershipAllocated(entry.ProducerSeq, group, committed.ArticleNumber);

            journal.Dispose();
            using var recovered = OverviewPublisherJournal.Open(journalDir);
            var publication = new OverviewMembershipPublication(
                recovered,
                new OverviewDbLocalMembershipSink(harness.FanOut));
            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq, TestContext.Current.CancellationToken));
            var membership = Assert.Single(recovered.GetMemberships(entry.ProducerSeq));
            Assert.Equal(committed.ArticleNumber, membership.ArticleNumber);
            Assert.Equal(frozen.ProducerSeq, membership.ProducerSeq);
            Assert.Equal(frozen.PartitionId, membership.PartitionId);
            Assert.Equal(frozen.Generation, membership.Generation);
        }

        private static ArticleRecord CreateRecord(string messageId, string newsgroups)
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: " + messageId + "\r\n" +
                "Newsgroups: " + newsgroups + "\r\n" +
                "From: user@example.test\r\n" +
                "Subject: journal-test\r\n" +
                "\r\n" +
                "body\r\n";
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser("nntpd01.usenet.ninja"),
                Encoding.ASCII.GetBytes(destuffed));
            Assert.True(created.IsAccepted);
            return created.Record;
        }

        private sealed class LiveHarness : IAsyncDisposable
        {
            private LiveHarness(string root, string groupName)
            {
                Root = root;
                GroupName = groupName;
            }

            public string Root { get; }

            public string GroupName { get; }

            public OverviewMembershipFanOut FanOut { get; private set; } = null!;

            private OverviewStore? _store;

            public static async Task<LiveHarness> CreateAsync()
            {
                var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
                await catalogue.VerifySchemaAsync();
                await catalogue.EnsureLocalServerAsync("overviewdb-d4-1");
                var newsgroupId = OverviewDbMySqlIntegration.UniqueId();
                var partitionId = OverviewDbMySqlIntegration.UniqueId();
                var name = "d4.test." + newsgroupId.ToString(System.Globalization.CultureInfo.InvariantCulture);
                await catalogue.CreateNewsgroupWithTailAsync(newsgroupId, Encoding.ASCII.GetBytes(name), partitionId, 8);
                var root = Path.Combine(Path.GetTempPath(), "overviewdb-mysql-d4-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(root);
                var store = await OverviewStore.OpenAsync(
                    Path.Combine(root, "server-1"),
                    new PartitionOptions
                    {
                        Directory = root,
                        Placement = catalogue,
                        MaxPendingRecords = 1,
                        CommitInterval = TimeSpan.Zero,
                    });
                var harness = new LiveHarness(root, name)
                {
                    FanOut = new OverviewMembershipFanOut(catalogue, new Dictionary<int, OverviewStore> { [1] = store }),
                    _store = store,
                    _database = database,
                    _newsgroupId = newsgroupId,
                };
                return harness;
            }

            private VectorNNTPD.Common.NntpDb.NntpDbService? _database;
            private ulong _newsgroupId;

            public async ValueTask DisposeAsync()
            {
                if (_store is not null)
                {
                    await _store.DisposeAsync();
                }

                if (_database is not null)
                {
                    try
                    {
                        await using var session = await _database.OpenAsync();
                        await DeleteAsync(session, "DELETE FROM overviewdb_grants WHERE newsgroup_id = @id", _newsgroupId);
                        await DeleteAsync(session, "UPDATE overviewdb_newsgroups SET tail_partition_id = NULL WHERE newsgroup_id = @id", _newsgroupId);
                        await DeleteAsync(session, "DELETE FROM overviewdb_tail_successors WHERE newsgroup_id = @id", _newsgroupId);
                        await DeleteAsync(session, "DELETE FROM overviewdb_producer_streams WHERE partition_id IN (SELECT partition_id FROM overviewdb_partitions WHERE newsgroup_id = @id)", _newsgroupId);
                        await DeleteAsync(session, "DELETE FROM overviewdb_partitions WHERE newsgroup_id = @id", _newsgroupId);
                        await DeleteAsync(session, "DELETE FROM overviewdb_newsgroups WHERE newsgroup_id = @id", _newsgroupId);
                    }
                    finally
                    {
                        await _database.DisposeAsync();
                    }
                }

                try
                {
                    Directory.Delete(Root, recursive: true);
                }
                catch (IOException)
                {
                }
            }

            private static async Task DeleteAsync(VectorNNTPD.Common.NntpDb.INntpDbSession session, string sql, ulong id)
            {
                await using var command = session.CreateCommand();
                command.CommandText = sql;
                VectorNNTPD.OverviewDbService.Placement.OverviewDbUnsigned64.Add(command, "@id", id);
                await command.ExecuteNonQueryAsync();
            }
        }
    }
}

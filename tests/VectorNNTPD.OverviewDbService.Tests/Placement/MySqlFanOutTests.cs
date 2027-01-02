using System.Diagnostics;
using System.Text;
using System.Text.Json;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Catalogue;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;

namespace VectorNNTPD.OverviewDbService.Tests.Placement
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class MySqlFanOutTests
    {
        [OverviewDbMySqlFact]
        public async Task LiveCatalogue_AssignsIndependentNumbersFromGrants()
        {
            await using var harness = await LiveHarness.CreateAsync(serverCount: 1, groupCount: 2, grantSize: 8);
            var result = await harness.FanOut.PublishAsync(
                FanOutTestSupport.Article("<mysql-cross@example.com>", harness.Groups[0].Name, harness.Groups[1].Name),
                9,
                TestContext.Current.CancellationToken);

            Assert.True(result.AllMembershipsDurable);
            Assert.Equal(FanOutTestSupport.Number("<mysql-cross@example.com>", harness.Groups[0].Name), result.Memberships[0].ArticleNumber);
            Assert.Equal(FanOutTestSupport.Number("<mysql-cross@example.com>", harness.Groups[1].Name), result.Memberships[1].ArticleNumber);
            Assert.NotEqual(result.Memberships[0].ArticleNumber, result.Memberships[1].ArticleNumber);
            Assert.NotEqual(result.Memberships[0].PartitionId, result.Memberships[1].PartitionId);
        }

        [OverviewDbMySqlFact]
        public async Task LiveCatalogue_PublishesMembershipsOnDifferentServers()
        {
            await using var harness = await LiveHarness.CreateAsync(serverCount: 2, groupCount: 2, grantSize: 8);
            var result = await harness.FanOut.PublishAsync(
                FanOutTestSupport.Article("<mysql-servers@example.com>", harness.Groups[0].Name, harness.Groups[1].Name),
                9,
                TestContext.Current.CancellationToken);

            Assert.True(result.AllMembershipsDurable);
            Assert.Contains(result.Memberships, membership => membership.ServerId == 1);
            Assert.Contains(result.Memberships, membership => membership.ServerId == 2);
            Assert.NotEqual(result.Memberships[0].PartitionId, result.Memberships[1].PartitionId);
        }

        [OverviewDbMySqlFact]
        public async Task LiveCatalogue_MissingNewsgroupFailsClosed()
        {
            await using var harness = await LiveHarness.CreateAsync(serverCount: 1, groupCount: 1, grantSize: 8);
            var result = await harness.FanOut.PublishAsync(
                FanOutTestSupport.Article("<mysql-missing@example.com>", harness.Groups[0].Name, "d3.missing.group"),
                9,
                TestContext.Current.CancellationToken);

            Assert.False(result.AllMembershipsDurable);
            Assert.Contains(result.Memberships, membership => membership.State == OverviewMembershipState.Durable);
            Assert.Contains(
                result.Memberships,
                membership => membership.State == OverviewMembershipState.Failed
                    && membership.FailureReason is not null
                    && membership.FailureReason.Contains("not present", StringComparison.OrdinalIgnoreCase));
        }

        [OverviewDbMySqlFact]
        public async Task LiveCatalogue_RetryKeepsGrantedArticleNumbers()
        {
            await using var harness = await LiveHarness.CreateAsync(serverCount: 1, groupCount: 2, grantSize: 8);
            var first = await harness.FanOut.PublishAsync(
                FanOutTestSupport.Article("<mysql-retry@example.com>", harness.Groups[0].Name, harness.Groups[1].Name),
                9,
                TestContext.Current.CancellationToken);
            var second = await harness.FanOut.PublishAsync(
                FanOutTestSupport.Article("<mysql-retry@example.com>", harness.Groups[0].Name, harness.Groups[1].Name),
                9,
                TestContext.Current.CancellationToken);

            Assert.Equal(first.Memberships[0].ArticleNumber, second.Memberships[0].ArticleNumber);
            Assert.Equal(first.Memberships[1].ArticleNumber, second.Memberships[1].ArticleNumber);
            Assert.Equal(OverviewMembershipState.AlreadyPresent, second.Memberships[0].State);
        }

        [OverviewDbMySqlFact]
        public async Task ProcessTerminationDuringFanOut_RetryKeepsTheCommittedMembership()
        {
            await using var harness = await LiveHarness.CreateAsync(serverCount: 1, groupCount: 2, grantSize: 8, openStores: false);
            var manifestPath = Path.Combine(harness.Root, "kill-fanout.json");
            await File.WriteAllTextAsync(
                manifestPath,
                JsonSerializer.Serialize(new
                {
                    storeRoot = harness.Root,
                    messageId = "<mysql-kill@example.com>",
                    producerId = 9,
                    groups = new[]
                    {
                        new { name = harness.Groups[0].Name, serverId = 1 },
                        new { name = harness.Groups[1].Name, serverId = 1 },
                    },
                }));

            using var child = StartKillFanOut(manifestPath);
            try
            {
                await WaitForProgressAsync(harness.Root);
                Kill(child);
            }
            finally
            {
                Kill(child);
            }

            await harness.OpenStoresAsync();
            var retry = await harness.FanOut.PublishAsync(
                FanOutTestSupport.Article("<mysql-kill@example.com>", harness.Groups[0].Name, harness.Groups[1].Name),
                9,
                TestContext.Current.CancellationToken);
            Assert.True(retry.AllMembershipsDurable);
            Assert.Equal(OverviewMembershipState.AlreadyPresent, retry.Memberships[0].State);
            Assert.True(retry.Memberships[0].ArticleNumber > 0);
            Assert.Equal(OverviewMembershipState.Durable, retry.Memberships[1].State);
        }

        private static Process StartKillFanOut(string manifestPath)
        {
            var host = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.dll");
            var start = new ProcessStartInfo
            {
                FileName = "dotnet",
                ArgumentList = { host, "--kill-fanout", manifestPath },
                UseShellExecute = false,
            };
            return Process.Start(start)!;
        }

        private static async Task WaitForProgressAsync(string directory)
        {
            var progressPath = Path.Combine(directory, "progress.txt");
            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (DateTime.UtcNow < deadline)
            {
                if (File.Exists(progressPath))
                {
                    return;
                }

                await Task.Delay(20, TestContext.Current.CancellationToken);
            }

            Assert.Fail("Child process did not report a durable fan-out membership.");
        }

        private static void Kill(Process process)
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
                process.WaitForExit();
            }
        }

        private sealed class LiveHarness : IAsyncDisposable
        {
            private readonly List<OverviewStore> _stores = [];

            private LiveHarness(NntpDbService database, MySqlOverviewDbPlacementCatalogue catalogue, string root, LiveGroup[] groups)
            {
                Database = database;
                Catalogue = catalogue;
                Root = root;
                Groups = groups;
            }

            public NntpDbService Database { get; }

            public MySqlOverviewDbPlacementCatalogue Catalogue { get; }

            public string Root { get; }

            public LiveGroup[] Groups { get; }

            public OverviewMembershipFanOut FanOut { get; private set; } = null!;

            public Dictionary<int, OverviewStore> Stores { get; } = [];

            public static async Task<LiveHarness> CreateAsync(int serverCount, int groupCount, ulong grantSize, bool openStores = true)
            {
                var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database, 1);
                await catalogue.VerifySchemaAsync();
                await catalogue.EnsureLocalServerAsync("overviewdb-fanout-1");
                if (serverCount > 1)
                {
                    var second = new MySqlOverviewDbPlacementCatalogue(database, 2);
                    await second.EnsureLocalServerAsync("overviewdb-fanout-2");
                }

                var groups = new LiveGroup[groupCount];
                for (var i = 0; i < groupCount; i++)
                {
                    var serverId = i == 1 && serverCount > 1 ? 2 : 1;
                    var owner = serverId == 1 ? catalogue : new MySqlOverviewDbPlacementCatalogue(database, serverId);
                    var newsgroupId = OverviewDbMySqlIntegration.UniqueId();
                    var partitionId = OverviewDbMySqlIntegration.UniqueId();
                    var name = "d3.test." + newsgroupId.ToString(System.Globalization.CultureInfo.InvariantCulture);
                    await owner.CreateNewsgroupWithTailAsync(newsgroupId, Encoding.ASCII.GetBytes(name), partitionId, grantSize);
                    groups[i] = new LiveGroup(newsgroupId, partitionId, name, serverId);
                }

                Array.Sort(groups, static (left, right) => string.CompareOrdinal(left.Name, right.Name));
                var root = Path.Combine(Path.GetTempPath(), "overviewdb-mysql-fanout-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(root);
                var harness = new LiveHarness(database, catalogue, root, groups);
                if (openStores)
                {
                    await harness.OpenStoresAsync();
                }

                return harness;
            }

            public async Task OpenStoresAsync()
            {
                foreach (var group in Groups)
                {
                    if (Stores.ContainsKey(group.ServerId))
                    {
                        continue;
                    }

                    var owner = group.ServerId == 1
                        ? Catalogue
                        : new MySqlOverviewDbPlacementCatalogue(Database, group.ServerId);
                    var store = await OverviewStore.OpenAsync(
                        Path.Combine(Root, "server-" + group.ServerId),
                        new PartitionOptions
                        {
                            Directory = Root,
                            Placement = owner,
                            MaxPendingRecords = 1,
                            CommitInterval = TimeSpan.Zero,
                        });
                    Stores[group.ServerId] = store;
                    _stores.Add(store);
                }

                FanOut = new OverviewMembershipFanOut(Catalogue, Stores);
            }

            public async ValueTask DisposeAsync()
            {
                foreach (var store in _stores)
                {
                    await store.DisposeAsync();
                }

                try
                {
                    await using var session = await Database.OpenAsync();
                    foreach (var group in Groups)
                    {
                        await DeleteAsync(session, "DELETE FROM overviewdb_grants WHERE newsgroup_id = @id", group.NewsgroupId);
                        await DeleteAsync(session, "UPDATE overviewdb_newsgroups SET tail_partition_id = NULL WHERE newsgroup_id = @id", group.NewsgroupId);
                        await DeleteAsync(session, "DELETE FROM overviewdb_tail_successors WHERE newsgroup_id = @id", group.NewsgroupId);
                        await DeleteAsync(session, "DELETE FROM overviewdb_producer_streams WHERE partition_id IN (SELECT partition_id FROM overviewdb_partitions WHERE newsgroup_id = @id)", group.NewsgroupId);
                        await DeleteAsync(session, "DELETE FROM overviewdb_partitions WHERE newsgroup_id = @id", group.NewsgroupId);
                        await DeleteAsync(session, "DELETE FROM overviewdb_newsgroups WHERE newsgroup_id = @id", group.NewsgroupId);
                    }
                }
                finally
                {
                    await Database.DisposeAsync();
                    try
                    {
                        Directory.Delete(Root, recursive: true);
                    }
                    catch (IOException)
                    {
                    }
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

        private sealed record LiveGroup(ulong NewsgroupId, ulong PartitionId, string Name, int ServerId);
    }
}

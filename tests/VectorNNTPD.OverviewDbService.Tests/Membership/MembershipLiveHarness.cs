using System.Diagnostics;
using System.Text;
using System.Text.Json;
using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.Common.NntpDb;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Membership;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Hosting;

namespace VectorNNTPD.OverviewDbService.Tests.Membership
{
    internal sealed class MembershipLiveHarness : IAsyncDisposable
    {
        private readonly List<OverviewStore> _stores = [];
        private readonly List<LocatorShardHost> _locatorHosts = [];
        private readonly List<OverviewLocatorListenerService> _locatorListeners = [];
        private readonly List<OverviewMembershipListenerService> _listeners = [];
        private readonly List<Process> _processes = [];

        private MembershipLiveHarness(NntpDbService database, string root, LiveGroup[] groups)
        {
            Database = database;
            Root = root;
            Groups = groups;
        }

        public NntpDbService Database { get; }

        public string Root { get; }

        public LiveGroup[] Groups { get; }

        public Dictionary<int, string> Endpoints { get; } = [];

        public Dictionary<int, string> LocatorEndpoints { get; } = [];

        public static async Task<MembershipLiveHarness> CreateAsync(
            int serverCount,
            int groupCount,
            ulong grantSize,
            bool startInProcessListeners = true,
            bool startIndependentProcesses = false)
        {
            var database = await OverviewDbMySqlIntegration.StartDatabaseAsync();
            await OverviewDbMySqlIntegration.RestoreLabTestInventoryAsync(database);
            var groups = new LiveGroup[groupCount];
            for (var i = 0; i < groupCount; i++)
            {
                var serverId = i == 1 && serverCount > 1 ? 2 : 1;
                var owner = new MySqlOverviewDbPlacementCatalogue(database, serverId);
                await owner.VerifySchemaAsync();
                var newsgroupId = OverviewDbMySqlIntegration.UniqueId();
                var partitionId = OverviewDbMySqlIntegration.UniqueId();
                var name = "d5.test." + newsgroupId.ToString(System.Globalization.CultureInfo.InvariantCulture);
                await owner.CreateNewsgroupWithTailAsync(newsgroupId, Encoding.ASCII.GetBytes(name), partitionId, grantSize);
                groups[i] = new LiveGroup(newsgroupId, partitionId, name, serverId);
            }

            Array.Sort(groups, static (left, right) => string.CompareOrdinal(left.Name, right.Name));
            var root = Path.Combine(Path.GetTempPath(), "overviewdb-mysql-d5-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(root);
            var harness = new MembershipLiveHarness(database, root, groups);
            for (var serverId = 1; serverId <= serverCount; serverId++)
            {
                var port = OverviewDbHostTestSupport.AllocatePort();
                var locatorPort = OverviewDbHostTestSupport.AllocatePort();
                harness.Endpoints[serverId] = "127.0.0.1:" + port.ToString(System.Globalization.CultureInfo.InvariantCulture);
                harness.LocatorEndpoints[serverId] = "127.0.0.1:" + locatorPort.ToString(System.Globalization.CultureInfo.InvariantCulture);
                var catalogue = new MySqlOverviewDbPlacementCatalogue(database, serverId);
                await catalogue.EnsureLocalServerAsync(harness.Endpoints[serverId], harness.LocatorEndpoints[serverId]);
            }

            if (startIndependentProcesses)
            {
                await harness.StartProcessesAsync();
            }
            else if (startInProcessListeners)
            {
                await harness.StartInProcessListenersAsync();
            }

            return harness;
        }

        public MySqlOverviewDbPlacementCatalogue Catalogue(int serverId) => new(Database, serverId);

        /// <summary>In-process store for <paramref name="serverId"/>. Valid only when in-process listeners were started.</summary>
        public OverviewStore Store(int serverId) => _stores[serverId - 1];

        /// <summary>In-process locator host for <paramref name="serverId"/>. Valid only when in-process listeners were started.</summary>
        public LocatorShardHost LocatorHost(int serverId) => _locatorHosts[serverId - 1];

        /// <summary>Local data directory used by the in-process listener or independent serve process.</summary>
        public string ServerDirectory(int serverId) => Path.Combine(Root, "server-" + serverId);

        public OverviewMembershipRpcClient Client { get; } = new(TimeSpan.FromSeconds(10));

        public async Task<OverviewMembershipRpcResponse> LookupAsync(LiveGroup group, string messageId)
        {
            var partition = await Catalogue(group.ServerId).GetPartitionAsync(group.PartitionId);
            return await Client.CallAsync(
                Endpoints[group.ServerId],
                OverviewMembershipRpc.EncodeLookup(
                    Encoding.ASCII.GetBytes(group.Name),
                    Encoding.ASCII.GetBytes(messageId),
                    group.PartitionId,
                    group.ServerId,
                    partition.Generation));
        }

        public async Task<OverviewMembershipRpcResponse> PublishAsync(
            LiveGroup group,
            OverviewPublisherJournal journal,
            ulong logicalSeq,
            ulong producerSeq)
        {
            var logical = journal.GetLogical(logicalSeq)!;
            var article = OverviewArticleV1Codec.Decode(logical.Payload);
            var partition = await Catalogue(group.ServerId).GetPartitionAsync(group.PartitionId);
            if (partition.State == OverviewDbPartitionState.Open)
            {
                await Catalogue(group.ServerId).AssignProducerSequenceAsync(
                    group.PartitionId,
                    journal.ProducerId,
                    producerSeq,
                    partition.Generation);
                partition = await Catalogue(group.ServerId).GetPartitionAsync(group.PartitionId);
            }

            if (_stores.Count > 0)
            {
                var publisher = new OverviewLocatorPublisher(
                    Catalogue(group.ServerId),
                    LocatorHost(group.ServerId),
                    new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10)),
                    NullLogger.Instance);
                var messageId = Encoding.ASCII.GetString(article.MessageId);
                return await NumberedMembershipCommit.CommitAsync(
                    Store(group.ServerId),
                    Catalogue(group.ServerId),
                    publisher,
                    group.ServerId,
                    group.PartitionId,
                    partition.Generation,
                    journal.ProducerId,
                    producerSeq,
                    Encoding.ASCII.GetBytes(group.Name),
                    article,
                    NumberedMembershipCommit.NumberFor(group.Name, messageId),
                    CancellationToken.None);
            }

            return await Client.CallAsync(
                Endpoints[group.ServerId],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = article,
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = producerSeq,
                    PartitionId = group.PartitionId,
                    ServerId = group.ServerId,
                    Generation = partition.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(group.Name, Encoding.ASCII.GetString(article.MessageId)),
                }));
        }

        public static ArticleRecord CreateRecord(string messageId, params string[] groups)
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: " + messageId + "\r\n" +
                "Newsgroups: " + string.Join(',', groups) + "\r\n" +
                "From: user@example.test\r\n" +
                "Subject: membership-test\r\n" +
                "\r\n" +
                "body\r\n";
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser("nntpd01.usenet.ninja"),
                Encoding.ASCII.GetBytes(destuffed));
            Assert.True(created.IsAccepted);
            return created.Record;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var process in _processes)
            {
                Kill(process);
            }

            foreach (var listener in _listeners)
            {
                await listener.DisposeAsync();
            }

            foreach (var locatorListener in _locatorListeners)
            {
                await locatorListener.DisposeAsync();
            }

            foreach (var locatorHost in _locatorHosts)
            {
                await locatorHost.DisposeAsync();
            }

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

                await OverviewDbMySqlIntegration.RestoreLabTestInventoryAsync(Database);
                await OverviewDbMySqlIntegration.RestoreLabLocatorShardSeedAsync(Database);
            }
            catch (Exception)
            {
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

        public void StopProcess(int serverId)
        {
            var process = _processes[serverId - 1];
            Kill(process);
        }

        public async Task RestartProcessAsync(int serverId)
        {
            await StartProcessAsync(serverId);
        }

        private async Task StartInProcessListenersAsync()
        {
            foreach (var serverId in Endpoints.Keys)
            {
                var catalogue = Catalogue(serverId);
                var dataDirectory = Path.Combine(Root, "server-" + serverId);
                Directory.CreateDirectory(dataDirectory);
                var store = await OverviewStore.OpenAsync(
                    dataDirectory,
                    new PartitionOptions
                    {
                        Directory = dataDirectory,
                        Placement = catalogue,
                        MaxPendingRecords = 1,
                        CommitInterval = TimeSpan.Zero,
                    });
                await store.RecoverExistingPartitionsAsync();
                _stores.Add(store);
                var locatorHost = new LocatorShardHost(catalogue, NullLogger<LocatorShardHost>.Instance);
                await locatorHost.StartAsync(dataDirectory, 268_435_456);
                _locatorHosts.Add(locatorHost);
                var locatorPort = int.Parse(LocatorEndpoints[serverId].Split(':')[1], System.Globalization.CultureInfo.InvariantCulture);
                var holder = new OverviewStoreHolder();
                holder.Publish(store);
                var locatorListener = new OverviewLocatorListenerService(
                    Options.Create(new OverviewDbOptions
                    {
                        ServerId = serverId,
                        QueryEndpoint = Endpoints[serverId],
                        DataDirectory = dataDirectory,
                        LocatorListenAddress = "127.0.0.1",
                        LocatorListenPort = locatorPort,
                        LocatorAdvertisedAddress = "127.0.0.1",
                        LocatorAdvertisedPort = locatorPort,
                    }),
                    catalogue,
                    locatorHost,
                    NullLogger<OverviewLocatorListenerService>.Instance,
                    holder);
                await locatorListener.StartAsync(CancellationToken.None);
                _locatorListeners.Add(locatorListener);
                var publisher = new OverviewLocatorPublisher(
                    catalogue,
                    locatorHost,
                    new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10)),
                    NullLogger.Instance);
                var membershipHolder = new OverviewStoreHolder();
                membershipHolder.Publish(store);
                var listener = new OverviewMembershipListenerService(
                    Options.Create(new OverviewDbOptions
                    {
                        ServerId = serverId,
                        QueryEndpoint = Endpoints[serverId],
                        DataDirectory = dataDirectory,
                    }),
                    catalogue,
                    membershipHolder,
                    publisher,
                    NullLogger<OverviewMembershipListenerService>.Instance);
                await listener.StartAsync(CancellationToken.None);
                _listeners.Add(listener);
            }
        }

        private async Task StartProcessesAsync()
        {
            foreach (var serverId in Endpoints.Keys)
            {
                await StartProcessAsync(serverId);
            }
        }

        private async Task StartProcessAsync(int serverId)
        {
            var dataDirectory = Path.Combine(Root, "server-" + serverId);
            Directory.CreateDirectory(dataDirectory);
            var readyPath = Path.Combine(Root, "ready-" + serverId + ".txt");
            if (File.Exists(readyPath))
            {
                File.Delete(readyPath);
            }

            var manifestPath = Path.Combine(Root, "serve-" + serverId + ".json");
            await File.WriteAllTextAsync(
                manifestPath,
                JsonSerializer.Serialize(new
                {
                    ServerId = serverId,
                    DataDirectory = dataDirectory,
                    QueryEndpoint = Endpoints[serverId],
                    LocatorEndpoint = LocatorEndpoints[serverId],
                    LocatorListenPort = int.Parse(LocatorEndpoints[serverId].Split(':')[1], System.Globalization.CultureInfo.InvariantCulture),
                    ReadyPath = readyPath,
                }));
            var host = Path.Combine(AppContext.BaseDirectory, "VectorNNTPD.OverviewDbService.dll");
            var process = Process.Start(new ProcessStartInfo
            {
                FileName = "dotnet",
                ArgumentList = { host, "--membership-serve", manifestPath },
                UseShellExecute = false,
            })!;
            if (_processes.Count >= serverId)
            {
                _processes[serverId - 1] = process;
            }
            else
            {
                _processes.Add(process);
            }

            var deadline = DateTime.UtcNow.AddSeconds(30);
            while (DateTime.UtcNow < deadline)
            {
                if (File.Exists(readyPath))
                {
                    return;
                }

                if (process.HasExited)
                {
                    throw new InvalidOperationException("Membership serve process exited before becoming ready.");
                }

                await Task.Delay(20);
            }

            throw new TimeoutException("Membership serve process did not become ready.");
        }

        private static void Kill(Process process)
        {
            try
            {
                if (!process.HasExited)
                {
                    process.Kill(entireProcessTree: true);
                    process.WaitForExit();
                }
            }
            catch (InvalidOperationException)
            {
            }
            finally
            {
                try
                {
                    process.Dispose();
                }
                catch (InvalidOperationException)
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

        internal sealed record LiveGroup(ulong NewsgroupId, ulong PartitionId, string Name, int ServerId);
    }

    internal sealed class CatalogueMembershipSink : IOverviewDbMembershipSink
    {
        private readonly NntpDbService _database;
        private readonly OverviewMembershipRpcClient _client;
        private readonly IReadOnlyDictionary<int, string>? _endpointOverride;

        public CatalogueMembershipSink(
            NntpDbService database,
            OverviewMembershipRpcClient client,
            IReadOnlyDictionary<int, string>? endpointOverride = null)
        {
            _database = database;
            _client = client;
            _endpointOverride = endpointOverride;
        }

        public int TransportSuccesses { get; private set; }

        public async Task<OverviewMembershipTarget> ResolveTargetAsync(byte[] newsgroup, CancellationToken cancellationToken = default)
        {
            var catalogue = new MySqlOverviewDbPlacementCatalogue(_database, 1);
            var group = await catalogue.GetNewsgroupByNameAsync(newsgroup, cancellationToken);
            var tail = await catalogue.GetPartitionAsync(group.TailPartitionId!.Value, cancellationToken);
            return new OverviewMembershipTarget
            {
                NewsgroupId = group.NewsgroupId,
                PartitionId = tail.PartitionId,
                ServerId = tail.ServerId,
                Generation = tail.Generation,
            };
        }

        public async Task<ulong> AssignProducerSequenceAsync(
            ulong partitionId,
            ulong producerId,
            ulong producerSeq,
            ulong generation,
            CancellationToken cancellationToken = default)
        {
            var reader = new MySqlOverviewDbPlacementCatalogue(_database, 1);
            var partition = await reader.GetPartitionAsync(partitionId, cancellationToken);
            var owner = new MySqlOverviewDbPlacementCatalogue(_database, partition.ServerId);
            return await owner.AssignProducerSequenceAsync(
                partitionId,
                producerId,
                producerSeq,
                generation,
                cancellationToken);
        }

        public async Task<OverviewMembershipLookupResult> TryGetMembershipAsync(
            byte[] newsgroup,
            byte[] messageId,
            ulong partitionId = 0,
            ulong generation = 0,
            CancellationToken cancellationToken = default)
        {
            var catalogue = new MySqlOverviewDbPlacementCatalogue(_database, 1);
            OverviewDbPartitionRecord partition;
            OverviewDbServerRecord server;
            try
            {
                if (partitionId == 0)
                {
                    var target = await ResolveTargetAsync(newsgroup, cancellationToken);
                    partitionId = target.PartitionId;
                    generation = target.Generation;
                }

                partition = await catalogue.GetPartitionAsync(partitionId, cancellationToken);
                server = await catalogue.GetServerAsync(partition.ServerId, cancellationToken);
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return OverviewMembershipLookupResult.Fail(OverviewMembershipLookupStatus.CatalogueUnavailable, ex.Message);
            }

            var endpoint = _endpointOverride is not null && _endpointOverride.TryGetValue(partition.ServerId, out var overridden)
                ? overridden
                : server.Endpoint;
            try
            {
                var response = await _client.CallAsync(
                    endpoint,
                    OverviewMembershipRpc.EncodeLookup(newsgroup, messageId, partition.PartitionId, partition.ServerId, generation == 0 ? partition.Generation : generation),
                    cancellationToken);
                TransportSuccesses++;
                var status = (OverviewMembershipLookupStatus)response.Status;
                if (status == OverviewMembershipLookupStatus.Present)
                {
                    return OverviewMembershipLookupResult.Present(new OverviewMembershipLookup
                    {
                        PartitionId = partition.PartitionId,
                        ArticleNumber = response.ArticleNumber,
                        ProducerSeq = response.ProducerSeq,
                    });
                }

                return status == OverviewMembershipLookupStatus.ConfirmedAbsent
                    ? OverviewMembershipLookupResult.Absent()
                    : OverviewMembershipLookupResult.Fail(status, response.FailureReason ?? status.ToString());
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return OverviewMembershipLookupResult.Fail(OverviewMembershipLookupStatus.PartitionUnavailable, ex.Message);
            }
        }

        public async Task<OverviewMembershipPublishOutcome> PublishFrozenAsync(
            OverviewMembershipPublishRequest request,
            CancellationToken cancellationToken = default)
        {
            var catalogue = new MySqlOverviewDbPlacementCatalogue(_database, 1);
            var partition = await catalogue.GetPartitionAsync(request.PartitionId, cancellationToken);
            if (partition.ServerId != request.ServerId)
            {
                return new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.OwnershipMismatch,
                    FailureReason = "Frozen membership owner does not match the live catalogue owner.",
                };
            }

            if (partition.Generation != request.Generation
                && !(partition.State == OverviewDbPartitionState.Sealed
                    && request.Generation != 0
                    && request.Generation <= partition.Generation))
            {
                return new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.GenerationMismatch,
                    FailureReason = "Frozen membership assignment is stale.",
                };
            }

            var server = await catalogue.GetServerAsync(partition.ServerId, cancellationToken);
            var endpoint = _endpointOverride is not null && _endpointOverride.TryGetValue(partition.ServerId, out var overridden)
                ? overridden
                : server.Endpoint;
            try
            {
                var response = await _client.CallAsync(endpoint, OverviewMembershipRpc.EncodePublish(request), cancellationToken);
                TransportSuccesses++;
                return new OverviewMembershipPublishOutcome
                {
                    Status = (OverviewMembershipPublishStatus)response.Status,
                    ArticleNumber = response.ArticleNumber,
                    ProducerSeq = response.ProducerSeq == 0 ? request.ProducerSeq : response.ProducerSeq,
                    FailureReason = response.FailureReason,
                };
            }
            catch (Exception ex) when (ex is not OperationCanceledException)
            {
                return new OverviewMembershipPublishOutcome
                {
                    Status = OverviewMembershipPublishStatus.Indeterminate,
                    FailureReason = ex.Message,
                };
            }
        }
    }
}

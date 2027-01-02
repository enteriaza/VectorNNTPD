using System.Net;
using System.Net.Sockets;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;

namespace VectorNNTPD.OverviewDbService.Tests.Membership
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class CrossServerMembershipTests
    {
        [OverviewDbMySqlFact]
        public async Task IndependentProcesses_PublishMembershipsAcrossServers()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(
                serverCount: 2,
                groupCount: 2,
                grantSize: 8,
                startInProcessListeners: false,
                startIndependentProcesses: true);
            Assert.NotEqual(harness.Groups[0].ServerId, harness.Groups[1].ServerId);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var entry = journal.Append(
                MembershipLiveHarness.CreateRecord(
                    "<d5-cross@example.com>",
                    harness.Groups[0].Name,
                    harness.Groups[1].Name));
            var sink = new CatalogueMembershipSink(harness.Database, harness.Client);
            NumberedMembershipCommit.AllocateJournalMemberships(journal, entry.ProducerSeq);
            var publication = new OverviewMembershipPublication(journal, sink);
            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq, TestContext.Current.CancellationToken));
            var memberships = journal.GetMemberships(entry.ProducerSeq);
            Assert.Equal(2, memberships.Length);
            Assert.All(memberships, membership => Assert.True(membership.IsComplete));
            Assert.Contains(memberships, membership => membership.ServerId == 1);
            Assert.Contains(memberships, membership => membership.ServerId == 2);
            Assert.True(sink.TransportSuccesses >= 2);
            Assert.Empty(journal.GetPending());
        }

        [OverviewDbMySqlFact]
        public async Task UnavailableServer_KeepsJournalPending_ThenRecovers()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(
                serverCount: 2,
                groupCount: 2,
                grantSize: 8,
                startInProcessListeners: false,
                startIndependentProcesses: true);
            var remote = harness.Groups.Single(group => group.ServerId == 2);
            harness.StopProcess(2);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var entry = journal.Append(
                MembershipLiveHarness.CreateRecord(
                    "<d5-partial-remote@example.com>",
                    harness.Groups[0].Name,
                    harness.Groups[1].Name));
            var sink = new CatalogueMembershipSink(harness.Database, harness.Client);
            NumberedMembershipCommit.AllocateJournalMemberships(journal, entry.ProducerSeq);
            var publication = new OverviewMembershipPublication(journal, sink);
            Assert.False(await publication.PublishLogicalAsync(entry.ProducerSeq, TestContext.Current.CancellationToken));
            var pending = journal.GetMemberships(entry.ProducerSeq);
            Assert.Contains(pending, membership => membership.IsComplete);
            var unfinished = Assert.Single(pending, membership => !membership.IsComplete);
            Assert.NotEmpty(journal.GetPending());

            await harness.RestartProcessAsync(2);
            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq, TestContext.Current.CancellationToken));
            var recovered = journal.GetMembership(entry.ProducerSeq, unfinished.Newsgroup)!;
            Assert.Equal(remote.PartitionId, recovered.PartitionId);
            Assert.Equal(2, recovered.ServerId);
            Assert.True(recovered.Generation > 0);
            Assert.True(recovered.ProducerSeq > 0);
            Assert.True(recovered.IsComplete);
            if (unfinished.PartitionId != 0)
            {
                Assert.Equal(unfinished.PartitionId, recovered.PartitionId);
                Assert.Equal(unfinished.Generation, recovered.Generation);
                Assert.Equal(unfinished.ProducerSeq, recovered.ProducerSeq);
            }
        }

        [OverviewDbMySqlFact]
        public async Task LostResponseAfterCommit_ReconcilesWithoutNewNumber()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            var group = harness.Groups[0];
            var proxyPort = OverviewDbHostTestSupportPort();
            await using var proxy = new DropResponseProxy(proxyPort, harness.Endpoints[1]);
            proxy.Start();
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-drop@example.com>", group.Name));
            var sink = new CatalogueMembershipSink(
                harness.Database,
                harness.Client,
                new Dictionary<int, string> { [1] = "127.0.0.1:" + proxyPort });
            NumberedMembershipCommit.AllocateJournalMemberships(journal, entry.ProducerSeq);
            var publication = new OverviewMembershipPublication(journal, sink);
            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq, TestContext.Current.CancellationToken));
            var payload = entry.Payload;
            var membership = Assert.Single(journal.GetMemberships(entry.ProducerSeq));
            Assert.True(membership.IsComplete);
            Assert.True(membership.ProducerSeq > 0);

            var lookup = await harness.LookupAsync(group, "<d5-drop@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
            Assert.Equal(lookup.ArticleNumber, membership.ArticleNumber);

            var retry = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(payload),
                    Newsgroup = membership.Newsgroup,
                    ProducerId = journal.ProducerId,
                    ProducerSeq = membership.ProducerSeq,
                    PartitionId = membership.PartitionId,
                    ServerId = membership.ServerId,
                    Generation = membership.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(membership.Newsgroup), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.AlreadyPresent, retry.Status);
            Assert.Equal(membership.ArticleNumber, retry.ArticleNumber);
            Assert.Equal(membership.ProducerSeq, retry.ProducerSeq);
        }

        [OverviewDbMySqlFact]
        public async Task CatalogueEndpoint_IsUsedForRouting()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(2, 2, 8);
            var server = await harness.Catalogue(2).GetServerAsync(2);
            Assert.Equal(harness.Endpoints[2], server.Endpoint);
            var group = harness.Groups.Single(item => item.ServerId == 2);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-route@example.com>", group.Name));
            NumberedMembershipCommit.AllocateJournalMemberships(journal, entry.ProducerSeq);
            var publication = new OverviewMembershipPublication(
                journal,
                new CatalogueMembershipSink(harness.Database, harness.Client));
            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq, TestContext.Current.CancellationToken));
            var membership = Assert.Single(journal.GetMemberships(entry.ProducerSeq));
            Assert.Equal(2, membership.ServerId);
            Assert.Equal(group.PartitionId, membership.PartitionId);
        }

        private static int OverviewDbHostTestSupportPort()
        {
            var listener = new TcpListener(IPAddress.Loopback, 0);
            listener.Start();
            var port = ((IPEndPoint)listener.LocalEndpoint).Port;
            listener.Stop();
            return port;
        }

        private sealed class DropResponseProxy : IAsyncDisposable
        {
            private readonly TcpListener _listener;
            private readonly string _backend;
            private readonly CancellationTokenSource _cts = new();
            private Task? _loop;
            private int _droppedPublish;

            public DropResponseProxy(int port, string backend)
            {
                _listener = new TcpListener(IPAddress.Loopback, port);
                _backend = backend;
            }

            public void Start()
            {
                _listener.Start();
                _loop = Task.Run(AcceptAsync);
            }

            public async ValueTask DisposeAsync()
            {
                await _cts.CancelAsync();
                _listener.Stop();
                if (_loop is not null)
                {
                    try
                    {
                        await _loop;
                    }
                    catch (Exception)
                    {
                    }
                }

                _cts.Dispose();
            }

            private async Task AcceptAsync()
            {
                while (!_cts.IsCancellationRequested)
                {
                    TcpClient client;
                    try
                    {
                        client = await _listener.AcceptTcpClientAsync(_cts.Token);
                    }
                    catch (Exception)
                    {
                        break;
                    }

                    _ = HandleAsync(client);
                }
            }

            private async Task HandleAsync(TcpClient client)
            {
                using (client)
                {
                    if (!OverviewMembershipEndpoint.TryParse(_backend, out var host, out var port))
                    {
                        return;
                    }

                    using var backend = new TcpClient();
                    await backend.ConnectAsync(host, port);
                    await using var clientStream = client.GetStream();
                    await using var backendStream = backend.GetStream();
                    while (!_cts.IsCancellationRequested && client.Connected)
                    {
                        var request = await OverviewMembershipRpc.ReadFrameAsync(clientStream, _cts.Token);
                        await OverviewMembershipRpc.WriteFrameAsync(backendStream, request, _cts.Token);
                        var response = await OverviewMembershipRpc.ReadFrameAsync(backendStream, _cts.Token);
                        var dropPublish = request.Length > 6
                            && request[6] == OverviewMembershipRpc.OperationPublish
                            && Interlocked.CompareExchange(ref _droppedPublish, 1, 0) == 0;
                        if (dropPublish)
                        {
                            client.Close();
                            return;
                        }

                        await OverviewMembershipRpc.WriteFrameAsync(clientStream, response, _cts.Token);
                    }
                }
            }
        }
    }
}

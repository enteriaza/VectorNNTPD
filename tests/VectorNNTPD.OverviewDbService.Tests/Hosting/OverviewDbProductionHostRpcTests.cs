using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.Common.Core;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Hosting
{
    [Collection(SerilogCollection.Name)]
    public sealed class OverviewDbProductionHostRpcTests
    {
        [Fact]
        public async Task ProductionHost_ServesMembershipRpc_ThroughNormalLifecycle()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
                await catalogue.CreateNewsgroupWithTailAsync(11, "alt.test"u8.ToArray(), 21, 8);
                var builder = OverviewDbHostTestSupport.CreateBuilder(directory);
                builder.Services.RemoveAll<IOverviewDbPlacementCatalogue>();
                builder.Services.AddSingleton<IOverviewDbPlacementCatalogue>(catalogue);
                using var host = builder.Build();
                await host.StartAsync(TestContext.Current.CancellationToken);
                Assert.Equal(ApplicationState.Running, host.Services.GetRequiredService<ApplicationLifecycle>().State);

                var endpoint = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value.QueryEndpoint;
                var client = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(5));
                var lookup = await client.CallAsync(
                    endpoint,
                    OverviewMembershipRpc.EncodeLookup("alt.test"u8.ToArray(), "<host-rpc@example.com>"u8.ToArray(), 21, 1, 1),
                    TestContext.Current.CancellationToken);
                Assert.Equal((byte)OverviewMembershipLookupStatus.ConfirmedAbsent, lookup.Status);

                var article = Decode("<host-rpc@example.com>");
                var publish = await client.CallAsync(
                    endpoint,
                    OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                    {
                        Article = article,
                        Newsgroup = "alt.test"u8.ToArray(),
                        ProducerId = 7,
                        ProducerSeq = 1,
                        PartitionId = 21,
                        ServerId = 1,
                        Generation = 1,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString("alt.test"u8.ToArray()), System.Text.Encoding.ASCII.GetString((article).MessageId)),
                    }),
                    TestContext.Current.CancellationToken);
                Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, publish.Status);
                Assert.True(publish.ArticleNumber > 0);
                Assert.Equal(1UL, publish.ProducerSeq);

                var present = await client.CallAsync(
                    endpoint,
                    OverviewMembershipRpc.EncodeLookup("alt.test"u8.ToArray(), "<host-rpc@example.com>"u8.ToArray(), 21, 1, 1),
                    TestContext.Current.CancellationToken);
                Assert.Equal((byte)OverviewMembershipLookupStatus.Present, present.Status);
                Assert.Equal(publish.ArticleNumber, present.ArticleNumber);
                Assert.Equal(1UL, present.ProducerSeq);

                await host.StopAsync(TestContext.Current.CancellationToken);
                Assert.Equal(ApplicationState.Stopped, host.Services.GetRequiredService<ApplicationLifecycle>().State);
                using var closed = new System.Net.Sockets.TcpClient();
                await Assert.ThrowsAnyAsync<Exception>(
                    () => closed.ConnectAsync("127.0.0.1", ParsePort(endpoint), TestContext.Current.CancellationToken).AsTask());
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task BindCollision_FailsStartup()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var occupier = new System.Net.Sockets.TcpListener(System.Net.IPAddress.Loopback, 0);
            occupier.Start();
            var port = ((System.Net.IPEndPoint)occupier.LocalEndpoint).Port;
            try
            {
                using var host = OverviewDbHostTestSupport.CreateHost(
                    directory,
                    new Dictionary<string, string?> { ["OverviewDb:QueryEndpoint"] = "127.0.0.1:" + port });
                var error = await Assert.ThrowsAnyAsync<Exception>(() => host.StartAsync(TestContext.Current.CancellationToken));
                Assert.Contains("membership listener", error.ToString(), StringComparison.OrdinalIgnoreCase);
                Assert.NotEqual(ApplicationState.Running, host.Services.GetRequiredService<ApplicationLifecycle>().State);
            }
            finally
            {
                occupier.Stop();
                Directory.Delete(directory, recursive: true);
            }
        }

        private static int ParsePort(string endpoint)
        {
            Assert.True(OverviewMembershipEndpoint.TryParse(endpoint, out _, out var port));
            return port;
        }

        private static OverviewArticleV1 Decode(string messageId)
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: " + messageId + "\r\n" +
                "Newsgroups: alt.test\r\n" +
                "From: user@example.test\r\n" +
                "Subject: host-rpc\r\n" +
                "\r\n" +
                "body\r\n";
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser("nntpd01.usenet.ninja"),
                Encoding.ASCII.GetBytes(destuffed));
            Assert.True(created.IsAccepted);
            using var journalDir = new TempDir();
            using var journal = OverviewPublisherJournal.Open(journalDir.Path);
            var entry = journal.Append(created.Record);
            return OverviewArticleV1Codec.Decode(entry.Payload);
        }

        private sealed class TempDir : IDisposable
        {
            public TempDir()
            {
                Path = System.IO.Path.Combine(System.IO.Path.GetTempPath(), "overviewdb-host-rpc-" + Guid.NewGuid().ToString("N"));
                Directory.CreateDirectory(Path);
            }

            public string Path { get; }

            public void Dispose()
            {
                try
                {
                    Directory.Delete(Path, recursive: true);
                }
                catch (IOException)
                {
                }
            }
        }
    }
}

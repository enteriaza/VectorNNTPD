using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.DependencyInjection.Extensions;
using Microsoft.Extensions.Options;
using VectorNNTPD.Common.Articles;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.Common.Articles.Parsing;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Hosting;
using VectorNNTPD.OverviewDbService.Tests.TestDoubles;

namespace VectorNNTPD.OverviewDbService.Tests.Membership
{
    [Collection(SerilogCollection.Name)]
    public sealed class MembershipLocatorAckTests
    {
        [Fact]
        public async Task PartitionAppendAndLocatorConfirm_ReturnsDurable()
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
                var endpoint = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value.QueryEndpoint;
                var client = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(5));
                var article = Decode("<ack@example.com>");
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

                var bucket = LocatorHash.BucketId("<ack@example.com>"u8);
                var shardId = await catalogue.GetLocatorBucketShardAsync(bucket);
                var found = await host.Services.GetRequiredService<LocatorShardHost>().GetShard(shardId)
                    .LookupAsync("<ack@example.com>"u8.ToArray());
                Assert.Equal(publish.ArticleNumber, Assert.Single(found).ArticleNumber);

                var retry = await client.CallAsync(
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
                Assert.Equal((byte)OverviewMembershipPublishStatus.AlreadyPresent, retry.Status);
                Assert.Equal(publish.ArticleNumber, retry.ArticleNumber);
                await host.StopAsync(TestContext.Current.CancellationToken);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task LocatorUnavailable_DoesNotAckMembership()
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            try
            {
                var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
                await catalogue.CreateNewsgroupWithTailAsync(11, "alt.test"u8.ToArray(), 21, 8);
                var builder = OverviewDbHostTestSupport.CreateBuilder(directory);
                builder.Services.RemoveAll<IOverviewDbPlacementCatalogue>();
                builder.Services.AddSingleton<IOverviewDbPlacementCatalogue>(catalogue);
                builder.Services.RemoveAll<IOverviewLocatorPublisher>();
                builder.Services.AddSingleton<IOverviewLocatorPublisher>(new FailingLocatorPublisher());
                using var host = builder.Build();
                await host.StartAsync(TestContext.Current.CancellationToken);
                var endpoint = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value.QueryEndpoint;
                var client = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(5));
                var article = Decode("<noloc@example.com>");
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
                Assert.NotEqual((byte)OverviewMembershipPublishStatus.Durable, publish.Status);
                Assert.NotEqual((byte)OverviewMembershipPublishStatus.AlreadyPresent, publish.Status);

                var lookup = await client.CallAsync(
                    endpoint,
                    OverviewMembershipRpc.EncodeLookup("alt.test"u8.ToArray(), "<noloc@example.com>"u8.ToArray(), 21, 1, 1),
                    TestContext.Current.CancellationToken);
                Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
                await host.StopAsync(TestContext.Current.CancellationToken);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        [Fact]
        public async Task PartitionFenceLostAfterLocatorSuccess_DoesNotAck_AndRetryKeepsAssignment()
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
                var endpoint = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value.QueryEndpoint;
                var client = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(5));
                var article = Decode("<fence-lost@example.com>");
                catalogue.FailAppendFenceOnCount = catalogue.AppendFenceAcquisitions + 3;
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
                Assert.NotEqual((byte)OverviewMembershipPublishStatus.Durable, publish.Status);
                Assert.NotEqual((byte)OverviewMembershipPublishStatus.AlreadyPresent, publish.Status);

                var lookup = await client.CallAsync(
                    endpoint,
                    OverviewMembershipRpc.EncodeLookup("alt.test"u8.ToArray(), "<fence-lost@example.com>"u8.ToArray(), 21, 1, 1),
                    TestContext.Current.CancellationToken);
                Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);

                var bucket = LocatorHash.BucketId("<fence-lost@example.com>"u8);
                var shardId = await catalogue.GetLocatorBucketShardAsync(bucket);
                var found = await host.Services.GetRequiredService<LocatorShardHost>().GetShard(shardId)
                    .LookupAsync("<fence-lost@example.com>"u8.ToArray());
                Assert.Equal(lookup.ArticleNumber, Assert.Single(found).ArticleNumber);

                catalogue.FailAppendFenceOnCount = 0;
                var retry = await client.CallAsync(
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
                Assert.Equal((byte)OverviewMembershipPublishStatus.AlreadyPresent, retry.Status);
                Assert.Equal(lookup.ArticleNumber, retry.ArticleNumber);
                await host.StopAsync(TestContext.Current.CancellationToken);
            }
            finally
            {
                Directory.Delete(directory, recursive: true);
            }
        }

        private static OverviewArticleV1 Decode(string messageId)
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: " + messageId + "\r\n" +
                "Newsgroups: alt.test\r\n" +
                "From: user@example.test\r\n" +
                "Subject: locator-ack\r\n" +
                "\r\n" +
                "body\r\n";
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser("nntpd01.usenet.ninja"),
                Encoding.ASCII.GetBytes(destuffed));
            Assert.True(created.IsAccepted);
            var journalDir = Path.Combine(Path.GetTempPath(), "overviewdb-ack-" + Guid.NewGuid().ToString("N"));
            Directory.CreateDirectory(journalDir);
            try
            {
                using var journal = OverviewPublisherJournal.Open(journalDir);
                var entry = journal.Append(created.Record);
                return OverviewArticleV1Codec.Decode(entry.Payload);
            }
            finally
            {
                Directory.Delete(journalDir, recursive: true);
            }
        }

        private sealed class FailingLocatorPublisher : IOverviewLocatorPublisher
        {
            public Task<OverviewLocatorPublishResult> UpsertConfirmAsync(
                ReadOnlyMemory<byte> messageId,
                ReadOnlyMemory<byte> newsgroup,
                ulong partitionId,
                ulong articleNumber,
                CancellationToken cancellationToken = default) =>
                Task.FromResult(new OverviewLocatorPublishResult
                {
                    Status = OverviewLocatorRpcStatus.ShardUnavailable,
                    FailureReason = "Locator server unavailable.",
                });
        }
    }
}

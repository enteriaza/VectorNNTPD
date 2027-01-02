using System.Text;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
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

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    [Collection(SerilogCollection.Name)]
    public sealed class OverviewMessageIdLookupTests
    {
        [Fact]
        public async Task SingleGroup_ReturnsVerifiedMembership()
        {
            await using var harness = await LookupHostHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            var published = await harness.PublishAsync("<one@example.com>", "alt.test", 21, 1);
            var result = await harness.Lookup.LookupAsync("<one@example.com>"u8.ToArray(), TestContext.Current.CancellationToken);
            Assert.Equal(OverviewMessageIdLookupStatus.Found, result.Status);
            var membership = Assert.Single(result.Memberships);
            Assert.True(membership.Newsgroup.AsSpan().SequenceEqual("alt.test"u8));
            Assert.Equal(21UL, membership.PartitionId);
            Assert.Equal(published, membership.ArticleNumber);
            Assert.True(membership.MessageId.AsSpan().SequenceEqual("<one@example.com>"u8));
            Assert.Equal(1, membership.ServerId);
            Assert.False(string.IsNullOrWhiteSpace(membership.QueryEndpoint));
        }

        [Fact]
        public async Task CrossPost_OnOnePartitionOwner_ReturnsEveryGroup()
        {
            await using var harness = await LookupHostHarness.CreateAsync(
            [
                ("alt.test", 11UL, 21UL),
                ("alt.binaries", 12UL, 22UL),
            ]);
            var first = await harness.PublishAsync("<cross@example.com>", "alt.test", 21, 1);
            var second = await harness.PublishAsync("<cross@example.com>", "alt.binaries", 22, 1);
            var result = await harness.Lookup.LookupAsync("<cross@example.com>"u8.ToArray(), TestContext.Current.CancellationToken);
            Assert.Equal(OverviewMessageIdLookupStatus.Found, result.Status);
            Assert.Equal(2, result.Memberships.Length);
            Assert.Contains(result.Memberships, item => item.Newsgroup.AsSpan().SequenceEqual("alt.binaries"u8) && item.ArticleNumber == second);
            Assert.Contains(result.Memberships, item => item.Newsgroup.AsSpan().SequenceEqual("alt.test"u8) && item.ArticleNumber == first);
        }

        [Fact]
        public async Task MissingMessageId_IsNotFound()
        {
            await using var harness = await LookupHostHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            var result = await harness.Lookup.LookupAsync("<absent@example.com>"u8.ToArray(), TestContext.Current.CancellationToken);
            Assert.Equal(OverviewMessageIdLookupStatus.NotFound, result.Status);
            Assert.Empty(result.Memberships);
        }

        [Fact]
        public async Task InvalidMessageId_IsRejectedWithoutLookup()
        {
            await using var harness = await LookupHostHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            var result = await harness.Lookup.LookupAsync("not-a-message-id"u8.ToArray(), TestContext.Current.CancellationToken);
            Assert.Equal(OverviewMessageIdLookupStatus.InvalidMessageId, result.Status);
        }

        [Fact]
        public async Task CatalogueOutage_IsNotNotFound()
        {
            await using var harness = await LookupHostHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            harness.Catalogue.Unavailable = true;
            var result = await harness.Lookup.LookupAsync("<outage@example.com>"u8.ToArray(), TestContext.Current.CancellationToken);
            Assert.Equal(OverviewMessageIdLookupStatus.CatalogueUnavailable, result.Status);
            Assert.NotEqual(OverviewMessageIdLookupStatus.NotFound, result.Status);
            Assert.Empty(result.Memberships);
        }

        [Fact]
        public async Task LocatorReferenceWithoutPartitionMembership_IsIncomplete()
        {
            await using var harness = await LookupHostHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            var messageId = "<orphan@example.com>"u8.ToArray();
            var bucketId = LocatorHash.BucketId(messageId);
            var shardId = await harness.Catalogue.GetLocatorBucketShardAsync(bucketId);
            var upsert = await harness.Host.Services.GetRequiredService<LocatorShardHost>().GetShard(shardId)
                .UpsertAsync(messageId, "alt.test"u8.ToArray(), 21, 9);
            Assert.Equal(LocatorUpsertStatus.Inserted, upsert);
            var result = await harness.Lookup.LookupAsync(messageId, TestContext.Current.CancellationToken);
            Assert.Equal(OverviewMessageIdLookupStatus.Indeterminate, result.Status);
            Assert.Empty(result.Memberships);
            Assert.NotEqual(OverviewMessageIdLookupStatus.Found, result.Status);
            Assert.NotEqual(OverviewMessageIdLookupStatus.NotFound, result.Status);
        }

        [Fact]
        public async Task PartialCrossPostVerification_DoesNotReturnPartialSuccess()
        {
            await using var harness = await LookupHostHarness.CreateAsync(
            [
                ("alt.test", 11UL, 21UL),
                ("alt.binaries", 12UL, 22UL),
            ]);
            await harness.PublishAsync("<partial@example.com>", "alt.test", 21, 1);
            var messageId = "<partial@example.com>"u8.ToArray();
            var bucketId = LocatorHash.BucketId(messageId);
            var shardId = await harness.Catalogue.GetLocatorBucketShardAsync(bucketId);
            await harness.Host.Services.GetRequiredService<LocatorShardHost>().GetShard(shardId)
                .UpsertAsync(messageId, "alt.binaries"u8.ToArray(), 22, 9);
            var result = await harness.Lookup.LookupAsync(messageId, TestContext.Current.CancellationToken);
            Assert.NotEqual(OverviewMessageIdLookupStatus.Found, result.Status);
            Assert.Empty(result.Memberships);
        }

        [Fact]
        public async Task SealedPartition_RemainsAuthoritative()
        {
            await using var harness = await LookupHostHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            var articleNumber = await harness.PublishAsync("<sealed@example.com>", "alt.test", 21, 1);
            var live = await harness.Catalogue.GetPartitionAsync(21);
            await harness.Catalogue.TransitionOwnershipAsync(21, live.Generation, 1, OverviewDbPartitionState.Sealed);
            var result = await harness.Lookup.LookupAsync("<sealed@example.com>"u8.ToArray(), TestContext.Current.CancellationToken);
            Assert.Equal(OverviewMessageIdLookupStatus.Found, result.Status);
            Assert.Equal(articleNumber, Assert.Single(result.Memberships).ArticleNumber);
            Assert.Equal(21UL, result.Memberships[0].PartitionId);
        }

        [Fact]
        public async Task UnavailableShard_IsNotNotFound()
        {
            await using var harness = await LookupHostHarness.CreateAsync([("alt.test", 11UL, 21UL)]);
            var messageId = "<unavail@example.com>"u8.ToArray();
            var shardId = await harness.Catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId));
            var live = await harness.Catalogue.GetLocatorShardAsync(shardId);
            harness.Catalogue.ReplaceShard(live with { State = OverviewDbLocatorShardState.Unavailable });
            var result = await harness.Lookup.LookupAsync(messageId, TestContext.Current.CancellationToken);
            Assert.Equal(OverviewMessageIdLookupStatus.LocatorUnavailable, result.Status);
            Assert.NotEqual(OverviewMessageIdLookupStatus.NotFound, result.Status);
        }
    }

    internal sealed class LookupHostHarness : IAsyncDisposable
    {
        private LookupHostHarness(string directory, InMemoryOverviewDbPlacementCatalogue catalogue, IHost host)
        {
            Directory = directory;
            Catalogue = catalogue;
            Host = host;
            Lookup = host.Services.GetRequiredService<IOverviewMessageIdLookup>();
            Endpoint = host.Services.GetRequiredService<IOptions<OverviewDbOptions>>().Value.QueryEndpoint;
        }

        public string Directory { get; }

        public InMemoryOverviewDbPlacementCatalogue Catalogue { get; }

        public IHost Host { get; }

        public IOverviewMessageIdLookup Lookup { get; }

        public string Endpoint { get; }

        public static async Task<LookupHostHarness> CreateAsync((string Name, ulong NewsgroupId, ulong PartitionId)[] groups)
        {
            var directory = OverviewDbHostTestSupport.CreateDirectory();
            var catalogue = new InMemoryOverviewDbPlacementCatalogue(1);
            foreach (var group in groups)
            {
                await catalogue.CreateNewsgroupWithTailAsync(group.NewsgroupId, Encoding.ASCII.GetBytes(group.Name), group.PartitionId, 8);
            }

            var builder = OverviewDbHostTestSupport.CreateBuilder(directory);
            builder.Services.RemoveAll<IOverviewDbPlacementCatalogue>();
            builder.Services.AddSingleton<IOverviewDbPlacementCatalogue>(catalogue);
            var host = builder.Build();
            await host.StartAsync();
            return new LookupHostHarness(directory, catalogue, host);
        }

        public async Task<ulong> PublishAsync(string messageId, string group, ulong partitionId, ulong producerSeq)
        {
            var client = new OverviewMembershipRpcClient(TimeSpan.FromSeconds(5));
            var live = await Catalogue.GetPartitionAsync(partitionId);
            var response = await client.CallAsync(
                Endpoint,
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = Decode(messageId, group),
                    Newsgroup = Encoding.ASCII.GetBytes(group),
                    ProducerId = 7,
                    ProducerSeq = producerSeq,
                    PartitionId = partitionId,
                    ServerId = 1,
                    Generation = live.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(group, messageId),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, response.Status);
            return response.ArticleNumber;
        }

        public async ValueTask DisposeAsync()
        {
            await Host.StopAsync();
            Host.Dispose();
            try
            {
                System.IO.Directory.Delete(Directory, recursive: true);
            }
            catch (IOException)
            {
            }
        }

        private static OverviewArticleV1 Decode(string messageId, string group)
        {
            var destuffed =
                "Path: peer.example\r\n" +
                "Date: Fri, 23 Aug 2024 07:30:10 +0000\r\n" +
                "Message-ID: " + messageId + "\r\n" +
                "Newsgroups: " + group + "\r\n" +
                "From: user@example.test\r\n" +
                "Subject: group-less\r\n" +
                "\r\n" +
                "body\r\n";
            var created = ArticleRecordFactory.TryCreate(
                new NntpArticleParser("nntpd01.usenet.ninja"),
                Encoding.ASCII.GetBytes(destuffed));
            Assert.True(created.IsAccepted);
            var journalDir = Path.Combine(Path.GetTempPath(), "overviewdb-lookup-" + Guid.NewGuid().ToString("N"));
                System.IO.Directory.CreateDirectory(journalDir);
            try
            {
                using var journal = OverviewPublisherJournal.Open(journalDir);
                var entry = journal.Append(created.Record);
                return OverviewArticleV1Codec.Decode(entry.Payload);
            }
            finally
            {
                System.IO.Directory.Delete(journalDir, recursive: true);
            }
        }
    }
}

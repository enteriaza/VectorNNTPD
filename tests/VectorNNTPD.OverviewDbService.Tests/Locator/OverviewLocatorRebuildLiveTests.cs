using Microsoft.Extensions.Logging.Abstractions;
using Microsoft.Extensions.Options;
using VectorNNTPD.OverviewDbService.Configuration;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Membership;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class OverviewLocatorRebuildLiveTests
    {
        [OverviewDbMySqlFact]
        public async Task LiveRebuild_RestoresVerifiedLookup()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = VectorNNTPD.Common.Articles.OverviewDb.OverviewPublisherJournal.Open(
                Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d6-rebuild@example.com>", group.Name));
            var published = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            Assert.Equal(
                (byte)VectorNNTPD.Common.Articles.OverviewDb.OverviewMembershipPublishStatus.Durable,
                published.Status);

            var catalogue = harness.Catalogue(1);
            var messageId = "<d6-rebuild@example.com>"u8.ToArray();
            var shardId = await catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId));
            var live = await catalogue.GetLocatorShardAsync(shardId);
            await catalogue.MarkLocatorShardUnavailableAsync(shardId, live.Generation);
            await harness.LocatorHost(1).DetachShardAsync(shardId);

            var holder = new OverviewStoreHolder();
            holder.Publish(harness.Store(1));
            var rebuild = new OverviewLocatorRebuild(
                catalogue,
                harness.LocatorHost(1),
                holder,
                new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10)),
                Options.Create(new OverviewDbOptions
                {
                    DataDirectory = Path.Combine(harness.Root, "server-1"),
                    MaxSegmentBytes = 268_435_456,
                }),
                NullLogger<OverviewLocatorRebuild>.Instance);
            var result = await rebuild.RebuildAsync(shardId);
            Assert.True(
                result.Status == OverviewLocatorRebuildStatus.Completed,
                result.Status + " " + result.FailureReason);
            Assert.Equal(OverviewDbLocatorShardState.Open, (await catalogue.GetLocatorShardAsync(shardId)).State);

            var lookup = new OverviewMessageIdLookup(
                catalogue,
                harness.LocatorHost(1),
                new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10)),
                holder,
                harness.Client,
                NullLogger.Instance);
            var found = await lookup.LookupAsync(messageId);
            Assert.Equal(OverviewMessageIdLookupStatus.Found, found.Status);
            Assert.Equal(published.ArticleNumber, Assert.Single(found.Memberships).ArticleNumber);
        }

        [OverviewDbMySqlFact]
        public async Task LiveRebuild_IncludesRemoteOwnerMemberships()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(2, 2, 8);
            using var journal = VectorNNTPD.Common.Articles.OverviewDb.OverviewPublisherJournal.Open(
                Path.Combine(harness.Root, "journal"));
            var local = harness.Groups[0];
            var remote = harness.Groups[1];
            Assert.NotEqual(local.ServerId, remote.ServerId);
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d6-rebuild-cross@example.com>", local.Name, remote.Name));
            var localPublished = await harness.PublishAsync(local, journal, entry.ProducerSeq, 1);
            var remotePublished = await harness.PublishAsync(remote, journal, entry.ProducerSeq, 1);
            Assert.Equal(
                (byte)VectorNNTPD.Common.Articles.OverviewDb.OverviewMembershipPublishStatus.Durable,
                localPublished.Status);
            Assert.Equal(
                (byte)VectorNNTPD.Common.Articles.OverviewDb.OverviewMembershipPublishStatus.Durable,
                remotePublished.Status);

            var catalogue = harness.Catalogue(1);
            var messageId = "<d6-rebuild-cross@example.com>"u8.ToArray();
            var shardId = await catalogue.GetLocatorBucketShardAsync(LocatorHash.BucketId(messageId));
            var live = await catalogue.GetLocatorShardAsync(shardId);
            await catalogue.MarkLocatorShardUnavailableAsync(shardId, live.Generation);
            await harness.LocatorHost(1).DetachShardAsync(shardId);

            var holder = new OverviewStoreHolder();
            holder.Publish(harness.Store(1));
            var rebuild = new OverviewLocatorRebuild(
                catalogue,
                harness.LocatorHost(1),
                holder,
                new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10)),
                Options.Create(new OverviewDbOptions
                {
                    DataDirectory = Path.Combine(harness.Root, "server-1"),
                    MaxSegmentBytes = 268_435_456,
                }),
                NullLogger<OverviewLocatorRebuild>.Instance);
            var result = await rebuild.RebuildAsync(shardId);
            Assert.True(
                result.Status == OverviewLocatorRebuildStatus.Completed,
                result.Status + " " + result.FailureReason);
            Assert.Equal(OverviewDbLocatorShardState.Open, (await catalogue.GetLocatorShardAsync(shardId)).State);

            var lookup = new OverviewMessageIdLookup(
                catalogue,
                harness.LocatorHost(1),
                new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10)),
                holder,
                harness.Client,
                NullLogger.Instance);
            var found = await lookup.LookupAsync(messageId);
            Assert.Equal(OverviewMessageIdLookupStatus.Found, found.Status);
            Assert.Equal(2, found.Memberships.Length);
        }
    }
}

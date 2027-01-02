using System.Text;
using Microsoft.Extensions.Logging.Abstractions;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.OverviewDbService.Catalogue;
using VectorNNTPD.OverviewDbService.Hosting;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;
using VectorNNTPD.OverviewDbService.Tests.Membership;

namespace VectorNNTPD.OverviewDbService.Tests.Locator
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class OverviewMessageIdLookupLiveTests
    {
        [OverviewDbMySqlFact]
        public async Task LiveLookup_ReturnsVerifiedMembership_AndMissingIdIsNotFound()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d6-lookup@example.com>", group.Name));
            var published = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, published.Status);

            var lookup = CreateLookup(harness, 1);
            var found = await lookup.LookupAsync(Encoding.ASCII.GetBytes("<d6-lookup@example.com>"));
            Assert.Equal(OverviewMessageIdLookupStatus.Found, found.Status);
            var membership = Assert.Single(found.Memberships);
            Assert.Equal(group.PartitionId, membership.PartitionId);
            Assert.Equal(published.ArticleNumber, membership.ArticleNumber);
            Assert.True(membership.Newsgroup.AsSpan().SequenceEqual(Encoding.ASCII.GetBytes(group.Name)));

            var missing = await lookup.LookupAsync("<d6-lookup-missing@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.NotFound, missing.Status);
        }

        [OverviewDbMySqlFact]
        public async Task LiveCrossPost_AcrossPartitionsAndOwners_ReturnsEveryMembership()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(2, 2, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var entry = journal.Append(
                MembershipLiveHarness.CreateRecord(
                    "<d6-cross-owner@example.com>",
                    harness.Groups[0].Name,
                    harness.Groups[1].Name));
            var sink = new CatalogueMembershipSink(harness.Database, harness.Client);
            NumberedMembershipCommit.AllocateJournalMemberships(journal, entry.ProducerSeq);
            var publication = new OverviewMembershipPublication(journal, sink);
            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq, TestContext.Current.CancellationToken));

            var lookup = CreateLookup(harness, 1);
            var found = await lookup.LookupAsync("<d6-cross-owner@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.Found, found.Status);
            Assert.Equal(2, found.Memberships.Length);
            Assert.Contains(found.Memberships, item => item.PartitionId == harness.Groups[0].PartitionId);
            Assert.Contains(found.Memberships, item => item.PartitionId == harness.Groups[1].PartitionId);
            Assert.Contains(found.Memberships, item => item.ServerId == 1);
            Assert.Contains(found.Memberships, item => item.ServerId == 2);
        }

        [OverviewDbMySqlFact]
        public async Task LiveSealedPredecessorAndReplacementTail_AreBothReturned()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<d6-pred@example.com>", group.Name));
            var published = await harness.PublishAsync(group, journal, first.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, published.Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            var streams = await catalogue.GetProducerStreamsAsync(group.PartitionId);
            var nextSeq = streams[0].LastAssignedSeq + 1UL;
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, nextSeq, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var drained = journal.Append(MembershipLiveHarness.CreateRecord("<d6-pred-drain@example.com>", group.Name));
            var drainResponse = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(drained.Payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = nextSeq,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(drained.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, drainResponse.Status);
            Assert.Equal(OverviewDbDrainState.Complete, (await catalogue.GetPartitionAsync(group.PartitionId)).DrainState);

            var publisher = new OverviewDbReplacementTailPublisher(catalogue, harness.Store(1));
            var replacement = await publisher.PublishAsync(group.NewsgroupId, group.PartitionId);
            var lookup = CreateLookup(harness, 1);
            var found = await lookup.LookupAsync("<d6-pred@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.Found, found.Status);
            Assert.Equal(group.PartitionId, Assert.Single(found.Memberships).PartitionId);
            Assert.Equal(published.ArticleNumber, found.Memberships[0].ArticleNumber);

            var tailEntry = journal.Append(MembershipLiveHarness.CreateRecord("<d6-tail@example.com>", group.Name));
            var tailGroup = group with { PartitionId = replacement.PartitionId };
            var tailPublished = await harness.PublishAsync(tailGroup, journal, tailEntry.ProducerSeq, 1);
            var tail = await lookup.LookupAsync("<d6-tail@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.Found, tail.Status);
            Assert.Equal(replacement.PartitionId, Assert.Single(tail.Memberships).PartitionId);
            Assert.Equal(tailPublished.ArticleNumber, tail.Memberships[0].ArticleNumber);
        }

        [OverviewDbMySqlFact]
        public async Task LiveCatalogueOutage_IsNotNotFound()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            var lookup = CreateLookup(harness, 1);
            await harness.Database.DisposeAsync();
            var result = await lookup.LookupAsync("<d6-outage@example.com>"u8.ToArray());
            Assert.Equal(OverviewMessageIdLookupStatus.CatalogueUnavailable, result.Status);
            Assert.NotEqual(OverviewMessageIdLookupStatus.NotFound, result.Status);
        }

        private static OverviewMessageIdLookup CreateLookup(MembershipLiveHarness harness, int serverId)
        {
            var catalogue = harness.Catalogue(serverId);
            var holder = new OverviewStoreHolder();
            holder.Publish(harness.Store(serverId));
            var locatorHost = harness.LocatorHost(serverId);
            return new OverviewMessageIdLookup(
                catalogue,
                locatorHost,
                new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10)),
                holder,
                harness.Client,
                NullLogger.Instance);
        }
    }
}

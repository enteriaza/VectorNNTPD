using System.Text;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.OverviewDbService.Locator;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;

namespace VectorNNTPD.OverviewDbService.Tests.Membership
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class MembershipLocatorLiveTests
    {
        [OverviewDbMySqlFact]
        public async Task LivePublish_WritesLocatorReference_AndIdenticalRetryIsAlreadyPresent()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d6-live@example.com>", group.Name));
            var first = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, first.Status);

            var messageId = Encoding.ASCII.GetBytes("<d6-live@example.com>");
            var bucket = LocatorHash.BucketId(messageId);
            var shardId = await harness.Catalogue(1).GetLocatorBucketShardAsync(bucket);
            var shard = await harness.Catalogue(1).GetLocatorShardAsync(shardId);
            var server = await harness.Catalogue(1).GetServerAsync(shard.ServerId);
            var client = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10));
            var confirm = await client.CallAsync(
                server.LocatorEndpoint!,
                OverviewLocatorRpc.EncodeUpsertConfirm(new OverviewLocatorRpcRequest
                {
                    Operation = OverviewLocatorRpc.OperationUpsertConfirm,
                    ShardId = shardId,
                    ServerId = shard.ServerId,
                    Generation = shard.Generation,
                    BucketId = bucket,
                    MessageId = messageId,
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    PartitionId = group.PartitionId,
                    ArticleNumber = first.ArticleNumber,
                }));
            Assert.Equal((byte)OverviewLocatorRpcStatus.AlreadyPresent, confirm.Status);

            var second = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.AlreadyPresent, second.Status);
            Assert.Equal(first.ArticleNumber, second.ArticleNumber);
        }

        [OverviewDbMySqlFact]
        public async Task LiveConflict_DoesNotOverwriteLocatorAssignment()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d6-conflict@example.com>", group.Name));
            var first = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, first.Status);

            var messageId = Encoding.ASCII.GetBytes("<d6-conflict@example.com>");
            var bucket = LocatorHash.BucketId(messageId);
            var shardId = await harness.Catalogue(1).GetLocatorBucketShardAsync(bucket);
            var shard = await harness.Catalogue(1).GetLocatorShardAsync(shardId);
            var server = await harness.Catalogue(1).GetServerAsync(shard.ServerId);
            var client = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10));
            var conflict = await client.CallAsync(
                server.LocatorEndpoint!,
                OverviewLocatorRpc.EncodeUpsertConfirm(new OverviewLocatorRpcRequest
                {
                    Operation = OverviewLocatorRpc.OperationUpsertConfirm,
                    ShardId = shardId,
                    ServerId = shard.ServerId,
                    Generation = shard.Generation,
                    BucketId = bucket,
                    MessageId = messageId,
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    PartitionId = group.PartitionId,
                    ArticleNumber = first.ArticleNumber + 1,
                }));
            Assert.Equal((byte)OverviewLocatorRpcStatus.Conflict, conflict.Status);

            var confirm = await client.CallAsync(
                server.LocatorEndpoint!,
                OverviewLocatorRpc.EncodeUpsertConfirm(new OverviewLocatorRpcRequest
                {
                    Operation = OverviewLocatorRpc.OperationUpsertConfirm,
                    ShardId = shardId,
                    ServerId = shard.ServerId,
                    Generation = shard.Generation,
                    BucketId = bucket,
                    MessageId = messageId,
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    PartitionId = group.PartitionId,
                    ArticleNumber = first.ArticleNumber,
                }));
            Assert.Equal((byte)OverviewLocatorRpcStatus.AlreadyPresent, confirm.Status);
        }

        [OverviewDbMySqlFact]
        public async Task LiveUnavailableShard_DoesNotAckRetry()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var firstEntry = journal.Append(MembershipLiveHarness.CreateRecord("<d6-first-live@example.com>", group.Name));
            var first = await harness.PublishAsync(group, journal, firstEntry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, first.Status);

            var messageId = Encoding.ASCII.GetBytes("<d6-down@example.com>");
            var bucket = LocatorHash.BucketId(messageId);
            var shardId = await harness.Catalogue(1).GetLocatorBucketShardAsync(bucket);
            var shard = await harness.Catalogue(1).GetLocatorShardAsync(shardId);
            await harness.Catalogue(1).MarkLocatorShardUnavailableAsync(shardId, shard.Generation);

            var second = journal.Append(MembershipLiveHarness.CreateRecord("<d6-down@example.com>", group.Name));
            var failed = await harness.PublishAsync(group, journal, second.ProducerSeq, 2);
            Assert.NotEqual((byte)OverviewMembershipPublishStatus.Durable, failed.Status);
            Assert.NotEqual((byte)OverviewMembershipPublishStatus.AlreadyPresent, failed.Status);

            var lookup = await harness.LookupAsync(group, "<d6-down@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
        }

        [OverviewDbMySqlFact]
        public async Task LiveFanOut_WritesIndependentLocatorReferencesAcrossShardsAndOwners()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(2, 2, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var sink = new CatalogueMembershipSink(harness.Database, harness.Client);
            var publication = new OverviewMembershipPublication(journal, sink);
            var firstId = "<d6-shard-a@example.com>";
            var secondId = FindDifferentShardMessageId(firstId);
            var firstEntry = journal.Append(MembershipLiveHarness.CreateRecord(firstId, harness.Groups[0].Name));
            NumberedMembershipCommit.AllocateJournalMemberships(journal, firstEntry.ProducerSeq);
            Assert.True(await publication.PublishLogicalAsync(firstEntry.ProducerSeq, TestContext.Current.CancellationToken));
            var first = Assert.Single(journal.GetMemberships(firstEntry.ProducerSeq));

            var secondEntry = journal.Append(MembershipLiveHarness.CreateRecord(secondId, harness.Groups[1].Name));
            NumberedMembershipCommit.AllocateJournalMemberships(journal, secondEntry.ProducerSeq);
            Assert.True(await publication.PublishLogicalAsync(secondEntry.ProducerSeq, TestContext.Current.CancellationToken));
            var second = Assert.Single(journal.GetMemberships(secondEntry.ProducerSeq));

            var firstShard = await harness.Catalogue(1).GetLocatorBucketShardAsync(LocatorHash.BucketId(Encoding.ASCII.GetBytes(firstId)));
            var secondShard = await harness.Catalogue(1).GetLocatorBucketShardAsync(LocatorHash.BucketId(Encoding.ASCII.GetBytes(secondId)));
            Assert.NotEqual(firstShard, secondShard);
            await AssertLocatorAlreadyPresentAsync(harness, firstId, harness.Groups[0], first.ArticleNumber);
            await AssertLocatorAlreadyPresentAsync(harness, secondId, harness.Groups[1], second.ArticleNumber);

            var crossId = "<d6-cross-fanout@example.com>";
            var cross = journal.Append(
                MembershipLiveHarness.CreateRecord(crossId, harness.Groups[0].Name, harness.Groups[1].Name));
            NumberedMembershipCommit.AllocateJournalMemberships(journal, cross.ProducerSeq);
            Assert.True(await publication.PublishLogicalAsync(cross.ProducerSeq, TestContext.Current.CancellationToken));
            var memberships = journal.GetMemberships(cross.ProducerSeq);
            Assert.Equal(2, memberships.Length);
            Assert.All(memberships, membership => Assert.True(membership.IsComplete));
            Assert.Contains(memberships, membership => membership.ServerId == 1);
            Assert.Contains(memberships, membership => membership.ServerId == 2);
            await AssertLocatorAlreadyPresentAsync(
                harness,
                crossId,
                harness.Groups[0],
                memberships.Single(item => item.PartitionId == harness.Groups[0].PartitionId).ArticleNumber);
            await AssertLocatorAlreadyPresentAsync(
                harness,
                crossId,
                harness.Groups[1],
                memberships.Single(item => item.PartitionId == harness.Groups[1].PartitionId).ArticleNumber);
        }

        private static string FindDifferentShardMessageId(string existing)
        {
            var existingShardHint = LocatorHash.BucketId(Encoding.ASCII.GetBytes(existing)) / 256;
            for (var i = 0; i < 10_000; i++)
            {
                var candidate = "<d6-shard-b-" + i.ToString(System.Globalization.CultureInfo.InvariantCulture) + "@example.com>";
                if (LocatorHash.BucketId(Encoding.ASCII.GetBytes(candidate)) / 256 != existingShardHint)
                {
                    return candidate;
                }
            }

            throw new InvalidOperationException("Could not find a Message-ID that maps to a different locator shard.");
        }

        private static async Task AssertLocatorAlreadyPresentAsync(
            MembershipLiveHarness harness,
            string messageId,
            MembershipLiveHarness.LiveGroup group,
            ulong articleNumber)
        {
            var octets = Encoding.ASCII.GetBytes(messageId);
            var bucket = LocatorHash.BucketId(octets);
            var shardId = await harness.Catalogue(1).GetLocatorBucketShardAsync(bucket);
            var shard = await harness.Catalogue(1).GetLocatorShardAsync(shardId);
            var server = await harness.Catalogue(1).GetServerAsync(shard.ServerId);
            var client = new OverviewLocatorRpcClient(TimeSpan.FromSeconds(10));
            var confirm = await client.CallAsync(
                server.LocatorEndpoint!,
                OverviewLocatorRpc.EncodeUpsertConfirm(new OverviewLocatorRpcRequest
                {
                    Operation = OverviewLocatorRpc.OperationUpsertConfirm,
                    ShardId = shardId,
                    ServerId = shard.ServerId,
                    Generation = shard.Generation,
                    BucketId = bucket,
                    MessageId = octets,
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    PartitionId = group.PartitionId,
                    ArticleNumber = articleNumber,
                }));
            Assert.Equal((byte)OverviewLocatorRpcStatus.AlreadyPresent, confirm.Status);
        }
    }
}

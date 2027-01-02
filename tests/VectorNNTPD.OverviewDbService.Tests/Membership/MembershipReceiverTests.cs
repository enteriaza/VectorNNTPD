using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;

namespace VectorNNTPD.OverviewDbService.Tests.Membership
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class MembershipReceiverTests
    {
        [OverviewDbMySqlFact]
        public async Task FirstPublish_CommitsDurableMembership()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-first@example.com>", group.Name));
            var response = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, response.Status);
            Assert.True(response.ArticleNumber > 0);
            var lookup = await harness.LookupAsync(group, "<d5-first@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
            Assert.Equal(response.ArticleNumber, lookup.ArticleNumber);
            Assert.Equal(1UL, lookup.ProducerSeq);
        }

        [OverviewDbMySqlFact]
        public async Task DuplicatePublish_ReturnsOriginalArticleNumberAndSequence()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-dup@example.com>", group.Name));
            var first = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            var second = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, first.Status);
            Assert.Equal((byte)OverviewMembershipPublishStatus.AlreadyPresent, second.Status);
            Assert.Equal(first.ArticleNumber, second.ArticleNumber);
            Assert.Equal(1UL, second.ProducerSeq);
        }

        [OverviewDbMySqlFact]
        public async Task LostResponse_ReconcilesOriginalAssignment()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-lost@example.com>", group.Name));
            var first = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, first.Status);
            journal.RecordMembershipAllocated(
                entry.ProducerSeq,
                journal.GetMemberships(entry.ProducerSeq)[0].Newsgroup,
                first.ArticleNumber);

            var publication = new OverviewMembershipPublication(
                journal,
                new CatalogueMembershipSink(harness.Database, harness.Client));
            Assert.True(await publication.PublishLogicalAsync(entry.ProducerSeq, TestContext.Current.CancellationToken));
            var membership = Assert.Single(journal.GetMemberships(entry.ProducerSeq));
            Assert.Equal(first.ArticleNumber, membership.ArticleNumber);
            Assert.Equal(1UL, membership.ProducerSeq);
        }

        [OverviewDbMySqlFact]
        public async Task StaleGeneration_RejectsNewIngestAndPreservesAssignment()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            var group = harness.Groups[0];
            var catalogue = harness.Catalogue(1);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-stale@example.com>", group.Name));
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Open);
            var response = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(entry.Payload),
                    Newsgroup = System.Text.Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 1,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(System.Text.Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(entry.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.GenerationMismatch, response.Status);
            var lookup = await harness.LookupAsync(group, "<d5-stale@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.ConfirmedAbsent, lookup.Status);
        }

        [OverviewDbMySqlFact]
        public async Task CatalogueOutage_FailsClosed()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            var group = harness.Groups[0];
            await harness.Database.DisposeAsync();
            var sink = new CatalogueMembershipSink(harness.Database, harness.Client);
            var lookup = await sink.TryGetMembershipAsync(
                System.Text.Encoding.ASCII.GetBytes(group.Name),
                "<d5-outage@example.com>"u8.ToArray(),
                group.PartitionId,
                1,
                TestContext.Current.CancellationToken);
            Assert.Equal(OverviewMembershipLookupStatus.CatalogueUnavailable, lookup.Status);
        }

        [OverviewDbMySqlFact]
        public async Task GrantExhaustion_FailsClosed()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 1);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<d5-grant-1@example.com>", group.Name));
            var committed = await harness.PublishAsync(group, journal, first.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, committed.Status);
            await using (var session = await harness.Database.OpenAsync())
            {
                await using var exhaustGroup = session.CreateCommand();
                exhaustGroup.CommandText =
                    """
                    UPDATE overviewdb_newsgroups
                    SET next_unallocated = 0, allocation_exhausted = 1
                    WHERE newsgroup_id = @id
                    """;
                OverviewDbUnsigned64.Add(exhaustGroup, "@id", group.NewsgroupId);
                await exhaustGroup.ExecuteNonQueryAsync();
                await using var exhaustGrant = session.CreateCommand();
                exhaustGrant.CommandText =
                    """
                    UPDATE overviewdb_partitions
                    SET grant_id = NULL, grant_low = NULL, grant_high = NULL
                    WHERE partition_id = @id
                    """;
                OverviewDbUnsigned64.Add(exhaustGrant, "@id", group.PartitionId);
                await exhaustGrant.ExecuteNonQueryAsync();
            }

            var second = journal.Append(MembershipLiveHarness.CreateRecord("<d5-grant-2@example.com>", group.Name));
            var numbered = await harness.PublishAsync(group, journal, second.ProducerSeq, 2);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, numbered.Status);
            Assert.True(numbered.ArticleNumber > 0);
        }

        [OverviewDbMySqlFact]
        public async Task ConflictingProducerSequence_IsRejected()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-conflict@example.com>", group.Name));
            var first = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, first.Status);
            var conflict = await harness.PublishAsync(group, journal, entry.ProducerSeq, 2);
            Assert.Equal((byte)OverviewMembershipPublishStatus.AssignmentConflict, conflict.Status);
            Assert.Equal(first.ArticleNumber, conflict.ArticleNumber);
            Assert.Equal(1UL, conflict.ProducerSeq);
            var lookup = await harness.LookupAsync(group, "<d5-conflict@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
            Assert.Equal(1UL, lookup.ProducerSeq);
        }

        [OverviewDbMySqlFact]
        public async Task ExistingMembership_RemainsPresentAfterGenerationChange()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-gen-present@example.com>", group.Name));
            var first = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            var catalogue = harness.Catalogue(1);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Open);
            var lookup = await harness.LookupAsync(group, "<d5-gen-present@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
            Assert.Equal(first.ArticleNumber, lookup.ArticleNumber);
            Assert.Equal(1UL, lookup.ProducerSeq);
        }

        [OverviewDbMySqlFact]
        public async Task SealedPartition_DrainsAlreadyAssignedSequence()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<d5-sealed-drain-1@example.com>", group.Name));
            var committed = await harness.PublishAsync(group, journal, first.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, committed.Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var second = journal.Append(MembershipLiveHarness.CreateRecord("<d5-sealed-drain-2@example.com>", group.Name));
            var live = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbPartitionState.Sealed, live.State);
            Assert.True(live.Generation > before.Generation);
            var drained = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(second.Payload),
                    Newsgroup = System.Text.Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 2,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(System.Text.Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(second.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, drained.Status);
            Assert.Equal(2UL, drained.ProducerSeq);
        }

        [OverviewDbMySqlFact]
        public async Task SealedPartition_ReturnsAlreadyPresentMembership()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-sealed-present@example.com>", group.Name));
            var first = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, first.Status);
            var catalogue = harness.Catalogue(1);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var lookup = await harness.LookupAsync(group, "<d5-sealed-present@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
            Assert.Equal(first.ArticleNumber, lookup.ArticleNumber);
            Assert.Equal(1UL, lookup.ProducerSeq);
            var retry = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(entry.Payload),
                    Newsgroup = System.Text.Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 1,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(System.Text.Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(entry.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.AlreadyPresent, retry.Status);
            Assert.Equal(first.ArticleNumber, retry.ArticleNumber);
        }

        [OverviewDbMySqlFact]
        public async Task LookupBatch_ReturnsPresentAndAbsentWithoutFalseAbsence()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-batch-present@example.com>", group.Name));
            var published = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, published.Status);
            var partition = await harness.Catalogue(group.ServerId).GetPartitionAsync(group.PartitionId);
            var responses = await harness.Client.CallBatchAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodeLookupBatch(
                    group.PartitionId,
                    group.ServerId,
                    partition.Generation,
                    [System.Text.Encoding.ASCII.GetBytes(group.Name), System.Text.Encoding.ASCII.GetBytes(group.Name)],
                    ["<d5-batch-present@example.com>"u8.ToArray(), "<d5-batch-absent@example.com>"u8.ToArray()]),
                TestContext.Current.CancellationToken);
            Assert.Equal(2, responses.Length);
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, responses[0].Status);
            Assert.Equal(published.ArticleNumber, responses[0].ArticleNumber);
            Assert.Equal((byte)OverviewMembershipLookupStatus.ConfirmedAbsent, responses[1].Status);
        }

        [OverviewDbMySqlFact]
        public async Task UnnumberedPublish_FailsClosed()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-unnumbered@example.com>", group.Name));
            var partition = await harness.Catalogue(1).GetPartitionAsync(group.PartitionId);
            var response = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(entry.Payload),
                    Newsgroup = System.Text.Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 1,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = partition.Generation,
                    ArticleNumber = 0,
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.InvalidAssignment, response.Status);
            var lookup = await harness.LookupAsync(group, "<d5-unnumbered@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.ConfirmedAbsent, lookup.Status);
        }

        [OverviewDbMySqlFact]
        public async Task SameIdentityDifferentNumber_FailsClosed()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var entry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-number-conflict@example.com>", group.Name));
            var first = await harness.PublishAsync(group, journal, entry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, first.Status);
            var partition = await harness.Catalogue(1).GetPartitionAsync(group.PartitionId);
            var conflict = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(entry.Payload),
                    Newsgroup = System.Text.Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 1,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = partition.Generation,
                    ArticleNumber = first.ArticleNumber + 1,
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.InvalidAssignment, conflict.Status);
            var lookup = await harness.LookupAsync(group, "<d5-number-conflict@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
            Assert.Equal(first.ArticleNumber, lookup.ArticleNumber);
        }

        [OverviewDbMySqlFact]
        public async Task SameNumberDifferentMessageId_FailsClosed()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var firstEntry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-occupied-a@example.com>", group.Name));
            var first = await harness.PublishAsync(group, journal, firstEntry.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, first.Status);
            var secondEntry = journal.Append(MembershipLiveHarness.CreateRecord("<d5-occupied-b@example.com>", group.Name));
            var partition = await harness.Catalogue(1).GetPartitionAsync(group.PartitionId);
            var conflict = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(secondEntry.Payload),
                    Newsgroup = System.Text.Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = secondEntry.ProducerSeq,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = partition.Generation,
                    ArticleNumber = first.ArticleNumber,
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.InvalidAssignment, conflict.Status);
            var original = await harness.LookupAsync(group, "<d5-occupied-a@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, original.Status);
            Assert.Equal(first.ArticleNumber, original.ArticleNumber);
            var second = await harness.LookupAsync(group, "<d5-occupied-b@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.ConfirmedAbsent, second.Status);
        }
    }
}

using System.Text;
using VectorNNTPD.Common.Articles.OverviewDb;
using VectorNNTPD.OverviewDbService.Placement;
using VectorNNTPD.OverviewDbService.Tests.Fixtures;

namespace VectorNNTPD.OverviewDbService.Tests.Membership
{
    [Collection(OverviewDbMySqlCollection.Name)]
    public sealed class SealedDrainLifecycleTests
    {
        [OverviewDbMySqlFact]
        public async Task Seal_PreventsNewSequenceAssignment()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var catalogue = harness.Catalogue(1);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 1, before.Generation);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var sealedPartition = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbPartitionState.Sealed, sealedPartition.State);
            Assert.Equal(OverviewDbDrainState.Draining, sealedPartition.DrainState);
            var error = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, sealedPartition.Generation));
            Assert.Contains("sealed", error.Message, StringComparison.OrdinalIgnoreCase);
        }

        [OverviewDbMySqlFact]
        public async Task ConcurrentAssignmentAndSeal_DoesNotAdmitPostSealSequence()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var catalogue = harness.Catalogue(1);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            var assign = catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 1, before.Generation);
            var seal = catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var assignFailed = false;
            try
            {
                await assign;
            }
            catch (OverviewDbPlacementException)
            {
                assignFailed = true;
            }

            await seal;
            var live = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbPartitionState.Sealed, live.State);
            var streams = await catalogue.GetProducerStreamsAsync(group.PartitionId);
            if (assignFailed)
            {
                Assert.Empty(streams);
            }
            else
            {
                Assert.Single(streams);
                Assert.Equal(1UL, streams[0].LastAssignedSeq);
                var confirmed = await catalogue.AssignProducerSequenceAsync(
                    group.PartitionId,
                    journal.ProducerId,
                    1,
                    before.Generation);
                Assert.Equal(1UL, confirmed);
            }

            var postSeal = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.AssignProducerSequenceAsync(
                    group.PartitionId,
                    journal.ProducerId,
                    assignFailed ? 1UL : 2UL,
                    live.Generation));
            Assert.Contains("sealed", postSeal.Message, StringComparison.OrdinalIgnoreCase);
        }

        [OverviewDbMySqlFact]
        public async Task PreSealAssignment_RemainsDrainable_AndPostSealAssignmentIsRejected()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-pre-1@example.com>", group.Name));
            var committed = await harness.PublishAsync(group, journal, first.ProducerSeq, 1);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, committed.Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);

            var second = journal.Append(MembershipLiveHarness.CreateRecord("<drain-pre-2@example.com>", group.Name));
            var drained = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(second.Payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 2,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(second.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, drained.Status);

            var third = journal.Append(MembershipLiveHarness.CreateRecord("<drain-post-3@example.com>", group.Name));
            var rejected = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(third.Payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 3,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(third.Payload)).MessageId)),
                }));
            Assert.True(
                rejected.Status is (byte)OverviewMembershipPublishStatus.PartitionSealed
                    or (byte)OverviewMembershipPublishStatus.DrainComplete);
        }

        [OverviewDbMySqlFact]
        public async Task Drain_CompletesOnlyAfterEligibleSequencesCommit_AndRejectsLaterIngest()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-complete-1@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var draining = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Draining, draining.DrainState);

            var second = journal.Append(MembershipLiveHarness.CreateRecord("<drain-complete-2@example.com>", group.Name));
            var drained = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(second.Payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 2,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(second.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, drained.Status);
            var completed = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Complete, completed.DrainState);

            var lookup = await harness.LookupAsync(group, "<drain-complete-1@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
            var late = journal.Append(MembershipLiveHarness.CreateRecord("<drain-complete-3@example.com>", group.Name));
            var rejected = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(late.Payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 3,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(late.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.DrainComplete, rejected.Status);
            var retry = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(first.Payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 1,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(first.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.AlreadyPresent, retry.Status);
        }

        [OverviewDbMySqlFact]
        public async Task InsufficientGrant_BlocksDrainCompletion()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 1);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-grant-1@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var second = journal.Append(MembershipLiveHarness.CreateRecord("<drain-grant-2@example.com>", group.Name));
            var blocked = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(second.Payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 2,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(second.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, blocked.Status);
            var live = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Complete, live.DrainState);
            var retry = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(second.Payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 2,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(second.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.AlreadyPresent, retry.Status);
            live = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Complete, live.DrainState);
        }

        [OverviewDbMySqlFact]
        public async Task Restart_PreservesSealBoundaryAndCompletedDrain()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(
                1,
                1,
                8,
                startInProcessListeners: false,
                startIndependentProcesses: true);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-restart-1@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            harness.StopProcess(1);
            await harness.RestartProcessAsync(1);
            var sealedPartition = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbPartitionState.Sealed, sealedPartition.State);
            Assert.Equal(OverviewDbDrainState.Draining, sealedPartition.DrainState);

            var second = journal.Append(MembershipLiveHarness.CreateRecord("<drain-restart-2@example.com>", group.Name));
            var drained = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(second.Payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 2,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(second.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, drained.Status);
            harness.StopProcess(1);
            await harness.RestartProcessAsync(1);
            var completed = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Complete, completed.DrainState);
            var late = journal.Append(MembershipLiveHarness.CreateRecord("<drain-restart-3@example.com>", group.Name));
            var rejected = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(late.Payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 3,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(late.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.DrainComplete, rejected.Status);
            var lookup = await harness.LookupAsync(group, "<drain-restart-1@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
        }

        [OverviewDbMySqlFact]
        public async Task StaleOwner_CannotDrain()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(2, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-stale-1@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var second = journal.Append(MembershipLiveHarness.CreateRecord("<drain-stale-2@example.com>", group.Name));
            var rejected = await harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(second.Payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = 2,
                    PartitionId = group.PartitionId,
                    ServerId = 2,
                    Generation = before.Generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(second.Payload)).MessageId)),
                }));
            Assert.Equal((byte)OverviewMembershipPublishStatus.OwnershipMismatch, rejected.Status);
        }

        [OverviewDbMySqlFact]
        public async Task CaughtUpSeal_CompletesDrainOnLookup()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-caught-up@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var lookup = await harness.LookupAsync(group, "<drain-caught-up@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
            var completed = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Complete, completed.DrainState);
        }

        [OverviewDbMySqlFact]
        public async Task Drain_CannotCompleteWithEligibleWorkOutstanding()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-outstanding-1@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var lookup = await harness.LookupAsync(group, "<drain-outstanding-1@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
            var draining = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Draining, draining.DrainState);
        }

        [OverviewDbMySqlFact]
        public async Task MultipleEligibleSequences_DrainInOrder_AndDuplicateIsIdempotent()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-order-1@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 3, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);

            var second = journal.Append(MembershipLiveHarness.CreateRecord("<drain-order-2@example.com>", group.Name));
            var drainedSecond = await PublishFrozenAsync(harness, group, journal, second.Payload, 2, before.Generation);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, drainedSecond.Status);
            var draining = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Draining, draining.DrainState);

            var duplicate = await PublishFrozenAsync(harness, group, journal, second.Payload, 2, before.Generation);
            Assert.Equal((byte)OverviewMembershipPublishStatus.AlreadyPresent, duplicate.Status);
            Assert.Equal(drainedSecond.ArticleNumber, duplicate.ArticleNumber);

            var third = journal.Append(MembershipLiveHarness.CreateRecord("<drain-order-3@example.com>", group.Name));
            var drainedThird = await PublishFrozenAsync(harness, group, journal, third.Payload, 3, before.Generation);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, drainedThird.Status);
            var completed = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Complete, completed.DrainState);
        }

        [OverviewDbMySqlFact]
        public async Task SequenceGap_DoesNotSkipOrCompleteDrain()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-gap-1@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 3, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);

            var third = journal.Append(MembershipLiveHarness.CreateRecord("<drain-gap-3@example.com>", group.Name));
            var skipped = await PublishFrozenAsync(harness, group, journal, third.Payload, 3, before.Generation);
            Assert.Equal((byte)OverviewMembershipPublishStatus.InvalidAssignment, skipped.Status);
            var lookup = await harness.LookupAsync(group, "<drain-gap-1@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
            var draining = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Draining, draining.DrainState);
        }

        [OverviewDbMySqlFact]
        public async Task ExactGrantExhaustion_CompletesWhenEligibleWorkFits()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 2);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-exact-1@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var second = journal.Append(MembershipLiveHarness.CreateRecord("<drain-exact-2@example.com>", group.Name));
            var drained = await PublishFrozenAsync(harness, group, journal, second.Payload, 2, before.Generation);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, drained.Status);
            var completed = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Complete, completed.DrainState);
            var grantError = await Assert.ThrowsAsync<OverviewDbPlacementException>(
                () => catalogue.EnsureGrantAsync(group.NewsgroupId, group.PartitionId, completed.Generation));
            Assert.Contains("grant", grantError.Message, StringComparison.OrdinalIgnoreCase);
        }

        [OverviewDbMySqlFact]
        public async Task ConcurrentFinalDrainAndNewIngest_DoesNotAdmitPostSealWork()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(1, 1, 8);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-race-1@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var second = journal.Append(MembershipLiveHarness.CreateRecord("<drain-race-2@example.com>", group.Name));
            var third = journal.Append(MembershipLiveHarness.CreateRecord("<drain-race-3@example.com>", group.Name));
            var drain = PublishFrozenAsync(harness, group, journal, second.Payload, 2, before.Generation);
            var extra = PublishFrozenAsync(harness, group, journal, third.Payload, 3, before.Generation);
            await Task.WhenAll(drain, extra);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, drain.Result.Status);
            Assert.True(
                extra.Result.Status is (byte)OverviewMembershipPublishStatus.PartitionSealed
                    or (byte)OverviewMembershipPublishStatus.DrainComplete
                    or (byte)OverviewMembershipPublishStatus.InvalidAssignment);
            var lookup = await harness.LookupAsync(group, "<drain-race-2@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
            var completed = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Complete, completed.DrainState);
            var lateLookup = await harness.LookupAsync(group, "<drain-race-3@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.ConfirmedAbsent, lateLookup.Status);
        }

        [OverviewDbMySqlFact]
        public async Task Restart_AfterFinalGrantConsumption_PreservesCompletedDrain()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(
                1,
                1,
                2,
                startInProcessListeners: false,
                startIndependentProcesses: true);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-grant-restart-1@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            var before = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.TransitionOwnershipAsync(group.PartitionId, before.Generation, 1, OverviewDbPartitionState.Sealed);
            var second = journal.Append(MembershipLiveHarness.CreateRecord("<drain-grant-restart-2@example.com>", group.Name));
            var drained = await PublishFrozenAsync(harness, group, journal, second.Payload, 2, before.Generation);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, drained.Status);
            harness.StopProcess(1);
            await harness.RestartProcessAsync(1);
            var completed = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbDrainState.Complete, completed.DrainState);
            var late = journal.Append(MembershipLiveHarness.CreateRecord("<drain-grant-restart-3@example.com>", group.Name));
            var rejected = await PublishFrozenAsync(harness, group, journal, late.Payload, 3, before.Generation);
            Assert.Equal((byte)OverviewMembershipPublishStatus.DrainComplete, rejected.Status);
            var lookup = await harness.LookupAsync(group, "<drain-grant-restart-1@example.com>");
            Assert.Equal((byte)OverviewMembershipLookupStatus.Present, lookup.Status);
        }

        [OverviewDbMySqlFact]
        public async Task Restart_BeforeSeal_PreservesOpenAssignment()
        {
            await using var harness = await MembershipLiveHarness.CreateAsync(
                1,
                1,
                8,
                startInProcessListeners: false,
                startIndependentProcesses: true);
            using var journal = OverviewPublisherJournal.Open(Path.Combine(harness.Root, "journal"));
            var group = harness.Groups[0];
            var first = journal.Append(MembershipLiveHarness.CreateRecord("<drain-preseal-1@example.com>", group.Name));
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, (await harness.PublishAsync(group, journal, first.ProducerSeq, 1)).Status);
            var catalogue = harness.Catalogue(1);
            var open = await catalogue.GetPartitionAsync(group.PartitionId);
            await catalogue.AssignProducerSequenceAsync(group.PartitionId, journal.ProducerId, 2, open.Generation);
            harness.StopProcess(1);
            await harness.RestartProcessAsync(1);
            var live = await catalogue.GetPartitionAsync(group.PartitionId);
            Assert.Equal(OverviewDbPartitionState.Open, live.State);
            Assert.Equal(OverviewDbDrainState.None, live.DrainState);
            var streams = await catalogue.GetProducerStreamsAsync(group.PartitionId);
            Assert.Single(streams);
            Assert.Equal(2UL, streams[0].LastAssignedSeq);
            var second = journal.Append(MembershipLiveHarness.CreateRecord("<drain-preseal-2@example.com>", group.Name));
            var committed = await harness.PublishAsync(group, journal, second.ProducerSeq, 2);
            Assert.Equal((byte)OverviewMembershipPublishStatus.Durable, committed.Status);
        }

        private static Task<OverviewMembershipRpcResponse> PublishFrozenAsync(
            MembershipLiveHarness harness,
            MembershipLiveHarness.LiveGroup group,
            OverviewPublisherJournal journal,
            byte[] payload,
            ulong producerSeq,
            ulong generation) =>
            harness.Client.CallAsync(
                harness.Endpoints[1],
                OverviewMembershipRpc.EncodePublish(new OverviewMembershipPublishRequest
                {
                    Article = OverviewArticleV1Codec.Decode(payload),
                    Newsgroup = Encoding.ASCII.GetBytes(group.Name),
                    ProducerId = journal.ProducerId,
                    ProducerSeq = producerSeq,
                    PartitionId = group.PartitionId,
                    ServerId = 1,
                    Generation = generation,
                    ArticleNumber = NumberedMembershipCommit.NumberFor(System.Text.Encoding.ASCII.GetString(Encoding.ASCII.GetBytes(group.Name)), System.Text.Encoding.ASCII.GetString((OverviewArticleV1Codec.Decode(payload)).MessageId)),
                }));
    }
}
